// Canonical JSON value encoding for KEYSTONE values.
//
// Enforces strict JSON serializability at the boundary (rejecting NaN, Infinity,
// top-level/array undefined, functions, symbols, bigints, non-plain objects, and
// cycles), omits `undefined` object properties (matching `JSON.stringify`), and
// sorts object keys deterministically so byte-level CAS comparisons are
// order-independent.

import { decodeBlobRef, encodeBlobRef, isBlobRefBytes, type BlobRef } from "./blob-ref.js";
import { bytesEqual } from "./tuple.js";

export type JsonPrimitive = null | boolean | number | string;
export interface JsonArray extends ReadonlyArray<JsonValue> {}
export interface JsonObject {
  readonly [key: string]: JsonValue;
}
export type JsonValue = JsonPrimitive | JsonArray | JsonObject;

const MAX_JSON_DEPTH = 64;
const IDENTIFIER_KEY = /^[A-Za-z_$][A-Za-z0-9_$]*$/;

const TEXT_ENCODER = new TextEncoder();
const TEXT_DECODER = new TextDecoder("utf-8", { fatal: true, ignoreBOM: true });

function isPlainObject(value: object): value is Record<string, unknown> {
  const proto = Object.getPrototypeOf(value);
  return proto === Object.prototype || proto === null;
}

function formatJsonPath(path: readonly (string | number)[], context?: string): string {
  let out = "$";
  for (const segment of path) {
    if (typeof segment === "number") {
      out += `[${segment}]`;
    } else if (IDENTIFIER_KEY.test(segment)) {
      out += `.${segment}`;
    } else {
      out += `[${JSON.stringify(segment)}]`;
    }
  }
  return context !== undefined && context.length > 0 ? `${context}: ${out}` : out;
}

function writeCanonicalJson(
  value: unknown,
  depth: number,
  seen: Set<object>,
  path: (string | number)[],
  context?: string,
): string {
  if (value === null) return "null";

  const kind = typeof value;
  if (kind === "boolean") return value ? "true" : "false";
  if (kind === "string") return JSON.stringify(value);
  if (kind === "number") {
    if (!Number.isFinite(value)) {
      throw new TypeError(
        `KEYSTONE JSON values must be finite numbers (at ${formatJsonPath(path, context)})`,
      );
    }
    return JSON.stringify(Object.is(value, -0) ? 0 : value);
  }

  if (kind !== "object" || value === undefined) {
    throw new TypeError(
      `Unsupported KEYSTONE JSON value type: ${kind} (at ${formatJsonPath(path, context)})`,
    );
  }

  if (depth >= MAX_JSON_DEPTH) {
    throw new RangeError(
      `KEYSTONE JSON value nesting exceeds maximum depth (${MAX_JSON_DEPTH}) (at ${formatJsonPath(path, context)})`,
    );
  }

  const obj = value;
  if (seen.has(obj)) {
    throw new TypeError(
      `Circular reference in KEYSTONE JSON value (at ${formatJsonPath(path, context)})`,
    );
  }

  if (Array.isArray(obj)) {
    seen.add(obj);
    try {
      const parts: string[] = [];
      for (let i = 0; i < obj.length; i += 1) {
        path.push(i);
        try {
          parts.push(writeCanonicalJson(obj[i], depth + 1, seen, path, context));
        } finally {
          path.pop();
        }
      }
      return `[${parts.join(",")}]`;
    } finally {
      seen.delete(obj);
    }
  }

  if (!isPlainObject(obj)) {
    throw new TypeError(
      `KEYSTONE JSON values must be plain objects, arrays, or JSON primitives (at ${formatJsonPath(path, context)})`,
    );
  }

  seen.add(obj);
  try {
    const keys = Object.keys(obj).sort((a, b) => (a < b ? -1 : a > b ? 1 : 0));
    const parts: string[] = [];
    for (const key of keys) {
      const prop = obj[key];
      if (prop === undefined) {
        // Match JSON.stringify: omit undefined object properties so optional TS fields work cleanly.
        continue;
      }
      path.push(key);
      try {
        parts.push(
          `${JSON.stringify(key)}:${writeCanonicalJson(prop, depth + 1, seen, path, context)}`,
        );
      } finally {
        path.pop();
      }
    }
    return `{${parts.join(",")}}`;
  } finally {
    seen.delete(obj);
  }
}

export function canonicalizeJson(value: JsonValue, context?: string): string {
  return writeCanonicalJson(value, 0, new Set<object>(), [], context);
}

export function encodeJsonValue(value: JsonValue, context?: string): Uint8Array {
  return TEXT_ENCODER.encode(canonicalizeJson(value, context));
}

function validateParsedJson(value: unknown, depth: number): JsonValue {
  if (value === null || typeof value === "boolean" || typeof value === "string") {
    return value;
  }
  if (typeof value === "number") {
    if (!Number.isFinite(value)) {
      throw new RangeError("Non-finite number in KEYSTONE JSON payload");
    }
    return Object.is(value, -0) ? 0 : value;
  }
  if (depth >= MAX_JSON_DEPTH) {
    throw new RangeError(`KEYSTONE JSON value nesting exceeds maximum depth (${MAX_JSON_DEPTH})`);
  }
  if (Array.isArray(value)) {
    const items: JsonValue[] = [];
    for (const item of value) {
      items.push(validateParsedJson(item, depth + 1));
    }
    return items;
  }
  if (typeof value === "object") {
    const out: Record<string, JsonValue> = {};
    for (const [key, entry] of Object.entries(value)) {
      Object.defineProperty(out, key, {
        value: validateParsedJson(entry, depth + 1),
        enumerable: true,
        configurable: true,
        writable: true,
      });
    }
    return out;
  }
  throw new RangeError("Invalid KEYSTONE JSON payload");
}

export function decodeJsonValue(bytes: Uint8Array): JsonValue {
  let text: string;
  try {
    text = TEXT_DECODER.decode(bytes);
  } catch {
    throw new RangeError("Invalid UTF-8 in KEYSTONE JSON value");
  }
  let parsed: unknown;
  try {
    parsed = JSON.parse(text);
  } catch {
    throw new RangeError("Invalid JSON in KEYSTONE value");
  }
  return validateParsedJson(parsed, 0);
}

// Abstract canonical UTF-8 JSON value bytes stored inside KEYSTONE shards.
export class EncodedValue {
  readonly #bytes: Uint8Array;

  private constructor(bytes: Uint8Array) {
    this.#bytes = bytes;
  }

  static encode(value: JsonValue, context?: string): EncodedValue {
    return new EncodedValue(encodeJsonValue(value, context));
  }

  // Parse and re-canonicalize raw UTF-8 JSON bytes at a wire or storage boundary.
  static parse(bytes: Uint8Array): EncodedValue {
    const value = decodeJsonValue(bytes);
    return new EncodedValue(encodeJsonValue(value));
  }

  // Construct an EncodedValue holding a validated compact R2 BlobRef envelope (0x00 prefix).
  static fromBlobRef(ref: BlobRef): EncodedValue {
    return new EncodedValue(encodeBlobRef(ref));
  }

  // Parse raw SQLite storage bytes which may be either canonical JSON or a 0x00-tagged R2 BlobRef.
  static parseStored(bytes: Uint8Array): EncodedValue {
    if (isBlobRefBytes(bytes)) {
      return new EncodedValue(encodeBlobRef(decodeBlobRef(bytes)));
    }
    const value = decodeJsonValue(bytes);
    return new EncodedValue(encodeJsonValue(value));
  }

  isBlobRef(): boolean {
    return isBlobRefBytes(this.#bytes);
  }

  asBlobRef(): BlobRef | null {
    return isBlobRefBytes(this.#bytes) ? decodeBlobRef(this.#bytes) : null;
  }

  get byteLength(): number {
    return this.#bytes.length;
  }

  toBytes(): Uint8Array {
    return new Uint8Array(this.#bytes);
  }

  decode(): JsonValue {
    if (isBlobRefBytes(this.#bytes)) {
      throw new RangeError("Cannot decode an unhydrated R2 BlobRef as JSON");
    }
    return decodeJsonValue(this.#bytes);
  }

  equals(other: EncodedValue): boolean {
    return bytesEqual(this.#bytes, other.#bytes);
  }
}
