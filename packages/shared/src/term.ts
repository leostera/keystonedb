// Abstract ordered key and cursor types backed by FoundationDB-style tuple bytes.
//
// Both classes hold an ES private `#bytes` field so TypeScript treats them nominally
// (unforgeable outside their static factories) and callers cannot mutate bytes in place.

import { ScanCursorToken } from "./brands.js";
import {
  bytesEqual,
  compareBytes,
  decodeTuple,
  encodeTuple,
  prefixRange,
  strictlyAfter,
  type TupleKey,
} from "./tuple.js";

export type ScanDirection = "asc" | "desc";

const HEX_PATTERN = /^[0-9a-fA-F]*$/;

function bytesToHex(bytes: Uint8Array): string {
  let out = "";
  for (const byte of bytes) {
    out += byte.toString(16).padStart(2, "0");
  }
  return out;
}

function hexToBytes(hex: string): Uint8Array {
  if (hex.length % 2 !== 0 || !HEX_PATTERN.test(hex)) {
    throw new RangeError("Invalid hex encoding for OrderedTerm");
  }
  const out = new Uint8Array(hex.length / 2);
  for (let i = 0; i < out.length; i++) {
    out[i] = Number.parseInt(hex.slice(i * 2, i * 2 + 2), 16);
  }
  return out;
}

function bytesToBase64(bytes: Uint8Array): string {
  let binary = "";
  for (const byte of bytes) {
    binary += String.fromCharCode(byte);
  }
  return btoa(binary);
}

function base64ToBytes(encoded: string): Uint8Array {
  let binary: string;
  try {
    binary = atob(encoded);
  } catch {
    throw new RangeError("Invalid base64 encoding for Cursor");
  }
  const out = new Uint8Array(binary.length);
  for (let i = 0; i < binary.length; i++) {
    out[i] = binary.charCodeAt(i);
  }
  return out;
}

function rawBytesOf(value: OrderedTerm | Cursor): Uint8Array {
  return value.toBytes();
}

// Canonical order-preserving encoded tuple key.
// Every instance is guaranteed by construction to decode cleanly as a `TupleKey`.
export class OrderedTerm {
  readonly #bytes: Uint8Array;

  private constructor(bytes: Uint8Array) {
    this.#bytes = bytes;
  }

  static readonly EMPTY: OrderedTerm = new OrderedTerm(new Uint8Array(0));

  static encode(tuple: TupleKey): OrderedTerm {
    if (tuple.length === 0) return OrderedTerm.EMPTY;
    return new OrderedTerm(encodeTuple(tuple));
  }

  static from(input: TupleKey | OrderedTerm): OrderedTerm {
    return input instanceof OrderedTerm ? input : OrderedTerm.encode(input);
  }

  // Parse and validate raw bytes at a wire or storage boundary.
  static parse(bytes: Uint8Array): OrderedTerm {
    if (bytes.length === 0) return OrderedTerm.EMPTY;
    decodeTuple(bytes);
    return new OrderedTerm(new Uint8Array(bytes));
  }

  static fromHex(hex: string): OrderedTerm {
    return OrderedTerm.parse(hexToBytes(hex));
  }

  get byteLength(): number {
    return this.#bytes.length;
  }

  isEmpty(): boolean {
    return this.#bytes.length === 0;
  }

  toBytes(): Uint8Array {
    return new Uint8Array(this.#bytes);
  }

  toHex(): string {
    return bytesToHex(this.#bytes);
  }

  decode(): TupleKey {
    return decodeTuple(this.#bytes);
  }

  // Return the canonical encoded prefix consisting of the first `depth` tuple elements,
  // or `null` if this tuple has fewer than `depth` elements.
  prefixOfDepth(depth: number): OrderedTerm | null {
    if (!Number.isSafeInteger(depth) || depth < 1) {
      throw new RangeError(`prefixOfDepth depth must be a positive integer, got ${String(depth)}`);
    }
    const tuple = decodeTuple(this.#bytes);
    if (tuple.length < depth) return null;
    if (tuple.length === depth) return this;
    return OrderedTerm.encode(tuple.slice(0, depth));
  }

  compare(other: OrderedTerm | Cursor): -1 | 0 | 1 {
    return compareBytes(this.#bytes, other instanceof OrderedTerm ? other.#bytes : other.toBytes());
  }

  equals(other: OrderedTerm): boolean {
    return bytesEqual(this.#bytes, other.#bytes);
  }

  lt(other: OrderedTerm | Cursor): boolean {
    return this.compare(other) < 0;
  }

  lte(other: OrderedTerm | Cursor): boolean {
    return this.compare(other) <= 0;
  }

  gt(other: OrderedTerm | Cursor): boolean {
    return this.compare(other) > 0;
  }

  gte(other: OrderedTerm | Cursor): boolean {
    return this.compare(other) >= 0;
  }

  toCursor(): Cursor {
    return Cursor.at(this);
  }

  strictlyAfter(): Cursor {
    return Cursor.after(this);
  }
}

// Opaque ordered position in the keyspace for range scans and pagination.
// Unlike `OrderedTerm`, a `Cursor` may hold sentinel byte suffixes (`|| 0x00` or `|| 0xff`)
// that are valid byte-order boundaries but not decodable tuples.
export class Cursor {
  readonly #bytes: Uint8Array;

  private constructor(bytes: Uint8Array) {
    this.#bytes = bytes;
  }

  static readonly START: Cursor = new Cursor(new Uint8Array(0));

  static at(term: OrderedTerm): Cursor {
    if (term.isEmpty()) return Cursor.START;
    return new Cursor(term.toBytes());
  }

  static after(term: OrderedTerm): Cursor {
    return new Cursor(strictlyAfter(term.toBytes()));
  }

  static prefixRange(prefix: TupleKey | OrderedTerm): {
    readonly start: Cursor;
    readonly end: Cursor | null;
  } {
    const tuple = prefix instanceof OrderedTerm ? prefix.decode() : prefix;
    const range = prefixRange(tuple);
    return {
      start: range.start.length === 0 ? Cursor.START : new Cursor(range.start),
      end: range.end !== null ? new Cursor(range.end) : null,
    };
  }

  static fromBytes(bytes: Uint8Array): Cursor {
    if (bytes.length === 0) return Cursor.START;
    return new Cursor(new Uint8Array(bytes));
  }

  static fromBase64(encoded: string): Cursor {
    return Cursor.fromBytes(base64ToBytes(encoded));
  }

  static fromHex(hex: string): Cursor {
    return Cursor.fromBytes(hexToBytes(hex));
  }

  get byteLength(): number {
    return this.#bytes.length;
  }

  isStart(): boolean {
    return this.#bytes.length === 0;
  }

  toBytes(): Uint8Array {
    return new Uint8Array(this.#bytes);
  }

  toHex(): string {
    return bytesToHex(this.#bytes);
  }

  toBase64(): string {
    return bytesToBase64(this.#bytes);
  }

  compare(other: Cursor | OrderedTerm): -1 | 0 | 1 {
    return compareBytes(this.#bytes, other instanceof Cursor ? other.#bytes : rawBytesOf(other));
  }

  equals(other: Cursor): boolean {
    return bytesEqual(this.#bytes, other.#bytes);
  }

  lt(other: Cursor | OrderedTerm): boolean {
    return this.compare(other) < 0;
  }

  lte(other: Cursor | OrderedTerm): boolean {
    return this.compare(other) <= 0;
  }

  gt(other: Cursor | OrderedTerm): boolean {
    return this.compare(other) > 0;
  }

  gte(other: Cursor | OrderedTerm): boolean {
    return this.compare(other) >= 0;
  }
}

const SCAN_CURSOR_VERSION_ASC = 1;
const SCAN_CURSOR_VERSION_DESC = 2;
const SCAN_CURSOR_HEADER_BYTES = 1 + 4 + 1;
const SCAN_CURSOR_START_OFFSET = 5;
const SCAN_CURSOR_NO_END = 0;
const SCAN_CURSOR_HAS_END = 1;

// Self-contained pagination cursor carrying the remaining half-open key interval
// `[start, end)` and scan `direction` (`"asc" | "desc"`), so callers paginate
// directly via `scan(cursor, { limit })` without re-supplying prefix or direction.
export class ScanCursor {
  readonly #start: Cursor;
  readonly #end: Cursor | null;
  readonly #direction: ScanDirection;

  private constructor(start: Cursor, end: Cursor | null, direction: ScanDirection) {
    this.#start = start;
    this.#end = end;
    this.#direction = direction;
  }

  static create(start: Cursor, end: Cursor | null, direction: ScanDirection = "asc"): ScanCursor {
    if (direction !== "asc" && direction !== "desc") {
      throw new RangeError(`Invalid ScanCursor direction: ${String(direction)}`);
    }
    if (end !== null) {
      if (end.isStart()) {
        throw new RangeError("ScanCursor end bound cannot be empty");
      }
      if (start.gte(end)) {
        throw new RangeError("ScanCursor start must be strictly less than end");
      }
    }
    return new ScanCursor(start, end, direction);
  }

  static fromBytes(bytes: Uint8Array): ScanCursor {
    if (bytes.length < SCAN_CURSOR_HEADER_BYTES) {
      throw new RangeError("Invalid ScanCursor header or version");
    }
    const version = bytes[0];
    let direction: ScanDirection;
    if (version === SCAN_CURSOR_VERSION_ASC) {
      direction = "asc";
    } else if (version === SCAN_CURSOR_VERSION_DESC) {
      direction = "desc";
    } else {
      throw new RangeError("Invalid ScanCursor header or version");
    }
    const view = new DataView(bytes.buffer, bytes.byteOffset, bytes.byteLength);
    const startLen = view.getUint32(1, false);
    const hasEndOffset = SCAN_CURSOR_START_OFFSET + startLen;
    if (hasEndOffset >= bytes.length) {
      throw new RangeError("Truncated ScanCursor payload");
    }
    const start = Cursor.fromBytes(bytes.subarray(SCAN_CURSOR_START_OFFSET, hasEndOffset));
    const hasEnd = bytes[hasEndOffset];
    if (hasEnd === SCAN_CURSOR_NO_END) {
      if (hasEndOffset + 1 !== bytes.length) {
        throw new RangeError("Unexpected trailing bytes in ScanCursor");
      }
      return new ScanCursor(start, null, direction);
    }
    if (hasEnd === SCAN_CURSOR_HAS_END) {
      if (hasEndOffset + 1 >= bytes.length) {
        throw new RangeError("Empty end bound in ScanCursor");
      }
      const end = Cursor.fromBytes(bytes.subarray(hasEndOffset + 1));
      return ScanCursor.create(start, end, direction);
    }
    throw new RangeError("Invalid ScanCursor end marker");
  }

  static fromBase64(encoded: string): ScanCursor {
    return ScanCursor.fromBytes(base64ToBytes(encoded));
  }

  get start(): Cursor {
    return this.#start;
  }

  get end(): Cursor | null {
    return this.#end;
  }

  get direction(): ScanDirection {
    return this.#direction;
  }

  toBytes(): Uint8Array {
    const startBytes = this.#start.toBytes();
    const endBytes = this.#end !== null ? this.#end.toBytes() : null;
    const total = SCAN_CURSOR_HEADER_BYTES + startBytes.length + (endBytes?.length ?? 0);
    const out = new Uint8Array(total);
    out[0] = this.#direction === "desc" ? SCAN_CURSOR_VERSION_DESC : SCAN_CURSOR_VERSION_ASC;
    new DataView(out.buffer).setUint32(1, startBytes.length, false);
    out.set(startBytes, SCAN_CURSOR_START_OFFSET);
    const markerOffset = SCAN_CURSOR_START_OFFSET + startBytes.length;
    if (endBytes !== null) {
      out[markerOffset] = SCAN_CURSOR_HAS_END;
      out.set(endBytes, markerOffset + 1);
    } else {
      out[markerOffset] = SCAN_CURSOR_NO_END;
    }
    return out;
  }

  toBase64(): ScanCursorToken {
    return ScanCursorToken.parse(bytesToBase64(this.toBytes()));
  }

  equals(other: ScanCursor): boolean {
    if (this.#direction !== other.#direction) return false;
    if (!this.#start.equals(other.#start)) return false;
    if (this.#end === null && other.#end === null) return true;
    if (this.#end === null || other.#end === null) return false;
    return this.#end.equals(other.#end);
  }
}
