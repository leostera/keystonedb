// Order-preserving FoundationDB-style tuple key encoding.
//
// Any tuple of primitives or nested tuples encodes to a Uint8Array whose
// unsigned byte comparison (`memcmp` / SQLite BLOB order) matches exact
// lexicographical tuple order, with zero delimiter-injection bugs.

export type TupleItem = null | boolean | number | bigint | Uint8Array | string | TupleKey;

export interface TupleKey extends ReadonlyArray<TupleItem> {}

const TAG_NESTED_END = 0x00;
const TAG_NULL = 0x05;
const TAG_FALSE = 0x06;
const TAG_TRUE = 0x07;
const TAG_FLOAT64 = 0x10;
const TAG_NEG_BIGINT_LONG = 0x20;
const TAG_ZERO_BIGINT = 0x29; // neg 8..1 bytes => 0x21..0x28; pos 1..8 bytes => 0x2a..0x31
const TAG_POS_BIGINT_LONG = 0x32;
const TAG_BYTES = 0x40;
const TAG_STRING = 0x50;
const TAG_NESTED_START = 0x60;

const FLOAT64_BYTE_LENGTH = 8;
const FLOAT64_SIGN_BIT_MASK = 0x80;
const BYTE_MAX = 0xff;
const ESCAPE_NUL = 0x00;
const ESCAPE_NUL_FOLLOW = 0xff;
const SHORT_BIGINT_MAX_BYTES = 8;
const MAX_BIGINT_BYTES = 255;
const MAX_NESTING_DEPTH = 64;

const TEXT_ENCODER = new TextEncoder();
const TEXT_DECODER = new TextDecoder("utf-8", { fatal: true, ignoreBOM: true });

export function compareBytes(a: Uint8Array, b: Uint8Array): -1 | 0 | 1 {
  const len = Math.min(a.length, b.length);
  for (let i = 0; i < len; i++) {
    const av = a[i] ?? 0;
    const bv = b[i] ?? 0;
    if (av !== bv) return av < bv ? -1 : 1;
  }
  if (a.length === b.length) return 0;
  return a.length < b.length ? -1 : 1;
}

export function bytesEqual(a: Uint8Array, b: Uint8Array): boolean {
  return compareBytes(a, b) === 0;
}

function itemTypeRank(item: TupleItem): number {
  if (item === null) return 0;
  if (typeof item === "boolean") return 1;
  if (typeof item === "number") return 2;
  if (typeof item === "bigint") return 3;
  if (item instanceof Uint8Array) return 4;
  if (typeof item === "string") return 5;
  return 6;
}

export function compareTupleItems(a: TupleItem, b: TupleItem): -1 | 0 | 1 {
  const rankA = itemTypeRank(a);
  const rankB = itemTypeRank(b);
  if (rankA !== rankB) return rankA < rankB ? -1 : 1;

  if (a === null) return 0;
  if (typeof a === "boolean" && typeof b === "boolean") {
    return a === b ? 0 : a ? 1 : -1;
  }
  if (typeof a === "number" && typeof b === "number") {
    if (Number.isNaN(a) || Number.isNaN(b)) {
      throw new TypeError("NaN is not a valid KEYSTONE tuple key");
    }
    if (a === b) return 0; // treats -0 and +0 as equal
    return a < b ? -1 : 1;
  }
  if (typeof a === "bigint" && typeof b === "bigint") {
    return a === b ? 0 : a < b ? -1 : 1;
  }
  if (a instanceof Uint8Array && b instanceof Uint8Array) {
    return compareBytes(a, b);
  }
  if (typeof a === "string" && typeof b === "string") {
    return compareBytes(TEXT_ENCODER.encode(a), TEXT_ENCODER.encode(b));
  }
  if (Array.isArray(a) && Array.isArray(b)) {
    return compareTuples(a, b);
  }
  throw new TypeError("Unsupported tuple item comparison");
}

export function compareTuples(a: TupleKey, b: TupleKey): -1 | 0 | 1 {
  const len = Math.min(a.length, b.length);
  for (let i = 0; i < len; i++) {
    const itemA = a[i];
    const itemB = b[i];
    if (itemA === undefined || itemB === undefined) break;
    const cmp = compareTupleItems(itemA, itemB);
    if (cmp !== 0) return cmp;
  }
  if (a.length === b.length) return 0;
  return a.length < b.length ? -1 : 1;
}

function encodeFloat64(value: number, out: number[]): void {
  if (Number.isNaN(value)) {
    throw new TypeError("NaN is not a valid KEYSTONE tuple key");
  }
  const normalized = Object.is(value, -0) ? 0 : value;
  const buf = new ArrayBuffer(FLOAT64_BYTE_LENGTH);
  const view = new DataView(buf);
  view.setFloat64(0, normalized, false);
  const bytes = new Uint8Array(buf);
  const first = bytes[0] ?? 0;
  out.push(TAG_FLOAT64);
  if ((first & FLOAT64_SIGN_BIT_MASK) !== 0) {
    for (let i = 0; i < FLOAT64_BYTE_LENGTH; i++) {
      out.push((bytes[i] ?? 0) ^ BYTE_MAX);
    }
  } else {
    out.push(first ^ FLOAT64_SIGN_BIT_MASK);
    for (let i = 1; i < FLOAT64_BYTE_LENGTH; i++) {
      out.push(bytes[i] ?? 0);
    }
  }
}

function decodeFloat64(bytes: Uint8Array, offset: number): [number, number] {
  if (offset + FLOAT64_BYTE_LENGTH > bytes.length) {
    throw new RangeError("Truncated float64 in KEYSTONE tuple");
  }
  const raw = new Uint8Array(FLOAT64_BYTE_LENGTH);
  const first = bytes[offset] ?? 0;
  if ((first & FLOAT64_SIGN_BIT_MASK) !== 0) {
    raw[0] = first ^ FLOAT64_SIGN_BIT_MASK;
    for (let i = 1; i < FLOAT64_BYTE_LENGTH; i++) {
      raw[i] = bytes[offset + i] ?? 0;
    }
  } else {
    for (let i = 0; i < FLOAT64_BYTE_LENGTH; i++) {
      raw[i] = (bytes[offset + i] ?? 0) ^ BYTE_MAX;
    }
  }
  const view = new DataView(raw.buffer);
  const value = view.getFloat64(0, false);
  if (Number.isNaN(value) || Object.is(value, -0)) {
    throw new RangeError("Non-canonical float64 in KEYSTONE tuple");
  }
  return [value, offset + FLOAT64_BYTE_LENGTH];
}

function bigintMagnitudeToBytes(magnitude: bigint): Uint8Array {
  const hex = magnitude.toString(16);
  const padded = hex.length % 2 === 0 ? hex : `0${hex}`;
  const len = padded.length / 2;
  if (len > MAX_BIGINT_BYTES) {
    throw new RangeError(`BigInt exceeds maximum ${MAX_BIGINT_BYTES} bytes`);
  }
  const out = new Uint8Array(len);
  for (let i = 0; i < len; i++) {
    out[i] = Number.parseInt(padded.slice(i * 2, i * 2 + 2), 16);
  }
  return out;
}

function decodeCanonicalBigintMagnitude(bytes: Uint8Array, invert: boolean): bigint {
  if (bytes.length === 0) {
    throw new RangeError("Zero-length bigint payload in KEYSTONE tuple");
  }
  const firstByte = invert ? (bytes[0] ?? 0) ^ BYTE_MAX : (bytes[0] ?? 0);
  if (firstByte === 0) {
    throw new RangeError("Non-canonical leading zero byte in KEYSTONE tuple bigint");
  }
  let result = 0n;
  for (const rawByte of bytes) {
    const byte = invert ? rawByte ^ BYTE_MAX : rawByte;
    result = (result << 8n) | BigInt(byte);
  }
  return result;
}

function encodeBigInt(value: bigint, out: number[]): void {
  if (value === 0n) {
    out.push(TAG_ZERO_BIGINT);
    return;
  }
  const negative = value < 0n;
  const mag = bigintMagnitudeToBytes(negative ? -value : value);
  if (negative) {
    if (mag.length <= SHORT_BIGINT_MAX_BYTES) {
      out.push(TAG_ZERO_BIGINT - mag.length);
    } else {
      out.push(TAG_NEG_BIGINT_LONG, MAX_BIGINT_BYTES - mag.length);
    }
    for (const byte of mag) out.push(byte ^ BYTE_MAX);
  } else {
    if (mag.length <= SHORT_BIGINT_MAX_BYTES) {
      out.push(TAG_ZERO_BIGINT + mag.length);
    } else {
      out.push(TAG_POS_BIGINT_LONG, mag.length);
    }
    for (const byte of mag) out.push(byte);
  }
}

function encodeEscapedBytes(tag: number, bytes: Uint8Array, out: number[]): void {
  out.push(tag);
  for (const byte of bytes) {
    if (byte === ESCAPE_NUL) {
      out.push(ESCAPE_NUL, ESCAPE_NUL_FOLLOW);
    } else {
      out.push(byte);
    }
  }
  out.push(ESCAPE_NUL);
}

function decodeEscapedBytes(bytes: Uint8Array, offset: number): [Uint8Array, number] {
  const out: number[] = [];
  let i = offset;
  while (i < bytes.length) {
    const byte = bytes[i] ?? 0;
    if (byte === ESCAPE_NUL) {
      if (i + 1 < bytes.length && bytes[i + 1] === ESCAPE_NUL_FOLLOW) {
        out.push(ESCAPE_NUL);
        i += 2;
        continue;
      }
      return [new Uint8Array(out), i + 1];
    }
    out.push(byte);
    i += 1;
  }
  throw new RangeError("Unterminated byte/string slice in KEYSTONE tuple");
}

function encodeItem(item: TupleItem, out: number[], depth: number): void {
  if (item === null) {
    out.push(TAG_NULL);
    return;
  }
  if (typeof item === "boolean") {
    out.push(item ? TAG_TRUE : TAG_FALSE);
    return;
  }
  if (typeof item === "number") {
    encodeFloat64(item, out);
    return;
  }
  if (typeof item === "bigint") {
    encodeBigInt(item, out);
    return;
  }
  if (item instanceof Uint8Array) {
    encodeEscapedBytes(TAG_BYTES, item, out);
    return;
  }
  if (typeof item === "string") {
    encodeEscapedBytes(TAG_STRING, TEXT_ENCODER.encode(item), out);
    return;
  }
  if (Array.isArray(item)) {
    if (depth >= MAX_NESTING_DEPTH) {
      throw new RangeError(`KEYSTONE tuple nesting exceeds maximum depth (${MAX_NESTING_DEPTH})`);
    }
    out.push(TAG_NESTED_START);
    for (const child of item) {
      encodeItem(child, out, depth + 1);
    }
    out.push(TAG_NESTED_END);
    return;
  }
  throw new TypeError(`Unsupported KEYSTONE tuple item: ${typeof item}`);
}

function decodeItem(bytes: Uint8Array, offset: number, depth: number): [TupleItem, number] {
  const tag = bytes[offset];
  if (tag === undefined) {
    throw new RangeError("Unexpected end of KEYSTONE tuple");
  }
  const next = offset + 1;

  if (tag === TAG_NULL) return [null, next];
  if (tag === TAG_FALSE) return [false, next];
  if (tag === TAG_TRUE) return [true, next];
  if (tag === TAG_FLOAT64) return decodeFloat64(bytes, next);
  if (tag === TAG_ZERO_BIGINT) return [0n, next];

  if (tag === TAG_NEG_BIGINT_LONG) {
    const invLen = bytes[next];
    if (invLen === undefined) throw new RangeError("Truncated negative bigint length");
    const len = MAX_BIGINT_BYTES - invLen;
    if (len <= SHORT_BIGINT_MAX_BYTES) {
      throw new RangeError("Non-canonical long negative bigint length");
    }
    if (next + 1 + len > bytes.length) throw new RangeError("Truncated negative bigint");
    const mag = decodeCanonicalBigintMagnitude(bytes.subarray(next + 1, next + 1 + len), true);
    return [-mag, next + 1 + len];
  }
  if (tag > TAG_NEG_BIGINT_LONG && tag < TAG_ZERO_BIGINT) {
    const len = TAG_ZERO_BIGINT - tag;
    if (next + len > bytes.length) throw new RangeError("Truncated negative bigint");
    const mag = decodeCanonicalBigintMagnitude(bytes.subarray(next, next + len), true);
    return [-mag, next + len];
  }
  if (tag > TAG_ZERO_BIGINT && tag < TAG_POS_BIGINT_LONG) {
    const len = tag - TAG_ZERO_BIGINT;
    if (next + len > bytes.length) throw new RangeError("Truncated positive bigint");
    const mag = decodeCanonicalBigintMagnitude(bytes.subarray(next, next + len), false);
    return [mag, next + len];
  }
  if (tag === TAG_POS_BIGINT_LONG) {
    const len = bytes[next];
    if (len === undefined || len <= SHORT_BIGINT_MAX_BYTES) {
      throw new RangeError("Non-canonical long positive bigint length");
    }
    if (next + 1 + len > bytes.length) {
      throw new RangeError("Truncated positive bigint");
    }
    const mag = decodeCanonicalBigintMagnitude(bytes.subarray(next + 1, next + 1 + len), false);
    return [mag, next + 1 + len];
  }

  if (tag === TAG_BYTES) return decodeEscapedBytes(bytes, next);
  if (tag === TAG_STRING) {
    const [raw, end] = decodeEscapedBytes(bytes, next);
    try {
      return [TEXT_DECODER.decode(raw), end];
    } catch {
      throw new RangeError("Invalid UTF-8 in KEYSTONE tuple string");
    }
  }
  if (tag === TAG_NESTED_START) {
    if (depth >= MAX_NESTING_DEPTH) {
      throw new RangeError(`KEYSTONE tuple nesting exceeds maximum depth (${MAX_NESTING_DEPTH})`);
    }
    const items: TupleItem[] = [];
    let cursor = next;
    while (cursor < bytes.length) {
      if (bytes[cursor] === TAG_NESTED_END) {
        return [items, cursor + 1];
      }
      const [child, after] = decodeItem(bytes, cursor, depth + 1);
      items.push(child);
      cursor = after;
    }
    throw new RangeError("Unterminated nested tuple");
  }

  throw new RangeError(`Unknown KEYSTONE tuple tag: 0x${tag.toString(16)}`);
}

export function encodeTuple(tuple: TupleKey): Uint8Array {
  const out: number[] = [];
  for (const item of tuple) {
    encodeItem(item, out, 0);
  }
  return new Uint8Array(out);
}

function skipEscapedBytes(bytes: Uint8Array, offset: number): number {
  let i = offset;
  while (i < bytes.length) {
    if (bytes[i] === ESCAPE_NUL) {
      if (i + 1 < bytes.length && bytes[i + 1] === ESCAPE_NUL_FOLLOW) {
        i += 2;
        continue;
      }
      return i + 1;
    }
    i += 1;
  }
  throw new RangeError("Unterminated byte/string slice in KEYSTONE tuple");
}

function skipTupleItem(bytes: Uint8Array, offset: number, depth: number): number {
  const tag = bytes[offset];
  if (tag === undefined) {
    throw new RangeError("Unexpected end of KEYSTONE tuple");
  }
  const next = offset + 1;

  if (tag === TAG_NULL || tag === TAG_FALSE || tag === TAG_TRUE || tag === TAG_ZERO_BIGINT) {
    return next;
  }
  if (tag === TAG_FLOAT64) {
    const end = next + FLOAT64_BYTE_LENGTH;
    if (end > bytes.length) throw new RangeError("Truncated float64 in KEYSTONE tuple");
    return end;
  }
  if (tag === TAG_NEG_BIGINT_LONG) {
    const invLen = bytes[next];
    if (invLen === undefined) throw new RangeError("Truncated negative bigint length");
    const len = MAX_BIGINT_BYTES - invLen;
    if (len <= SHORT_BIGINT_MAX_BYTES) {
      throw new RangeError("Non-canonical long negative bigint length");
    }
    const end = next + 1 + len;
    if (end > bytes.length) throw new RangeError("Truncated negative bigint");
    return end;
  }
  if (tag > TAG_NEG_BIGINT_LONG && tag < TAG_ZERO_BIGINT) {
    const end = next + (TAG_ZERO_BIGINT - tag);
    if (end > bytes.length) throw new RangeError("Truncated negative bigint");
    return end;
  }
  if (tag > TAG_ZERO_BIGINT && tag < TAG_POS_BIGINT_LONG) {
    const end = next + (tag - TAG_ZERO_BIGINT);
    if (end > bytes.length) throw new RangeError("Truncated positive bigint");
    return end;
  }
  if (tag === TAG_POS_BIGINT_LONG) {
    const len = bytes[next];
    if (len === undefined || len <= SHORT_BIGINT_MAX_BYTES) {
      throw new RangeError("Non-canonical long positive bigint length");
    }
    const end = next + 1 + len;
    if (end > bytes.length) throw new RangeError("Truncated positive bigint");
    return end;
  }
  if (tag === TAG_BYTES || tag === TAG_STRING) {
    return skipEscapedBytes(bytes, next);
  }
  if (tag === TAG_NESTED_START) {
    if (depth >= MAX_NESTING_DEPTH) {
      throw new RangeError(`KEYSTONE tuple nesting exceeds maximum depth (${MAX_NESTING_DEPTH})`);
    }
    let cursor = next;
    while (cursor < bytes.length) {
      if (bytes[cursor] === TAG_NESTED_END) {
        return cursor + 1;
      }
      cursor = skipTupleItem(bytes, cursor, depth + 1);
    }
    throw new RangeError("Unterminated nested tuple");
  }
  throw new RangeError(`Unknown KEYSTONE tuple tag: 0x${tag.toString(16)}`);
}

// Slice the canonical wire bytes of the first `depth` tuple elements without decoding or
// re-encoding tuple items. Returns `null` if the tuple has fewer than `depth` elements.
export function sliceTuplePrefixBytes(bytes: Uint8Array, depth: number): Uint8Array | null {
  if (!Number.isSafeInteger(depth) || depth < 1) {
    throw new RangeError(
      `sliceTuplePrefixBytes depth must be a positive integer, got ${String(depth)}`,
    );
  }
  let offset = 0;
  for (let i = 0; i < depth; i += 1) {
    if (offset >= bytes.length) return null;
    offset = skipTupleItem(bytes, offset, 0);
  }
  return offset === bytes.length ? bytes : bytes.slice(0, offset);
}

export function decodeTuple(bytes: Uint8Array): TupleKey {
  const items: TupleItem[] = [];
  let offset = 0;
  while (offset < bytes.length) {
    const [item, next] = decodeItem(bytes, offset, 0);
    items.push(item);
    offset = next;
  }
  return items;
}

// Compute the smallest byte string strictly greater than every key beginning with `prefix`,
// or `null` (+infinity) when no upper bound exists (e.g. empty prefix or all 0xff).
export function nextBytePrefix(prefix: Uint8Array): Uint8Array | null {
  for (let i = prefix.length - 1; i >= 0; i--) {
    const byte = prefix[i] ?? BYTE_MAX;
    if (byte < BYTE_MAX) {
      const end = new Uint8Array(i + 1);
      end.set(prefix.subarray(0, i));
      end[i] = byte + 1;
      return end;
    }
  }
  return null;
}

// Exact half-open byte range [start, end) matching every key [prefix, ...rest].
// Because escaped NUL bytes inside strings/bytes use `0x00 0xff` while every tuple
// element tag is <= 0x60, appending `0xff` excludes `["\0..."]` while including
// `[prefix]` itself and every `[prefix, item, ...]`.
export function prefixRange(prefix: TupleKey): { start: Uint8Array; end: Uint8Array | null } {
  const start = encodeTuple(prefix);
  if (prefix.length === 0) {
    return { start, end: null };
  }
  const end = new Uint8Array(start.length + 1);
  end.set(start);
  end[start.length] = BYTE_MAX;
  return { start, end };
}

// Strict byte successor: `key || 0x00` is the smallest Uint8Array strictly > `key`.
export function strictlyAfter(key: Uint8Array): Uint8Array {
  const out = new Uint8Array(key.length + 1);
  out.set(key);
  out[key.length] = ESCAPE_NUL;
  return out;
}
