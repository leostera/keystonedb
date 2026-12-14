import { describe, expect, test } from "bun:test";
import fc from "fast-check";
import {
  canonicalizeJson,
  decodeJsonValue,
  EncodedValue,
  encodeJsonValue,
  type JsonValue,
} from "../src/json-value.ts";
import { Cursor, OrderedTerm, ScanCursor } from "../src/term.ts";

const arbJsonValue: fc.Arbitrary<JsonValue> = fc.letrec((tie) => ({
  value: fc.oneof(
    { depthSize: "small", withCrossShrink: true },
    fc.constant(null),
    fc.boolean(),
    fc.double({ noNaN: true, noDefaultInfinity: true }).map((n) => (Object.is(n, -0) ? 0 : n)),
    fc.string(),
    fc.array(tie("value") as fc.Arbitrary<JsonValue>, { maxLength: 5 }),
    fc.dictionary(fc.string({ maxLength: 8 }), tie("value") as fc.Arbitrary<JsonValue>, {
      maxKeys: 5,
    }),
  ),
})).value;

describe("OrderedTerm & Cursor", () => {
  test("OrderedTerm enforces immutability, hex round-trip, and byte-order comparisons", () => {
    const termA = OrderedTerm.encode(["org", "a", 1]);
    const termB = OrderedTerm.encode(["org", "b", 1]);
    const raw = termA.toBytes();
    raw[0] = 0xff; // mutating returned copy must not affect OrderedTerm
    expect(termA.decode()).toEqual(["org", "a", 1]);

    const reparsed = OrderedTerm.parse(termA.toBytes());
    expect(reparsed.equals(termA)).toBe(true);
    expect(OrderedTerm.fromHex(termA.toHex()).equals(termA)).toBe(true);
    expect(termA.lt(termB)).toBe(true);
    expect(termB.gt(termA)).toBe(true);
    expect(OrderedTerm.EMPTY.isEmpty()).toBe(true);
    expect(() => OrderedTerm.parse(new Uint8Array([0xff]))).toThrow(RangeError);
    expect(() => OrderedTerm.fromHex("zz")).toThrow(RangeError);
  });

  test("Cursor round-trips base64, protects immutability, and bounds prefixRange cleanly", () => {
    const term = OrderedTerm.encode(["acc", "repo-1"]);
    const after = term.strictlyAfter();
    expect(after.gt(term)).toBe(true);
    expect(Cursor.fromBase64(after.toBase64()).equals(after)).toBe(true);

    const bytes = after.toBytes();
    bytes[0] = 0x00;
    expect(after.gt(term)).toBe(true);

    const range = Cursor.prefixRange(["acc"]);
    expect(range.start.lte(term)).toBe(true);
    expect(range.end).not.toBeNull();
    expect(range.end!.gt(term)).toBe(true);
    expect(range.end!.lt(OrderedTerm.encode(["acd"]))).toBe(true);
    expect(Cursor.prefixRange([]).end).toBeNull();
    expect(() => Cursor.fromBase64("!!!not-base64!!!")).toThrow(RangeError);
  });

  test("ScanCursor round-trips bounded and unbounded cursors and rejects corrupt tokens", () => {
    const range = Cursor.prefixRange(["user"]);
    const bounded = ScanCursor.create(OrderedTerm.encode(["user", 42n]).strictlyAfter(), range.end);
    const decodedBounded = ScanCursor.fromBase64(bounded.toBase64());
    expect(decodedBounded.equals(bounded)).toBe(true);
    expect(decodedBounded.end).not.toBeNull();
    expect(decodedBounded.end!.equals(range.end!)).toBe(true);

    const unbounded = ScanCursor.create(OrderedTerm.encode(["user", 42n]).strictlyAfter(), null);
    const decodedUnbounded = ScanCursor.fromBase64(unbounded.toBase64());
    expect(decodedUnbounded.equals(unbounded)).toBe(true);
    expect(decodedUnbounded.end).toBeNull();

    // Corrupt version, truncated payload, trailing garbage, and invalid end marker all throw RangeError
    expect(() => ScanCursor.fromBytes(new Uint8Array([99, 0, 0, 0, 0, 0]))).toThrow(RangeError);
    expect(() => ScanCursor.fromBytes(new Uint8Array([1, 0, 0, 0, 5, 1, 2]))).toThrow(RangeError);
    expect(() => ScanCursor.fromBytes(new Uint8Array([1, 0, 0, 0, 0, 0, 0xff]))).toThrow(
      RangeError,
    );
    expect(() => ScanCursor.fromBytes(new Uint8Array([1, 0, 0, 0, 0, 2]))).toThrow(RangeError);
    expect(() => ScanCursor.fromBase64("!!!bad!!!")).toThrow(RangeError);
  });
});

describe("JsonValue & EncodedValue", () => {
  test("property: arbitrary nested JSON round-trips cleanly and canonically", () => {
    fc.assert(
      fc.property(arbJsonValue, (value) => {
        const encoded = EncodedValue.encode(value);
        const decoded = encoded.decode();
        expect(decoded).toEqual(value);
        expect(EncodedValue.parse(encoded.toBytes()).equals(encoded)).toBe(true);
      }),
      { numRuns: 500 },
    );
  });

  test("canonicalizes object key ordering and -0 so byte-level CAS matches", () => {
    const left = EncodedValue.encode({ b: 1, a: { y: -0, x: true } });
    const right = EncodedValue.encode({ a: { x: true, y: 0 }, b: 1 });
    expect(left.equals(right)).toBe(true);
    expect(canonicalizeJson({ b: 1, a: -0 })).toBe('{"a":0,"b":1}');
  });

  test("omits undefined object properties (matching JSON.stringify) and reports nested paths on invalid values", () => {
    // semguard: -typescript/no-as-cast -- intentionally passing objects with undefined optional properties
    const withUndef = { a: 1, replay: undefined, detail: undefined } as unknown as JsonValue;
    expect(canonicalizeJson(withUndef)).toBe('{"a":1}');
    // semguard: -typescript/no-as-cast -- intentionally passing objects with undefined optional properties
    expect(
      EncodedValue.encode({ a: 1, b: undefined } as unknown as JsonValue).equals(
        EncodedValue.encode({ a: 1 }),
      ),
    ).toBe(true);
    // semguard: -typescript/no-as-cast -- intentionally passing objects with undefined optional properties
    expect(
      canonicalizeJson({
        nested: { keep: true, drop: undefined },
        arr: [{ x: 1, y: undefined }],
      } as unknown as JsonValue),
    ).toBe('{"arr":[{"x":1}],"nested":{"keep":true}}');

    // Top-level undefined, array undefined, NaN, BigInt, Date still throw TypeError with exact JSON path!
    // semguard: -typescript/no-as-cast -- intentionally testing runtime rejection of invalid inputs
    expect(() => encodeJsonValue([1, undefined] as unknown as JsonValue, 'jobs["id"]')).toThrow(
      /jobs\["id"\]: \$\[1\]/,
    );
    expect(() =>
      encodeJsonValue({ output: { result: { score: Number.NaN } } }, 'jobs["job_by_id","40b5"]'),
    ).toThrow(/jobs\["job_by_id","40b5"\]: \$\.output\.result\.score/);
  });

  test("rejects non-JSON values (NaN, Infinity, top-level/array undefined, BigInt, Date, cycles, deep nesting)", () => {
    expect(() => encodeJsonValue(Number.NaN)).toThrow(TypeError);
    expect(() => encodeJsonValue(Number.POSITIVE_INFINITY)).toThrow(TypeError);
    expect(() => encodeJsonValue(Number.NEGATIVE_INFINITY)).toThrow(TypeError);
    // semguard: -typescript/no-as-cast -- intentionally testing runtime rejection of invalid inputs
    expect(() => encodeJsonValue(undefined as unknown as JsonValue)).toThrow(TypeError);
    // semguard: -typescript/no-as-cast -- intentionally testing runtime rejection of invalid inputs
    expect(() => encodeJsonValue([undefined] as unknown as JsonValue)).toThrow(TypeError);
    // semguard: -typescript/no-as-cast -- intentionally testing runtime rejection of invalid inputs
    expect(() => encodeJsonValue(1n as unknown as JsonValue)).toThrow(TypeError);
    // semguard: -typescript/no-as-cast -- intentionally testing runtime rejection of invalid inputs
    expect(() => encodeJsonValue(new Date() as unknown as JsonValue)).toThrow(TypeError);

    const cyclic: Record<string, unknown> = {};
    cyclic["self"] = cyclic;
    // semguard: -typescript/no-as-cast -- intentionally testing runtime rejection of cyclic graphs
    expect(() => encodeJsonValue(cyclic as unknown as JsonValue)).toThrow(TypeError);

    let deep: JsonValue = 0;
    for (let i = 0; i < 70; i++) deep = [deep];
    expect(() => encodeJsonValue(deep)).toThrow(RangeError);
  });

  test("fuzz: decodeJsonValue rejects arbitrary raw bytes cleanly with RangeError only", () => {
    fc.assert(
      fc.property(fc.uint8Array({ minLength: 0, maxLength: 64 }), (raw) => {
        try {
          const parsed = decodeJsonValue(raw);
          const reEncoded = encodeJsonValue(parsed);
          expect(decodeJsonValue(reEncoded)).toEqual(parsed);
        } catch (err) {
          expect(err).toBeInstanceOf(RangeError);
        }
      }),
      { numRuns: 1000 },
    );
  });
});
