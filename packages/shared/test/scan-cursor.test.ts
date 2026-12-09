import { describe, expect, test } from "bun:test";
import fc from "fast-check";
import { Cursor, OrderedTerm, ScanCursor, type ScanDirection } from "../src/term.ts";
import { compareBytes } from "../src/tuple.ts";

const arbDirection: fc.Arbitrary<ScanDirection> = fc.constantFrom("asc", "desc");

const arbValidScanCursor: fc.Arbitrary<{
  start: Cursor;
  end: Cursor | null;
  direction: ScanDirection;
}> = fc
  .tuple(
    fc.uint8Array({ minLength: 0, maxLength: 24 }),
    fc.option(fc.uint8Array({ minLength: 1, maxLength: 24 }), { nil: null }),
    arbDirection,
  )
  .filter(([startBytes, endBytes]) => endBytes === null || compareBytes(startBytes, endBytes) < 0)
  .map(([startBytes, endBytes, direction]) => ({
    start: Cursor.fromBytes(startBytes),
    end: endBytes !== null ? Cursor.fromBytes(endBytes) : null,
    direction,
  }));

const arbWeightedCursorBytes: fc.Arbitrary<Uint8Array> = fc.oneof(
  fc.uint8Array({ minLength: 0, maxLength: 64 }),
  fc
    .tuple(
      fc.constantFrom(0, 1, 2, 3, 99, 255),
      fc.integer({ min: 0, max: 16 }),
      fc.uint8Array({ minLength: 0, maxLength: 16 }),
      fc.constantFrom(0, 1, 2, 255),
      fc.uint8Array({ minLength: 0, maxLength: 16 }),
    )
    .map(([version, startLen, startPayload, hasEnd, endPayload]) => {
      const out = new Uint8Array(6 + startPayload.length + endPayload.length);
      out[0] = version;
      new DataView(out.buffer).setUint32(1, startLen, false);
      out.set(startPayload, 5);
      out[5 + startPayload.length] = hasEnd;
      out.set(endPayload, 6 + startPayload.length);
      return out;
    }),
);

describe("ScanCursor asc/desc binary format & fuzzing", () => {
  test("round-trips bounded and unbounded cursors for both asc and desc", () => {
    const start = Cursor.at(OrderedTerm.encode(["tenant", "a"]));
    const end = Cursor.at(OrderedTerm.encode(["tenant", "z"]));

    const ascBounded = ScanCursor.create(start, end, "asc");
    const descBounded = ScanCursor.create(start, end, "desc");
    expect(ascBounded.direction).toBe("asc");
    expect(descBounded.direction).toBe("desc");
    expect(ascBounded.equals(descBounded)).toBe(false);

    const ascDecoded = ScanCursor.fromBase64(ascBounded.toBase64());
    const descDecoded = ScanCursor.fromBase64(descBounded.toBase64());
    expect(ascDecoded.equals(ascBounded)).toBe(true);
    expect(descDecoded.equals(descBounded)).toBe(true);
    expect(ascDecoded.direction).toBe("asc");
    expect(descDecoded.direction).toBe("desc");

    const descUnbounded = ScanCursor.create(Cursor.START, null, "desc");
    const descUnboundedDecoded = ScanCursor.fromBytes(descUnbounded.toBytes());
    expect(descUnboundedDecoded.equals(descUnbounded)).toBe(true);
    expect(descUnboundedDecoded.direction).toBe("desc");
    expect(descUnboundedDecoded.start.isStart()).toBe(true);
    expect(descUnboundedDecoded.end).toBeNull();
  });

  test("rejects empty end, inverted bounds, bad versions, and corrupt payloads with RangeError", () => {
    const cA = Cursor.at(OrderedTerm.encode(["a"]));
    const cB = Cursor.at(OrderedTerm.encode(["b"]));
    expect(() => ScanCursor.create(cB, cA, "desc")).toThrow(RangeError);
    expect(() => ScanCursor.create(cA, cA, "desc")).toThrow(RangeError);
    expect(() => ScanCursor.create(Cursor.START, Cursor.START, "desc")).toThrow(RangeError);

    // version=2 (desc), startLen=0, hasEnd=1, empty end -> RangeError
    expect(() => ScanCursor.fromBytes(new Uint8Array([2, 0, 0, 0, 0, 1]))).toThrow(RangeError);
    // version=2 (desc), inverted start > end -> RangeError
    expect(() =>
      ScanCursor.fromBytes(new Uint8Array([2, 0, 0, 0, 3, 0x50, 0x62, 0x00, 1, 0x50, 0x61, 0x00])),
    ).toThrow(RangeError);
    // version=2 (desc), trailing bytes when hasEnd=0 -> RangeError
    expect(() => ScanCursor.fromBytes(new Uint8Array([2, 0, 0, 0, 0, 0, 0x01]))).toThrow(
      RangeError,
    );
    // version=3 (unknown) -> RangeError
    expect(() => ScanCursor.fromBytes(new Uint8Array([3, 0, 0, 0, 0, 0]))).toThrow(RangeError);
  });

  test("property: arbitrary valid asc/desc ScanCursors round-trip canonically", () => {
    fc.assert(
      fc.property(arbValidScanCursor, ({ start, end, direction }) => {
        const cursor = ScanCursor.create(start, end, direction);
        const bytes = cursor.toBytes();
        const fromBytes = ScanCursor.fromBytes(bytes);
        const fromBase64 = ScanCursor.fromBase64(cursor.toBase64());
        expect(fromBytes.equals(cursor)).toBe(true);
        expect(fromBase64.equals(cursor)).toBe(true);
        expect(fromBytes.direction).toBe(direction);
        expect(fromBytes.toBytes()).toEqual(bytes);
      }),
      { numRuns: 1000 },
    );
  });

  test("fuzz: arbitrary and targeted corrupt bytes only throw RangeError and accepted buffers are canonical", () => {
    fc.assert(
      fc.property(arbWeightedCursorBytes, (raw) => {
        let parsed: ScanCursor;
        try {
          parsed = ScanCursor.fromBytes(raw);
        } catch (err) {
          expect(err).toBeInstanceOf(RangeError);
          return;
        }
        expect(parsed.direction === "asc" || parsed.direction === "desc").toBe(true);
        if (parsed.end !== null) {
          expect(parsed.end.isStart()).toBe(false);
          expect(parsed.start.lt(parsed.end)).toBe(true);
        }
        expect(parsed.toBytes()).toEqual(raw);
      }),
      { numRuns: 5000 },
    );
  });
});
