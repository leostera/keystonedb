import { Database } from "bun:sqlite";
import { describe, expect, test } from "bun:test";
import fc from "fast-check";
import { OrderedTerm } from "../src/term.ts";
import {
  bytesEqual,
  compareBytes,
  compareTuples,
  decodeTuple,
  encodeTuple,
  nextBytePrefix,
  prefixRange,
  sliceTuplePrefixBytes,
  strictlyAfter,
  type TupleItem,
  type TupleKey,
} from "../src/tuple.ts";

const BIG_MAX_255_BYTES = (1n << 2040n) - 1n;

const arbEdgeFloat: fc.Arbitrary<number> = fc.oneof(
  fc.double({ noNaN: true }),
  fc.constantFrom(
    Number.NEGATIVE_INFINITY,
    -Number.MAX_VALUE,
    -Number.MAX_SAFE_INTEGER,
    -1,
    -Number.MIN_VALUE,
    -0,
    0,
    Number.MIN_VALUE,
    1,
    Number.MAX_SAFE_INTEGER,
    Number.MAX_VALUE,
    Number.POSITIVE_INFINITY,
  ),
);

const arbEdgeBigInt: fc.Arbitrary<bigint> = fc.oneof(
  fc.bigInt({ min: -(1n << 160n), max: 1n << 160n }),
  fc.bigInt({ min: -BIG_MAX_255_BYTES, max: BIG_MAX_255_BYTES }),
  fc.constantFrom(
    -BIG_MAX_255_BYTES,
    -(1n << 65n),
    -(1n << 64n),
    -((1n << 64n) - 1n),
    -(1n << 56n),
    -256n,
    -255n,
    -1n,
    0n,
    1n,
    255n,
    256n,
    (1n << 56n) - 1n,
    (1n << 64n) - 1n,
    1n << 64n,
    1n << 65n,
    BIG_MAX_255_BYTES,
  ),
);

const arbBytes: fc.Arbitrary<Uint8Array> = fc.oneof(
  fc.uint8Array({ maxLength: 24 }),
  fc.constantFrom(
    new Uint8Array([]),
    new Uint8Array([0x00]),
    new Uint8Array([0x00, 0x00]),
    new Uint8Array([0x00, 0xff]),
    new Uint8Array([0xff]),
    new Uint8Array([0xff, 0xff]),
    new Uint8Array([0x00, 0xff, 0x00]),
  ),
);

const arbString: fc.Arbitrary<string> = fc.oneof(
  fc.string({ maxLength: 24 }),
  fc.constantFrom("", "\0", "\0\0", "a\0", "a\0b", "a/b", "\0\xff\0", "\uffff", "é🚀\0", "𐐷"),
);

const arbAtom: fc.Arbitrary<TupleItem> = fc.oneof(
  fc.constant(null),
  fc.boolean(),
  arbEdgeFloat,
  arbEdgeBigInt,
  arbBytes,
  arbString,
);

const arbTupleItem: fc.Arbitrary<TupleItem> = fc.letrec((tie) => ({
  item: fc.oneof(
    { weight: 5, arbitrary: arbAtom },
    { weight: 1, arbitrary: fc.array(tie("item") as fc.Arbitrary<TupleItem>, { maxLength: 3 }) },
  ),
})).item;

const arbTuple: fc.Arbitrary<TupleKey> = fc.array(arbTupleItem, { maxLength: 5 });

// Targeted corpus of valid & near-valid tag bytes to hit deeper parser branches fast.
const arbFuzzBytes: fc.Arbitrary<Uint8Array> = fc.oneof(
  fc.uint8Array({ maxLength: 64 }),
  fc
    .array(
      fc.oneof(
        fc.integer({ min: 0, max: 255 }),
        fc.constantFrom(
          0x00,
          0x05,
          0x06,
          0x07,
          0x10,
          0x20,
          0x21,
          0x28,
          0x29,
          0x2a,
          0x31,
          0x32,
          0x40,
          0x50,
          0x60,
          0x7f,
          0x80,
          0xfe,
          0xff,
        ),
      ),
      { maxLength: 40 },
    )
    .map((arr) => new Uint8Array(arr)),
);

describe("KEYSTONE tuple encoding — property tests & fuzzing", () => {
  test("decode(encode(t)) round-trips arbitrary nested tuples including float & bigint boundaries", () => {
    fc.assert(
      fc.property(arbTuple, (tuple) => {
        const encoded = encodeTuple(tuple);
        const decoded = decodeTuple(encoded);
        expect(compareTuples(decoded, tuple)).toBe(0);
        // Canonical re-encode must be byte-for-byte identical.
        expect(bytesEqual(encodeTuple(decoded), encoded)).toBe(true);
      }),
      { numRuns: 2000 },
    );
  });

  test("float64 canonicalizes -0 to +0 and orders -Infinity..+Infinity & subnormals", () => {
    const encodedNegZero = encodeTuple([-0]);
    const encodedPosZero = encodeTuple([0]);
    expect(bytesEqual(encodedNegZero, encodedPosZero)).toBe(true);
    const decoded = decodeTuple(encodedNegZero);
    expect(Object.is(decoded[0], 0)).toBe(true);

    fc.assert(
      fc.property(arbEdgeFloat, arbEdgeFloat, (a, b) => {
        const cmpBytes = compareBytes(encodeTuple([a]), encodeTuple([b]));
        const expected = a === b ? 0 : a < b ? -1 : 1;
        expect(cmpBytes).toBe(expected);
      }),
      { numRuns: 2000 },
    );
  });

  test("bigint ordering crosses 8-byte/9-byte tag boundary and max 255-byte limit cleanly", () => {
    fc.assert(
      fc.property(arbEdgeBigInt, arbEdgeBigInt, (a, b) => {
        const encA = encodeTuple([a]);
        const encB = encodeTuple([b]);
        const expected = a === b ? 0 : a < b ? -1 : 1;
        expect(compareBytes(encA, encB)).toBe(expected);
        expect(decodeTuple(encA)).toEqual([a]);
        expect(decodeTuple(encB)).toEqual([b]);
      }),
      { numRuns: 2000 },
    );

    expect(() => encodeTuple([1n << 2040n])).toThrow(RangeError);
    expect(() => encodeTuple([-(1n << 2040n)])).toThrow(RangeError);
  });

  test("byte order matches exact lexicographical tuple order and satisfies total-order axioms", () => {
    fc.assert(
      fc.property(arbTuple, arbTuple, arbTuple, (a, b, c) => {
        const encA = encodeTuple(a);
        const encB = encodeTuple(b);
        const encC = encodeTuple(c);

        const ab = compareTuples(a, b);
        const bc = compareTuples(b, c);
        const ac = compareTuples(a, c);

        // Order isomorphism
        expect(compareBytes(encA, encB)).toBe(ab);
        expect(compareBytes(encB, encC)).toBe(bc);
        expect(compareBytes(encA, encC)).toBe(ac);

        // Reflexivity & antisymmetry
        expect(compareTuples(a, a)).toBe(0);
        expect(compareTuples(b, a)).toBe(ab === 0 ? 0 : (-ab as -1 | 1));
        expect(bytesEqual(encA, encB)).toBe(ab === 0);

        // Transitivity
        if (ab <= 0 && bc <= 0) expect(ac).toBeLessThanOrEqual(0);
        if (ab >= 0 && bc >= 0) expect(ac).toBeGreaterThanOrEqual(0);
      }),
      { numRuns: 2000 },
    );
  });

  test("multi-element prefixRange(prefix) includes every [...prefix, ...tail] and excludes non-matching tuples", () => {
    fc.assert(
      fc.property(
        fc.array(arbTupleItem, { minLength: 0, maxLength: 4 }),
        fc.array(arbTupleItem, { minLength: 0, maxLength: 3 }),
        arbTuple,
        (prefix, tail, candidate) => {
          const range = prefixRange(prefix);
          const inside = encodeTuple([...prefix, ...tail]);
          expect(compareBytes(inside, range.start)).toBeGreaterThanOrEqual(0);
          if (range.end !== null) {
            expect(compareBytes(inside, range.end)).toBe(-1);
          }

          const candBytes = encodeTuple(candidate);
          const inRange =
            compareBytes(candBytes, range.start) >= 0 &&
            (range.end === null || compareBytes(candBytes, range.end) < 0);
          const startsWithPrefix =
            candidate.length >= prefix.length &&
            compareTuples(candidate.slice(0, prefix.length), prefix) === 0;
          expect(inRange).toBe(startsWithPrefix);
        },
      ),
      { numRuns: 2500 },
    );
  });

  test("nextBytePrefix and strictlyAfter satisfy exact byte-interval invariants", () => {
    fc.assert(
      fc.property(
        fc.uint8Array({ maxLength: 16 }),
        fc.uint8Array({ maxLength: 16 }),
        (k, other) => {
          const after = strictlyAfter(k);
          expect(compareBytes(k, after)).toBe(-1);
          // No byte sequence can lie strictly between k and strictlyAfter(k).
          const strictlyBetween =
            compareBytes(k, other) === -1 && compareBytes(other, after) === -1;
          expect(strictlyBetween).toBe(false);

          const next = nextBytePrefix(k);
          const allFF = k.every((b) => b === 0xff);
          if (allFF) {
            expect(next).toBeNull();
          } else {
            expect(next).not.toBeNull();
            const prefixed = new Uint8Array(k.length + other.length);
            prefixed.set(k);
            prefixed.set(other, k.length);
            expect(compareBytes(prefixed, k)).toBeGreaterThanOrEqual(0);
            expect(compareBytes(prefixed, next!)).toBe(-1);
          }
        },
      ),
      { numRuns: 1500 },
    );
  });

  test("raw byte fuzzer: decodeTuple only throws RangeError and every accepted buffer is canonical", () => {
    fc.assert(
      fc.property(arbFuzzBytes, (buf) => {
        let decoded: TupleKey;
        try {
          decoded = decodeTuple(buf);
        } catch (err) {
          expect(err).toBeInstanceOf(RangeError);
          return;
        }
        // Any buffer accepted by decodeTuple MUST re-encode to the EXACT same bytes!
        const reencoded = encodeTuple(decoded);
        expect(bytesEqual(reencoded, buf)).toBe(true);
      }),
      { numRuns: 5000 },
    );
  });

  test("mutation fuzzer: random bit-flips, truncations, insertions, and deletions on valid encodings", () => {
    type Mutation =
      | { kind: "flip"; pos: number; xor: number }
      | { kind: "truncate"; len: number }
      | { kind: "insert"; pos: number; byte: number }
      | { kind: "delete"; pos: number };

    const arbMutation: fc.Arbitrary<Mutation> = fc.oneof(
      fc.record({
        kind: fc.constant("flip" as const),
        pos: fc.nat(64),
        xor: fc.integer({ min: 1, max: 255 }),
      }),
      fc.record({ kind: fc.constant("truncate" as const), len: fc.nat(64) }),
      fc.record({
        kind: fc.constant("insert" as const),
        pos: fc.nat(64),
        byte: fc.integer({ min: 0, max: 255 }),
      }),
      fc.record({ kind: fc.constant("delete" as const), pos: fc.nat(64) }),
    );

    fc.assert(
      fc.property(arbTuple, arbMutation, (tuple, mut) => {
        const orig = encodeTuple(tuple);
        let mutated: Uint8Array;
        if (mut.kind === "flip" && orig.length > 0) {
          mutated = new Uint8Array(orig);
          const idx = mut.pos % mutated.length;
          mutated[idx] = mutated[idx]! ^ mut.xor;
        } else if (mut.kind === "truncate") {
          mutated = orig.subarray(0, mut.len % (orig.length + 1));
        } else if (mut.kind === "insert") {
          const idx = mut.pos % (orig.length + 1);
          mutated = new Uint8Array(orig.length + 1);
          mutated.set(orig.subarray(0, idx), 0);
          mutated[idx] = mut.byte;
          mutated.set(orig.subarray(idx), idx + 1);
        } else if (mut.kind === "delete" && orig.length > 0) {
          const idx = mut.pos % orig.length;
          mutated = new Uint8Array(orig.length - 1);
          mutated.set(orig.subarray(0, idx), 0);
          mutated.set(orig.subarray(idx + 1), idx);
        } else {
          mutated = orig;
        }

        let decoded: TupleKey;
        try {
          decoded = decodeTuple(mutated);
        } catch (err) {
          expect(err).toBeInstanceOf(RangeError);
          return;
        }
        expect(bytesEqual(encodeTuple(decoded), mutated)).toBe(true);
      }),
      { numRuns: 3000 },
    );
  });

  test("deeply nested input does not overflow the call stack", () => {
    const deep = new Uint8Array(10_000).fill(0x60);
    expect(() => decodeTuple(deep)).toThrow(RangeError);

    let deepTuple: TupleItem = null;
    for (let i = 0; i < 512; i++) {
      deepTuple = [deepTuple];
    }
    expect(() => encodeTuple([deepTuple])).toThrow(RangeError);
  });

  test("differential check: SQLite BLOB PRIMARY KEY B-tree sort matches compareTuples exactly", () => {
    const db = new Database(":memory:");
    db.exec("CREATE TABLE keys (k BLOB PRIMARY KEY)");

    fc.assert(
      fc.property(fc.array(arbTuple, { minLength: 1, maxLength: 20 }), (tuples) => {
        db.exec("DELETE FROM keys");
        const insert = db.query("INSERT OR IGNORE INTO keys (k) VALUES (?)");
        for (const t of tuples) {
          insert.run(encodeTuple(t));
        }
        const rows = db.query("SELECT k FROM keys ORDER BY k ASC").all() as Array<{
          k: Uint8Array;
        }>;
        const decodedFromSqlite = rows.map((r) => decodeTuple(new Uint8Array(r.k)));

        // Deduplicate + sort via JS compareTuples
        const uniqueSorted: TupleKey[] = [];
        for (const t of [...tuples].sort(compareTuples)) {
          const last = uniqueSorted.at(-1);
          if (last === undefined || compareTuples(last, t) !== 0) {
            uniqueSorted.push(t);
          }
        }

        expect(decodedFromSqlite.length).toBe(uniqueSorted.length);
        for (let i = 0; i < uniqueSorted.length; i++) {
          expect(compareTuples(decodedFromSqlite[i]!, uniqueSorted[i]!)).toBe(0);
        }
      }),
      { numRuns: 300 },
    );
  });

  test("property: zero-decode sliceTuplePrefixBytes matches encodeTuple(decodeTuple(b).slice(0, d)) across all types", () => {
    fc.assert(
      fc.property(arbTuple, fc.integer({ min: 1, max: 6 }), (tuple, depth) => {
        const bytes = encodeTuple(tuple);
        const sliced = sliceTuplePrefixBytes(bytes, depth);
        if (tuple.length < depth) {
          expect(sliced).toBeNull();
          expect(OrderedTerm.encode(tuple).prefixOfDepth(depth)).toBeNull();
        } else {
          const expected = encodeTuple(tuple.slice(0, depth));
          expect(sliced).not.toBeNull();
          expect(bytesEqual(sliced!, expected)).toBe(true);
          const term = OrderedTerm.encode(tuple);
          const prefixTerm = term.prefixOfDepth(depth);
          expect(prefixTerm).not.toBeNull();
          expect(bytesEqual(prefixTerm!.toBytes(), expected)).toBe(true);
          if (tuple.length === depth) {
            expect(prefixTerm).toBe(term);
          }
        }
      }),
      { numRuns: 1_000 },
    );
  });

  test("property: distinct equal-depth prefixes are strictly disjoint across all tuple types (colocation split invariant)", () => {
    fc.assert(
      fc.property(
        fc.integer({ min: 1, max: 3 }),
        fc.array(arbTupleItem, { minLength: 3, maxLength: 3 }),
        fc.array(arbTupleItem, { minLength: 3, maxLength: 3 }),
        fc.array(arbTupleItem, { minLength: 0, maxLength: 3 }),
        fc.array(arbTupleItem, { minLength: 0, maxLength: 3 }),
        (depth, rawA, rawB, tailA, tailB) => {
          const gA = rawA.slice(0, depth);
          const gB = rawB.slice(0, depth);
          const cmp = compareTuples(gA, gB);
          if (cmp === 0) return;
          const [loG, hiG] = cmp < 0 ? [gA, gB] : [gB, gA];
          const kLo = OrderedTerm.encode([...loG, ...tailA]);
          const kHi = OrderedTerm.encode([...hiG, ...tailB]);
          const mid = OrderedTerm.encode(hiG);
          expect(kLo.prefixOfDepth(depth)?.equals(OrderedTerm.encode(loG))).toBe(true);
          expect(kHi.prefixOfDepth(depth)?.equals(mid)).toBe(true);
          expect(kLo.lt(mid)).toBe(true);
          expect(kHi.gte(mid)).toBe(true);
        },
      ),
      { numRuns: 500 },
    );
  });

  test("rejects NaN and truncated/corrupt buffers", () => {
    expect(() => encodeTuple([Number.NaN])).toThrow(TypeError);
    expect(() => decodeTuple(new Uint8Array([0x50, 0x61]))).toThrow(RangeError);
    expect(() => decodeTuple(new Uint8Array([0x10, 0x00, 0x01]))).toThrow(RangeError);
    expect(() => decodeTuple(new Uint8Array([0xfe]))).toThrow(RangeError);
    // Preserve leading UTF-8 BOM (U+FEFF) verbatim instead of stripping it.
    expect(decodeTuple(encodeTuple(["\uFEFF"]))).toEqual(["\uFEFF"]);
  });
});
