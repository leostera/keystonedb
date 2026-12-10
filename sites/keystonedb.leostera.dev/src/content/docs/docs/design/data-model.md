---
title: Data Model & Tuple Encoding
description: FoundationDB-style lexicographic tuple keys, canonical JSON values, opaque binary ScanCursor tokens, and branded domain types.
---

KeystoneDB stores **ordered tuple keys** mapped to **canonical JSON values**. Every key comparison — in TypeScript, on the wire, across shard split boundaries, and inside SQLite's `BLOB PRIMARY KEY` B-tree — uses unsigned byte-wise lexicographic order (`memcmp`).

## Ordered Tuple Keys (`OrderedTerm`)

Keys are JavaScript tuples (`TupleKey`) encoded into canonical `Uint8Array` byte sequences by `OrderedTerm.encode(tuple)` (`@keystonedb/shared`):

```ts
import { OrderedTerm, prefixRange } from "keystonedb/shared";

const k1 = OrderedTerm.encode(["tenant", "acme", "order", 42]);
const k2 = OrderedTerm.encode(["tenant", "acme", "order", 100]);

// Byte order matches exact structural tuple order: 42 < 100
k1.compare(k2); // -1
```

### Type Sort Order & Wire Tags

Every tuple element starts with a single type tag byte, giving a strict total order across heterogeneous types:

| Tag | Type | Encoding Details |
| --- | --- | --- |
| `0x00` | `null` | Single byte; escaped inside nested tuples so `0x00` terminators never collide. |
| `0x01` | `Uint8Array` | Raw bytes with `0x00` escaped as `0x00 0xFF`, terminated by `0x00`. |
| `0x02` | `string` | UTF-8 bytes with `0x00` escaped as `0x00 0xFF`, terminated by `0x00`. |
| `0x05` | Nested `TupleKey` | Recursive framing terminated by `0x00`. |
| `0x14` | `bigint` (zero) | Single byte. |
| `0x0B..0x13` | Negative `bigint` | Ones'-complement big-endian magnitude (up to 255 bytes) so more negative values sort first. |
| `0x15..0x1D` | Positive `bigint` | Length-prefixed big-endian magnitude (up to 255 bytes) so larger values sort later. |
| `0x21` | `number` (IEEE-754 float64) | Canonicalizes `-0` → `+0`, rejects `NaN`; flips sign bit for positive floats and all 64 bits for negative floats so `memcmp` equals numeric `<` across `-Infinity .. +Infinity` and subnormals. |
| `0x26` / `0x27` | `boolean` | `false` (`0x26`) < `true` (`0x27`). |

All decoders reject non-canonical, truncated, or corrupt inputs strictly with `RangeError` and are fuzz-tested with `fast-check` against SQLite's native `ORDER BY k ASC`.

### Prefix Ranges

`prefixRange(prefix)` computes exact half-open byte bounds `[start, end)` containing every tuple `[...prefix, ...tail]` and excluding every non-matching tuple:

```ts
const { start, end } = prefixRange(["user", "alice"]);
// Includes: ["user", "alice"], ["user", "alice", 1], ["user", "alice", "settings"]
// Excludes: ["user", "alice2"], ["user", "bob"]
```

Helper primitives `nextBytePrefix(bytes)` and `strictlyAfter(bytes)` (appending `0x00`) construct exact inclusive/exclusive cursor boundaries without ever allocating intermediate keys.

## Canonical JSON Values (`EncodedValue`)

Values are validated JSON (`JsonValue`) serialized canonically by `EncodedValue.encode(value)`:

- Object keys are recursively sorted lexicographically.
- `-0` is canonicalized to `0`.
- Non-JSON inputs (`NaN`, `Infinity`, `undefined`, `BigInt`, `Date`, circular references, excessive nesting) are rejected at the boundary.

Because serialization is deterministic, **byte-level equality equals structural JSON equality** — so compare-and-swap (`put(..., { expected })` and `rm(..., { expected })`) works reliably even when callers pass objects with keys in different insertion orders.

## Binary Pagination Cursors (`ScanCursor`)

Paginated scans return an opaque base64url `ScanCursorToken` backed by a strict binary framing format (`ScanCursor`):

```text
[version: 1 byte (0x01)]
[direction: 1 byte (0x00 = asc, 0x01 = desc)]
[flags: 1 byte (bit 0 = hasEndBound)]
[startLen: u32 BE][startBytes]
[optional endLen: u32 BE][endBytes]
```

`ScanCursor.fromBytes()` enforces all structural invariants on parse (valid version, valid direction, non-empty end bound when `hasEndBound = 1`, `start < end`, no trailing garbage) and throws `RangeError` on any malformed token.

## Branded Boundary Types

Internal identifiers are parsed at RPC, wire, and SQLite boundaries into nominal branded types (`packages/shared/src/brands.ts`):

- `ShardId`, `TableName`, `ScanCursorToken` (non-empty strings)
- `OutboxSeq`, `LamportVersion`, `StatsEpoch`, `StatsSeq` (non-negative safe integers)
- `Jurisdiction` (`"eu"` | `"fedramp"`, validated against `VALID_JURISDICTIONS`)
