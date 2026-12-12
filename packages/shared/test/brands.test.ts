import { describe, expect, test } from "bun:test";
import {
  ColocationDepth,
  Jurisdiction,
  LamportVersion,
  OutboxSeq,
  ScanCursorToken,
  ShardId,
  StatsEpoch,
  StatsSeq,
  TableName,
} from "../src/brands.ts";

describe("Branded domain types", () => {
  test("ShardId, TableName, and ScanCursorToken parse non-empty strings and reject empty", () => {
    expect(ShardId.parse("shard-0")).toBe(ShardId.parse("shard-0"));
    expect(ShardId.fromDoId({ toString: () => "abc123" })).toBe(ShardId.parse("abc123"));
    expect(TableName.parse("users")).toBe(TableName.parse("users"));
    expect(TableName.DEFAULT).toBe(TableName.parse("default"));
    expect(ScanCursorToken.parse("AQAAAA")).toBe(ScanCursorToken.parse("AQAAAA"));

    expect(() => ShardId.parse("")).toThrow(RangeError);
    expect(() => TableName.parse("")).toThrow(RangeError);
    expect(() => ScanCursorToken.parse("")).toThrow(RangeError);
  });

  test("OutboxSeq, LamportVersion, StatsEpoch, and StatsSeq parse non-negative safe integers", () => {
    expect(OutboxSeq.ZERO).toBe(OutboxSeq.parse(0));
    expect(LamportVersion.next(LamportVersion.ZERO)).toBe(LamportVersion.parse(1));
    expect(StatsEpoch.next(StatsEpoch.ZERO)).toBe(StatsEpoch.parse(1));
    expect(StatsSeq.next(StatsSeq.ZERO)).toBe(StatsSeq.parse(1));

    for (const bad of [-1, 1.5, Number.NaN, Number.POSITIVE_INFINITY]) {
      expect(() => OutboxSeq.parse(bad)).toThrow(RangeError);
      expect(() => LamportVersion.parse(bad)).toThrow(RangeError);
      expect(() => StatsEpoch.parse(bad)).toThrow(RangeError);
      expect(() => StatsSeq.parse(bad)).toThrow(RangeError);
    }
  });

  test("ColocationDepth parses integers 1..64 and rejects invalid values", () => {
    expect(ColocationDepth.parse(1)).toBe(ColocationDepth.parse(1));
    expect(ColocationDepth.parse(2)).toBe(ColocationDepth.parse(2));
    expect(ColocationDepth.parseNullable(null)).toBeNull();
    expect(ColocationDepth.parseNullable(undefined)).toBeNull();
    expect(() => ColocationDepth.parse(0)).toThrow(RangeError);
    expect(() => ColocationDepth.parse(-1)).toThrow(RangeError);
    expect(() => ColocationDepth.parse(1.5)).toThrow(RangeError);
    expect(() => ColocationDepth.parse(65)).toThrow(RangeError);
  });

  test("Jurisdiction parses supported DO jurisdictions and rejects unknown values", () => {
    expect(Jurisdiction.parse("eu")).toBe(Jurisdiction.parse("eu"));
    expect(Jurisdiction.parse("fedramp")).toBe(Jurisdiction.parse("fedramp"));
    expect(Jurisdiction.parse("fedramp-high")).toBe(Jurisdiction.parse("fedramp-high"));
    expect(Jurisdiction.parse("us")).toBe(Jurisdiction.parse("us"));
    expect(Jurisdiction.parseNullable(null)).toBeNull();
    expect(Jurisdiction.parseNullable(undefined)).toBeNull();
    expect(Jurisdiction.parseNullable("eu")).toBe(Jurisdiction.parse("eu"));

    for (const bad of ["", "ap-south", "EU", "global"]) {
      expect(() => Jurisdiction.parse(bad)).toThrow(RangeError);
    }
  });
});
