// Branded primitive domain types (zero runtime overhead, parse-don't-validate at boundaries).
// Prevents accidental swaps between ShardId vs TableName vs ScanCursorToken,
// OutboxSeq vs LamportVersion, and StatsEpoch vs StatsSeq at compile time.

declare const BRAND: unique symbol;

type Brand<TBase, TTag extends string> = TBase & { readonly [BRAND]: TTag };

function parseNonEmptyString<TTag extends string>(raw: string, label: TTag): Brand<string, TTag> {
  if (typeof raw !== "string" || raw.length === 0) {
    throw new RangeError(`${label} must be a non-empty string`);
  }
  return raw as Brand<string, TTag>;
}

function parseNonNegativeInt<TTag extends string>(raw: number, label: TTag): Brand<number, TTag> {
  if (typeof raw !== "number" || !Number.isSafeInteger(raw) || raw < 0) {
    throw new RangeError(`${label} must be a non-negative safe integer, got ${String(raw)}`);
  }
  return raw as Brand<number, TTag>;
}

export type ShardId = Brand<string, "ShardId">;
export const ShardId = {
  parse(raw: string): ShardId {
    return parseNonEmptyString(raw, "ShardId");
  },
  fromDoId(id: { toString(): string }): ShardId {
    return parseNonEmptyString(id.toString(), "ShardId");
  },
} as const;

export type TableName = Brand<string, "TableName">;
export const TableName = {
  DEFAULT: parseNonEmptyString("default", "TableName"),
  parse(raw: string): TableName {
    return parseNonEmptyString(raw, "TableName");
  },
} as const;

export type ScanCursorToken = Brand<string, "ScanCursorToken">;
export const ScanCursorToken = {
  parse(raw: string): ScanCursorToken {
    return parseNonEmptyString(raw, "ScanCursorToken");
  },
} as const;

export type OutboxSeq = Brand<number, "OutboxSeq">;
export const OutboxSeq = {
  ZERO: parseNonNegativeInt(0, "OutboxSeq"),
  parse(raw: number): OutboxSeq {
    return parseNonNegativeInt(raw, "OutboxSeq");
  },
} as const;

export type LamportVersion = Brand<number, "LamportVersion">;
export const LamportVersion = {
  ZERO: parseNonNegativeInt(0, "LamportVersion"),
  parse(raw: number): LamportVersion {
    return parseNonNegativeInt(raw, "LamportVersion");
  },
  next(current: LamportVersion): LamportVersion {
    return parseNonNegativeInt(current + 1, "LamportVersion");
  },
} as const;

export type StatsEpoch = Brand<number, "StatsEpoch">;
export const StatsEpoch = {
  ZERO: parseNonNegativeInt(0, "StatsEpoch"),
  parse(raw: number): StatsEpoch {
    return parseNonNegativeInt(raw, "StatsEpoch");
  },
  next(current: StatsEpoch): StatsEpoch {
    return parseNonNegativeInt(current + 1, "StatsEpoch");
  },
} as const;

export type StatsSeq = Brand<number, "StatsSeq">;
export const StatsSeq = {
  ZERO: parseNonNegativeInt(0, "StatsSeq"),
  parse(raw: number): StatsSeq {
    return parseNonNegativeInt(raw, "StatsSeq");
  },
  next(current: StatsSeq): StatsSeq {
    return parseNonNegativeInt(current + 1, "StatsSeq");
  },
} as const;

export type JurisdictionValue = "eu" | "fedramp" | "fedramp-high" | "us";

export const VALID_JURISDICTIONS: readonly JurisdictionValue[] = [
  "eu",
  "fedramp",
  "fedramp-high",
  "us",
];

function isJurisdictionValue(raw: string): raw is JurisdictionValue {
  return raw === "eu" || raw === "fedramp" || raw === "fedramp-high" || raw === "us";
}

export type Jurisdiction = Brand<JurisdictionValue, "Jurisdiction">;
export const Jurisdiction = {
  parse(raw: string): Jurisdiction {
    if (typeof raw !== "string" || !isJurisdictionValue(raw)) {
      throw new RangeError(
        `Jurisdiction must be one of ${VALID_JURISDICTIONS.join(", ")}, got ${String(raw)}`,
      );
    }
    return raw as Jurisdiction;
  },
  parseNullable(raw: string | null | undefined): Jurisdiction | null {
    if (raw === null || raw === undefined) {
      return null;
    }
    return Jurisdiction.parse(raw);
  },
} as const;

export const MAX_COLOCATION_DEPTH = 64;

export type ColocationDepth = Brand<number, "ColocationDepth">;
export const ColocationDepth = {
  parse(raw: number): ColocationDepth {
    if (
      typeof raw !== "number" ||
      !Number.isSafeInteger(raw) ||
      raw < 1 ||
      raw > MAX_COLOCATION_DEPTH
    ) {
      throw new RangeError(
        `ColocationDepth must be an integer between 1 and ${MAX_COLOCATION_DEPTH}, got ${String(raw)}`,
      );
    }
    return raw as ColocationDepth;
  },
  parseNullable(raw: number | null | undefined): ColocationDepth | null {
    if (raw === null || raw === undefined) {
      return null;
    }
    return ColocationDepth.parse(raw);
  },
} as const;
