// Structured error types thrown by KEYSTONE clients and shard state machines.

import type { OverloadReason } from "./types.js";

export type KeystoneOperation =
  | "put"
  | "get"
  | "batchGet"
  | "rm"
  | "batchRm"
  | "rmRange"
  | "dropTable"
  | "scan"
  | "count"
  | "tx";

export type KeystoneErrorCode =
  | "RETRIES_EXCEEDED"
  | "MAX_HOPS_EXCEEDED"
  | "OVERLOADED"
  | "INVALID_SCAN_LIMIT"
  | "UNINITIALIZED_SHARD"
  | "KEY_OUT_OF_RANGE"
  | "INVALID_SPLIT_POINT"
  | "COLOCATION_ERROR";

export class KeystoneError extends Error {
  readonly code: KeystoneErrorCode;

  constructor(code: KeystoneErrorCode, message: string) {
    super(message);
    this.name = "KeystoneError";
    this.code = code;
  }
}

export class KeystoneRetriesExceededError extends KeystoneError {
  readonly operation: KeystoneOperation;
  readonly maxRetries: number;

  constructor(operation: KeystoneOperation, maxRetries: number) {
    super(
      "RETRIES_EXCEEDED",
      `KEYSTONE ${operation}() exceeded retry budget (${maxRetries}) during shard split`,
    );
    this.name = "KeystoneRetriesExceededError";
    this.operation = operation;
    this.maxRetries = maxRetries;
  }
}

export class KeystoneMaxHopsExceededError extends KeystoneError {
  readonly operation: KeystoneOperation;
  readonly maxHops: number;

  constructor(operation: KeystoneOperation, maxHops: number) {
    super("MAX_HOPS_EXCEEDED", `KEYSTONE ${operation}() exceeded maxHops (${maxHops})`);
    this.name = "KeystoneMaxHopsExceededError";
    this.operation = operation;
    this.maxHops = maxHops;
  }
}

export class KeystoneOverloadedError extends KeystoneError {
  readonly operation: KeystoneOperation;
  readonly reason: OverloadReason;
  readonly retryAfterMs: number;

  constructor(operation: KeystoneOperation, reason: OverloadReason, retryAfterMs: number) {
    super(
      "OVERLOADED",
      `KEYSTONE ${operation}() rejected due to shard overload (${reason}); retry after ${retryAfterMs}ms`,
    );
    this.name = "KeystoneOverloadedError";
    this.operation = operation;
    this.reason = reason;
    this.retryAfterMs = retryAfterMs;
  }
}

export class KeystoneInvalidScanLimitError extends KeystoneError {
  readonly limit: number;

  constructor(limit: number) {
    super("INVALID_SCAN_LIMIT", `KEYSTONE scan limit must be positive, got ${limit}`);
    this.name = "KeystoneInvalidScanLimitError";
    this.limit = limit;
  }
}

export class KeystoneUninitializedShardError extends KeystoneError {
  readonly shardId: string;
  readonly operation: KeystoneOperation;

  constructor(shardId: string, operation: KeystoneOperation) {
    super("UNINITIALIZED_SHARD", `KEYSTONE shard ${shardId} is uninitialized on ${operation}()`);
    this.name = "KeystoneUninitializedShardError";
    this.shardId = shardId;
    this.operation = operation;
  }
}

export class KeystoneKeyOutOfRangeError extends KeystoneError {
  readonly shardId: string;

  constructor(shardId: string) {
    super("KEY_OUT_OF_RANGE", `KEYSTONE key below shard ${shardId} lower bound`);
    this.name = "KeystoneKeyOutOfRangeError";
    this.shardId = shardId;
  }
}

export class KeystoneInvalidSplitPointError extends KeystoneError {
  constructor(message: string) {
    super("INVALID_SPLIT_POINT", message);
    this.name = "KeystoneInvalidSplitPointError";
  }
}

export class KeystoneColocationError extends KeystoneError {
  constructor(message: string) {
    super("COLOCATION_ERROR", message);
    this.name = "KeystoneColocationError";
  }
}
