// Thin typed table wrapper (`KeystoneTypedTable<T>`) supporting compile-time typing,
// custom codecs, and Standard Schema v1 validators (Zod, Valibot, ArkType, etc.).

import {
  OrderedTerm,
  type JsonValue,
  type LamportVersion,
  type ScanDirection,
  type TupleKey,
} from "@keystonedb/shared";
import type {
  CountResult,
  DropTableResult,
  GetResult,
  PutOptions,
  PutResult,
  RmOptions,
  RmRangeOptions,
  RmRangeResult,
  RmResult,
  TxCheck,
  TxOp,
  TxRequest,
  TxResult,
} from "./client.js";

// Standard Schema v1 minimal structural interface (https://standardschema.dev).
export interface StandardSchemaV1<TOutput = unknown> {
  readonly "~standard": {
    readonly version: 1;
    readonly vendor: string;
    readonly validate: (
      value: unknown,
    ) =>
      | { readonly value: TOutput; readonly issues?: undefined }
      | { readonly issues: ReadonlyArray<{ readonly message: string }> }
      | Promise<
          | { readonly value: TOutput; readonly issues?: undefined }
          | { readonly issues: ReadonlyArray<{ readonly message: string }> }
        >;
  };
}

export interface KeystoneValueCodec<T> {
  decode(raw: JsonValue): T;
  encode?(value: T): JsonValue;
}

export type KeystoneTypedSchema<T> = KeystoneValueCodec<T> | StandardSchemaV1<T>;

export type TypedGetResult<T> =
  | {
      readonly found: true;
      readonly value: T;
      readonly version: LamportVersion;
      readonly expiresAtMs?: number;
    }
  | {
      readonly found: false;
      readonly value: undefined;
      readonly version?: undefined;
    };

export interface TypedPutOptions<T> {
  readonly ifAbsent?: true;
  readonly expected?: T;
  readonly expectedVersion?: LamportVersion | number;
  readonly ttlMs?: number;
  readonly expiresAtMs?: number;
  readonly recordOutbox?: boolean;
}

export interface TypedPutResult<T> {
  readonly swapped: boolean;
  readonly value: T | undefined;
  readonly previous: T | undefined;
  readonly version?: LamportVersion;
  readonly expiresAtMs?: number;
}

export interface TypedBatchPutItem<T> {
  readonly key: TupleKey | OrderedTerm;
  readonly value: T;
  readonly options?: TypedPutOptions<T>;
}

export interface TypedRmOptions<T> {
  readonly ifExists?: true;
  readonly expected?: T;
  readonly expectedVersion?: LamportVersion | number;
  readonly recordOutbox?: boolean;
}

export interface TypedRmResult<T> {
  readonly deleted: boolean;
  readonly previous: T | undefined;
  readonly version?: LamportVersion;
}

export interface TypedBatchRmItem<T> {
  readonly key: TupleKey | OrderedTerm;
  readonly options?: TypedRmOptions<T>;
}

export interface TypedScanItem<T> {
  readonly key: TupleKey;
  readonly value: T;
}

export interface TypedScanOptions {
  readonly limit?: number;
  readonly direction?: ScanDirection;
}

export interface TypedScanResult<T, TCursor = string | null> {
  readonly entries: readonly TypedScanItem<T>[];
  readonly cursor: TCursor;
}

export interface UntypedTableLike<TCursor = unknown> {
  put(key: TupleKey, value: JsonValue, options?: PutOptions): Promise<PutResult>;
  batchPut?(
    items: readonly {
      readonly key: TupleKey | OrderedTerm;
      readonly value: JsonValue;
      readonly options?: PutOptions;
    }[],
  ): Promise<readonly PutResult[]>;
  get(key: TupleKey): Promise<GetResult>;
  batchGet?(keys: readonly TupleKey[]): Promise<readonly GetResult[]>;
  rm(key: TupleKey, options?: RmOptions): Promise<RmResult>;
  batchRm?(
    items: readonly (
      | { readonly key: TupleKey | OrderedTerm; readonly options?: RmOptions }
      | TupleKey
    )[],
  ): Promise<readonly RmResult[]>;
  rmRange?(prefix: TupleKey, options?: RmRangeOptions): Promise<RmRangeResult>;
  dropTable?(): Promise<DropTableResult>;
  count?(prefix: TupleKey): Promise<CountResult>;
  tx?(request: TxRequest): Promise<TxResult>;
  scan(
    target: TupleKey | NonNullable<TCursor>,
    options?: TypedScanOptions,
  ): Promise<{
    readonly entries: readonly {
      readonly key: TupleKey | OrderedTerm;
      readonly value: JsonValue;
    }[];
    readonly cursor: TCursor;
  }>;
}

function isStandardSchema<T>(schema: KeystoneTypedSchema<T>): schema is StandardSchemaV1<T> {
  return "~standard" in schema;
}

function toTupleKey(key: TupleKey | OrderedTerm): TupleKey {
  return key instanceof OrderedTerm ? key.decode() : key;
}

export class KeystoneTypedTable<T, TCursor = string | null> {
  readonly raw: UntypedTableLike<TCursor>;
  private readonly schema: KeystoneTypedSchema<T> | undefined;

  constructor(table: UntypedTableLike<TCursor>, schema?: KeystoneTypedSchema<T>) {
    this.raw = table;
    this.schema = schema;
  }

  private async decodeValue(raw: JsonValue): Promise<T> {
    if (this.schema === undefined) {
      return raw as unknown as T;
    }
    if (isStandardSchema(this.schema)) {
      const validated = await this.schema["~standard"].validate(raw);
      if (validated.issues !== undefined && validated.issues.length > 0) {
        const msg = validated.issues.map((i) => i.message).join("; ");
        throw new TypeError(`KeystoneTypedTable validation failed: ${msg}`);
      }
      return (validated as { readonly value: T }).value;
    }
    return this.schema.decode(raw);
  }

  private encodeValue(value: T): JsonValue {
    if (
      this.schema !== undefined &&
      !isStandardSchema(this.schema) &&
      this.schema.encode !== undefined
    ) {
      return this.schema.encode(value);
    }
    return value as unknown as JsonValue;
  }

  private mapPutOptions(options?: TypedPutOptions<T>): PutOptions | undefined {
    if (options === undefined) return undefined;
    return {
      ...(options.ifAbsent === true ? { ifAbsent: true as const } : {}),
      ...(options.expected !== undefined ? { expected: this.encodeValue(options.expected) } : {}),
      ...(options.expectedVersion !== undefined
        ? { expectedVersion: options.expectedVersion }
        : {}),
      ...(options.ttlMs !== undefined ? { ttlMs: options.ttlMs } : {}),
      ...(options.expiresAtMs !== undefined ? { expiresAtMs: options.expiresAtMs } : {}),
      ...(options.recordOutbox !== undefined ? { recordOutbox: options.recordOutbox } : {}),
    };
  }

  private mapRmOptions(options?: TypedRmOptions<T>): RmOptions | undefined {
    if (options === undefined) return undefined;
    return {
      ...(options.ifExists === true ? { ifExists: true as const } : {}),
      ...(options.expected !== undefined ? { expected: this.encodeValue(options.expected) } : {}),
      ...(options.expectedVersion !== undefined
        ? { expectedVersion: options.expectedVersion }
        : {}),
      ...(options.recordOutbox !== undefined ? { recordOutbox: options.recordOutbox } : {}),
    };
  }

  private async mapGetResult(res: GetResult): Promise<TypedGetResult<T>> {
    if (!res.found) {
      return { found: false, value: undefined };
    }
    return {
      found: true,
      value: await this.decodeValue(res.value),
      version: res.version,
      ...(res.expiresAtMs !== undefined ? { expiresAtMs: res.expiresAtMs } : {}),
    };
  }

  private async mapPutResult(res: PutResult): Promise<TypedPutResult<T>> {
    return {
      swapped: res.swapped,
      value: res.value !== undefined ? await this.decodeValue(res.value) : undefined,
      previous: res.previous !== undefined ? await this.decodeValue(res.previous) : undefined,
      ...(res.version !== undefined ? { version: res.version } : {}),
      ...(res.expiresAtMs !== undefined ? { expiresAtMs: res.expiresAtMs } : {}),
    };
  }

  private async mapRmResult(res: RmResult): Promise<TypedRmResult<T>> {
    return {
      deleted: res.deleted,
      previous: res.previous !== undefined ? await this.decodeValue(res.previous) : undefined,
      ...(res.version !== undefined ? { version: res.version } : {}),
    };
  }

  async get(key: TupleKey | OrderedTerm): Promise<TypedGetResult<T>> {
    const res = await this.raw.get(toTupleKey(key));
    return this.mapGetResult(res);
  }

  async batchGet(keys: readonly (TupleKey | OrderedTerm)[]): Promise<readonly TypedGetResult<T>[]> {
    const tuples = keys.map(toTupleKey);
    const res =
      typeof this.raw.batchGet === "function"
        ? await this.raw.batchGet(tuples)
        : await Promise.all(tuples.map((k) => this.raw.get(k)));
    return Promise.all(res.map((r) => this.mapGetResult(r)));
  }

  async put(
    key: TupleKey | OrderedTerm,
    value: T,
    options?: TypedPutOptions<T>,
  ): Promise<TypedPutResult<T>> {
    const res = await this.raw.put(
      toTupleKey(key),
      this.encodeValue(value),
      this.mapPutOptions(options),
    );
    return this.mapPutResult(res);
  }

  async batchPut(items: readonly TypedBatchPutItem<T>[]): Promise<readonly TypedPutResult<T>[]> {
    const rawItems = items.map((item) => {
      const mappedOpts = this.mapPutOptions(item.options);
      return {
        key: toTupleKey(item.key),
        value: this.encodeValue(item.value),
        ...(mappedOpts !== undefined ? { options: mappedOpts } : {}),
      };
    });
    const res =
      typeof this.raw.batchPut === "function"
        ? await this.raw.batchPut(rawItems)
        : await Promise.all(rawItems.map((i) => this.raw.put(i.key, i.value, i.options)));
    return Promise.all(res.map((r) => this.mapPutResult(r)));
  }

  async rm(key: TupleKey | OrderedTerm, options?: TypedRmOptions<T>): Promise<TypedRmResult<T>> {
    const res = await this.raw.rm(toTupleKey(key), this.mapRmOptions(options));
    return this.mapRmResult(res);
  }

  async batchRm(
    items: readonly (TypedBatchRmItem<T> | TupleKey | OrderedTerm)[],
  ): Promise<readonly TypedRmResult<T>[]> {
    const rawItems = items.map(
      (raw): TupleKey | { readonly key: TupleKey; readonly options?: RmOptions } => {
        if (Array.isArray(raw) || raw instanceof OrderedTerm) {
          return toTupleKey(raw);
        }
        const obj = raw as TypedBatchRmItem<T>;
        const mappedOpts = this.mapRmOptions(obj.options);
        return {
          key: toTupleKey(obj.key),
          ...(mappedOpts !== undefined ? { options: mappedOpts } : {}),
        };
      },
    );
    const res =
      typeof this.raw.batchRm === "function"
        ? await this.raw.batchRm(rawItems)
        : await Promise.all(
            rawItems.map((i) => {
              if (Array.isArray(i)) return this.raw.rm(i);
              const obj = i as { readonly key: TupleKey; readonly options?: RmOptions };
              return this.raw.rm(obj.key, obj.options);
            }),
          );
    return Promise.all(res.map((r) => this.mapRmResult(r)));
  }

  async rmRange(prefix: TupleKey | OrderedTerm, options?: RmRangeOptions): Promise<RmRangeResult> {
    if (typeof this.raw.rmRange !== "function") {
      throw new Error("Underlying table handle does not support rmRange()");
    }
    return this.raw.rmRange(toTupleKey(prefix), options);
  }

  async dropTable(): Promise<DropTableResult> {
    if (typeof this.raw.dropTable !== "function") {
      throw new Error("Underlying table handle does not support dropTable()");
    }
    return this.raw.dropTable();
  }

  async count(prefix: TupleKey | OrderedTerm): Promise<CountResult> {
    if (typeof this.raw.count !== "function") {
      throw new Error("Underlying table handle does not support count()");
    }
    return this.raw.count(toTupleKey(prefix));
  }

  async tx(request: {
    readonly group?: TupleKey | OrderedTerm;
    readonly checks?: readonly TxCheck[];
    readonly ops: readonly TxOp[];
    readonly recordOutbox?: boolean;
  }): Promise<TxResult> {
    if (typeof this.raw.tx !== "function") {
      throw new Error("Underlying table handle does not support tx()");
    }
    return this.raw.tx(request);
  }

  async scan(
    target: TupleKey | NonNullable<TCursor>,
    options?: TypedScanOptions,
  ): Promise<TypedScanResult<T, TCursor>> {
    const res = await this.raw.scan(target, options);
    const entries = await Promise.all(
      res.entries.map(async (item) => ({
        key: toTupleKey(item.key),
        value: await this.decodeValue(item.value),
      })),
    );
    return { entries, cursor: res.cursor };
  }

  [Symbol.dispose](): void {
    const disposeFn: unknown = Reflect.get(this.raw, Symbol.dispose);
    if (typeof disposeFn === "function") {
      Reflect.apply(disposeFn, this.raw, []);
    }
  }
}

// Create a typed wrapper around any KeystoneDB table handle (KeystoneTable, KeystoneClient,
// KeystoneReadCache, or MemoryKeystoneTable) with optional Standard Schema or custom codec.
export function typedTable<T, TCursor = string | null>(
  table: UntypedTableLike<TCursor>,
  schema?: KeystoneTypedSchema<T>,
): KeystoneTypedTable<T, TCursor> {
  return new KeystoneTypedTable<T, TCursor>(table, schema);
}
