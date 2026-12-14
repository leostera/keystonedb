// Node-safe Cloudflare Worker config helpers for self-hosted KeystoneDB instances.
//
// Nothing in this module may runtime-import `cloudflare:workers`, so `cf` can load
// `cloudflare.config.ts` in Node and `@cloudflare/vite-plugin` can attach `devInstance(...)`
// as an auxiliary Worker in local dev & tests.

import { fileURLToPath } from "node:url";

export const KEYSTONE_COMPATIBILITY_DATE = "2026-12-07";

const WORKER_NAME_PATTERN = /^[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?$/;

export interface KeystoneObservabilityConfig {
  readonly enabled?: boolean;
  readonly traces?: { readonly enabled?: boolean };
}

export interface KeystoneBlobsConfig {
  /** R2 bucket name used to store offloaded large values. */
  readonly bucketName: string;
  /** Minimum serialized value size (bytes) before offloading to R2. Defaults to 65536 (64 KiB). */
  readonly thresholdBytes?: number;
  /** Grace window (ms) before deleting retired blobs from R2. Defaults to 30000 (30s). */
  readonly retireGraceMs?: number;
}

export interface KeystoneInstanceOptions<E = unknown> {
  /**
   * The Worker's name, which apps bind to via `bindings.worker({ worker: name })`.
   * The Worker owns the Durable Objects holding every table's shards: never rename it
   * once there is data, or the instance starts empty.
   */
  readonly name: string;
  /** The instance's entry module (`import * as entrypoint from "./index.ts" with { type: "cf-worker" }`) or file path. */
  readonly entrypoint: E;
  /** Workers compatibility date. Defaults to the date this release is tested with. */
  readonly compatibilityDate?: string;
  /** Optional row threshold to trigger shard splits earlier (defaults to size/RPS thresholds). */
  readonly splitThreshold?: number;
  /** Optional R2 bucket for automatic large-value offloading with crash-safe GC. */
  readonly blobs?: KeystoneBlobsConfig;
  /** Optional observability config (enabled by default). */
  readonly observability?: KeystoneObservabilityConfig;
}

export type KeystoneDevInstanceOptions = Omit<KeystoneInstanceOptions<string>, "entrypoint">;

export interface DurableObjectNamespaceBinding {
  readonly type: "durable-object";
  readonly worker: string;
  readonly exportName: string;
}

export interface R2BucketBinding {
  readonly type: "r2";
  readonly name: string;
}

export interface TextEnvBinding {
  readonly type: "text";
  readonly value: string;
}

export interface SqliteDurableObjectExport {
  readonly type: "durable-object";
  readonly storage: "sqlite";
}

export interface WorkerEntrypointExport {
  readonly type: "worker";
}

export interface KeystoneInstanceWorker<E = unknown> {
  readonly name: string;
  readonly entrypoint: E;
  readonly compatibilityDate: string;
  readonly compatibilityFlags: string[];
  readonly workersDev: false;
  readonly previewUrls: false;
  readonly observability: KeystoneObservabilityConfig;
  readonly env: {
    readonly KEYSTONE_SHARD: DurableObjectNamespaceBinding;
    readonly KEYSTONE_ROUTER: DurableObjectNamespaceBinding;
    readonly KEYSTONE_OUTBOX_DRAINER: DurableObjectNamespaceBinding;
    readonly KEYSTONE_BLOBS?: R2BucketBinding;
    readonly KEYSTONE_BLOB_THRESHOLD_BYTES?: TextEnvBinding;
    readonly KEYSTONE_BLOB_RETIRE_GRACE_MS?: TextEnvBinding;
    readonly KEYSTONE_SPLIT_THRESHOLD?: TextEnvBinding;
  };
  readonly exports: {
    readonly KeystoneShardDO: SqliteDurableObjectExport;
    readonly KeystoneRouterDO: SqliteDurableObjectExport;
    readonly KeystoneOutboxDrainerDO: SqliteDurableObjectExport;
    readonly Keystone: WorkerEntrypointExport;
  };
}

export interface KeystoneDevInstance {
  readonly devOnly: true;
  readonly config: KeystoneInstanceWorker<string>;
}

/**
 * Builds the `cf/config` worker definition for a self-hosted KeystoneDB instance.
 *
 * The instance ships with `workersDev: false` and `previewUrls: false` (no public URL):
 * only Workers in your Cloudflare account with a service binding can reach it.
 */
export function keystone<E>(options: KeystoneInstanceOptions<E>): KeystoneInstanceWorker<E> {
  if (!WORKER_NAME_PATTERN.test(options.name)) {
    throw new RangeError(
      `${JSON.stringify(options.name)} is not a valid Cloudflare Worker name: use 1 to 63 lowercase letters, digits, and hyphens`,
    );
  }
  if (
    options.splitThreshold !== undefined &&
    (!Number.isInteger(options.splitThreshold) || options.splitThreshold < 2)
  ) {
    throw new RangeError(
      `splitThreshold must be an integer >= 2, got ${String(options.splitThreshold)}`,
    );
  }

  return {
    name: options.name,
    entrypoint: options.entrypoint,
    compatibilityDate: options.compatibilityDate ?? KEYSTONE_COMPATIBILITY_DATE,
    compatibilityFlags: ["nodejs_compat"],
    workersDev: false,
    previewUrls: false,
    observability: options.observability ?? {
      enabled: true,
      traces: { enabled: true },
    },
    env: {
      KEYSTONE_SHARD: {
        type: "durable-object",
        worker: options.name,
        exportName: "KeystoneShardDO",
      },
      KEYSTONE_ROUTER: {
        type: "durable-object",
        worker: options.name,
        exportName: "KeystoneRouterDO",
      },
      KEYSTONE_OUTBOX_DRAINER: {
        type: "durable-object",
        worker: options.name,
        exportName: "KeystoneOutboxDrainerDO",
      },
      ...(options.blobs !== undefined
        ? {
            KEYSTONE_BLOBS: { type: "r2" as const, name: options.blobs.bucketName },
            ...(options.blobs.thresholdBytes !== undefined
              ? {
                  KEYSTONE_BLOB_THRESHOLD_BYTES: {
                    type: "text" as const,
                    value: String(options.blobs.thresholdBytes),
                  },
                }
              : {}),
            ...(options.blobs.retireGraceMs !== undefined
              ? {
                  KEYSTONE_BLOB_RETIRE_GRACE_MS: {
                    type: "text" as const,
                    value: String(options.blobs.retireGraceMs),
                  },
                }
              : {}),
          }
        : {}),
      ...(options.splitThreshold !== undefined
        ? { KEYSTONE_SPLIT_THRESHOLD: { type: "text", value: String(options.splitThreshold) } }
        : {}),
    },
    exports: {
      KeystoneShardDO: { type: "durable-object", storage: "sqlite" },
      KeystoneRouterDO: { type: "durable-object", storage: "sqlite" },
      KeystoneOutboxDrainerDO: { type: "durable-object", storage: "sqlite" },
      Keystone: { type: "worker" },
    },
  };
}

/**
 * Auxiliary local KeystoneDB instance for `@cloudflare/vite-plugin` in `cf dev` and Vitest:
 *
 *   cloudflare({ auxiliaryWorkers: [devInstance({ name: "my-db" })] })
 *
 * Runs only in local dev and tests; production deploys ship your app alone and bind to the
 * deployed KeystoneDB Worker by name.
 */
export function devInstance(options: KeystoneDevInstanceOptions): KeystoneDevInstance {
  const entrypoint = fileURLToPath(new URL("./server.js", import.meta.url));
  return {
    devOnly: true,
    config: keystone({ ...options, entrypoint }),
  };
}
