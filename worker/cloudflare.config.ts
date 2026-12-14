import { bindings, defineConfig, defineWorker, exports } from "cf/config";
import * as entrypoint from "./src/index.ts" with { type: "cf-worker" };

const WORKER_NAME = "keystonedb";

export const keystoneWorker = defineWorker({
  name: WORKER_NAME,
  compatibilityDate: "2026-12-07",
  compatibilityFlags: ["nodejs_compat"],
  workersDev: false,
  previewUrls: false,
  observability: {
    enabled: true,
    traces: {
      enabled: true,
    },
  },
  entrypoint,
  env: {
    KEYSTONE_SHARD: bindings.durableObject({ worker: WORKER_NAME, exportName: "KeystoneShardDO" }),
    KEYSTONE_ROUTER: bindings.durableObject({
      worker: WORKER_NAME,
      exportName: "KeystoneRouterDO",
    }),
  },
  exports: {
    KeystoneShardDO: exports.durableObject({ storage: "sqlite" }),
    KeystoneRouterDO: exports.durableObject({ storage: "sqlite" }),
    Keystone: exports.worker(),
  },
});

export default defineConfig(({ mode }) => ({
  worker:
    mode === "test"
      ? {
          ...keystoneWorker,
          env: {
            ...keystoneWorker.env,
            KEYSTONE_SPLIT_THRESHOLD: bindings.text("4"),
            KEYSTONE_BLOBS: bindings.r2({ name: "keystonedb-test-blobs" }),
            KEYSTONE_BLOB_THRESHOLD_BYTES: bindings.text("8192"),
            KEYSTONE_BLOB_RETIRE_GRACE_MS: bindings.text("50"),
            KEYSTONE: bindings.worker({ worker: keystoneWorker }),
          },
        }
      : keystoneWorker,
}));
