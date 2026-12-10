import { bindings, defineConfig } from "cf/config";
import * as entrypoint from "./src/worker.ts" with { type: "cf-worker" };

export default defineConfig(({ isPreview }) => ({
  worker: {
    name: isPreview ? "keystonedb-site-preview" : "keystonedb-site",
    compatibilityDate: "2026-11-15",
    entrypoint,
    domains: isPreview ? [] : ["keystonedb.leostera.dev"],
    workersDev: false,
    assets: {
      htmlHandling: "auto-trailing-slash",
      notFoundHandling: "404-page",
      runWorkerFirst: ["/llms.txt"],
    },
    env: { ASSETS: bindings.assets() },
  },
}));
