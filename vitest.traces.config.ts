// Runtime trace conformance suite: drives real KEYSTONE production modules against
// SQLite and verifies emitted traces against spec/*.spock via vitest-spock.
import { resolve } from "node:path";
import { defineConfig } from "vitest/config";
import { spock } from "vitest-spock/node";

const rootDir = resolve(import.meta.dirname);
const spockBin = process.env["SPOCK_BIN"] ?? resolve(rootDir, "node_modules/.bin/spock");

export default defineConfig({
  plugins: [
    spock({
      rootDir,
      spockBin,
    }),
  ],
  resolve: {
    alias: {
      "cloudflare:workers": resolve(rootDir, "tests/traces/cloudflare-stub.ts"),
    },
  },
  test: {
    include: ["tests/traces/**/*.trace.test.ts"],
    testTimeout: 120_000,
    fileParallelism: false,
  },
});
