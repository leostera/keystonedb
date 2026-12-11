import { describe, expect, test } from "bun:test";
import { mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { createInstance, extractChangelogSection, main, workerNameFor } from "../src/cli.js";
import { devInstance, keystone } from "../src/cloudflare.js";

describe("keystonedb/cloudflare helpers", () => {
  test("keystone() returns a private SQLite DO worker config", () => {
    const cfg = keystone({
      name: "acme-db",
      entrypoint: "./index.ts",
      splitThreshold: 128,
    });
    expect(cfg.name).toBe("acme-db");
    expect(cfg.workersDev).toBe(false);
    expect(cfg.previewUrls).toBe(false);
    expect(cfg.env.KEYSTONE_SHARD).toEqual({
      type: "durable-object",
      worker: "acme-db",
      exportName: "KeystoneShardDO",
    });
    expect(cfg.env.KEYSTONE_ROUTER.exportName).toBe("KeystoneRouterDO");
    expect(cfg.env.KEYSTONE_OUTBOX_DRAINER.exportName).toBe("KeystoneOutboxDrainerDO");
    expect(cfg.env.KEYSTONE_SPLIT_THRESHOLD).toEqual({ type: "text", value: "128" });
    expect(cfg.exports.KeystoneShardDO).toEqual({ type: "durable-object", storage: "sqlite" });
    expect(cfg.exports.Keystone).toEqual({ type: "worker" });
  });

  test("keystone() rejects invalid Worker names and splitThreshold", () => {
    expect(() => keystone({ name: "Bad_Name", entrypoint: "./index.ts" })).toThrow(RangeError);
    expect(() => keystone({ name: "ok-db", entrypoint: "./index.ts", splitThreshold: 1 })).toThrow(
      RangeError,
    );
  });

  test("devInstance() produces a devOnly auxiliary worker pointing at server.js", () => {
    const aux = devInstance({ name: "local-db" });
    expect(aux.devOnly).toBe(true);
    expect(aux.config.name).toBe("local-db");
    expect(aux.config.entrypoint.endsWith("/server.js")).toBe(true);
  });
});

describe("keystonedb create CLI", () => {
  test("workerNameFor normalizes directory names to Cloudflare Worker slugs", () => {
    expect(workerNameFor("/tmp/my_db")).toBe("my-db");
    expect(workerNameFor("/tmp/Acme.Config_DB")).toBe("acme-config-db");
  });

  test("createInstance scaffolds a self-contained deployable project", () => {
    const parent = mkdtempSync(join(tmpdir(), "keystone-cli-"));
    try {
      const target = join(parent, "my_db");
      const created = createInstance({ directory: target });
      expect(created.name).toBe("my-db");
      expect(created.files).toEqual([
        "package.json",
        "index.ts",
        "cloudflare.config.ts",
        "vite.config.ts",
        "tsconfig.json",
        ".gitignore",
        "README.md",
      ]);

      const pkg = JSON.parse(readFileSync(join(target, "package.json"), "utf8")) as {
        name: string;
        scripts: Record<string, string>;
        dependencies: Record<string, string>;
      };
      expect(pkg.name).toBe("my-db");
      expect(pkg.scripts["deploy"]).toBe("cf deploy");
      expect(pkg.dependencies["keystonedb"]).toMatch(/^\^/);

      const cfConfig = readFileSync(join(target, "cloudflare.config.ts"), "utf8");
      expect(cfConfig).toContain('import { keystone } from "keystonedb/cloudflare"');
      expect(cfConfig).toContain('name: "my-db"');

      const indexTs = readFileSync(join(target, "index.ts"), "utf8");
      expect(indexTs).toContain("KeystoneShardDO");
      expect(indexTs).toContain('export { Keystone as default } from "keystonedb/server"');

      // Refuses to overwrite a non-empty directory.
      expect(() => createInstance({ directory: target })).toThrow(RangeError);
    } finally {
      rmSync(parent, { recursive: true, force: true });
    }
  });

  test("main() handles --name override and error exit codes cleanly", () => {
    const parent = mkdtempSync(join(tmpdir(), "keystone-cli-main-"));
    try {
      const target = join(parent, "db-folder");
      expect(main(["create", target, "--name", "prod-keystone"])).toBe(0);
      const cfConfig = readFileSync(join(target, "cloudflare.config.ts"), "utf8");
      expect(cfConfig).toContain('name: "prod-keystone"');

      const occupied = join(parent, "occupied");
      writeFileSync(occupied, "not-a-dir");
      expect(main(["create", occupied])).toBe(1);
      expect(main(["unknown"])).toBe(2);
      expect(main(["--help"])).toBe(0);
      expect(main(["--version"])).toBe(0);
      expect(main(["changelog", "0.2.0"])).toBe(0);
      expect(main(["changelog", "99.99.99"])).toBe(1);
    } finally {
      rmSync(parent, { recursive: true, force: true });
    }
  });

  test("extractChangelogSection returns exact version notes including upgrade instructions", () => {
    const sample = `# Changelog\n\n## [0.2.0] - 2026-12-11\n\n### Upgrade Instructions\n\nStep 1.\n\n---\n\n## [0.1.0] - 2026-12-10\n\nInitial.\n`;
    const v02 = extractChangelogSection(sample, "v0.2.0");
    expect(v02).toContain("## [0.2.0]");
    expect(v02).toContain("### Upgrade Instructions");
    expect(v02).not.toContain("## [0.1.0]");
    expect(extractChangelogSection(sample, "0.9.9")).toBeNull();
  });
});
