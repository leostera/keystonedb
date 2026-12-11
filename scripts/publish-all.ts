#!/usr/bin/env bun
/**
 * Builds all publishable KeystoneDB packages with `tsc -b` and publishes every
 * `@keystonedb/*` package plus the umbrella `keystonedb` package in topological
 * dependency order.
 *
 * Modes:
 *   - Local publish:  `bun run publish:all` (uses `bun publish --access public`)
 *   - Dry run:        `bun run publish:all --dry-run`
 *   - CI OIDC/SLSA:   `bun run publish:all --provenance --verify-version 0.1.0`
 *                     Packs each workspace package via `bun pm pack` (rewriting
 *                     `workspace:*` to concrete versions in the tarball) and
 *                     publishes the tarball via `npm publish --provenance --access public`
 *                     so npm 11.5.1+ OIDC trusted publishing works with zero secrets.
 */

import { chmod, copyFile, mkdtemp, readFile, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";

const REPO_ROOT = resolve(import.meta.dir, "..");
const argv = process.argv.slice(2);
const dryRun = argv.includes("--dry-run");
const useProvenance = argv.includes("--provenance") || process.env["GITHUB_ACTIONS"] === "true";

let expectedVersion: string | null = null;
const extraArgs: string[] = [];
for (let i = 0; i < argv.length; i += 1) {
  const arg = argv[i];
  if (arg === undefined || arg === "--dry-run" || arg === "--provenance") {
    continue;
  }
  if (arg === "--verify-version") {
    const next = argv[i + 1];
    if (next === undefined || next.length === 0) {
      throw new Error("--verify-version requires a version string (e.g. 0.1.0)");
    }
    expectedVersion = next;
    i += 1;
    continue;
  }
  extraArgs.push(arg);
}

const PACKAGES_IN_ORDER = ["shared", "client", "server", "keystonedb"] as const;

interface CommandResult {
  readonly exitCode: number;
  readonly stdout: string;
  readonly stderr: string;
}

function runCapture(cmd: readonly string[], cwd: string): CommandResult {
  const proc = Bun.spawnSync([...cmd], {
    cwd,
    stdout: "pipe",
    stderr: "pipe",
  });
  return {
    exitCode: proc.exitCode,
    stdout: new TextDecoder().decode(proc.stdout),
    stderr: new TextDecoder().decode(proc.stderr),
  };
}

async function isAlreadyPublished(name: string, version: string): Promise<boolean> {
  const url = `https://registry.npmjs.org/${encodeURIComponent(name)}/${encodeURIComponent(version)}`;
  try {
    const res = await fetch(url, { method: "HEAD" });
    return res.ok;
  } catch {
    return false;
  }
}

function extractTarballPath(stdout: string, packDir: string): string {
  const lines = stdout
    .split(/\r?\n/)
    .map((line) => line.trim())
    .filter((line) => line.endsWith(".tgz"));
  const last = lines.at(-1);
  if (last === undefined) {
    throw new Error(`bun pm pack did not report a .tgz filename:\n${stdout}`);
  }
  return last.startsWith("/") ? last : join(packDir, last);
}

// 1. Read package manifests and optionally assert every version matches the release tag.
const manifests = await Promise.all(
  PACKAGES_IN_ORDER.map(async (dir) => {
    const pkgDir = join(REPO_ROOT, "packages", dir);
    const raw = await readFile(join(pkgDir, "package.json"), "utf8");
    const parsed: unknown = JSON.parse(raw);
    const nameVal =
      typeof parsed === "object" && parsed !== null ? Reflect.get(parsed, "name") : undefined;
    const verVal =
      typeof parsed === "object" && parsed !== null ? Reflect.get(parsed, "version") : undefined;
    if (typeof nameVal !== "string" || typeof verVal !== "string") {
      throw new Error(`Invalid package.json in ${pkgDir}: missing name or version`);
    }
    return { pkgDir, name: nameVal, version: verVal };
  }),
);

if (expectedVersion !== null) {
  const mismatches = manifests.filter((m) => m.version !== expectedVersion);
  if (mismatches.length > 0) {
    const detail = mismatches.map((m) => `${m.name}@${m.version}`).join(", ");
    throw new Error(`Version mismatch for release ${expectedVersion}: ${detail}`);
  }
  console.log(`[keystonedb] verified all ${manifests.length} packages are at v${expectedVersion}`);
}

// 1b. Guard: require a CHANGELOG.md entry with Upgrade Instructions for the release version,
// and sync root CHANGELOG.md into packages/keystonedb/CHANGELOG.md so `keystonedb changelog` works.
const releaseVersion = expectedVersion ?? manifests[0]?.version ?? "";
const rootChangelogPath = join(REPO_ROOT, "CHANGELOG.md");
const rootChangelog = await readFile(rootChangelogPath, "utf8");
const headerPattern = `## [${releaseVersion}]`;
const sectionStart = rootChangelog.indexOf(headerPattern);
if (sectionStart === -1) {
  throw new Error(`CHANGELOG.md is missing a "${headerPattern}" release entry`);
}
const nextSection = rootChangelog.indexOf("\n## [", sectionStart + headerPattern.length);
const releaseSection =
  nextSection === -1
    ? rootChangelog.slice(sectionStart)
    : rootChangelog.slice(sectionStart, nextSection);
if (!releaseSection.includes("### Upgrade Instructions")) {
  throw new Error(
    `CHANGELOG.md entry "${headerPattern}" must include a "### Upgrade Instructions" section`,
  );
}
await copyFile(rootChangelogPath, join(REPO_ROOT, "packages", "keystonedb", "CHANGELOG.md"));
console.log(`[keystonedb] verified CHANGELOG.md + Upgrade Instructions for v${releaseVersion}`);

// 2. Compile all publishable packages cleanly via `tsc -b`.
console.log(`[keystonedb] compiling ${manifests.length} packages via tsc -b...`);
const buildRes = runCapture(
  [join(REPO_ROOT, "node_modules/.bin/tsc"), "-b", "tsconfig.build.json"],
  REPO_ROOT,
);
if (buildRes.exitCode !== 0) {
  console.error(buildRes.stdout);
  console.error(buildRes.stderr);
  throw new Error(`tsc -b failed with exit code ${buildRes.exitCode}`);
}
await chmod(join(REPO_ROOT, "packages", "keystonedb", "dist", "bin.js"), 0o755);

// 3. Publish in topological order.
const packTempDir = await mkdtemp(join(tmpdir(), "keystonedb-pack-"));
try {
  for (const { pkgDir, name, version } of manifests) {
    if (!dryRun && (await isAlreadyPublished(name, version))) {
      console.log(`[skip] ${name}@${version} already on npm`);
      continue;
    }

    if (useProvenance || dryRun) {
      // Pack with Bun first so `workspace:*` is rewritten to concrete versions in the tarball.
      const packRes = runCapture(
        ["bun", "pm", "pack", "--destination", packTempDir, "--quiet"],
        pkgDir,
      );
      if (packRes.exitCode !== 0) {
        console.error(packRes.stdout);
        console.error(packRes.stderr);
        throw new Error(`bun pm pack failed for ${name}@${version}`);
      }
      const tarball = extractTarballPath(packRes.stdout, packTempDir);

      // Guard: verify the packed tarball's package.json contains zero `workspace:` protocols.
      const pkgJsonCheck = runCapture(["tar", "-xOzf", tarball, "package/package.json"], REPO_ROOT);
      if (pkgJsonCheck.exitCode !== 0 || pkgJsonCheck.stdout.includes("workspace:")) {
        throw new Error(`Packed tarball for ${name}@${version} still contains workspace: protocol`);
      }

      const cmd = [
        "npm",
        "publish",
        "--access",
        "public",
        ...(useProvenance && !dryRun ? ["--provenance"] : []),
        ...(dryRun ? ["--dry-run"] : []),
        ...extraArgs,
        tarball,
      ];
      console.log(`[${dryRun ? "dry-run" : "publish+provenance"}] ${name}@${version}`);
      const proc = Bun.spawnSync(cmd, {
        cwd: REPO_ROOT,
        stdio: ["inherit", "inherit", "inherit"],
      });
      if (proc.exitCode !== 0) {
        throw new Error(`npm publish failed for ${name}@${version} (exit ${proc.exitCode})`);
      }
    } else {
      const cmd = ["bun", "publish", "--access", "public", ...extraArgs];
      console.log(`[publish] ${name}@${version}`);
      const proc = Bun.spawnSync(cmd, {
        cwd: pkgDir,
        stdio: ["inherit", "inherit", "inherit"],
      });
      if (proc.exitCode !== 0) {
        throw new Error(`bun publish failed for ${name}@${version} (exit ${proc.exitCode})`);
      }
    }
  }
} finally {
  await rm(packTempDir, { recursive: true, force: true });
}

console.log(
  `[keystonedb] ${dryRun ? "dry-run complete" : `published all ${manifests.length} packages`}!`,
);
