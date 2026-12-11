// `keystonedb create <directory>`: scaffolds a tiny, self-contained KeystoneDB Worker
// that deploys to your own Cloudflare account. Apps bind to it directly by Worker name.

import { existsSync, mkdirSync, readdirSync, readFileSync, statSync, writeFileSync } from "node:fs";
import { basename, join, relative, resolve } from "node:path";

const TOOLING = {
  "@cloudflare/vite-plugin": "^2.0.0-rc.0",
  cf: "^1.0.0-rc.8",
  vite: "^8.0.0",
} as const;

const WORKER_NAME = /^[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?$/;

export interface CreateInstanceOptions {
  readonly directory: string;
  readonly name?: string;
}

export interface CreatedInstance {
  readonly directory: string;
  readonly name: string;
  readonly files: readonly string[];
}

export function packageVersion(): string {
  const raw: unknown = JSON.parse(
    readFileSync(new URL("../package.json", import.meta.url), "utf8"),
  );
  if (
    typeof raw !== "object" ||
    raw === null ||
    !("version" in raw) ||
    typeof raw.version !== "string"
  ) {
    throw new Error("package.json is missing a string version");
  }
  return raw.version;
}

/** Derives a Cloudflare Worker name from a directory path: `my_db` -> `my-db`. */
export function workerNameFor(directory: string): string {
  return basename(resolve(directory))
    .toLowerCase()
    .replace(/[^a-z0-9]+/g, "-")
    .replace(/^-+|-+$/g, "");
}

export function templates(name: string, version: string): Readonly<Record<string, string>> {
  return {
    "package.json": `${JSON.stringify(
      {
        name,
        private: true,
        type: "module",
        scripts: {
          dev: "cf dev",
          build: "cf build",
          deploy: "cf deploy",
          types: "cf workers types",
        },
        dependencies: {
          keystonedb: `^${version}`,
        },
        devDependencies: TOOLING,
      },
      null,
      2,
    )}\n`,

    "index.ts": `// This Worker is your self-hosted KeystoneDB instance.
// Your apps bind to it over Workers RPC; its SQLite Durable Objects hold your tables.
// Upgrades are a package bump + \`bun run deploy\`, with no changes here.
export {
  Keystone,
  KeystoneOutboxDrainerDO,
  KeystoneRouterDO,
  KeystoneShardDO,
} from "keystonedb/server";
export { Keystone as default } from "keystonedb/server";
`,

    "cloudflare.config.ts": `import { defineConfig } from "cf/config";
import { keystone } from "keystonedb/cloudflare";
import * as entrypoint from "./index.ts" with { type: "cf-worker" };

export default defineConfig({
  worker: keystone({
    // Apps bind to this Worker name. It owns the SQLite Durable Objects for every table:
    // never rename it once there is data, or the instance starts empty.
    name: ${JSON.stringify(name)},
    entrypoint,
  }),
});
`,

    "vite.config.ts": `import { cloudflare } from "@cloudflare/vite-plugin";
import { defineConfig } from "vite";

export default defineConfig({
  plugins: [cloudflare()],
});
`,

    "tsconfig.json": `${JSON.stringify(
      {
        compilerOptions: {
          target: "ES2024",
          module: "ESNext",
          moduleResolution: "Bundler",
          allowImportingTsExtensions: true,
          strict: true,
          noEmit: true,
          skipLibCheck: true,
          types: [],
        },
        include: ["*.ts", ".cloudflare/types/**/*.d.ts"],
      },
      null,
      2,
    )}\n`,

    ".gitignore": "node_modules/\n.cloudflare/\n.wrangler/\n",

    "README.md": `# ${name}

A self-hosted [KeystoneDB](https://keystonedb.leostera.dev) instance running in your own Cloudflare account.
No public URL is exposed (\`workersDev: false\`, \`previewUrls: false\`) — only Workers in your account bound to \`${name}\` can reach it over Workers RPC.

## Deploy

\`\`\`sh
bun install
bun run deploy
\`\`\`

The first deploy provisions the \`${name}\` Worker and its three SQLite-backed Durable Object classes (\`KeystoneShardDO\`, \`KeystoneRouterDO\`, \`KeystoneOutboxDrainerDO\`).

## Bind from any Worker

In your application's \`cloudflare.config.ts\`:

\`\`\`ts
import { bindings, defineConfig } from "cf/config";

export default defineConfig({
  worker: {
    name: "my-app",
    entrypoint,
    compatibilityDate: "2026-12-07",
    env: {
      KEYSTONE: bindings.worker({ worker: "${name}" }),
    },
  },
});
\`\`\`

Then open isolated databases, acquire TTL leases, and subscribe to live updates:

\`\`\`ts
using db = env.KEYSTONE.open("acme-corp", { jurisdiction: "eu" });

await db.put(
  ["lease", "leader"],
  { node: "eu-1" },
  { ifAbsent: true, ttlMs: 30_000 },
);

await using stream = await db.subscribe(["config", "prod"]);
for await (const event of stream) {
  console.log(event.type, event.key, event.value);
}
\`\`\`

## Local development

Run the KeystoneDB instance inside your app's own \`cf dev\` session via \`devInstance\`:

\`\`\`ts
// vite.config.ts
import { cloudflare } from "@cloudflare/vite-plugin";
import { devInstance } from "keystonedb/cloudflare";
import { defineConfig } from "vite";

export default defineConfig({
  plugins: [
    cloudflare({
      auxiliaryWorkers: [devInstance({ name: "${name}" })],
    }),
  ],
});
\`\`\`

## Upgrade

\`\`\`sh
bun add keystonedb@latest
bun run deploy
\`\`\`

> Never change the Worker name (\`${name}\`) once there is data — it owns the Durable Objects for every table.
`,
  };
}

export function createInstance(options: CreateInstanceOptions): CreatedInstance {
  const directory = resolve(options.directory);
  const name = options.name ?? workerNameFor(directory);
  if (!WORKER_NAME.test(name)) {
    throw new RangeError(
      `${JSON.stringify(name)} is not a usable Worker name: use 1 to 63 lowercase letters, digits, and hyphens (--name)`,
    );
  }
  if (
    existsSync(directory) &&
    (!statSync(directory).isDirectory() || readdirSync(directory).length > 0)
  ) {
    throw new RangeError(`${directory} already exists and is not an empty directory`);
  }
  const files = templates(name, packageVersion());
  mkdirSync(directory, { recursive: true });
  for (const [file, contents] of Object.entries(files)) {
    writeFileSync(join(directory, file), contents);
  }
  return { directory, name, files: Object.keys(files) };
}

const USAGE = `Usage: keystonedb create <directory> [--name <worker-name>]

Creates a self-contained KeystoneDB Worker project you deploy to your own Cloudflare
account and bind directly from your Workers. The Worker's name defaults to the
directory name in lowercase letters, digits, and hyphens.`;

function detectPackageManager(userAgent: string): { install: string; run: string } {
  if (userAgent.startsWith("pnpm/")) return { install: "pnpm install", run: "pnpm run" };
  if (userAgent.startsWith("yarn/")) return { install: "yarn", run: "yarn" };
  if (userAgent.startsWith("npm/")) return { install: "npm install", run: "npm run" };
  return { install: "bun install", run: "bun run" };
}

export function main(
  argv: readonly string[],
  userAgent = process.env["npm_config_user_agent"] ?? "",
): number {
  const [command, ...rest] = argv;
  if (command === undefined || command === "-h" || command === "--help") {
    process.stdout.write(`${USAGE}\n`);
    return command === undefined ? 2 : 0;
  }
  if (command === "-v" || command === "--version") {
    process.stdout.write(`${packageVersion()}\n`);
    return 0;
  }
  if (command !== "create") {
    process.stderr.write(`Unknown command ${JSON.stringify(command)}.\n\n${USAGE}\n`);
    return 2;
  }

  let directory: string | undefined;
  let name: string | undefined;
  for (let i = 0; i < rest.length; i += 1) {
    const arg = rest[i];
    if (arg === undefined) continue;
    if (arg === "-h" || arg === "--help") {
      process.stdout.write(`${USAGE}\n`);
      return 0;
    }
    if (arg === "--name") {
      const next = rest[i + 1];
      if (next === undefined || next.startsWith("-")) {
        process.stderr.write(`Missing value for --name.\n\n${USAGE}\n`);
        return 2;
      }
      name = next;
      i += 1;
      continue;
    }
    if (arg.startsWith("--name=")) {
      name = arg.slice("--name=".length);
      continue;
    }
    if (arg.startsWith("-")) {
      process.stderr.write(`Unknown flag ${JSON.stringify(arg)}.\n\n${USAGE}\n`);
      return 2;
    }
    if (directory !== undefined) {
      process.stderr.write(`Unexpected argument ${JSON.stringify(arg)}.\n\n${USAGE}\n`);
      return 2;
    }
    directory = arg;
  }

  if (directory === undefined) {
    process.stderr.write(`Missing <directory> argument.\n\n${USAGE}\n`);
    return 2;
  }

  try {
    const created = createInstance({
      directory,
      ...(name !== undefined ? { name } : {}),
    });
    const rel = relative(process.cwd(), created.directory) || ".";
    const pm = detectPackageManager(userAgent);
    process.stdout.write(
      `Created KeystoneDB instance ${created.name} in ${rel}/\n\n` +
        `Next steps:\n` +
        `  cd ${rel}\n` +
        `  ${pm.install}\n` +
        `  ${pm.run} deploy\n\n` +
        `Then bind it from any Worker's cloudflare.config.ts:\n` +
        `  KEYSTONE: bindings.worker({ worker: ${JSON.stringify(created.name)} })\n`,
    );
    return 0;
  } catch (err) {
    const message = err instanceof Error ? err.message : String(err);
    process.stderr.write(`Error: ${message}\n`);
    return 1;
  }
}
