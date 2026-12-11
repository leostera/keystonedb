import type { PutOptions, RmOptions } from "@keystonedb/client";
import {
  Keystone,
  KeystoneRouterDO,
  KeystoneShardDO,
  KeystoneTable,
  ISOLATE_CACHES,
  type KeystoneServiceEnv,
} from "@keystonedb/server";
import {
  KeystoneInvalidScanLimitError,
  KeystoneOverloadedError,
  fromWireOutboxEntry,
  Jurisdiction,
  TableName,
  VALID_JURISDICTIONS,
  type JsonValue,
  type TupleItem,
  type TupleKey,
} from "@keystonedb/shared";
import { Hono, type Context } from "hono";
import * as v from "valibot";

export { Keystone, KeystoneRouterDO, KeystoneShardDO };

interface KeystoneWorkerBindings extends KeystoneServiceEnv {
  readonly KEYSTONE_ROUTER: DurableObjectNamespace<KeystoneRouterDO>;
}

const MAX_STATS_SHARDS = 128;

const jsonValueSchema: v.GenericSchema<unknown, JsonValue> = v.lazy(() =>
  v.union([
    v.null(),
    v.boolean(),
    v.pipe(v.number(), v.finite()),
    v.string(),
    v.array(jsonValueSchema),
    v.record(v.string(), jsonValueSchema),
  ]),
);

const tupleItemSchema: v.GenericSchema<unknown, TupleItem> = v.lazy(() =>
  v.union([
    v.null(),
    v.boolean(),
    v.pipe(v.number(), v.finite()),
    v.string(),
    v.array(tupleItemSchema),
  ]),
);

const tupleKeySchema: v.GenericSchema<unknown, TupleKey> = v.array(tupleItemSchema);

const positiveFiniteNumberSchema = v.pipe(v.number(), v.finite(), v.gtValue(0));

const putOptionsSchema = v.object({
  ifAbsent: v.optional(v.literal(true)),
  expected: v.optional(jsonValueSchema),
  ttlMs: v.optional(positiveFiniteNumberSchema),
  expiresAtMs: v.optional(positiveFiniteNumberSchema),
  recordOutbox: v.optional(v.boolean()),
});

const rmOptionsSchema = v.object({
  ifExists: v.optional(v.literal(true)),
  expected: v.optional(jsonValueSchema),
  recordOutbox: v.optional(v.boolean()),
});

const putBodySchema = v.object({
  key: tupleKeySchema,
  value: jsonValueSchema,
  options: v.optional(putOptionsSchema),
  condition: v.optional(
    v.union([v.object({ ifAbsent: v.literal(true) }), v.object({ expected: jsonValueSchema })]),
  ),
  ttlMs: v.optional(positiveFiniteNumberSchema),
  expiresAtMs: v.optional(positiveFiniteNumberSchema),
});

const rmBodySchema = v.object({
  key: tupleKeySchema,
  options: v.optional(rmOptionsSchema),
  condition: v.optional(
    v.union([v.object({ ifExists: v.literal(true) }), v.object({ expected: jsonValueSchema })]),
  ),
});

const keyBodySchema = v.object({
  key: tupleKeySchema,
});

const scanDirectionSchema = v.picklist(["asc", "desc"]);

const positiveIntSchema = v.pipe(v.number(), v.integer(), v.minValue(1));

const scanBodySchema = v.union([
  v.object({
    cursor: v.pipe(v.string(), v.minLength(1)),
    limit: v.optional(positiveIntSchema),
    direction: v.optional(scanDirectionSchema),
  }),
  v.object({
    prefix: tupleKeySchema,
    limit: v.optional(positiveIntSchema),
    direction: v.optional(scanDirectionSchema),
  }),
]);

const splitBodySchema = v.object({
  shardId: v.optional(v.pipe(v.string(), v.minLength(1))),
});

const statsBodySchema = v.object({
  live: v.optional(v.boolean()),
});

const countBodySchema = v.object({
  prefix: tupleKeySchema,
});

const outboxReadBodySchema = v.object({
  shardId: v.pipe(v.string(), v.minLength(1)),
  limit: v.optional(positiveIntSchema),
});

const outboxAckBodySchema = v.object({
  shardId: v.pipe(v.string(), v.minLength(1)),
  seqs: v.array(v.pipe(v.number(), v.integer(), v.minValue(0))),
});

type AppContext = Context<{ Bindings: KeystoneWorkerBindings }>;

async function parseJsonBody<TSchema extends v.GenericSchema>(
  c: AppContext,
  schema: TSchema,
  allowEmpty = false,
): Promise<
  | { readonly ok: true; readonly data: v.InferOutput<TSchema> }
  | { readonly ok: false; readonly res: Response }
> {
  let raw: unknown;
  const text = await c.req.text();
  if (text.trim() === "") {
    if (!allowEmpty) {
      return { ok: false, res: c.json({ error: "INVALID_JSON" }, 400) };
    }
    raw = {};
  } else {
    try {
      raw = JSON.parse(text);
    } catch {
      return { ok: false, res: c.json({ error: "INVALID_JSON" }, 400) };
    }
  }
  const parsed = v.safeParse(schema, raw);
  if (!parsed.success) {
    return {
      ok: false,
      res: c.json({ error: "INVALID_REQUEST", issues: parsed.issues }, 400),
    };
  }
  return { ok: true, data: parsed.output };
}

const jurisdictionQuerySchema = v.optional(v.picklist(VALID_JURISDICTIONS));

function parseJurisdictionQuery(
  c: AppContext,
):
  | { readonly ok: true; readonly jurisdiction: Jurisdiction | null }
  | { readonly ok: false; readonly res: Response } {
  const raw = c.req.query("jurisdiction");
  const parsed = v.safeParse(jurisdictionQuerySchema, raw);
  if (!parsed.success) {
    return {
      ok: false,
      res: c.json({ error: "INVALID_REQUEST", issues: parsed.issues }, 400),
    };
  }
  return {
    ok: true,
    jurisdiction: parsed.output !== undefined ? Jurisdiction.parse(parsed.output) : null,
  };
}

function openTableHandle(
  c: AppContext,
  table: string,
  jurisdiction: Jurisdiction | null,
): KeystoneTable {
  return new KeystoneTable(c.env, table, jurisdiction !== null ? { jurisdiction } : undefined);
}

const app = new Hono<{ Bindings: KeystoneWorkerBindings }>();

app.onError((err, c) => {
  if (err instanceof KeystoneOverloadedError) {
    c.header("retry-after", String(Math.max(1, Math.ceil(err.retryAfterMs / 1_000))));
    return c.json({ error: err.code, reason: err.reason, retryAfterMs: err.retryAfterMs }, 429);
  }
  if (err instanceof KeystoneInvalidScanLimitError) {
    return c.json({ error: err.code, message: err.message }, 400);
  }
  if (err instanceof RangeError) {
    const code = c.req.path.endsWith("/scan") ? "INVALID_CURSOR" : "INVALID_REQUEST";
    return c.json({ error: code, message: err.message }, 400);
  }
  throw err;
});

app.get("/health", (c) => c.json({ ok: true }));

app.post("/keystone/:table/evict-cache", (c) => {
  const j = parseJurisdictionQuery(c);
  if (!j.ok) return j.res;
  ISOLATE_CACHES.evict(
    KeystoneTable.cacheKey(TableName.parse(c.req.param("table")), j.jurisdiction),
  );
  return c.json({ ok: true });
});

app.post("/keystone/:table/stats", async (c) => {
  const j = parseJurisdictionQuery(c);
  if (!j.ok) return j.res;
  const parsed = await parseJsonBody(c, statsBodySchema, true);
  if (!parsed.ok) return parsed.res;

  const table = c.req.param("table");
  if (!parsed.data.live) {
    const handle = openTableHandle(c, table, j.jurisdiction);
    const stats = await handle.stats();
    return c.json(stats);
  }

  const shardNs =
    j.jurisdiction !== null
      ? c.env.KEYSTONE_SHARD.jurisdiction(j.jurisdiction)
      : c.env.KEYSTONE_SHARD;
  const routerNs =
    j.jurisdiction !== null
      ? c.env.KEYSTONE_ROUTER.jurisdiction(j.jurisdiction)
      : c.env.KEYSTONE_ROUTER;
  const rootId = shardNs.idFromName(KeystoneShardDO.rootName(table)).toString();
  const routerStub = routerNs.getByName(KeystoneRouterDO.nameFor(table));
  const routes = await routerStub.snapshot(table, j.jurisdiction);

  const shards: Array<{
    shardId: string;
    status: string;
    jurisdiction: string | null;
    rowCount: number;
    rightShardId: string | null;
  }> = [];
  let cursor: string | null = rootId;
  while (cursor !== null && shards.length < MAX_STATS_SHARDS) {
    const stub = shardNs.get(shardNs.idFromString(cursor));
    const info = await stub.stats(table, j.jurisdiction);
    shards.push({
      shardId: cursor,
      status: info.status,
      jurisdiction: info.jurisdiction,
      rowCount: info.rowCount,
      rightShardId: info.rightShardId,
    });
    cursor = info.rightShardId;
  }
  return c.json({ rootId, routeCount: routes.length, shards });
});

app.post("/keystone/:table/count", async (c) => {
  const j = parseJurisdictionQuery(c);
  if (!j.ok) return j.res;
  const parsed = await parseJsonBody(c, countBodySchema);
  if (!parsed.ok) return parsed.res;

  const handle = openTableHandle(c, c.req.param("table"), j.jurisdiction);
  const result = await handle.count(parsed.data.prefix);
  return c.json(result);
});

app.post("/keystone/:table/split", async (c) => {
  const j = parseJurisdictionQuery(c);
  if (!j.ok) return j.res;
  const parsed = await parseJsonBody(c, splitBodySchema, true);
  if (!parsed.ok) return parsed.res;

  const table = c.req.param("table");
  const shardNs =
    j.jurisdiction !== null
      ? c.env.KEYSTONE_SHARD.jurisdiction(j.jurisdiction)
      : c.env.KEYSTONE_SHARD;
  const shardId =
    parsed.data.shardId ?? shardNs.idFromName(KeystoneShardDO.rootName(table)).toString();
  let doId: DurableObjectId;
  try {
    doId = shardNs.idFromString(shardId);
  } catch {
    return c.json({ error: "INVALID_REQUEST", message: "Invalid shardId" }, 400);
  }
  const stub = shardNs.get(doId);
  const notice = await stub.splitNow(undefined, table);
  return c.json({
    split: notice !== null,
    rightShardId: notice?.rightShardId ?? null,
  });
});

app.post("/keystone/:table/put", async (c) => {
  const j = parseJurisdictionQuery(c);
  if (!j.ok) return j.res;
  const parsed = await parseJsonBody(c, putBodySchema);
  if (!parsed.ok) return parsed.res;

  const opts: PutOptions = {
    ...(parsed.data.condition !== undefined ? parsed.data.condition : {}),
    ...(parsed.data.ttlMs !== undefined ? { ttlMs: parsed.data.ttlMs } : {}),
    ...(parsed.data.expiresAtMs !== undefined ? { expiresAtMs: parsed.data.expiresAtMs } : {}),
    ...(parsed.data.options !== undefined ? parsed.data.options : {}),
  };
  const handle = openTableHandle(c, c.req.param("table"), j.jurisdiction);
  const result = await handle.put(
    parsed.data.key,
    parsed.data.value,
    Object.keys(opts).length > 0 ? opts : undefined,
  );
  return c.json({
    swapped: result.swapped,
    ...(result.value !== undefined ? { value: result.value } : {}),
    ...(result.previous !== undefined ? { previous: result.previous } : {}),
    ...(result.expiresAtMs !== undefined ? { expiresAtMs: result.expiresAtMs } : {}),
  });
});

app.post("/keystone/:table/get", async (c) => {
  const j = parseJurisdictionQuery(c);
  if (!j.ok) return j.res;
  const parsed = await parseJsonBody(c, keyBodySchema);
  if (!parsed.ok) return parsed.res;

  const handle = openTableHandle(c, c.req.param("table"), j.jurisdiction);
  const result = await handle.get(parsed.data.key);
  return c.json(
    result.found
      ? {
          found: true,
          value: result.value,
          ...(result.expiresAtMs !== undefined ? { expiresAtMs: result.expiresAtMs } : {}),
        }
      : { found: false },
  );
});

app.post("/keystone/:table/rm", async (c) => {
  const j = parseJurisdictionQuery(c);
  if (!j.ok) return j.res;
  const parsed = await parseJsonBody(c, rmBodySchema);
  if (!parsed.ok) return parsed.res;

  const opts: RmOptions = {
    ...(parsed.data.condition !== undefined ? parsed.data.condition : {}),
    ...(parsed.data.options !== undefined ? parsed.data.options : {}),
  };
  const handle = openTableHandle(c, c.req.param("table"), j.jurisdiction);
  const result = await handle.rm(parsed.data.key, Object.keys(opts).length > 0 ? opts : undefined);
  return c.json({
    deleted: result.deleted,
    ...(result.previous !== undefined ? { previous: result.previous } : {}),
  });
});

app.get("/keystone/:table/watch", async (c) => {
  const j = parseJurisdictionQuery(c);
  if (!j.ok) return j.res;
  const upgrade = c.req.header("Upgrade");
  if (upgrade === undefined || upgrade.toLowerCase() !== "websocket") {
    return c.json({ error: "Expected Upgrade: websocket" }, 426);
  }
  const rawPrefix = c.req.query("prefix");
  let prefix: TupleKey = [];
  if (rawPrefix !== undefined && rawPrefix.length > 0) {
    let parsedJson: unknown;
    try {
      parsedJson = JSON.parse(rawPrefix);
    } catch {
      return c.json({ error: "Invalid JSON in prefix query parameter" }, 400);
    }
    const validated = v.safeParse(tupleKeySchema, parsedJson);
    if (!validated.success) {
      return c.json({ error: "Invalid prefix tuple", issues: validated.issues }, 400);
    }
    prefix = validated.output;
  }
  const shardId = c.req.query("shardId");
  const rawAfterVersion = c.req.query("afterVersion");
  let afterVersion: number | undefined;
  if (rawAfterVersion !== undefined && rawAfterVersion.length > 0) {
    const parsedNum = Number.parseInt(rawAfterVersion, 10);
    if (!Number.isSafeInteger(parsedNum) || parsedNum < 0) {
      return c.json({ error: "Invalid afterVersion query parameter" }, 400);
    }
    afterVersion = parsedNum;
  }
  const handle = openTableHandle(c, c.req.param("table"), j.jurisdiction);
  return handle.watchSocket(prefix, {
    ...(shardId !== undefined && shardId.length > 0 ? { shardId } : {}),
    ...(afterVersion !== undefined ? { afterVersion } : {}),
  });
});

app.post("/keystone/:table/scan", async (c) => {
  const j = parseJurisdictionQuery(c);
  if (!j.ok) return j.res;
  const parsed = await parseJsonBody(c, scanBodySchema);
  if (!parsed.ok) return parsed.res;

  const handle = openTableHandle(c, c.req.param("table"), j.jurisdiction);
  const target = "cursor" in parsed.data ? parsed.data.cursor : parsed.data.prefix;
  const page = await handle.scan(target, {
    ...(parsed.data.limit !== undefined ? { limit: parsed.data.limit } : {}),
    ...(parsed.data.direction !== undefined ? { direction: parsed.data.direction } : {}),
  });
  return c.json(page);
});

app.post("/keystone/:table/shards", async (c) => {
  const j = parseJurisdictionQuery(c);
  if (!j.ok) return j.res;

  const handle = openTableHandle(c, c.req.param("table"), j.jurisdiction);
  const shards = await handle.listShards();
  return c.json({ shards });
});

app.post("/keystone/:table/outbox/enable", async (c) => {
  const j = parseJurisdictionQuery(c);
  if (!j.ok) return j.res;

  const handle = openTableHandle(c, c.req.param("table"), j.jurisdiction);
  await handle.enableOutbox();
  return c.json({ ok: true });
});

app.post("/keystone/:table/outbox/read", async (c) => {
  const j = parseJurisdictionQuery(c);
  if (!j.ok) return j.res;
  const parsed = await parseJsonBody(c, outboxReadBodySchema);
  if (!parsed.ok) return parsed.res;

  const handle = openTableHandle(c, c.req.param("table"), j.jurisdiction);
  const raw = await handle.readOutbox(parsed.data.shardId, parsed.data.limit);
  const entries = raw.map((entry) => {
    const decoded = fromWireOutboxEntry(entry);
    return {
      seq: decoded.seq,
      key: decoded.key.decode(),
      op: decoded.op,
      version: decoded.version,
      value: decoded.value !== null ? decoded.value.decode() : null,
    };
  });
  return c.json({ entries });
});

app.post("/keystone/:table/outbox/ack", async (c) => {
  const j = parseJurisdictionQuery(c);
  if (!j.ok) return j.res;
  const parsed = await parseJsonBody(c, outboxAckBodySchema);
  if (!parsed.ok) return parsed.res;

  const handle = openTableHandle(c, c.req.param("table"), j.jurisdiction);
  const acked = await handle.ackOutbox(parsed.data.shardId, parsed.data.seqs);
  return c.json({ acked });
});

// Deployable KEYSTONE Worker:
// - Service binding RPC: `using users = env.KEYSTONE.open("users"); await users.put(...)`
// - HTTP API via Hono + Valibot validation
export default class KeystoneWorker extends Keystone<KeystoneWorkerBindings> {
  override fetch(request: Request): Response | Promise<Response> {
    return app.fetch(request, this.env, this.ctx);
  }
}
