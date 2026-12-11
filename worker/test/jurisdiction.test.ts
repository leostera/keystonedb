import { KeystoneRouterDO, KeystoneShardDO } from "@keystonedb/server";
import { encodeTuple } from "@keystonedb/shared";
import { env, runInDurableObject, SELF } from "cloudflare:test";
import { expect, it } from "vite-plus/test";

it("persists jurisdiction in workerd SQLite across initRoot and split copy, rejects bad query params, and fails closed on local workerd jurisdiction()", async () => {
  const table = "acct-jurisdiction-workerd";

  // Invalid jurisdiction query param is rejected cleanly with 400 by Valibot.
  const badRes = await SELF.fetch(`https://keystone.test/keystone/${table}/get?jurisdiction=mars`, {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({ key: ["repo", "eu-0"] }),
  });
  expect(badRes.status).toBe(400);

  // Opening a jurisdiction-scoped table must fail closed (never silently fall back to global namespace).
  await expect(Promise.resolve(env.KEYSTONE!.open(table, { jurisdiction: "eu" }))).rejects.toThrow(
    /jurisdiction/i,
  );

  // Verify real workerd SQLite migration (`keystone_shard_0005_jurisdiction`) persists jurisdiction on root shard.
  const rootStub = env.KEYSTONE_SHARD.getByName(KeystoneShardDO.rootName(table));
  await runInDurableObject(rootStub, async (instance) => {
    const shard = instance as KeystoneShardDO;
    shard.initRoot(table, "eu");
    const s = shard.stats(table);
    expect(s.jurisdiction).toBe("eu");
    expect(s.status).toBe("active");
  });

  // Verify applySplitCopy persists jurisdiction on a child shard in real workerd SQLite.
  const childStub = env.KEYSTONE_SHARD.get(env.KEYSTONE_SHARD.newUniqueId());
  await runInDurableObject(childStub, async (instance) => {
    const child = instance as KeystoneShardDO;
    const res = await child.applySplitCopy(
      {
        lo: encodeTuple(["repo", "m"]),
        hi: null,
        rightShardId: null,
        entries: [],
        jurisdiction: "eu",
      },
      table,
    );
    expect(res).toMatchObject({ applied: true, matches: true });
    expect(child.stats(table).jurisdiction).toBe("eu");
  });

  // Verify KeystoneRouterDO migration (`keystone_router_0004_jurisdiction`) persists jurisdiction column cleanly.
  const routerStub = env.KEYSTONE_ROUTER.getByName(KeystoneRouterDO.nameFor(table));
  await runInDurableObject(routerStub, async (_instance, state) => {
    const cols = state.storage.sql
      .exec<{ name: string }>("PRAGMA table_info(keystone_router_meta)")
      .toArray()
      .map((r) => r.name);
    expect(cols).toContain("jurisdiction");
  });
});
