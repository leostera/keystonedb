import { describe, expect, test } from "bun:test";
import {
  CODE_SNIPPETS,
  CONCURRENCY_LEVELS,
  formatMs,
  formatRps,
  INSTALL_COMMAND,
  READ_POLICIES,
} from "../src/benchmarks.ts";
import {
  createInitialBlinkSim,
  formatRange,
  insertHotBatch,
  simulateStaleRead,
  triggerBlinkSplit,
} from "../src/blink-sim.ts";
import { ENTRANCE_MS, entrancePose, LOCKED, SPLIT_CYCLE_MS, splitPulsePose } from "../src/keystone-mark.ts";
import app, { onboarding } from "../src/worker.ts";

describe("keystonedb.leostera.dev worker", () => {
  test("serves /llms.txt with onboarding instructions and cache headers", async () => {
    const res = await app.request("https://keystonedb.leostera.dev/llms.txt", undefined, {
      ASSETS: { fetch: async () => new Response("asset", { status: 200 }) },
    });
    expect(res.status).toBe(200);
    expect(res.headers.get("cache-control")).toBe("public, max-age=300");
    expect(res.headers.get("x-content-type-options")).toBe("nosniff");
    const body = await res.text();
    expect(body).toBe(onboarding);
    expect(body).toContain("bun add keystonedb");
    expect(body).toContain("KeystoneShardDO");
    expect(body).toContain("env.KEYSTONE.open");
  });

  test("falls through to ASSETS for non-/llms.txt paths", async () => {
    const res = await app.request("https://keystonedb.leostera.dev/", undefined, {
      ASSETS: { fetch: async () => new Response("<html>ok</html>", { status: 200 }) },
    });
    expect(res.status).toBe(200);
    expect(await res.text()).toBe("<html>ok</html>");
  });

  test("benchmark dataset and snippets are well-formed", () => {
    expect(INSTALL_COMMAND).toBe("bun add keystonedb");

    expect(READ_POLICIES.length).toBe(5);
    for (const policy of READ_POLICIES) {
      let hasAnyPoint = false;
      for (const c of CONCURRENCY_LEVELS) {
        const pt = policy.points[c];
        if (!pt) continue;
        hasAnyPoint = true;
        expect(pt.rps).toBeGreaterThan(0);
        expect(pt.p50Ms).toBeGreaterThan(0);
        expect(pt.p99Ms).toBeGreaterThanOrEqual(pt.p50Ms);
        expect(formatRps(pt.rps).length).toBeGreaterThan(0);
        expect(formatMs(pt.p50Ms)).toMatch(/(ms|s)$/);
      }
      expect(hasAnyPoint).toBe(true);
    }

    expect(CODE_SNIPPETS.length).toBe(4);
    for (const snippet of CODE_SNIPPETS) {
      expect(snippet.code.length).toBeGreaterThan(40);
    }
  });

  test("B-link simulator preserves key partition invariants and zero lost writes across splits", () => {
    let sim = createInitialBlinkSim();
    expect(sim.shards.length).toBe(1);
    expect(sim.lostWrites).toBe(0);

    sim = insertHotBatch(sim);
    sim = triggerBlinkSplit(sim);
    expect(sim.shards.length).toBe(2);
    expect(sim.shards[0]!.rightLink).toBe(sim.shards[1]!.id);
    expect(sim.shards[0]!.hi).toBe(sim.shards[1]!.lo);
    expect(sim.isolateCache.length).toBeLessThan(sim.router.length);

    // Every key in left < splitKey <= every key in right
    const splitKey = sim.shards[0]!.hi!;
    for (const k of sim.shards[0]!.keys) expect(k < splitKey).toBe(true);
    for (const k of sim.shards[1]!.keys) expect(k >= splitKey).toBe(true);

    // Stale isolate read chases MOVED and heals cache
    sim = simulateStaleRead(sim);
    expect(sim.lastEvent.kind).toBe("moved");
    expect(sim.isolateCache.length).toBe(sim.router.length);
    expect(formatRange("", "m/07")).toBe('[−∞, "m/07")');
  });

  test("keystone mark animation settles cleanly to LOCKED pose", () => {
    expect(entrancePose(ENTRANCE_MS)).toEqual(LOCKED);
    expect(splitPulsePose(SPLIT_CYCLE_MS)).toEqual(LOCKED);
    expect(entrancePose(0).dropY).toBeLessThan(0);
  });
});
