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
  ENTRANCE_MS,
  entrancePose,
  LOCKED,
  SPLIT_CYCLE_MS,
  splitPulsePose,
} from "../src/keystone-mark.ts";
import { WALKTHROUGHS } from "../src/walkthroughs/data.ts";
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

  test("every interactive architecture walkthrough has valid nodes, edges, and line ranges", () => {
    const models = Object.values(WALKTHROUGHS);
    expect(models.length).toBe(4);
    for (const model of models) {
      const nodeIds = new Set(model.nodes.map((n) => n.id));
      const edgeIds = new Set(model.edges.map((e) => e.id));
      const totalLines = model.sourceCode.split("\n").length;

      for (const edge of model.edges) {
        expect(nodeIds.has(edge.from)).toBe(true);
        expect(nodeIds.has(edge.to)).toBe(true);
      }

      expect(model.scenarios.length).toBeGreaterThan(0);
      for (const scenario of model.scenarios) {
        expect(scenario.steps.length).toBeGreaterThan(0);
        for (const step of scenario.steps) {
          for (const nid of step.activeNodes) expect(nodeIds.has(nid)).toBe(true);
          for (const eid of step.activeEdges) expect(edgeIds.has(eid)).toBe(true);
          expect(step.lines[0]).toBeGreaterThanOrEqual(1);
          expect(step.lines[1]).toBeGreaterThanOrEqual(step.lines[0]);
          expect(step.lines[1]).toBeLessThanOrEqual(totalLines);
          expect(step.durable.length).toBeGreaterThan(0);
          expect(step.volatile.length).toBeGreaterThan(0);
        }
      }
    }
  });

  test("keystone mark animation settles cleanly to LOCKED pose", () => {
    expect(entrancePose(ENTRANCE_MS)).toEqual(LOCKED);
    expect(splitPulsePose(SPLIT_CYCLE_MS)).toEqual(LOCKED);
    expect(entrancePose(0).dropY).toBeLessThan(0);
  });
});
