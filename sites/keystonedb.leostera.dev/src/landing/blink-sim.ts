export interface SimShard {
  readonly id: string;
  readonly lo: string;
  readonly hi: string | null;
  readonly keys: readonly string[];
  readonly rightLink: string | null;
  readonly splitFlash: boolean;
}

export interface SimRouteEntry {
  readonly splitKey: string;
  readonly shardId: string;
}

export interface SimLogEntry {
  readonly kind: "write" | "split" | "moved" | "read";
  readonly text: string;
}

export interface BlinkSimState {
  readonly shards: readonly SimShard[];
  readonly router: readonly SimRouteEntry[];
  readonly isolateCache: readonly SimRouteEntry[];
  readonly nextShardSeq: number;
  readonly keyCursor: number;
  readonly totalWrites: number;
  readonly lostWrites: number;
  readonly lastEvent: SimLogEntry;
}

const KEY_POOL = [
  "a/01",
  "b/14",
  "d/08",
  "f/22",
  "h/03",
  "k/19",
  "m/07",
  "p/11",
  "r/29",
  "t/04",
  "v/16",
  "x/09",
  "z/02",
  "c/12",
  "e/25",
  "g/18",
  "j/05",
  "n/21",
  "q/13",
  "u/30",
] as const;

export function createInitialBlinkSim(): BlinkSimState {
  return {
    shards: [
      {
        id: "shard-0",
        lo: "",
        hi: null,
        keys: ["a/01", "f/22", "m/07", "t/04"],
        rightLink: null,
        splitFlash: false,
      },
    ],
    router: [{ splitKey: "", shardId: "shard-0" }],
    isolateCache: [{ splitKey: "", shardId: "shard-0" }],
    nextShardSeq: 1,
    keyCursor: 4,
    totalWrites: 4,
    lostWrites: 0,
    lastEvent: {
      kind: "write",
      text: "Root shard-0 owns [−∞, +∞) with 4 ordered tuple keys.",
    },
  };
}

function lookupRoute(routes: readonly SimRouteEntry[], key: string): string {
  let chosen = routes[0]?.shardId ?? "shard-0";
  for (const r of routes) {
    if (r.splitKey <= key) {
      chosen = r.shardId;
    } else {
      break;
    }
  }
  return chosen;
}

export function insertHotBatch(state: BlinkSimState): BlinkSimState {
  const toAdd: string[] = [];
  let cursor = state.keyCursor;
  for (let i = 0; i < 3; i += 1) {
    const candidate = KEY_POOL[cursor % KEY_POOL.length] ?? `k/${cursor}`;
    const suffix = cursor >= KEY_POOL.length ? `-${Math.floor(cursor / KEY_POOL.length)}` : "";
    toAdd.push(`${candidate}${suffix}`);
    cursor += 1;
  }

  const shards = state.shards.map((s) => ({ ...s, splitFlash: false }));
  for (const key of toAdd) {
    const targetId = lookupRoute(state.router, key);
    const idx = shards.findIndex((s) => s.id === targetId);
    if (idx === -1) continue;
    const shard = shards[idx]!;
    if (!shard.keys.includes(key)) {
      shards[idx] = { ...shard, keys: [...shard.keys, key].sort() };
    }
  }

  return {
    ...state,
    shards,
    keyCursor: cursor,
    totalWrites: state.totalWrites + toAdd.length,
    lastEvent: {
      kind: "write",
      text: `put(${toAdd.join(", ")}) committed atomically on the owning Durable Object.`,
    },
  };
}

export function triggerBlinkSplit(state: BlinkSimState): BlinkSimState {
  // Pick the fullest shard with at least 2 keys
  let hottestIdx = -1;
  let maxKeys = 1;
  for (let i = 0; i < state.shards.length; i += 1) {
    const count = state.shards[i]!.keys.length;
    if (count > maxKeys) {
      maxKeys = count;
      hottestIdx = i;
    }
  }

  if (hottestIdx === -1 || state.shards.length >= 6) {
    return {
      ...state,
      shards: state.shards.map((s) => ({ ...s, splitFlash: false })),
      lastEvent: {
        kind: "split",
        text:
          state.shards.length >= 6
            ? "6 live shards shown — click Stale MOVED read or Reset to replay."
            : "Insert more keys first so a shard has at least 2 keys to split.",
      },
    };
  }

  const left = state.shards[hottestIdx]!;
  const midIdx = Math.floor(left.keys.length / 2);
  const splitKey = left.keys[midIdx]!;
  const leftKeys = left.keys.slice(0, midIdx);
  const rightKeys = left.keys.slice(midIdx);
  const rightId = `shard-${state.nextShardSeq}`;

  const updatedLeft: SimShard = {
    ...left,
    hi: splitKey,
    keys: leftKeys,
    rightLink: rightId,
    splitFlash: true,
  };
  const newRight: SimShard = {
    id: rightId,
    lo: splitKey,
    hi: left.hi,
    keys: rightKeys,
    rightLink: left.rightLink,
    splitFlash: true,
  };

  const nextShards = [
    ...state.shards.slice(0, hottestIdx).map((s) => ({ ...s, splitFlash: false })),
    updatedLeft,
    newRight,
    ...state.shards.slice(hottestIdx + 1).map((s) => ({ ...s, splitFlash: false })),
  ];

  // Router learns monotonically; isolateCache intentionally stays STALE to demonstrate MOVED healing!
  const nextRouter = [...state.router, { splitKey, shardId: rightId }].sort((a, b) =>
    a.splitKey < b.splitKey ? -1 : a.splitKey > b.splitKey ? 1 : 0,
  );

  return {
    ...state,
    shards: nextShards,
    router: nextRouter,
    nextShardSeq: state.nextShardSeq + 1,
    lastEvent: {
      kind: "split",
      text: `B-link split ${left.id} at "${splitKey}" → ${rightId}. Reads stayed live; router updated monotonically.`,
    },
  };
}

export function simulateStaleRead(state: BlinkSimState): BlinkSimState {
  if (state.shards.length === 1) {
    return {
      ...state,
      lastEvent: {
        kind: "read",
        text: "Split a shard first, then watch a stale isolate self-heal via a MOVED hint.",
      },
    };
  }

  // Pick a key on the rightmost shard
  const targetShard = state.shards[state.shards.length - 1]!;
  const key = targetShard.keys[0] ?? targetShard.lo;
  const cachedShardId = lookupRoute(state.isolateCache, key);
  const actualShardId = lookupRoute(state.router, key);

  if (cachedShardId === actualShardId) {
    return {
      ...state,
      shards: state.shards.map((s) => ({ ...s, splitFlash: s.id === actualShardId })),
      lastEvent: {
        kind: "read",
        text: `get("${key}") routed directly to ${actualShardId} in 1 hop (warm isolate LRU cache).`,
      },
    };
  }

  // Follow Lehman-Yao right-link from stale shard to actual shard and heal isolate cache!
  const hops: string[] = [cachedShardId];
  let curr = state.shards.find((s) => s.id === cachedShardId);
  while (curr && curr.hi !== null && key >= curr.hi && curr.rightLink !== null) {
    hops.push(curr.rightLink);
    curr = state.shards.find((s) => s.id === curr!.rightLink);
  }

  return {
    ...state,
    shards: state.shards.map((s) => ({ ...s, splitFlash: hops.includes(s.id) })),
    isolateCache: state.router,
    lastEvent: {
      kind: "moved",
      text: `Stale isolate hit ${cachedShardId} → MOVED (${hops.join(" → ")}) → found "${key}" & healed isolate cache.`,
    },
  };
}

export function formatRange(lo: string, hi: string | null): string {
  const left = lo === "" ? "−∞" : `"${lo}"`;
  const right = hi === null ? "+∞" : `"${hi}"`;
  return `[${left}, ${right})`;
}
