import clientSource from '../../../../packages/client/src/client.ts?raw';
import routerCoreSource from '../../../../packages/server/src/router-core.ts?raw';
import {
  sourceExcerpt,
  sourceFocus,
  validateWalkthrough,
  type ArchitectureWalkthrough,
} from '../lib/architecture.ts';

const clientFile = 'packages/client/src/client.ts';
const routerFile = 'packages/server/src/router-core.ts';

const clientGet = sourceExcerpt(
  clientSource,
  clientFile,
  'client-get',
  'KeystoneClient.get()',
  '  async get(key: TupleKey | OrderedTerm): Promise<GetResult> {',
  '    throw new KeystoneMaxHopsExceededError("get", this.maxHops);\n  }'
);

const nextAfterMoved = sourceExcerpt(
  clientSource,
  clientFile,
  'next-moved',
  'MOVED healing & coalesced router refresh',
  '  private async nextShardAfterMoved(',
  '    return { shardId: rightShardId, refreshed: alreadyRefreshed };\n  }'
);

const routerSnapshot = sourceExcerpt(
  routerCoreSource,
  routerFile,
  'router-snapshot',
  'KeystoneRouterCore.snapshot()',
  '  // Return all route entries in ascending split_key order for isolate cache warming.',
  '  }'
);

export const walkthrough = validateWalkthrough({
  id: 'routing',
  title: 'Request routing & stale-cache recovery',
  summary:
    'Warm requests resolve the owning shard in Worker isolate memory and complete in one RPC. When a shard splits in the background, stale isolates follow a MOVED hint and heal their local cache without routing traffic through a central proxy.',
  diagram: {
    canvas: { width: 1000, height: 880 },
    direction: 'down',
    routing: 'auto',
    flows: {
      fast: { label: 'warm 1-RPC read', color: 'blue' },
      moved: { label: 'MOVED redirect & heal', color: 'orange' },
      refresh: { label: 'coalesced router snapshot', color: 'green' },
    },
    nodes: {
      worker: {
        rank: 0,
        row: 1,
        label: 'Caller Worker',
        sublabel: 'KeystoneClient',
        size: [240, 72],
        icon: 'workers',
        tone: 'external',
      },
      cache: {
        rank: 1,
        row: 0,
        label: 'IsolateRouteCache',
        sublabel: 'in-memory LRU',
        size: [260, 72],
        icon: 'shield',
      },
      left: {
        rank: 1,
        row: 1,
        label: 'Left Shard (s0)',
        sublabel: 'owns [-inf, "m")',
        size: [240, 72],
        icon: 'durable-objects',
      },
      router: {
        rank: 1,
        row: 2,
        label: 'KeystoneRouterDO',
        sublabel: 'monotonic routes',
        size: [260, 72],
        icon: 'database',
      },
      right: {
        rank: 2,
        row: 1,
        label: 'Right Shard (s1)',
        sublabel: 'owns ["m", +inf)',
        size: [240, 72],
        icon: 'durable-objects',
      },
    },
    edges: [
      { from: 'worker', to: 'cache', label: 'lookup / learn', flow: 'fast', both: true },
      { from: 'worker', to: 'left', label: 'get(key)', flow: 'fast' },
      { from: 'left', to: 'worker', label: 'MOVED(s1, "m")', flow: 'moved', back: true },
      { from: 'left', to: 'right', label: 'right-link', flow: 'moved' },
      { from: 'worker', to: 'right', label: 'retry on s1', flow: 'moved' },
      { from: 'worker', to: 'router', label: 'snapshot()', flow: 'refresh', both: true },
    ],
  },
  details: {
    worker: {
      description:
        'Your Worker calls env.KEYSTONE.open(table) and executes typed operations through KeystoneClient.',
      href: '/docs/get-started/quickstart/',
      source: 'client-get',
    },
    cache: {
      description:
        'Bounded per-isolate LRU mapping split boundaries to shard IDs. Never touches the network on warm hits.',
      href: '/docs/design/overview/',
      source: 'next-moved',
    },
    left: {
      description:
        'Authoritative SQLite Durable Object for keys strictly below "m". Keeps an immutable right-link pointer to s1.',
      href: '/docs/design/splits-and-routing/',
      source: 'client-get',
    },
    right: {
      description:
        'Sibling shard created during a live B-link split. Serves all keys >= "m" with linearizable consistency.',
      href: '/docs/design/splits-and-routing/',
      source: 'next-moved',
    },
    router: {
      description:
        'Grow-only route table and stats cache per database. Only consulted on cold starts or after two consecutive MOVED hops.',
      href: '/docs/design/overview/',
      source: 'router-snapshot',
    },
  },
  excerpts: [clientGet, nextAfterMoved, routerSnapshot],
  scenarios: [
    {
      id: 'warm-fast-path',
      title: 'Warm fast path (1 RPC)',
      description:
        'Once an isolate knows the split boundaries, point reads go directly to the owning Durable Object with zero router hops.',
      steps: [
        {
          id: 'lookup',
          title: 'Resolve the owning shard in isolate memory',
          description:
            'KeystoneClient encodes the tuple key and binary-searches IsolateRouteCache in memory. No network hop to KeystoneRouterDO happens.',
          stage: ['*', 'worker', 'cache', 'focus:cache'],
          source: sourceFocus(clientGet, 'let shardId = this.cache.lookup(term).shardId;'),
          durable: 's0 owns [-inf, "m") and s1 owns ["m", +inf) in SQLite.',
          volatile: 'IsolateRouteCache resolves the key locally to s0.',
          status: 'normal',
        },
        {
          id: 'direct-rpc',
          title: 'Read linearly from the owning Durable Object',
          description:
            'KeystoneClient sends get() directly to s0 over Workers RPC. s0 reads from its SQLite B-tree and returns the decoded JSON value.',
          stage: ['left', 'flow:fast'],
          source: sourceFocus(
            clientGet,
            'wireResult = await this.getShard(shardId).get(keyBytes, Date.now());',
            'return { found: false, value: undefined };'
          ),
          durable: 'The row is read directly from s0’s single-threaded SQLite store.',
          volatile: 'One RPC round-trip completed; KeystoneRouterDO stayed idle.',
          status: 'commit',
        },
      ],
    },
    {
      id: 'stale-cache-heals',
      title: 'Stale isolate heals after a live split',
      description:
        'When a shard splits while an isolate still holds older routes, the shard’s MOVED hint heals the cache immediately.',
      steps: [
        {
          id: 'stale-send',
          title: 'Stale isolate hits s0 for a key that moved to s1',
          description:
            'Before this isolate learns about the split at "m", it routes a lookup for ["user", "zoe"] to s0.',
          stage: ['*', 'worker', 'left', 'focus:left'],
          source: sourceFocus(clientGet, 'wireResult = await this.getShard(shardId).get(keyBytes, Date.now());'),
          durable: 's0 narrowed to [-inf, "m") with right-link -> s1; s1 holds ["user", "zoe"].',
          volatile: 'IsolateRouteCache still maps the entire range to s0.',
          status: 'normal',
        },
        {
          id: 'moved-hint',
          title: 's0 returns MOVED(s1, "m") and client learns the boundary',
          description:
            's0 checks its upper bound, sees "zoe" >= "m", and returns MOVED with its right sibling and split key. KeystoneClient inserts "m" -> s1 into IsolateRouteCache immediately.',
          stage: ['cache', 'flow:moved'],
          source: sourceFocus(nextAfterMoved, 'this.cache.learn(splitKey, rightShardId);'),
          durable: 's0’s right-link pointer is immutable once committed.',
          volatile: 'IsolateRouteCache now maps ["m", +inf) -> s1 for every future call.',
          status: 'recovery',
        },
        {
          id: 'retry-right',
          title: 'Retry directly on s1',
          description:
            'The loop retries get() on s1 and returns the linearizable value. Every subsequent request from this isolate hits s1 in 1 RPC.',
          stage: ['right', 'flow:moved'],
          source: sourceFocus(
            clientGet,
            'if (result.code === "MOVED") {',
            'continue;'
          ),
          durable: 's1 serves ["user", "zoe"] from its SQLite B-tree.',
          volatile: 'Stale isolate self-healed without blocking on any router.',
          status: 'commit',
        },
        {
          id: 'coalesced-refresh',
          title: 'Coalesced router refresh triggers after two MOVED hops',
          description:
            'If a table split several times while an isolate slept, two consecutive MOVED hops trigger one coalesced refreshFromRouter() call so concurrent requests share a single RPC.',
          stage: ['worker', 'flow:refresh'],
          source: sourceFocus(
            nextAfterMoved,
            'movedCount >= this.routerRefreshAfterMoves',
            'return { shardId: this.cache.lookup(target).shardId, refreshed: true };'
          ),
          durable: 'KeystoneRouterDO persists the monotonic union of all split boundaries.',
          volatile: 'Concurrent callers share one in-flight snapshot RPC.',
          status: 'recovery',
        },
        {
          id: 'router-serves-snapshot',
          title: 'KeystoneRouterCore serves the ordered split table',
          description:
            'KeystoneRouterCore.snapshot() returns every split boundary in ascending key order so the isolate cache jumps straight to the latest layout.',
          stage: ['router', 'flow:refresh'],
          source: sourceFocus(
            routerSnapshot,
            'SELECT split_key, shard_id FROM keystone_routes ORDER BY split_key ASC'
          ),
          durable: 'Grow-only route entries are read directly from SQLite.',
          volatile: 'IsolateRouteCache merges the full snapshot in memory.',
          status: 'commit',
        },
      ],
    },
  ],
} satisfies ArchitectureWalkthrough);
