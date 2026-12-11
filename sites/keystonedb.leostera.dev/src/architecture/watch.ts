import watchHubSource from '../../../../packages/server/src/watch-hub.ts?raw';
import clientWatchSource from '../../../../packages/client/src/watch.ts?raw';
import {
  sourceExcerpt,
  sourceFocus,
  validateWalkthrough,
  type ArchitectureWalkthrough,
} from '../lib/architecture.ts';

const watchHubFile = 'packages/server/src/watch-hub.ts';
const clientWatchFile = 'packages/client/src/watch.ts';

const broadcastEvent = sourceExcerpt(
  watchHubSource,
  watchHubFile,
  'watch-hub-broadcast',
  'ShardWatchHub.broadcastEvent()',
  '  broadcastEvent(entry: WatchLogEntry): void {',
  '  }'
);

const ensureHydrated = sourceExcerpt(
  watchHubSource,
  watchHubFile,
  'watch-hub-hydrate',
  'ShardWatchHub.ensureHydrated()',
  '  private ensureHydrated(): void {',
  '  }'
);

const handleSplitFrame = sourceExcerpt(
  clientWatchSource,
  clientWatchFile,
  'watch-client-handle-frame',
  'KeystoneWatchStream.handleFrame()',
  '      case "split": {',
  '        return undefined;\n      }'
);

export const walkthrough: ArchitectureWalkthrough = validateWalkthrough({
  id: 'watch',
  title: 'ShardWatchHub O(depth) dispatch & FIFO split handoff',
  summary:
    'KeystoneDB fans out live mutations over Hibernatable WebSockets in O(depth) time with zero hot-path attachment I/O, and hands subscribers across live B-link splits with zero missed events.',
  diagram: {
    canvas: { width: 1000, height: 820 },
    direction: 'down',
    routing: 'auto',
    flows: {
      write: { label: 'put() -> watch_log & hub', color: 'blue' },
      dispatch: { label: 'O(depth) prefix dispatch', color: 'green' },
      split: { label: 'FIFO split barrier & R attach', color: 'orange' },
    },
    nodes: {
      stream: {
        rank: 0,
        row: 1,
        label: 'KeystoneWatchStream',
        sublabel: 'AsyncIterable + split handoff',
        size: [260, 72],
        icon: 'workers',
        tone: 'external',
      },
      watchHub: {
        rank: 1,
        row: 0,
        label: 'ShardWatchHub',
        sublabel: 'O(depth) prefix buckets',
        size: [240, 72],
        icon: 'durable-objects',
      },
      leftShard: {
        rank: 1,
        row: 1,
        label: 'Left Shard (s0)',
        sublabel: 'KV + version_clock',
        size: [240, 72],
        icon: 'durable-objects',
      },
      rightShard: {
        rank: 1,
        row: 2,
        label: 'Right Shard (s1)',
        sublabel: 'replays v > rightInitVersion',
        size: [240, 72],
        icon: 'durable-objects',
      },
      watchLog: {
        rank: 2,
        row: 1,
        label: 'SQLite watch_log',
        sublabel: 'bounded replay + fence',
        size: [240, 72],
        icon: 'database',
      },
    },
    edges: [
      { from: 'leftShard', to: 'watchLog', label: 'append event', flow: 'write' },
      { from: 'leftShard', to: 'watchHub', label: 'notify / split', flow: 'write' },
      { from: 'watchHub', to: 'stream', label: 'WS event / split', flow: 'dispatch' },
      { from: 'leftShard', to: 'rightShard', label: 'copy @ rightInitVersion', flow: 'split' },
      { from: 'stream', to: 'rightShard', label: 'attach afterVersion', flow: 'split', both: true },
    ],
  },
  details: {
    stream: {
      description:
        'Client async iterator over one or more shard WebSockets. Tracks monotonic per-key versions, chases MOVED/split frames, and prunes left shards when prefix >= splitKey.',
      href: '/docs/design/ttl-and-watch/',
      source: 'watch-client-handle-frame',
    },
    watchHub: {
      description:
        'Per-shard in-memory prefix-bucket index lazily hydrated once per hibernation wake. Dispatches exact and tuple-prefix subscriptions in O(depth) with zero attachment I/O on put().',
      href: '/docs/design/ttl-and-watch/',
      source: 'watch-hub-broadcast',
    },
    leftShard: {
      description:
        'Owns [lo, hi), increments version_clock on every mutation or TTL reap, writes keystone_watch_log, and forwards committed events to ShardWatchHub.',
      href: '/docs/design/splits-and-routing/',
      source: 'watch-hub-hydrate',
    },
    rightShard: {
      description:
        'New right sibling created during a live split. Initializes at beginSplit clock rightInitVersion and replays any post-split watch_log entries when subscribers attach.',
      href: '/docs/design/ttl-and-watch/',
      source: 'watch-client-handle-frame',
    },
    watchLog: {
      description:
        'Bounded per-shard SQLite ring buffer (default 1,024 entries) storing recent put/rm/expire mutations for reconnect and split handoff replay, with a compaction fence for resync_required.',
      href: '/docs/design/ttl-and-watch/',
      source: 'watch-hub-broadcast',
    },
  },
  excerpts: [broadcastEvent, ensureHydrated, handleSplitFrame],
  scenarios: [
    {
      id: 'hot-path-dispatch',
      title: 'Hot-path O(depth) dispatch across 32,000 sockets',
      description:
        'A write commits to SQLite and notifies only the matching prefix bucket — leaving 31,999 idle WebSockets untouched with zero attachment deserialization.',
      steps: [
        {
          id: 'lazy-hydrate',
          title: 'Step 1 — Lazy one-time hydration after hibernation',
          description:
            'While idle, the Durable Object hibernates at 0 RAM and answers ping/pong at the edge via setWebSocketAutoResponse. On the first wake, ensureHydrated() reads attachments once to rebuild the in-memory prefix buckets.',
          stage: ['leftShard', 'watchHub', 'focus:watchHub'],
          source: sourceFocus(ensureHydrated, 'const sockets = this.ctx.getWebSockets(WATCH_SOCKET_TAG);'),
          durable: 'Immutable { prefixHex, endHex, lastVersion } survives hibernation in each socket attachment.',
          volatile: 'In-memory byPrefixHex, depthCounts, and bySocket rebuilt once; hydrated = true.',
          status: 'normal',
        },
        {
          id: 'append-log',
          title: 'Step 2 — Atomic KV write + watch_log append',
          description:
            'KeystoneShardDO commits the mutation, advances version_clock monotonically, and appends the entry to SQLite keystone_watch_log in the same transaction.',
          stage: ['*', 'leftShard', 'watchLog', 'flow:write'],
          source: sourceFocus(broadcastEvent, 'broadcastEvent(entry: WatchLogEntry): void {'),
          durable: 'kv row and keystone_watch_log entry committed atomically at version v.',
          volatile: 'Zero attachment reads or writes executed.',
          status: 'commit',
        },
        {
          id: 'bucket-lookup',
          title: 'Step 3 — O(depth) prefix lookup & single lazy stringify',
          description:
            'ShardWatchHub checks root [], exact keyHex, and only populated intermediate depths in depthCounts. JSON.stringify() runs lazily once only if at least one socket matches.',
          stage: ['*', 'watchHub', 'stream', 'flow:dispatch'],
          source: sourceFocus(broadcastEvent, 'deliverBucket(this.byPrefixHex.get(keyHex));'),
          durable: 'No storage writes; attachment state untouched.',
          volatile: 'Only matched sockets receive ws.send(serialized); 23 ms flat DO put p50 at 32,001 sockets.',
          status: 'normal',
        },
      ],
    },
    {
      id: 'fifo-split-handoff',
      title: 'Zero-gap FIFO split handoff with clock-skew protection',
      description:
        'When s0 splits into s0 and s1 mid-stream, s0 sends a FIFO split barrier carrying s1’s beginSplit clock so s1 replays cleanly without skipping its first post-split writes.',
      steps: [
        {
          id: 'copy-clock',
          title: 'Step 1 — beginSplit captures rightInitVersion on s1',
          description:
            's0 freezes [mid, hi) and copies rows to s1. Even if concurrent left-half writes advance s0.version_clock during the copy, applySplitCopy returns s1’s exact initial clock rightInitVersion.',
          stage: ['*', 'leftShard', 'rightShard', 'flow:split'],
          source: sourceFocus(handleSplitFrame, 'const resumeVersion = LamportVersion.parse(frame.resumeVersion);'),
          durable: 's1 initialized with [mid, hi) and version_clock = rightInitVersion.',
          volatile: 's0 continues streaming left-half events in order.',
          status: 'normal',
        },
        {
          id: 'fifo-barrier',
          title: 'Step 2 — s0 emits FIFO split frame & client attaches to s1',
          description:
            'On commitSplit, s0 broadcasts split { splitKey, rightShardId: s1, resumeVersion: rightInitVersion } over the WebSocket. KeystoneWatchStream learns the route and opens s1 with afterVersion = resumeVersion.',
          stage: ['*', 'watchHub', 'stream', 'rightShard', 'flow:split'],
          source: sourceFocus(handleSplitFrame, 'void this.attachShard(rightShardId, resumeVersion);'),
          durable: 's1 replays all keystone_watch_log entries with version > resumeVersion.',
          volatile: 'Per-key version deduplication prevents duplicates across the handoff window.',
          status: 'commit',
        },
        {
          id: 'prune-left',
          title: 'Step 3 — Left socket pruned when prefix >= splitKey',
          description:
            'If the watched prefix moved entirely onto s1 (prefix >= splitKey), KeystoneWatchStream immediately closes its socket to s0 so clients never leak idle shard connections across cascading splits.',
          stage: ['*', 'stream', 'rightShard', 'flow:split'],
          source: sourceFocus(handleSplitFrame, 'this.detachShard(shardId, "split-pruned");'),
          durable: 'Router receives async SplitNotice; future subscribers route straight to s1.',
          volatile: 'Only shards overlapping [prefix, endBound) remain attached.',
          status: 'normal',
        },
      ],
    },
  ],
});
