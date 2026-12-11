import shardDoSource from '../../../../packages/server/src/shard-do.ts?raw';
import routerCoreSource from '../../../../packages/server/src/router-core.ts?raw';
import {
  sourceExcerpt,
  sourceFocus,
  validateWalkthrough,
  type ArchitectureWalkthrough,
} from '../lib/architecture.ts';

const shardDoFile = 'packages/server/src/shard-do.ts';
const routerFile = 'packages/server/src/router-core.ts';

const runSplitOnce = sourceExcerpt(
  shardDoSource,
  shardDoFile,
  'run-split-once',
  'KeystoneShardDO.runSplitOnce()',
  '  private async runSplitOnce(',
  '      await this.enqueueRouterNotice('
);

const applySplitCopy = sourceExcerpt(
  shardDoSource,
  shardDoFile,
  'apply-split-copy',
  'KeystoneShardDO.applySplitCopy()',
  '  // Step 2a (logical copy / local dev fallback): idempotent restore on R.',
  '  }'
);

const routerApplyNotice = sourceExcerpt(
  routerCoreSource,
  routerFile,
  'router-apply-notice',
  'KeystoneRouterCore.applyNotice()',
  '  // Commutative, idempotent grow-only insert of `mid -> rightShardId` plus optional split stats.',
  '    return inserted;\n  }'
);

export const walkthrough = validateWalkthrough({
  id: 'splits',
  title: '3-phase Lehman-Yao live shard split',
  summary:
    'When a shard exceeds its logical byte or RPS threshold, it splits into two Durable Objects in three phases while reads stay completely live. Step through a normal split and a copy failure mid-flight.',
  diagram: {
    canvas: { width: 1000, height: 880 },
    direction: 'down',
    routing: 'auto',
    flows: {
      freeze: { label: 'Phase 1: beginSplit', color: 'blue' },
      copy: { label: 'Phase 2: applySplitCopy', color: 'orange' },
      cutover: { label: 'Phase 3: commitSplit & notice', color: 'green' },
      abort: { label: 'copy failure -> abortSplit', color: 'red' },
    },
    nodes: {
      client: {
        rank: 0,
        row: 1,
        label: 'KeystoneClient',
        sublabel: 'reads live, writes retry',
        size: [240, 72],
        icon: 'workers',
        tone: 'external',
      },
      leftSql: {
        rank: 1,
        row: 0,
        label: 's0 SQLite',
        sublabel: 'kv + split_intent',
        size: [220, 72],
        icon: 'database',
      },
      left: {
        rank: 1,
        row: 1,
        label: 'Left Shard (s0)',
        sublabel: 'drives split phases',
        size: [240, 72],
        icon: 'durable-objects',
      },
      right: {
        rank: 2,
        row: 1,
        label: 'Right Shard (s1)',
        sublabel: 'new sibling DO',
        size: [240, 72],
        icon: 'durable-objects',
      },
      router: {
        rank: 2,
        row: 2,
        label: 'KeystoneRouterDO',
        sublabel: 'async SplitNotice',
        size: [260, 72],
        icon: 'database',
      },
    },
    edges: [
      { from: 'client', to: 'left', label: 'reads / writes', flow: 'freeze', both: true },
      { from: 'left', to: 'leftSql', label: 'freeze / commit', flow: 'freeze', both: true },
      { from: 'left', to: 'right', label: 'copy [mid, hi)', flow: 'copy' },
      { from: 'right', to: 'left', label: 'ack / timeout', flow: 'abort', back: true },
      { from: 'left', to: 'router', label: 'SplitNotice', flow: 'cutover' },
    ],
  },
  details: {
    client: {
      description:
        'Reads keep hitting s0 uninterrupted. Writes targeting [mid, hi) receive SPLIT_IN_PROGRESS and retry cleanly.',
      href: '/docs/operations/errors/',
      source: 'run-split-once',
    },
    left: {
      description:
        'The splitting shard orchestrates all three phases and remains the sole owner of [lo, hi) until Phase 3 commits.',
      href: '/docs/design/splits-and-routing/',
      source: 'run-split-once',
    },
    leftSql: {
      description:
        'Persists split intent, incremental kvBytes, outbox entries, and the atomic cutover that narrows hi = mid.',
      href: '/docs/design/splits-and-routing/',
      source: 'run-split-once',
    },
    right: {
      description:
        'Receives [mid, hi), its outbox partition, Lamport clock, and jurisdiction in one idempotent transaction.',
      href: '/docs/design/splits-and-routing/',
      source: 'apply-split-copy',
    },
    router: {
      description:
        'Receives SplitNotice asynchronously after commit. Out-of-order or duplicate notices merge monotonically.',
      href: '/docs/design/overview/',
      source: 'router-apply-notice',
    },
  },
  excerpts: [runSplitOnce, applySplitCopy, routerApplyNotice],
  scenarios: [
    {
      id: 'three-phase-split',
      title: 'Happy path: 3-phase split with zero read downtime',
      description:
        's0 freezes writes only on the upper half [mid, hi), copies to s1 idempotently, cuts over atomically, and notifies the router asynchronously.',
      steps: [
        {
          id: 'begin-split',
          title: 'Phase 1 — beginSplit freezes writes on [mid, hi)',
          description:
            's0 chooses the byte-weighted median (or hot-key boundary) mid, writes split intent to SQLite, and marks itself splitting. Reads across the full range stay live while writes to [mid, hi) ask clients to retry.',
          stage: ['*', 'leftSql', 'flow:freeze'],
          source: sourceFocus(runSplitOnce, 'payload = this.core.beginSplit(rightShardId, chosenMid);'),
          durable: 's0 persists status = "splitting" and split_intent = (s1, mid) in SQLite.',
          volatile: 'Reads keep serving immediately; writes to [mid, hi) return SPLIT_IN_PROGRESS.',
          status: 'normal',
        },
        {
          id: 'copy-right',
          title: 'Phase 2 — applySplitCopy initializes s1 idempotently',
          description:
            's0 transfers all rows >= mid, matching outbox rows, the current Lamport version_clock, and its jurisdiction to s1. s1 commits them in one transaction and ignores duplicate deliveries.',
          stage: ['right', 'flow:copy'],
          source: sourceFocus(
            applySplitCopy,
            'const outcome = this.core.applySplitCopy(fromWireSplitCopyPayload(payload), table);'
          ),
          durable: 's1 holds [mid, hi), outbox partition, and jurisdiction, but no client routes there yet.',
          volatile: 'Copy RPC awaits acknowledgement from s1.',
          status: 'normal',
        },
        {
          id: 'commit-cutover',
          title: 'Phase 3 — commitSplit atomically narrows s0 and links s1',
          description:
            'In one SQLite transaction, s0 deletes rows >= mid, lowers kvBytes, narrows hi = mid, records right_shard_id = s1, and returns to status = "active".',
          stage: ['left', 'flow:cutover'],
          source: sourceFocus(runSplitOnce, 'const notice = this.core.commitSplit(rightShardId);'),
          durable: 'Exact partition: s0 owns [lo, mid) with right-link -> s1; s1 owns [mid, hi).',
          volatile: 'Retried writes to >= mid now receive MOVED(s1, mid) and commit on s1.',
          status: 'commit',
        },
        {
          id: 'async-notice',
          title: 'Router absorbs SplitNotice monotonically',
          description:
            's0 enqueues SplitNotice(mid, s1) asynchronously. KeystoneRouterCore inserts the route idempotently so out-of-order notices from cascading splits still converge.',
          stage: ['router', 'flow:cutover'],
          source: sourceFocus(
            routerApplyNotice,
            'if (existing[0] === undefined) {',
            'didInsert = true;'
          ),
          durable: 'KeystoneRouterDO stores mid -> s1 alongside updated shard stats.',
          volatile: 'New isolates learn the split in a single snapshot RPC.',
          status: 'commit',
        },
      ],
    },
    {
      id: 'crash-mid-copy',
      title: 'Where a simpler design breaks: copy fails mid-flight',
      description:
        'If s1 is unreachable or times out during Phase 2, s0 aborts the split intent cleanly without losing a single key or exposing an orphan sibling.',
      steps: [
        {
          id: 'copy-fails',
          title: 'applySplitCopy fails or times out before acknowledgement',
          description:
            'A transient network fault prevents s0 from confirming that s1 persisted the copy. Because s0 has not yet run commitSplit, no client has ever been redirected to s1.',
          stage: ['*', 'right', 'flow:abort'],
          source: sourceFocus(
            runSplitOnce,
            'const copied = await this.copyToRightShard(shardNs, rightId, payload, resolvedTable);',
            'if (!copied.ok) {'
          ),
          durable: 's0 still owns 100% of [lo, hi) in SQLite; hi and right_shard_id are untouched.',
          volatile: 'copyToRightShard returns false.',
          status: 'failure',
        },
        {
          id: 'abort-recovers',
          title: 'abortSplit clears intent and unfreezes writes',
          description:
            's0 clears split_intent inside a transaction and returns to status = "active". Client retries succeed immediately on s0 with zero lost writes and zero split-brain.',
          stage: ['left', 'flow:freeze'],
          source: sourceFocus(
            runSplitOnce,
            'this.core.abortSplit(rightShardId);',
            'return { notice: null, copyFailed: true };'
          ),
          durable: 's0 is active over [lo, hi) with every pre-split row intact.',
          volatile: 'Writes resume immediately; the next split attempt allocates a fresh sibling ID.',
          status: 'recovery',
        },
      ],
    },
  ],
} satisfies ArchitectureWalkthrough);
