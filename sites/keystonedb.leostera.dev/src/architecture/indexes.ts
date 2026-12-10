import indexedTableSource from '../../../../packages/client/src/indexed-table.ts?raw';
import drainerSource from '../../../../packages/server/src/drainer-do.ts?raw';
import {
  sourceExcerpt,
  sourceFocus,
  validateWalkthrough,
  type ArchitectureWalkthrough,
} from '../lib/architecture.ts';

const indexedFile = 'packages/client/src/indexed-table.ts';
const drainerFile = 'packages/server/src/drainer-do.ts';

const indexedPut = sourceExcerpt(
  indexedTableSource,
  indexedFile,
  'indexed-put',
  'KeystoneIndexedTable.put()',
  '  async put(key: TupleKey, value: JsonValue, condition?: PutCondition): Promise<PutResult> {',
  '    return result;\n  }'
);

const drainOutbox = sourceExcerpt(
  indexedTableSource,
  indexedFile,
  'drain-outbox',
  'KeystoneIndexedTable.drainOutbox()',
  '  // Drain pending split-safe outbox events across all shards and apply to every declared index.',
  '        if (wireEvents.length < batchSize) break;\n      }'
);

const upsertIfNewer = sourceExcerpt(
  indexedTableSource,
  indexedFile,
  'upsert-fenced',
  'Lamport version-fenced index upsert',
  '  private async upsertEntryIfNewer(',
  '  }'
);

const drainerJob = sourceExcerpt(
  drainerSource,
  drainerFile,
  'drainer-job',
  'KeystoneOutboxDrainerDO coalesced drain',
  '      handlers: {',
  '      },'
);

export const walkthrough = validateWalkthrough({
  id: 'indexes',
  title: 'Split-safe secondary indexes & transactional outbox',
  summary:
    'Primary writes append to keystone_outbox atomically with a monotonic Lamport version. A Durability-backed drainer applies updates to secondary index tables before acknowledging, while per-key version fencing drops stale out-of-order replays.',
  diagram: {
    canvas: { width: 1000, height: 860 },
    direction: 'down',
    routing: 'auto',
    flows: {
      write: { label: 'atomic KV + outbox write', color: 'blue' },
      drain: { label: 'coalesced alarm drain', color: 'orange' },
      apply: { label: 'version-fenced apply & ack', color: 'green' },
    },
    nodes: {
      worker: {
        rank: 0,
        row: 1,
        label: 'KeystoneIndexedTable',
        sublabel: 'caller Worker',
        size: [280, 72],
        icon: 'workers',
        tone: 'external',
      },
      primary: {
        rank: 1,
        row: 1,
        label: 'Primary ShardDO',
        sublabel: 'kv + keystone_outbox',
        size: [250, 72],
        icon: 'durable-objects',
      },
      drainer: {
        rank: 2,
        row: 0,
        label: 'OutboxDrainerDO',
        sublabel: 'Durability alarm',
        size: [250, 72],
        icon: 'clock',
      },
      indexTable: {
        rank: 2,
        row: 2,
        label: 'Index Table Shards',
        sublabel: 'fence + entry rows',
        size: [260, 72],
        icon: 'database',
      },
    },
    edges: [
      { from: 'worker', to: 'primary', label: 'put (outbox)', flow: 'write' },
      { from: 'primary', to: 'drainer', label: 'notifyPending', flow: 'drain' },
      { from: 'drainer', to: 'primary', label: 'read / ack', flow: 'apply', back: true },
      { from: 'drainer', to: 'indexTable', label: 'upsert if v > stored', flow: 'apply' },
    ],
  },
  details: {
    worker: {
      description:
        'Calls put() and rm() on KeystoneIndexedTable. On 1-shard tables, it can drain inline for immediate read-your-writes.',
      href: '/docs/design/secondary-indexes/',
      source: 'indexed-put',
    },
    primary: {
      description:
        'Commits the primary KV mutation and an outbox row stamped with version_clock in one SQLite transaction.',
      href: '/docs/design/secondary-indexes/',
      source: 'indexed-put',
    },
    drainer: {
      description:
        'Durability-backed Durable Object that coalesces burst wakeups with a persisted SQLite generation counter.',
      href: '/docs/design/secondary-indexes/',
      source: 'drainer-job',
    },
    indexTable: {
      description:
        'An ordinary auto-sharding KeystoneDB table storing per-key version fences and projected index entries.',
      href: '/docs/design/secondary-indexes/',
      source: 'upsert-fenced',
    },
  },
  excerpts: [indexedPut, drainOutbox, upsertIfNewer, drainerJob],
  scenarios: [
    {
      id: 'apply-before-ack',
      title: 'Atomic write -> coalesced drain -> apply before ack',
      description:
        'Every primary mutation records its outbox event atomically, wakes the drainer once per burst, and acknowledges only after all index writes succeed.',
      steps: [
        {
          id: 'atomic-put',
          title: 'Commit KV row and keystone_outbox together',
          description:
            'KeystoneIndexedTable passes recordOutbox: true to primary.put(). The shard increments version_clock and persists both the KV row and outbox event in one SQLite transaction.',
          stage: ['*', 'primary', 'flow:write'],
          source: sourceFocus(
            indexedPut,
            'const result = await this.primary.put(key, value, condition, { recordOutbox: true });'
          ),
          durable: 'Primary KV row and outbox(seq, key, value, version) committed atomically.',
          volatile: 'Shard nudges OutboxDrainerDO with a debounced wake.',
          status: 'commit',
        },
        {
          id: 'bump-gen',
          title: 'Drainer bumps persisted generation before reading',
          description:
            'When the alarm fires, KeystoneOutboxDrainerDO bumps its persisted generation first so any concurrent write arriving mid-drain schedules a fresh follow-up run instead of being dropped.',
          stage: ['drainer', 'flow:drain'],
          source: sourceFocus(
            drainerJob,
            'this.bumpGeneration(table, jurisdiction);',
            'const result = await indexed.drainOutbox(payload.batchSize);'
          ),
          durable: 'Generation counter incremented in SQLite before drainOutbox begins.',
          volatile: 'Drainer reads unacked batches across all shards.',
          status: 'normal',
        },
        {
          id: 'apply-then-ack',
          title: 'Apply to every index before calling ackOutbox',
          description:
            'drainOutbox() applies each event to all declared secondary indexes first and only calls stub.ackOutbox(ackedSeqs) after the loop succeeds. If an index write fails, nothing is acked.',
          stage: ['indexTable', 'flow:apply'],
          source: sourceFocus(
            drainOutbox,
            'await this.applyProjectionEvent(',
            'eventsAcked += await stub.ackOutbox(ackedSeqs);'
          ),
          durable: 'Secondary index updated and outbox sequences pruned cleanly.',
          volatile: 'If a full batch was drained, drainer schedules an immediate continuation.',
          status: 'commit',
        },
      ],
    },
    {
      id: 'stale-replay-fenced',
      title: 'Where a simpler design breaks: out-of-order replay after a split',
      description:
        'After a live shard split, an older outbox event from the left shard can arrive after a newer event from the right shard. Lamport version fencing drops the stale replay.',
      steps: [
        {
          id: 'stale-arrives',
          title: 'Older version arrives after newer update already committed',
          description:
            'Because applySplitCopy carries version_clock across splits, the newer write on s1 strictly has version v2 > v1. When s0 later replays v1, upsertEntryIfNewer inspects the stored version first.',
          stage: ['*', 'focus:indexTable'],
          source: sourceFocus(
            upsertIfNewer,
            'if (parsed !== null && parsed.v >= version) {',
            'return;'
          ),
          durable: 'Stored index entry keeps version v2; stale replay v1 is discarded.',
          volatile: 'No overwrite occurs; CAS protects concurrent writers on the same index key.',
          status: 'recovery',
        },
      ],
    },
  ],
} satisfies ArchitectureWalkthrough);
