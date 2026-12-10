import dekkerSpecSource from '../../../../spec/keystone-dekker-fence.spock?raw';
import {
  sourceExcerpt,
  sourceFocus,
  validateWalkthrough,
  type ArchitectureWalkthrough,
} from '../lib/architecture.ts';

const specFile = 'spec/keystone-dekker-fence.spock';

const protocolOverview = sourceExcerpt(
  dekkerSpecSource,
  specFile,
  'dekker-protocol',
  'Dekker 2-register protocol (spec/keystone-dekker-fence.spock)',
  '// Protocol (Dekker 2-register mutual exclusion + generation fencing):',
  '//       preventing any delayed writer from an earlier incarnation from promoting into the new one.'
);

const worldState = sourceExcerpt(
  dekkerSpecSource,
  specFile,
  'dekker-world',
  'Formal state & bug toggles',
  'const RECHECK_AFTER_RESERVE: Bool; // bug toggle: Dekker step 2 MUST happen AFTER step 1 reserve',
  'const BUMP_GEN_ON_RECREATE: Bool;  // bug toggle: recreating a namespace MUST bump generation'
);

export const walkthrough = validateWalkthrough({
  id: 'dekker',
  title: 'Lock-free namespace deletion (Dekker fencing)',
  summary:
    'Deleting a tenant while concurrent requests may still create child rows needs no distributed locks or 2PC. Write-then-read ordering on pure single-key CAS primitives guarantees zero orphaned rows.',
  diagram: {
    canvas: { width: 1000, height: 860 },
    direction: 'down',
    routing: 'auto',
    flows: {
      delete: { label: 'deleter: fence then count', color: 'blue' },
      create: { label: 'creator: reserve then check', color: 'orange' },
      rollback: { label: 'fence failed -> CAS rollback', color: 'green' },
    },
    nodes: {
      deleter: {
        rank: 0,
        row: 1,
        label: 'Delete Worker',
        sublabel: 'deleteNamespace()',
        size: [240, 72],
        icon: 'trash',
        tone: 'external',
      },
      nsTable: {
        rank: 1,
        row: 0,
        label: 'Namespace Table',
        sublabel: '["ns", name] + gen',
        size: [250, 72],
        icon: 'durable-objects',
      },
      repoTable: {
        rank: 1,
        row: 2,
        label: 'Tenant Data Table',
        sublabel: '["repo", ns, r]',
        size: [260, 72],
        icon: 'database',
      },
      creator: {
        rank: 2,
        row: 1,
        label: 'Create Worker',
        sublabel: 'createRepo()',
        size: [240, 72],
        icon: 'workers',
        tone: 'external',
      },
    },
    edges: [
      { from: 'deleter', to: 'nsTable', label: '1. CAS Deleting', flow: 'delete' },
      { from: 'deleter', to: 'repoTable', label: '2. count / sweep', flow: 'delete' },
      { from: 'creator', to: 'repoTable', label: '1. put(ifAbsent)', flow: 'create', back: true },
      { from: 'creator', to: 'nsTable', label: '2. strong get', flow: 'create', back: true },
      { id: 'creator-rollback', from: 'creator', to: 'repoTable', label: '3. CAS rollback', flow: 'rollback', back: true },
    ],
  },
  details: {
    deleter: {
      description:
        'Flips the namespace to Deleting(g) before counting or sweeping child records, then finalizes to Absent only when count == 0.',
      href: '/docs/design/consistency-and-scans/',
      source: 'dekker-protocol',
    },
    creator: {
      description:
        'Reserves the child record with ifAbsent BEFORE checking the namespace record directly (bypassing any read cache).',
      href: '/docs/design/consistency-and-scans/',
      source: 'dekker-protocol',
    },
    nsTable: {
      description:
        'Stores Active(gen) or Deleting(gen). Recreating a namespace strictly bumps gen so stale writers can never promote into a new incarnation.',
      href: '/docs/design/formal-verification/',
      source: 'dekker-world',
    },
    repoTable: {
      description:
        'Holds child keys tagged with Creating(w, g) or Ready(g). Every state transition uses single-key compare-and-swap.',
      href: '/docs/design/consistency-and-scans/',
      source: 'dekker-protocol',
    },
  },
  excerpts: [protocolOverview, worldState],
  scenarios: [
    {
      id: 'racing-create-delete',
      title: 'Concurrent create racing a namespace delete',
      description:
        'Both workers write their own durable register first, then read the other’s register. At least one side is guaranteed to observe the conflict.',
      steps: [
        {
          id: 'deleter-fences',
          title: 'Deleter flips namespace from Active(g) to Deleting(g)',
          description:
            'Before counting or deleting children, the deleter atomically CASes ["ns", ns] to Deleting(g).',
          stage: ['*', 'nsTable', 'flow:delete'],
          source: sourceFocus(
            protocolOverview,
            '//     1. `deleter_fence`: CAS `["ns", ns]` from `Active(g)` to `Deleting(g)`'
          ),
          durable: 'Namespace is durably fenced in Deleting(g).',
          volatile: 'Deleter prepares to count/sweep child rows across shards.',
          status: 'commit',
        },
        {
          id: 'creator-reserves',
          title: 'Racing creator reserves child row, then re-checks namespace',
          description:
            'A concurrent createRepo writes Creating(w, g) via ifAbsent first, then performs a strongly consistent get(["ns", ns]) bypassing any read cache.',
          stage: ['repoTable', 'flow:create'],
          source: sourceFocus(
            protocolOverview,
            '//     1. `writer_reserve`: `put(["repo", ns, r], Creating(w, g), { ifAbsent: true })`',
            '//     2. `writer_check_fence`: strongly-consistent `get(["ns", ns])` (BYPASSING read cache!)'
          ),
          durable: 'Child reservation Creating(w, g) exists transiently; namespace is Deleting(g).',
          volatile: 'Creator observes Deleting(g) instead of Active(g).',
          status: 'normal',
        },
        {
          id: 'creator-rolls-back',
          title: 'Creator rolls back via CAS rm — zero orphans survive',
          description:
            'Because the fence check failed, the creator deletes its own reservation with rm(..., { expected: Creating(w, g) }). Either the deleter’s count sees the reservation and aborts deletion, or the creator sees Deleting(g) and rolls back.',
          stage: ['creator', 'flow:rollback'],
          source: sourceFocus(
            protocolOverview,
            '//        - otherwise      -> `WFenceFailed` -> `writer_cleanup` CAS `rm(["repo", ns, r], expected: Creating(w, g))`'
          ),
          durable: 'Zero orphaned Ready rows can exist under an Absent namespace.',
          volatile: 'No distributed lock or 2PC coordinator was ever needed.',
          status: 'recovery',
        },
      ],
    },
    {
      id: 'why-order-matters',
      title: 'Where a simpler design breaks: checking before reserving',
      description:
        'If a creator checks Active(g) before reserving the child key, or reads from a stale edge cache, it can insert a live child after a delete finishes.',
      steps: [
        {
          id: 'check-order-bug',
          title: 'Three bug toggles proven necessary in Spock + Z3',
          description:
            'Flipping any one of RECHECK_AFTER_RESERVE, BYPASS_CACHE_ON_FENCE, or BUMP_GEN_ON_RECREATE produces a concrete counterexample trace in Spock where an orphaned child survives deletion.',
          stage: ['*', 'focus:nsTable'],
          source: sourceFocus(
            worldState,
            'const RECHECK_AFTER_RESERVE: Bool;',
            'const BUMP_GEN_ON_RECREATE: Bool;'
          ),
          durable: 'Each toggle corresponds to an explicit safety invariant checked in CI.',
          volatile: 'Re-checking after reserve with strong get() closes all three races.',
          status: 'gap',
        },
      ],
    },
  ],
} satisfies ArchitectureWalkthrough);
