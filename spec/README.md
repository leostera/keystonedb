# Specs

Model-checked and inductively proved with [Spock](https://spock.leostera.dev) (`bunx spock check spec`).

## Writing SMT-provable Spock specs

`spock prove` lowers invariants and actions into first-order SMT formulas (Z3/cvc5) to prove safety for **unbounded** sizes (`KEYS`, `SHARDS`, `VALUES` = `1..∞`). Two patterns keep specs provable:

### 1. Replace recursive reachability with ghost state + a local invariant

SMT solvers cannot unroll recursive functions over symbolic bounds (enforced by `.semguard/rules/spock-no-recursion.dl`).

- **Instead of:** a recursive `reachable_from(0, SHARDS)` walking `.right` pointers.
- **Write:** a ghost set `published: Set<Shard>` updated on `split_commit` (`published | {right}`), paired with a local invariant over every `s in published`:
  - `0 in published && shards[0].lo == 0`
  - `sh.lo < sh.hi`
  - `right == None ==> sh.hi == KEYS`, and `right == Some(nxt) ==> nxt in published && shards[nxt].lo == sh.hi`

Strictly increasing ranges (`lo < hi == nxt.lo`) rule out cycles and force a single contiguous chain covering `[0, KEYS)`.

### 2. Eliminate `all ... { any ... }` (`∀∃`) with a Skolem map

Alternating quantifiers (`all k: Key { any s in published { ... } }`) often cause SMT solvers to time out during E-matching.

- **Instead of:** asserting "for every key `k`, there _exists_ a shard `s` owning `k`."
- **Write:** a ghost map `owner: Map<Key, Shard>` initialized to `{ k -> 0 }` and updated on `split_commit`, then assert pure `all` formulas directly on `self.owner[k]`:
  - `all k: Key { self.owner[k] in self.published && sh.lo <= k && k < sh.hi }`
  - `all k in self.oracle.keys() { k in self.shards[self.owner[k]].kv.keys() && ... }`

### 3. Keep `Set::len` bounds SMT-friendly

On unbounded sets, `spock prove` supports `len() == 0`, `<= 1`, `== 1`, and `>= 2` directly. Use `const SPLIT_AT = 0` in unbounded proof models (weakest guard = proves safety for _all_ split thresholds).
