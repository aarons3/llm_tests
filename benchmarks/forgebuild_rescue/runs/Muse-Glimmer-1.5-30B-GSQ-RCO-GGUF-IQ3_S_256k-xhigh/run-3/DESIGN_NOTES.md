# ForgeBuild Rescue — Design Notes

## Root causes discovered per module

### `hasher.py` (Ticket #1)
- Action keys used `st_size:int(st_mtime)` — same-second, same-length edits
  (e.g. `v1`→`v2`) were invisible. Now SHA-256 of file *bytes*.
- Keys omitted `env`, `toolchain`, `params`, `action` semantics, source
  *patterns* and dependency output digests. Renames and glob add/remove
  were unreliable. All are now fingerprinted (canonical JSON for params,
  sorted env, sorted source hashes by relative path).
- Transitive invalidation was a recursive `walk_deps` over the graph:
  exponential on diamond DAGs (2^20 on a 20-level diamond) and no content.
  Replaced by direct-dependency *output digests* — transitive effects
  propagate through those digests, O(V+E).

### `graph.py` (Ticket #4)
- Recursive DFS → `RecursionError` on a 1,200-node chain; cycle errors
  were recursion errors too. Now an explicit-stack iterative DFS with a
  visiting set, raising `GraphError` naming the offending edge.

### `sandbox.py` (Ticket #1)
- `merged_env = dict(os.environ)` leaked host variables into actions.
  Actions now see only the effective declared `env`. The output directory
  is wiped before every run (`shutil.rmtree`) so stale files never linger.
  `run_ex()` returns `(produced, discovered_deps)` for dynamic deps while
  `run()` keeps its original dict return.

### `executor.py` (Ticket #2)
- Parallel scheduler marked a dependent `SKIPPED` but could schedule it
  again (no `scheduled` set), returned immediately on fail-fast leaving
  in-flight futures dangling (pool shutdown then waited), and never
  marked unstarted targets. Rewritten: ready = *all* deps completed;
  `pending/scheduled/in_flight/completed/failed` sets; fail-fast aborts
  scheduling, awaits in-flight work, and marks the rest `SKIPPED`;
  `keep_going=True` skips only transitive dependents of failures.
  Sequential executor now also marks all remaining targets `SKIPPED`
  after a fail-fast failure.

### `cas.py` (Tickets #2, #3, #4, #9)
- `put_blob`/`_save_index` wrote files directly (non-atomic, corruptible
  by concurrent workers); `get_blob` never verified hashes; `gc()` deleted
  *every* blob whose name was not in an explicit keep-set, ignoring
  action-cache references; a corrupt `action_cache.json` crashed startup.
  Now: atomic temp-file+`os.replace` writes (unique temp names), SHA-256
  verification on read and on existing-blob reuse (corrupt blobs are
  replaced), corrupt/truncated index is *quarantined* and the store
  starts empty, `gc()` always preserves blobs referenced by any action
  record plus explicit keep-digests, and `put_actions()` does one
  read-modify-write for many entries (batching in `BuildEngine` avoids
  O(N²) full-index rewrites on 2,000-target builds).
- Multi-engine safety: index updates re-read the disk index under a
  directory-based file lock (`mkdir` as a cross-process/thread mutex,
  POSIX+Windows) and merge before writing; `get_action`/`all_actions`
  reload when the on-disk stamp changes.

### `remote_cache.py` (Ticket #5)
- Prototype wrote blobs/actions non-atomically and never verified
  anything. Now atomic writes, SHA-256 verification on `get_blob` and
  `put_blob`, corrupt action JSON → `RemoteCacheError`, thread lock.

### `lockfile.py` (Ticket #6)
- `pinned_digests()` returned `set()`, `verify()` only compared
  added/removed, writes were non-atomic. Now atomic writes, real
  pinned-digest collection from output digests, and `verify()` reports
  `changed` (action_key/action/toolchain/env/params/deps/outputs) and
  `missing_blobs` via `has_blob`.

### `manifest.py` (Ticket #8)
- `profiles` were ignored. `parse_profiles()` validates them at load;
  `BuildEngine` resolves effective targets per profile.

## Design choices & tradeoffs

### Ticket #5 — Remote cache
- Lookup order on a local miss: local → remote → execute. Every remote
  blob is SHA-256-verified by `RemoteCache.get_blob` *before* entering
  local CAS; any `RemoteCacheError`/`OSError` increments `remote_errors`,
  adds a warning, and falls back to local execution — builds never fail
  because the remote is down.
- Push ordering: blobs first, then the action record (both in `build()`
  and `sync_remote(direction="push")`), so remote actions never dangle.
  `sync_remote` is per-entry tolerant: errors are collected in the
  returned summary instead of aborting; `pull` stages blobs then writes
  all pulled actions in one batched `put_actions`.

### Ticket #6 — Explainability / lockfile / stats
- `BuildResult.reasons` is populated for every outcome (`cache_hit`,
  `remote_hit`, `no_cache_entry`, `source_changed`, `env_changed`,
  `toolchain_changed`, `action_changed`, `params_changed`, `dep_changed`,
  `dyndep_changed`, `corrupt_cache`, `missing_output`, `output_tampered`,
  `upstream_failed`, `execution_failed`). Rebuild reasons are classified
  by comparing the current fingerprint against a once-per-build snapshot
  of previous records by target.
- `explain()` processes the target's subgraph in topological order
  (iterative, so deep chains are safe), so `dep_changed` is detected from
  deps that would themselves rebuild; it also reports `missing_output`,
  `output_tampered`, and `corrupt_cache` when the key matches but the
  materialized output / CAS blob does not.
- Lockfile entries carry exact per-target `action_key`, output digests,
  `env`, `params`, `toolchain`, and `dyndeps` under the effective
  profile; `gc()` preserves lockfile-pinned digests plus all
  action-referenced blobs.
- `stats()` copies counters and only reads CAS state — no mutation.

### Ticket #7 — Dynamic dependencies
- `ctx.record_dep()` already existed; the missing piece was persistence.
  Records store `dyndeps` + `dyndep_digests` (content hashes). On a
  cache hit (local or remote) the stored digests are re-checked against
  current file contents — missing or changed files (even same-second,
  same-length) force a rebuild with reason `dyndep_changed`. Because the
  record is replaced on every execution, a dep that is no longer
  recorded stops invalidating the target.

### Ticket #8 — Profiles & tamper detection
- Profile `env` merges *beneath* target `env`; profile `toolchain`
  applies only when the target's toolchain is `"default"`. Effective
  env/toolchain feed the action key, so profile switches can never hit
  across profiles. Unknown profile → `ManifestError`.
- Before a cache hit is served, materialized outputs are hash-checked
  against the recorded digests; missing/tampered outputs are
  re-materialized from verified CAS blobs.

### Ticket #9 — Watch mode & shared CAS
- `plan_affected()` matches changed files against direct sources (exact
  or glob, via `fnmatch`), previously discovered dynamic deps from CAS
  records, then closes over transitive dependents and returns them in
  topological order restricted to the affected set. `build_affected()`
  delegates to `build()` on that set (empty → empty ok result).
- Shared-CAS safety is in `LocalCAS` (see above), not in `BuildEngine`:
  two engines on one `cache_dir` merge instead of clobbering, whether
  interleaved sequentially or concurrent across threads.

## Edge cases tested
Same-second/same-length edits (with mtime restored), renames, glob
add/remove/revert, upstream transitive invalidation, env/toolchain/
action/params changes, hermetic env and stale-output cleanup, diamond
races (5 fresh builds, workers=4), fail-fast vs `keep_going` (sequential
and parallel), CAS blob corruption/missing-blob self-healing, corrupt
`action_cache.json` startup recovery, GC preserving action-referenced
and lockfile-pinned blobs while removing orphans, 1,200-node chains,
cycles → `GraphError`, remote offline/corrupt-blob fallback, remote
hits, `sync_remote` push/pull, `explain` for every reason class,
lockfile added/removed/changed/missing-blob drift, read-only `stats`,
dynamic deps (change, deletion, drop, restart, remote hit), profiles
(precedence, explicit toolchain, unknown profile, lockfile drift),
output tampering with preserved size/mtime, `plan_affected`/
`build_affected` (direct, transitive, dyndep, glob, empty), shared-CAS
sequential and concurrent, and a seeded randomized differential
incremental-vs-clean test (40 targets, random deps/actions, 8 mutated
sources — outputs identical).

## Performance (measured, this machine, `copy` chain DAG)
- Cold 2,000-target chain: **~0.53 s**
- Warm 2,000-target rebuild (all `CACHE_HIT`): **~0.39 s**
  (before: tens of seconds — recursive dep walking, per-target
  full-index rewrites, and mtime-based hashing were the cliffs)
- 1,200-node chain builds without recursion; 20-level chained diamond
  builds in well under 10 s with workers=4.
- Full test suite: 44 tests in **~4.9 s** (`python -W error -m unittest
  discover -s tests`), zero warnings.
