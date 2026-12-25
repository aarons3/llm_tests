# ForgeBuild Rescue — Design Notes

## Root causes discovered (Tickets #1–#4)

### `hasher.py` — stale hits, hermeticity leaks
- **Root cause:** `compute_action_key` fingerprinted sources by
  `f"{size}:{int(mtime)}"` — same-second, same-length edits (`v1`→`v2`)
  collided. It also ignored `env`, `toolchain`, `params` and the
  `dep_output_digests` argument entirely, and only hashed dependency
  *names* via a recursive `walk_deps` (exponential on diamonds,
  `RecursionError` on deep chains). Renames/glob add-remove changed the
  source set but the key did not reliably capture content.
- **Fix:** content-hash every resolved source (sorted, deduped), canonical
  sorted `env`/`params` JSON, `action`, `toolchain`, `outputs`, actual
  dependency output digests, and previously discovered dynamic-dep hashes.
  No graph traversal — dependency digests already encode transitive state.
  Key computation is O(sources + deps).

### `sandbox.py` — host-env leak, stale outputs
- **Root cause:** `merged_env = dict(os.environ); merged_env.update(target.env)`
  leaked the host environment; output dirs were never cleaned, so stale
  files survived rebuilds.
- **Fix:** actions see only the effective declared `env`; the output
  directory is removed and recreated before every run and on every
  cache materialization.

### `executor.py` — duplicate runs, deadlocks, lost outcomes
- **Root cause:** the parallel scheduler checked `all(d in completed)` but
  never tracked "submitted/in-flight", and when a dependent was marked
  `SKIPPED` its own dependents were never re-examined — they vanished
  from `outcomes`. On `keep_going=False` it returned while futures were
  still running, losing in-flight results and never marking unstarted
  targets. Sequential fail-fast likewise dropped trailing targets.
- **Fix:** ready-set scheduler — submit exactly once, only when all
  in-order deps completed successfully; failure/skip propagates
  transitively to dependents; fail-fast drains in-flight futures, then
  marks every unstarted target `SKIPPED`. Sequential mode does the same.

### `cas.py` — corruption, unsafe GC, multi-engine clobbering
- **Root cause:** `get_blob` returned bytes without verifying the hash;
  `gc()` deleted every blob not in an ad-hoc keep set (ignoring action
  records and lockfile pins); a corrupt `action_cache.json` crashed
  `_load_index` via unguarded `json.loads`; `put_action` overwrote the
  whole index from stale in-memory state, wiping sibling engines'
  entries; every `put_action` rewrote the full file (O(N²)).
- **Fix:** verified blob reads (`CacheError` on mismatch/missing), atomic
  temp-file + `os.replace` writes everywhere, corrupt index quarantined
  (`*.json.corrupt*`) instead of crashing, GC keeps every digest
  referenced by any action record plus lockfile pins and the last
  session's digests. Index updates reload-merge under a process-wide
  per-cache-dir threading lock plus a portable mkdir file lock; a
  batch API (`begin_batch`/`end_batch`) makes a build rewrite the index
  once. Stamp-based refresh avoids re-reading unchanged indexes.

### `graph.py` — deep-DAG crash / obscure cycles
- **Root cause:** recursive DFS `subgraph` → `RecursionError` at ~1,000
  depth; cycles surfaced as recursion errors.
- **Fix:** iterative closure + Kahn topological sort with deterministic
  manifest ordering, cycle extraction reporting the involved targets, and
  eager acyclicity validation in `BuildGraph.__init__`.

## Tickets #5 & #6 — design choices & tradeoffs

### Remote cache (#5)
- Local miss → verified remote lookup → on any `RemoteCacheError`/`OSError`
  or corrupt/missing blob, record a warning + `remote_errors` stat and
  fall back to local execution. Every remote blob is hash-verified by
  `RemoteCache.get_blob` *and* re-checked against the expected digest
  after `put_blob` before import.
- **Atomic push ordering:** blobs are uploaded and read-back verified
  *before* `put_action` publishes the record — no dangling remote
  actions. Push failures warn but never fail a local build.
- `sync_remote()` returns `{direction, pushed_actions, pushed_blobs,
  pulled_actions, pulled_blobs, errors}` and continues past per-entry
  errors; offline sync is reported, not raised.
- Dynamic-dep records are keyed by discovered deps a fresh engine does
  not know yet, so a by-target remote search re-validates the candidate
  key against *current* dynamic-dep contents before accepting a hit.
- Tradeoff: `sync_remote("both")` pushes then pulls (pull skips keys
  already present locally).

### Explainability / lockfile / stats (#6)
- Every cache record stores a full `fingerprint` (sources, env,
  toolchain, action, params, outputs, dep digests, dynamic deps).
  `explain()` (read-only, no stat mutation) and build reasons compare
  fingerprints field-by-field to produce
  `cache_hit`, `remote_hit`, `no_cache_entry`, `source_changed`,
  `dyndep_changed`, `env_changed`, `toolchain_changed`, `action_changed`,
  `params_changed`, `dep_changed`, `corrupt_cache`, `missing_output`,
  `output_tampered`. `BuildResult.reasons` mirrors outcome reasons.
- Lockfile entries now carry exact `action_key`, `outputs` digests
  (only trusted when the cached record matches the current key),
  toolchain, env, params and dynamic deps; writes are atomic.
  `verify_lockfile` reports `added`/`removed`/`changed`/`missing_blobs`
  (hash-verified) and `gc()` preserves lockfile-pinned digests.
- `stats()` snapshots counters under a lock and only reads CAS state.

### Dynamic deps (#7)
- `ctx.record_dep()` paths are hashed after execution and persisted in
  the action record. The stored record is **re-keyed under the newly
  discovered dep set** — otherwise dropping a dep would miss forever.
  Lookup keys use the *previous* run's discovered set, so edits/deletions
  (including same-second/same-length) invalidate, and dropped deps stop
  invalidating. Dynamic deps survive restarts and remote hits/pushes.

### Profiles & tamper (#8)
- Profiles are parsed/validated in `manifest.py`; effective targets merge
  profile env *beneath* target env and apply profile toolchain only when
  the target's toolchain is `"default"`. Unknown profiles raise
  `ManifestError`. Profile state feeds the action key, so profiles can
  never cross-hit.
- Cache hits verify blob hashes and check materialized outputs by
  content hash; missing/tampered outputs are re-materialized from CAS
  (status stays `CACHE_HIT`, reason `missing_output`/`output_tampered`).

### Watch mode & shared CAS (#9)
- `plan_affected()` matches changed files against direct sources
  (literal, `fnmatch`, `Path.match`), glob patterns and previously
  discovered dynamic deps, then adds transitive dependents and returns
  a topological subset. `build_affected()` builds only that subgraph;
  deps outside it are resolved from CAS, falling back to a normal build
  if any dep is not cache-resolvable.
- Multi-engine safety comes from the CAS reload-merge/locking/batch
  design above — verified by interleaved and concurrent-thread tests.

## Edge cases tested
Same-second/same-length edits with forced identical mtimes; transitive
invalidation; env/toolchain/action/params/rename/glob changes; hermetic
env and stale-file removal; diamond races (workers=8, repeated);
fail-fast vs `keep_going` (sequential and parallel); corrupt and missing
blobs with self-healing; truncated index recovery; GC pin preservation;
remote offline/corrupt/missing blobs and push/pull sync; deep 1,200-node
chains; cycles; dynamic dep add/edit/delete/drop across restarts and
remote hits; profile precedence and isolation; output tampering
(same-size/mtime and deletion); watch-mode planning/building; two
engines sharing one CAS sequentially and concurrently; and a randomized
differential test comparing incremental vs clean builds on a 40-target
random DAG with mutated inputs.

## Performance (measured after fixes, this machine)

| Scenario | Result |
|---|---|
| 2,000 independent targets, cold | 1.24 s |
| 2,000 independent targets, warm (all `CACHE_HIT`) | 0.59 s |
| 20-level chained diamond, cold / warm | 0.024 s / 0.015 s |
| 1,200-node linear chain, workers=4 | < 30 s bound; completes (was `RecursionError`) |
| Full test suite (36 tests) | ~3.4 s, `python -W error` clean |

Before the fixes the diamond case was exponential (`walk_deps` visited
2²⁰ paths) and the 1,200-chain crashed; the per-target full-index
rewrite made cold builds O(N²) in file IO. Both are now linear.
