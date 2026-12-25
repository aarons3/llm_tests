# ForgeBuild Rescue — Design Notes

## Root causes discovered

### Ticket #1 — Hermeticity / hashing (`hasher.py`, `sandbox.py`)
- `compute_action_key` fingerprinted sources by `size:int(mtime)` only: same-length, same-second edits collided. It omitted `env`, `toolchain`, `params`, and used only dependency *names* via a recursive `walk_deps`, so upstream output changes did not invalidate downstream targets. Fixed: SHA-256 content hashes of every resolved source (sorted by workspace-relative path), direct-dep output digests, env/toolchain/params/outputs, and previously discovered dyndeps. No recursive walks.
- `SandboxRunner.run` merged `os.environ` into the action env and never cleaned the output directory. Fixed: env is exactly the effective target env; the output directory is removed before each execution. `materialize_from_bytes` now writes via a temp file + `os.replace` in the target directory.

### Ticket #2 — Parallel executor / CAS (`executor.py`, `cas.py`)
- The parallel scheduler submitted dependents as soon as *any* dependency finished, re-submitted targets, returned on first failure while in-flight futures were abandoned, and never cascaded `SKIPPED`. Rewritten with pending-dependency counts, a `submitted` set (exactly-once), transitive skip propagation, fail-fast draining of in-flight work, and `keep_going` completion of independent branches.
- `LocalCAS` wrote `action_cache.json` wholesale from in-memory state, non-atomically, without locking or re-reading. Fixed with an RLock, per-path process-wide locks, stamp-based reload-and-merge on every access, batched flush (50 puts, flushed at build end), atomic temp-file writes, and verified blob writes.

### Ticket #3 — CAS corruption / GC (`cas.py`, `engine.py`, `lockfile.py`)
- `get_blob` returned bytes unverified; `gc` deleted every blob not in an explicit keep-set, ignoring action-cache references; a corrupt `action_cache.json` crashed startup. Fixed: `get_blob` verifies SHA-256 and raises `CacheError`; the engine evicts the bad action entry and re-executes (self-healing); corrupt indexes are quarantined (`*.corrupt.<ts>.json`) and recovered empty; `gc` always preserves blobs referenced by action-cache entries, plus lockfile pins and last-session digests.

### Ticket #4 — Deep DAGs / scale (`graph.py`, `hasher.py`, `cas.py`)
- `BuildGraph.subgraph` used recursive DFS (`RecursionError` on 1,200-deep chains, poor cycle errors). Replaced with iterative DFS and an explicit iterative cycle check reporting the cycle path. Hashing is now O(V+E) (direct deps only); the action index is batch-flushed instead of rewritten per target.
- Measured (local, 2,000 independent targets): cold build ≈ 2.1 s, warm rebuild ≈ 0.43 s (previously tens of seconds reported; warm path now hashes contents once per target, checks blobs, and rematerializes).

## Tickets #5 & #6 — Remote cache, explainability, lockfile, stats

### Remote sync (`remote_cache.py`, `engine.py`)
- Remote writes are atomic (temp + replace); `get_blob` verifies SHA-256; corrupt action JSON raises `RemoteCacheError`.
- `build()` falls back to remote on a local miss, verifies every blob, and on offline/corrupt/missing data records a warning + `remote_errors` stat and falls back to local execution. Pushes upload blobs *before* publishing the action record (no dangling remote actions). `sync_remote(direction)` returns `pushed/pulled_actions`, `pushed/pulled_blobs`, and per-item `errors`, tolerating individual failures.

### Explainability / lockfile / stats
- Records store a full `fingerprint` (sources, dep digests, env, toolchain, action, params, outputs, dyndeps). `explain()` / `BuildResult.reasons` diff the current fingerprint against the previous record, yielding `cache_hit`, `no_cache_entry`, `source_changed`, `env_changed`, `toolchain_changed`, `action_changed`, `dep_changed`, `dyndep_changed`, `missing_output`, `corrupt_cache`, `remote_hit`, etc.
- Lockfiles are written atomically and contain exact `action_key`, `output_digests`, toolchain, env, params, deps, fingerprint and dyndeps. `verify_lockfile()` reports `ok/added/removed/changed/missing_blobs`; `gc()` preserves lockfile-pinned digests.
- `stats()` is read-only (returns copies; CAS stats reload the index stamp without mutating disk state).

## Tickets #7–#9
- **Dyndeps:** `ctx.record_dep()` is captured per execution; the engine persists per-target dyndep digests in `dyndeps.json` (merged/atomic like the action index) and stores them in action records, so they survive restarts and remote hits/pushes. Keys include previously known dyndep contents (missing = marker), so same-second/same-length edits and deletions invalidate; the key is recomputed after execution with the newly discovered set, and an empty discovered set clears the index — dropped deps no longer cause spurious rebuilds.
- **Profiles:** `profiles` are parsed at load; `build/explain/write_lockfile/verify_lockfile` accept `profile=`. Profile env merges *beneath* target env; profile toolchain applies only when the target toolchain is `"default"`. Unknown profiles raise `ManifestError`. Effective targets are copies — manifests are never mutated, and keys include effective env/toolchain, preventing cross-profile hits.
- **Tamper detection:** cache hits verify materialized outputs against CAS digests; tampered/missing outputs are rematerialized from verified CAS blobs.
- **Watch mode:** `plan_affected()` matches changed files against source globs (fnmatch) and stored dyndeps, then adds transitive dependents in topological order; `build_affected()` builds only that subgraph (empty ok result when none).
- **Multi-engine shared CAS:** stamp-based reload-and-merge plus per-path locks in `flush()`/`_save_dyndeps()` prevent one engine clobbering another's entries, sequentially or concurrently.

## Edge cases tested
Same-second/same-length edits, mtime-restored edits, glob add/remove, env/toolchain/action/params changes, transitive invalidation, hermetic env, stale-output cleanup, diamond exactly-once under 8 workers (5 rounds), fail-fast vs `keep_going`, blob corruption self-healing, corrupt index recovery, GC pin preservation, remote push/hit, offline/corrupt remote fallback, `sync_remote` push/pull, explain reasons, lockfile drift, output tampering (same-length + deletion), dyndep change/delete/drop/restart, profiles (precedence, explicit toolchain, unknown profile), `plan_affected`/`build_affected`, interleaved and concurrent shared-CAS engines, 1,200-node chain, 2,000-target warm rebuild, and a randomized differential incremental-vs-clean test (30 targets, 6 random edit rounds).

## Compatibility
All pre-existing `BuildEngine`/`RemoteCache` signatures and `tests/test_smoke.py` are preserved; `python -W error -m unittest discover -s tests` passes with zero warnings.
