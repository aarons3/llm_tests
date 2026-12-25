# Design Notes — ForgeBuild Rescue & Evolution

## Root causes discovered

### Ticket #1 — Stale hits / hermeticity (`hasher.py`, `sandbox.py`)
- `compute_action_key` fingerprinted sources with `st_size:int(mtime)` — same-second, same-length edits collided. It also omitted `env`, `toolchain`, `params`, and used a recursive dep walk instead of dep output digests, so upstream changes did not reliably invalidate downstream targets.
- Fix: content-hash every source file (sorted by relative path), include name/action/outputs/toolchain/env/params, and direct dep output digests (transitivity flows through output digests). Glob expansion is sorted/deduped, so added/removed/renamed files change the key.
- `SandboxRunner` merged `os.environ` into action env and never cleaned the output dir. Fix: env is exactly the (profile-merged) target env; output dir is removed and recreated before each execution and on materialization.

### Ticket #2 — Parallel races (`executor.py`, `cas.py`)
- Parallel executor re-scheduled dependents on every dependency completion, with no `scheduled` set — diamonds ran targets twice and could start `D` early. Fail-fast returned while futures were still in flight.
- Fix: Kahn-style `remaining` counts + `scheduled` set (exactly-once), dependents scheduled only when all deps complete; `keep_going=False` stops scheduling, drains in-flight futures, then marks all unstarted targets `SKIPPED`; `keep_going=True` propagates `SKIPPED` transitively while independent branches run.
- CAS wrote blobs directly and rewrote `action_cache.json` wholesale on every `put_action`. Fix: atomic temp-file + `os.replace` writes, SHA-256 verification on read, deferred index flush with disk-merge-on-write and a global index lock (see #9).

### Ticket #3 — CAS corruption / GC (`cas.py`, `engine.py`, `lockfile.py`)
- `get_blob` returned bytes unverified; `gc()` deleted every file not in an explicit keep set (ignoring action-cache references and `forge.lock` pins); corrupt `action_cache.json` crashed startup.
- Fix: verified reads, corrupt/missing blob on a cache hit evicts the action entry and re-executes (self-healing), corrupt index is quarantined to `action_cache.json.corrupt` and rebuilt empty, and `gc()` keeps all digests referenced by action-cache entries plus lockfile pins plus the last session.

### Ticket #4 — Deep DAG / scale (`graph.py`, `hasher.py`, `cas.py`)
- Recursive DFS in `subgraph()` and recursive `walk_deps` caused `RecursionError` at ~1,200 depth and obscure cycle errors.
- Fix: iterative DFS + iterative coloring cycle detection raising `GraphError` with the cycle path, at graph construction. Hashing is `O(V+E)` (direct dep digests only, no recursive re-hashing); the action-cache index is flushed once per build instead of rewriting the whole file per target (`O(N²)` → `O(N)`).

## Design choices & tradeoffs (Tickets #5 & #6)

### #5 Remote cache
- `RemoteCache` now verifies blob hashes on read/write and writes actions/blobs atomically. Engine remote lookup catches `RemoteCacheError`/`OSError`, records `remote_errors` + a warning, and falls back to local execution. Push ordering is blobs-then-action everywhere (build `push_remote` and `sync_remote`), so no dangling action records are observable. `sync_remote` tolerates per-entry corruption/offline errors and returns a summary dict. Tradeoff: verification costs one extra hash per remote blob; acceptable vs. silent corruption.
- Local cache hits always re-materialize from verified CAS blobs, which also fixes output tampering (#8).

### #6 Explainability / lockfile / stats
- Each action record stores a full `fingerprint` (source/dyndep hashes, dep digests, env, toolchain, action, params, outputs). `explain()` recomputes the current fingerprint and diffs it against the cached one, yielding `cache_hit` / `no_cache_entry` / `source_changed` / `dyndep_changed` / `dep_changed` / `env_changed` / `toolchain_changed` / `action_changed` / `params_changed` / `missing_output` / `corrupt_cache`, plus structured `changed_*` details. `BuildResult.reasons` mirrors per-target outcome reasons.
- Lockfile entries now include exact `action_key`, output digests, toolchain, env, params, deps, and dyndeps; writes are atomic; `verify_lockfile()` reports `added`/`removed`/`changed`/`missing_blobs`. `stats()` is a pure snapshot (no counters mutated by reading).

## Other features
- **#7 dyndep:** `ctx.record_dep()` results are hashed and stored in the action record (survives restarts and remote push/pull). The final action key is recomputed *including* discovered dyndeps after execution, so subsequent builds key correctly. Dropping a dyndep removes it from the fingerprint, so later edits to it no longer invalidate.
- **#8 profiles:** top-level `profiles`; profile env merges beneath target env; profile toolchain applies only when target toolchain is `"default"`; unknown profiles raise `ManifestError`. Profiles feed the action key, so cross-profile hits are impossible.
- **#9 watch mode / shared CAS:** `plan_affected` matches direct sources (glob-aware), dyndeps, then transitive dependents in topological order; `build_affected` builds only the affected subset (materializing cached dep outputs when needed). Shared-CAS safety comes from refresh-before-read, merge-on-write, deferred flush, and a global index lock.

## Edge cases tested
Same-second/same-length edits; transitive invalidation; env/toolchain/action/params changes; glob add/remove; env leakage; stale output files; diamond concurrency (workers=8, exactly-once); fail-fast vs `keep_going`; CAS blob corruption/missing; truncated index; GC pin preservation; 1,200-node chains; cycle detection; remote offline/corrupt blobs; sync push/pull; explain reasons; lockfile drift; stats read-only; dyndep change/delete/drop + restart persistence; profiles (merge precedence, unknown profile); output tampering (same-size and deletion); `plan_affected`/`build_affected`; multi-engine shared CAS sequential + concurrent threads; randomized differential incremental-vs-clean builds (seed 42, 30 targets, 8 mutation rounds).

## Measured performance (2,000-target chain, this machine)
- Cold build: **0.60 s**
- Warm rebuild (all `CACHE_HIT`): **0.36 s**
- Full test suite: 37 tests in **~2.0 s**, `python -W error -m unittest discover -s tests` passes cleanly.
