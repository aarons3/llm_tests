# ForgeBuild — Design Notes (Rescue & Evolution)

## Root causes discovered per module

### `hasher.py` (Ticket #1, #4)
- Action keys used `size:int(mtime)` per source. Same-second, same-length edits
  (`"v1"→"v2"`) produced identical keys → stale `CACHE_HIT`.
- `env`, `toolchain`, `params`, `action` were not hashed; renames/glob
  membership were only partially captured.
- `walk_deps` recursively hashed every transitive dependency *name* on every
  target: exponential on diamond DAGs (2^levels) and ignored actual dep
  *output digests*, so an upstream rebuild did not invalidate downstream.
  Fix: content-SHA256 of every source (by relative path, sorted), canonical
  JSON `params`, `env`/`toolchain`/`action`/`outputs`, and direct dep output
  digests only — `O(V+E)` total, invalidation propagates through digests.

### `graph.py` (Ticket #4)
- Recursive DFS → `RecursionError` on 1,200-node chains; cycle detection was
  also recursive and only triggered on `subgraph()`.
  Fix: explicit-stack iterative DFS with a visiting set (ancestors only, so
  diamonds are not false cycles), cycle path reported in `GraphError`, and
  cycle validation eagerly in `BuildGraph.__init__`.

### `executor.py` (Ticket #2)
- Parallel scheduler submitted a dependent when *any* completion triggered it
  without checking `in_flight`/`submitted`: the second dep completing in the
  same batch re-submitted the dependent (duplicates), and dependents of
  `SKIPPED` targets were never revisited.
- Fail-fast returned while futures were in flight, leaving incomplete
  outcomes / apparent hangs.
  Fix: `submitted` guard, topological `schedule_ready()` pass that marks
  transitive `SKIPPED` and submits only when all deps are `completed`,
  fail-fast cancels queued futures, drains running ones, and marks all
  unstarted targets `SKIPPED`. Sequential path now also materialises a
  `SKIPPED` outcome for every remaining target on fail-fast.

### `cas.py` (Ticket #2, #3, #4, #9)
- `_save_index` rewrote the whole `action_cache.json` on every `put_action`
  (O(N²) on 2,000 targets) and `put_action` overwrote the file from stale
  in-memory state, clobbering other engines.
- `get_blob` never verified integrity; `gc` deleted every blob not in an
  explicit keep-set, including action-referenced and lockfile-pinned blobs.
- Corrupt index JSON crashed construction.
  Fix: shared per-cache-dir lock (same-process engines/threads), stat-stamp
  refresh-merge before every write, atomic temp-file+`os.replace` writes
  (same directory), SHA-256 verification on blob reads (and rewrite of
  corrupt blobs on put), corrupt index quarantined to
  `action_cache.json.corrupt-<ts>` and recovered as empty, GC keeps every
  digest referenced by any action record plus caller keep-set. Engine
  stages action records (`flush=False`) and flushes once per build.

### `sandbox.py` (Ticket #1)
- `merged_env = dict(os.environ)` leaked the host environment; output
  directories were never cleaned, so stale files lingered.
  Fix: `ctx.env` is exactly the (profile-effective) declared `env`; output
  dir is removed/recreated before each run. `run_ex()` returns
  `discovered_deps` for dyndep persistence while `run()` keeps its old
  signature.

### `remote_cache.py` / engine remote paths (Ticket #5)
- Prototype wrote blobs/actions non-atomically, never verified digests, and
  engine pushed action before blobs and crashed on offline/corrupt remote.
  Fix: verified+atomic `put_blob`/`put_action`, verified `get_blob`,
  `RemoteCacheError` on corrupt JSON/blobs. Engine: local miss → remote
  lookup (verified, dyndep-checked, blobs into local CAS *before* local
  action entry); any remote error → warning + `remote_errors` stat +
  graceful local execution. Push uploads+verifies blobs before publishing
  the action record. `sync_remote` pushes then pulls (pull skips keys
  already local), tolerating corrupt/offline entries with an `errors` list.

### `lockfile.py` / `stats()` (Ticket #6)
- `pinned_digests()` always returned `∅`; `verify` ignored `changed` and
  `missing_blobs`; writes were non-atomic.
  Fix: atomic writes, pinned digests collected from lockfile entries,
  `verify` reports `added`/`removed`/`changed` (full entry comparison) and
  `missing_blobs`. Engine lockfile entries now carry exact `action_key`,
  source fingerprints, output digests, `dyn_deps`, env/params/toolchain,
  computed in topological order from current dep digests. `gc()` unions
  lockfile pins. `stats()` is a pure read (copy of counters + CAS scan).

### `engine.py` (Tickets #1, #5–#9)
- Cache-hit path trusted `has_blob` without integrity/output checks: corrupt
  blobs were materialised, tampered/missing outputs were served stale.
  Fix: verify every blob via `get_blob`; on corruption/missing, evict the
  action entry and rebuild (self-healing, reason `corrupt_cache`).
  Output files are re-hashed against cached digests; tamper/missing outputs
  are re-materialised from verified CAS blobs with reason
  `output_tampered`/`missing_output`.
- `explain()` was a stub. Fix: sequential key computation over the
  subgraph so dep changes are detected (`dep_changed`), plus diffs against
  the previous record for `source_changed`/`env_changed`/`toolchain_changed`/
  `action_changed`/`params_changed`, `dyndep_changed`, `corrupt_cache`,
  `missing_output`, `cache_hit`, `no_cache_entry`, with structured details.
  `BuildResult.reasons` mirrors these causes.
- Profiles: merged beneath target `env` (target wins), toolchain applied
  only when target toolchain is `"default"`; unknown profile →
  `ManifestError`. Effective targets feed hashing everywhere, so profiles
  never cross-hit.
- Dyndeps: `ctx.record_dep()` hashes are persisted in the action record
  (local + remote), validated on every cache/remote hit (changed/deleted →
  rebuild), and replaced wholesale on rebuild so dropped deps stop
  triggering. `plan_affected` matches direct sources/globs *and* recorded
  dyndeps, returning direct + transitive dependents in topological order;
  `build_affected` pre-resolves unaffected deps from cache and builds only
  the affected subgraph (falling back to a dep-inclusive build when a dep
  has no cached output).

## Design choices & tradeoffs (Tickets #5, #6)

- **Remote-first vs local-first:** local CAS is checked first (cheapest,
  trusted); remote is only a fallback. Remote hits are only promoted after
  blob verification, and push order is blobs-then-action so a remote action
  never dangles. Push/remote failures never fail a build — they degrade to
  local execution with a warning/stat, which suits offline CI.
- **Dyndep keying:** dyndeps are *validated* against the cached record
  rather than folded into the action key. Folding them in would require the
  previous record to compute the key (chicken-and-egg) and would break
  remote-hit lookup; validation preserves the key, survives restarts and
  remote hits, and naturally drops stale deps on rebuild. Cost: one extra
  hash per dyndep per warm build (still `O(total dyndep bytes)`).
- **Explainability vs performance:** `explain()` recomputes keys for the
  whole dependency subgraph of one target (not the whole manifest) and is
  read-only (no stats/CAS writes). `BuildResult` reasons are derived from a
  single previous-record diff, not a full fingerprint search.
- **CAS batching:** staging + single flush trades a small crash-window
  (unflushed staged entries lost if the process dies mid-build) for
  O(1) index writes per build. Multi-engine safety is preserved because
  flush refresh-merges disk state under the shared lock.

## Edge cases tested

Same-second/same-length edits; transitive invalidation; env/toolchain/
action/params changes; rename & glob add/remove (note: removing a glob
file that restores a previously-built state correctly yields a cache hit);
host-env leak & stale output files; diamond concurrency (15× workers=4);
fail-fast vs `keep_going`; CAS blob corruption/missing self-healing;
corrupt `action_cache.json` recovery; GC preserving action- and
lockfile-pinned blobs; 1,200-node chains; cycles; remote offline/corrupt
fallback, push/pull sync, offline sync; explain reasons & lockfile drift
(added/removed/changed/missing blobs); dyndep change/delete, restart
persistence, dropped-dep non-triggering, remote-hit preservation;
profiles precedence/unknown/cross-profile isolation; output tamper with
preserved size+mtime and deletion; `plan_affected`/`build_affected`
(direct, transitive, glob, dyndep, empty); multi-engine shared CAS
sequentially interleaved and concurrently; randomized differential
incremental-vs-clean build (seed 42, 30-target DAG).

## Measured performance (2,000-target DAG, this machine)

- Cold build: **~0.59 s**; warm (all `CACHE_HIT`) rebuild: **~0.22 s**
  (previously tens of seconds due to recursive dep hashing + per-target
  full index rewrites). Full test suite: 47 tests in ~1.3 s, all under
  `python -W error -m unittest discover -s tests`.
