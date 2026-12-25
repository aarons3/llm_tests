# ForgeBuild Rescue — Design Notes

## Overview

All 9 tickets in `ISSUES.md` were addressed by fixing root causes in the
interacting modules rather than patching individual symptoms. The public
API (`BuildEngine`, `RemoteCache`, `LocalCAS`, `Target`, `BuildResult`,
`tests/test_smoke.py`) is preserved; new behaviour is additive.

Test suite: 64 tests, `python -W error -m unittest discover -s tests`
passes in ~2 s on the development machine (limit was 60 s).

---

## Root causes discovered, per module

### `hasher.py` — Ticket #1, #4
- **Bug:** `compute_action_key` hashed only `size:int(mtime)` per source.
  Same-length, same-second edits (`v1`→`v2`) produced identical keys.
  It ignored `env`, `toolchain`, `params`, `action`, `outputs`, source
  patterns/renames, glob membership changes, and completely ignored the
  `dep_output_digests` argument. Its `walk_deps` recursion re-walked the
  whole upstream graph for every target (exponential on diamonds,
  `O(N²)` on chains, `RecursionError` on deep chains).
- **Fix:** Content-addressed key over: name, action, toolchain, sorted
  env, canonical-JSON params, declared outputs, source *patterns*,
  sorted resolved sources by relative path + SHA-256 *content* hash,
  missing-pattern markers, direct dep names + their output digests.
  Transitive invalidation flows through dep digests (a dep's digest
  already encodes its inputs), so no recursive walk is needed.
  `resolve_sources` is now deterministic (sorted, deduplicated).

### `sandbox.py` — Ticket #1
- **Bug:** `run()` merged `os.environ` into every action (hermeticity
  leak) and never cleaned the output directory, so stale files survived
  rebuilds.
- **Fix:** Action env is exactly `dict(target.env)` (profile-merged by
  the engine). Output dir is removed and recreated before every run.
  `materialize_from_bytes` uses atomic temp-file+`os.replace` writes.
  Per-output-directory process-wide locks prevent concurrent engines
  sharing a `build_dir` from cleaning each other's in-flight outputs.
  New `run_with_discovered()` returns `ctx.discovered_deps` (Ticket #7)
  without changing `run()`'s return contract.

### `executor.py` — Ticket #2
- **Bug:** Parallel scheduling only checked dependents of the most
  recently completed node; a skipped/failed node could leave its
  dependents unscheduled forever (missing outcomes / hang), duplicates
  were possible in principle, and fail-fast returned while futures were
  still running (the pool then blocked on exit). Sequential mode left
  unstarted targets without outcomes.
- **Fix:** Explicit scheduler state (`pending`/`completed`/`failed`/
  `scheduled`/`in_flight`). After each completion, iteratively propagate
  `SKIPPED` to pending targets with a failed dep, then schedule all
  ready targets exactly once. Fail-fast stops scheduling, drains
  in-flight work, then marks all pending targets `SKIPPED`
  (`upstream_failed`/`cancelled`). `keep_going=True` lets independent
  branches finish. Exceptions from `run_one` become `FAILED` outcomes.

### `cas.py` — Tickets #2, #3, #4, #9
- **Bug:** `_save_index` rewrote `action_cache.json` non-atomically on
  every `put_action` from an in-memory dict loaded once at startup.
  Two engines sharing a `cache_dir` therefore overwrote each other's
  entries wholesale. `get_blob` never verified integrity. `gc` deleted
  every blob not in an explicit `keep` set — including blobs referenced
  by action entries / pinned in the lockfile. A corrupt index crashed
  `__init__`.
- **Fix:**
  - Atomic writes (unique temp file in the destination directory,
    `fsync`, `os.replace`) for blobs and the index.
  - `get_blob` verifies SHA-256; missing/corrupt raises `CacheError`.
  - Corrupt/non-dict index files are quarantined
    (`action_cache.json.corrupt-<ns>`) and the index starts empty.
  - Per-`cache_dir` process-wide lock + stamp-based refresh: every
    mutation re-reads the index from disk and merges, so interleaved
    and concurrent engines never lose entries.
  - `begin_batch`/`end_batch`: `BuildEngine.build()` coalesces all
    `put_action` calls into one merged disk write at flush — `O(V+E)`
    persistence instead of rewriting the full file per target.
  - `gc` always unions action-referenced digests with caller-supplied
    pins (engine adds lockfile pins and last-session digests).

### `graph.py` — Ticket #4
- **Bug:** Recursive `dfs` → `RecursionError` on 1,200-node chains and
  on cycles.
- **Fix:** Iterative DFS with explicit stack frames; cycle detection
  reports the actual cycle path (`A -> B -> A`) as `GraphError`.
  `BuildEngine.load_manifest` now validates the full graph eagerly.

### `remote_cache.py` — Ticket #5
- **Bug:** Prototype wrote files non-atomically, never verified blob
  integrity, and `get_action` crashed on corrupt JSON.
- **Fix:** Atomic blob/action writes, `get_blob` SHA-256 verification,
  `put_blob` digest-mismatch rejection, `has_blob`/`has_action`,
  corrupt action JSON raises `RemoteCacheError` (callers tolerate it).

### `lockfile.py` — Ticket #6
- **Bug:** `pinned_digests()` returned `set()`; `verify` never checked
  `changed` or `missing_blobs`; writes were non-atomic; entries lacked
  action keys/output digests.
- **Fix:** Atomic writes, real `pinned_digests` from `outputs` maps,
  `verify` reports `added`/`removed`/`changed`/`missing_blobs` (output
  maps only count as drift when both sides are non-empty, so a lockfile
  written before a first build does not spuriously drift).
  Engine lockfile entries now include `action_key`, `action`,
  `toolchain`, `env`, `params`, `deps`, `outputs`/`output_digests`.

### `engine.py` — Tickets #1–#9 (facade)
- Local-cache hits validate blob existence *and* integrity; missing /
  corrupt entries are evicted and the target re-executes (self-healing).
- Cache-hit materialization always re-materializes from verified CAS
  blobs, so output-directory tampering (same size/mtime or deletion)
  is repaired on the next warm build.
- Stats mutations are lock-protected; `stats()` is read-only.
- `explain()` walks the subgraph in topological order, diffing the
  current fingerprint against the closest previous record and against
  dep outcomes, returning structured `details` (changed sources/deps,
  env/toolchain/action/params diffs). `BuildResult.reasons` and
  `TargetOutcome.reason` use the same classification
  (`cache_hit`, `no_cache_entry`, `source_changed`, `env_changed`,
  `toolchain_changed`, `action_changed`, `params_changed`,
  `dep_changed`, `dynamic_dep_changed`, `missing_output`,
  `corrupt_cache`, `remote_hit`, …).
- `sync_remote(direction)` pushes blobs (verified by read-back) *before*
  publishing action entries, pulls blobs before publishing locally, and
  returns `{direction, pushed_actions, pushed_blobs, pulled_actions,
  pulled_blobs, errors}` while tolerating offline/corrupt entries.
  `build()` remote lookup is wrapped so offline/corrupt remote entries
  degrade to local execution with a warning and a `remote_errors` stat.

### `manifest.py` — Ticket #8
- Added `parse_profiles` / `parse_manifest_with_profiles` /
  `load_manifest_file_with_profiles`; `parse_manifest` and
  `load_manifest_file` keep their old return types.

---

## Design choices & tradeoffs

### Ticket #5 — Remote cache
- **Blobs-before-action ordering** is enforced in both `build(push_remote=True)`
  and `sync_remote(push)`: every blob is uploaded and read back
  (SHA-256 verified) before `put_action`. A failed blob upload aborts
  that action's publish, so remote action records never dangle.
- **Fallback, not failure:** remote lookup errors (`RemoteCacheError`,
  `OSError`, corrupt JSON/blobs) increment `remote_errors`, append a
  `BuildResult.warnings` entry, and fall through to local execution.
  `sync_remote` similarly records per-entry errors and continues.
- **Tradeoff:** `sync_remote("both")` pushes first, then pulls; a pull
  that would overwrite an identical local entry is a no-op. This keeps
  sync idempotent and cheap, at the cost of not resolving
  same-key/different-content conflicts (last local wins on pull only
  when the local entry differs — pull then replaces it with the remote
  record after blob verification).

### Ticket #6 — Explainability, lockfile, stats
- **Why a fingerprint is stored in every action record.** Diffing
  "why" requires comparing current inputs to the *previous* record,
  but the action key itself changes when inputs change, so the previous
  record cannot be found by key. Records therefore store a
  `fingerprint` (source content hashes, env, toolchain, action, params,
  outputs, dep digests) plus `dynamic_deps`/`dynamic_dep_hashes`.
  `_find_previous_record` picks the candidate with the closest
  fingerprint (source-hash match weighted highest), which also
  distinguishes multiple historical records for the same target.
- **Lockfile action keys** are computed with the same dep-digest logic
  as builds, using cached dep digests when available. A downstream
  target's lockfile entry can therefore drift when an upstream source
  changes (its dep digests change) — intentional, as it will rebuild.
- **`stats()`** never writes: it only reads counters and scans CAS
  blobs; CAS index refresh is read-only (stamp check).

### Ticket #7 — Dynamic dependencies
- Dynamic deps are validated against the *cached record's* stored
  hashes, not folded into the action key (the key cannot depend on
  deps discovered only during execution). A cached/remote record is
  trusted only if every recorded dyndep's current content hash matches;
  a mismatch (including deletion → `"missing"`) forces re-execution.
  The new record overwrites the old one under the same base key, so
  dropped dyndeps stop causing spurious rebuilds and `plan_affected`
  treats the exact-key record as authoritative.
- Tradeoff: if two different dyndep sets share the same static key,
  only the most recent set is retained. This matches "last build wins"
  semantics and keeps the index `O(1)` per target.

### Ticket #8 — Profiles
- Effective targets are computed per call: profile `env` merged
  *beneath* target env; profile `toolchain` applies only when the
  target's toolchain is `"default"`. Because env/toolchain feed the
  action key, profile switches can never produce cross-profile cache
  hits. Unknown profiles raise `ManifestError` before any work.
- Tamper detection relies on the invariant that a cache hit always
  re-materializes from verified CAS blobs rather than trusting the
  output directory.

### Ticket #9 — Watch mode & shared CAS
- `plan_affected` matches changed files against source patterns with a
  glob-to-regex translator (`*` does not cross `/`, `**` does, `**/`
  matches zero directories) and against dyndeps from the exact-key
  cached record; then expands to transitive dependents and returns
  them in global topological order. `build_affected` delegates to
  `build(targets=affected)`, which also builds (usually cache-hit)
  dependencies needed for dep outputs.
- Multi-engine safety is achieved at three layers: CAS merge-on-write
  under a per-directory lock, batch-flush merging, and per-output-dir
  sandbox locks.

---

## Edge cases tested

- Same-second / same-length edits; `mtime`-preserving tampering.
- Transitive invalidation through dep digests; glob add/remove;
  file rename; env/toolchain/action/params changes.
- Diamond graphs, `workers` 1/4/8, fail-fast vs `keep_going`,
  parallel duplicate-execution counts.
- Corrupt/missing CAS blobs, corrupt `action_cache.json`, GC
  preserving action-referenced and lockfile-pinned blobs.
- Remote offline, corrupt blob, corrupt action JSON, sync push/pull/both.
- Dynamic deps: change, deletion, persistence across restarts and
  remote hits, dropped dyndeps, `explain`, `plan_affected`.
- Profiles: precedence, toolchain default vs explicit, unknown profile,
  lockfile per profile, profile switching.
- Output tamper (same-size rewrite, deletion).
- `plan_affected`/`build_affected`, empty affected set.
- Two engines sharing one `cache_dir`: sequential interleaving and
  concurrent threads, including concurrent builds of the same target.
- Randomized differential test (seeded): 12-target chains, 5 rounds
  of random same-length and length-changing mutations; incremental
  outputs must byte-match clean builds from a fresh workspace/cache.
- Deep 1,200-node chain; cycles (including self-cycle); 20-level
  diamond DAG.

## Performance (measured after fixes, this machine)

| DAG | Cold build | Warm rebuild |
|-----|------------|--------------|
| 1,200-node chain | 0.34 s | 0.22 s |
| 2,000-node chain | 0.71 s | 0.37 s |
| Full test suite (64 tests) | — | ~2.0 s total |

Before the fixes, warm rebuilds on 2,000-target / 20-level-diamond
DAGs took tens of seconds (per the ticket reports) because
`compute_action_key` re-walked the upstream graph recursively for
every target and `put_action` rewrote the full `action_cache.json`
per target. The fixes remove the recursive walk (transitive effects
flow through dep digests) and coalesce index writes per build
(batch flush), giving linear scaling in `V + E` plus one file hash
per source file.
