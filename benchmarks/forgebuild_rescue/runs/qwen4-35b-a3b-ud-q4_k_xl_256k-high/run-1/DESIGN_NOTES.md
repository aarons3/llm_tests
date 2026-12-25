# ForgeBuild Rescue & Evolution — Design Notes

This document records the root-cause analysis behind Tickets #1–#4, the design
choices and tradeoffs for Tickets #5–#9, the edge cases covered by the test
suite, and measured before/after performance on large DAGs.

All work is Python 3 standard library only, runs cleanly on POSIX and Windows
(no hardcoded path separators in filesystem operations, atomic temp-file
writes inside the target directory, no leaked file handles).

---

## 1. Root causes discovered, per module

### `forgebuild/hasher.py` (Ticket #1, #4)
* **Action keys were fingerprinted with `f"{st_size}:{int(st_mtime)}"`.**
  Filesystem mtime has second granularity, so a same-second, same-length edit
  (e.g. `"v1"` → `"v2"`) produced an identical key → silent stale `CACHE_HIT`.
  Renaming a file while keeping its bytes, or glob membership changes, were
  equally unreliable.
* **`env`, `toolchain`, `params` were never hashed into the key** — only the
  target name, action name, source metadata, dep *names*, and output names.
  Changing any of those fields could not invalidate the cache.
* **Dependency inputs were represented by dep *names*, not dep output
  digests.** When an upstream target was rebuilt with new content, the
  downstream key was unchanged → downstream served stale artifacts even though
  the upstream rebuilt cleanly (the classic "transitive stale hit").
* **`walk_deps` recursively re-walked the entire transitive dependency graph
  for every target** (no memoization) — O(V·E) key computation that both
  destroyed warm-rebuild scale (Ticket #4) and blew the Python recursion limit
  on deep chains (`RecursionError` during builds).
* `resolve_sources` built glob patterns by string-concatenating the workspace
  path (`str(workspace_dir / pat)`), which breaks when the workspace path
  itself contains glob metacharacters, and produced nondeterministic ordering.

**Fix:** content-addressed keys (`KEY_VERSION = "forgebuild-action-v2"`):
SHA-256 of every source file's *content*, plus canonical JSON of env/params,
toolchain, action name, and the *resolved output digests of direct
dependencies* (supplied by the executor in topological order — no recursive
graph walking). Glob resolution moved to `pathlib.Path.glob` with sorted,
deduplicated, POSIX-normalized results. Declared-but-missing literal sources
are sentinel-marked (`"missing"`) so file appearance/disappearance changes the
key. The version bump guarantees old caches can never produce false hits.

### `forgebuild/graph.py` (Ticket #4)
* `subgraph()` used a recursive DFS — a 1,200-node linear chain (especially
  when the deepest node is requested/iterated first) exceeded the recursion
  limit → `RecursionError` instead of a usable order or a clean `GraphError`.
* Cycle detection existed but reported only "cycle detected at X" with no
  cycle path, and could itself `RecursionError` before detecting anything.

**Fix:** fully iterative post-order DFS with an explicit stack and
white/gray/black state; back edges raise `GraphError` containing the concrete
cycle path (`Dependency cycle detected: x -> y -> x`). Verified to 20,000-deep
chains.

### `forgebuild/cas.py` (Ticket #2, #3, #9)
* **`get_blob` never verified content** — a bit-flipped blob was handed
  straight to output materialization.
* **`_load_index` called `json.loads` unguarded** — one truncated
  `action_cache.json` crashed every subsequent engine start.
* **All writes were in-place** (`write_text`/`write_bytes` directly onto the
  final path) — partial writes on interruption, and torn reads for concurrent
  workers.
* **`gc()` collected by filename only**, ignoring blobs referenced by live
  action-cache records and blobs pinned in `forge.lock` → subsequent builds
  crashed with `CacheError`/`FileNotFoundError`.
* **`_actions` was an in-memory dict saved wholesale after every
  `put_action`** — (a) O(V²) persistence cost on large builds (one full-file
  rewrite per target) and (b) any second `LocalCAS` instance sharing the
  `cache_dir` clobbered the first engine's entries on its next save.

**Fix:** SHA-256 verification on every blob read with quarantine-aside of
corrupt blobs and `CacheError` signaling (engine evicts the action record,
rebuilds, and re-puts — self-healing); tolerant index load that quarantines a
malformed index and surfaces a warning instead of crashing; atomic temp-file +
`os.replace` writes everywhere; `gc()` now preserves the union of
action-record references, lockfile pins, and session digests, and prunes empty
shard directories. Persistence is now **buffered**: `put_action` only marks
dirty, and `flush()` re-reads the on-disk index under a per-index-path lock,
merges (own records win, deletions applied via tombstones), and atomically
rewrites once — so sibling engines never lose each other's entries. Cache
misses transparently reload the on-disk index when it changed underneath
(`_reload_if_changed`), giving cross-engine visibility.

### `forgebuild/executor.py` (Ticket #2)
* **No "scheduled" guard**: on a diamond `A → {B,C} → D`, when B and C
  completed in the same `wait()` batch, D could be submitted once per
  completed dependency before its first future finished → the same target
  executed twice (duplicate `A`-style runs observed in CI).
* **Failure handling was incomplete**: skipped targets were not propagated
  transitively (dependents of skipped targets hung waiting forever), and
  fail-fast `return`ed from inside the `ThreadPoolExecutor` context — leaving
  unstarted targets unreported and passively waiting on in-flight work
  (the reported "hangs").
* Sequential fail-fast `break`ed without producing outcomes for the remaining
  targets, so `BuildResult` silently omitted them.

**Fix:** a `scheduled` set makes submission exactly-once; dependents start
only when *all* in-scope deps completed successfully; `skip_subtree` marks
transitive dependents `SKIPPED/upstream_failed` while healthy branches keep
building under `keep_going=True`; fail-fast cancels pending futures
(`Future.cancel()`), drains running ones (bounded, never deadlocking), and
every requested target ends with a final outcome (`SKIPPED/upstream_failed`
for tainted subtrees, `SKIPPED/aborted` otherwise). The tainted set is
computed once per build (O(V+E), not per remaining target).

### `forgebuild/sandbox.py` (Ticket #1)
* **`merged_env = dict(os.environ)` leaked the entire host environment** into
  every action — non-hermetic builds (PATH/HOME/etc. could change action
  behavior without any key change).
* **The output directory was never wiped before execution**, so stale files
  from previous runs lingered alongside fresh outputs.
* Actions could not report dynamically discovered inputs (no channel for
  `ctx.record_dep()` results to reach the engine).

**Fix:** actions see only the target's declared `env`; the output directory is
removed and recreated before every execution; `SandboxRunner.run` returns
`(produced_outputs, discovered_dyndeps)`.

### `forgebuild/engine.py` (Tickets #1–#9)
* The remote-cache path trusted unverified remote records/blobs, had no
  offline/corruption fallback, and **pushed the action record *before* its
  blobs** (dangling remote action records).
* `explain()`, `sync_remote()`, `plan_affected()` were stubs.
* No profile support, no output-tamper detection, no dyndep persistence or
  verification, lockfile carried no digests, and `gc()` only kept the last
  session's digests.

### `forgebuild/lockfile.py` (Ticket #6)
* Entries carried only action/toolchain/deps — no action keys or output
  digests; `verify()` compared only target *name sets* (never reported
  `changed` or `missing_blobs`); `pinned_digests()` always returned the empty
  set (so GC could never honor pins); writes were non-atomic.

**Fix:** lockfile v2 with per-target `action_key`, `outputs` digests,
toolchain, action, deps, env, source fingerprint and dyndep list; precise
drift reporting (`added`/`removed`/`changed` + `changed_details` +
`missing_blobs`); `pinned_digests()` feeds `engine.gc()`; atomic writes.

### `forgebuild/manifest.py` / `models.py` / `remote_cache.py`
* Manifests had no `profiles` concept (added via backwards-compatible
  `parse_manifest_with_profiles` / `load_manifest_file_with_profiles`; the
  original `parse_manifest`/`load_manifest_file` signatures are unchanged).
* `RemoteCache` performed no integrity verification, wrote non-atomically, and
  exposed no `has_blob`; corrupt action JSON crashed readers. All addressed
  (see below).

---

## 2. Design choices & tradeoffs

### Ticket #5 — Verified remote cache sync & resilience

**Ordering (push):** blobs are uploaded and verified *before* the action
record is published — both in `build(push_remote=True)` (`_push_to_remote`)
and `sync_remote(direction="push"|"both")`. `RemoteCache.put_blob` writes
atomically and then **reads the bytes back and re-hashes them** (verify-after-
write); a failed verification quarantines the upload and raises
`RemoteCacheError`, so an action record is never published whose blobs are
missing or corrupt. A test asserts the exact event ordering (every blob event
precedes its action-record event).

**Fetch verification:** `RemoteCache.get_blob` hashes every served blob
against its digest and quarantines corrupt blobs; the engine *additionally*
re-verifies each fetched blob before it enters local CAS (defense in depth —
a compromised/misbehaving remote backend can never inject bad content).

**Graceful degradation:** every remote interaction during `build()` is wrapped;
`RemoteCacheError`/`OSError` (offline, missing, corrupt, unreadable) increments
`stats()["remote_errors"]`, appends a human-readable warning to
`BuildResult.warnings`, and falls through to local execution — the build
always succeeds. The same tolerance applies to corrupt remote *action records*
(quarantined, typed error raised, caller degrades).

**`sync_remote(direction)`** returns
`{direction, pushed_actions, pushed_blobs, pulled_actions, pulled_blobs,
errors[]}`. A connectivity probe (`list_action_keys`) prevents error-list spam
when the remote is entirely offline (one error entry instead of one per
record); per-record failures (corrupt JSON, missing blobs) are collected
individually. Pull skips records already present locally; push skips blobs the
remote already has.

**Tradeoffs:**
* Verify-after-write doubles remote I/O. Chosen deliberately: the ticket's
  core guarantee ("never observe dangling remote action records") is worth
  more than halved push throughput for a directory-backed cache.
* The remote is directory-backed (stdlib-only constraint, deterministic
  tests). The verification/quarantine logic lives behind the same
  `RemoteCache` API, so swapping in an HTTP backend later wouldn't change
  engine semantics.
* Remote hits are *not* re-pushed back to the remote (they came from there);
  local records fetched from remote keep remote fields (including dyndeps) and
  gain local-only `fingerprint`/`built_at` metadata via `setdefault`.
* Stale-dyndep remote records are rejected (`dyndep_changed` check) rather
  than trusted — a remote hit must satisfy the same freshness contract as a
  local hit.

### Ticket #6 — Explainability, atomic lockfile, read-only stats

**`explain()` is transitive and iterative.** A target whose dependencies will
themselves rebuild is reported `dep_changed` *even when its own current action
key still matches the cache* (the key embeds dep output digests that will
change once the dep rebuilds). The analysis walks the dependency closure in
topological order via `graph.subgraph([target])` — a loop, not recursion, so
it is safe on 1,200+ node chains — and classifies each node in priority
order: own fingerprint drift (`source_changed`, `env_changed`,
`toolchain_changed`, `action_changed`, `params_changed`) → `dep_changed`
(nested dep reasons, depth-capped to keep the structure JSON-friendly) →
cache verification (`cache_hit`, `missing_output`, `corrupt_cache`,
`dyndep_changed`) → `no_cache_entry`. `explain()` is strictly read-only (it
uses `verify_blob`, a non-quarantining integrity peek).

**`BuildResult`** gained `reasons: dict[str, str]` (per-target primary reason,
populated during real builds with the same vocabulary) and a new optional
`details: dict[str, dict]` field for structured diff data — both additive and
backwards compatible.

**Lockfile:** written atomically (temp file + `os.replace` in the workspace
directory) with exact per-target `action_key`, output `outputs` digests,
toolchain, action, deps, env, source fingerprint, and dyndep list.
`verify_lockfile()` recomputes entries with the same code path used to write
them (write/verify symmetry guarantees drift accuracy) and reports
`ok`, `added`, `removed`, `changed` (+`changed_details`), and `missing_blobs`
(as structured `{target, output, digest}` records). `gc()` preserves
`lockfile.pinned_digests()` ∪ action-record references ∪ session digests.

**Tradeoffs:**
* `changed` is a list of target names (plus a `changed_details` map) rather
  than a flat list of field names — engineers get both granularity and a
  simple API.
* Lockfile entries for never-built targets carry empty `outputs`; once built,
  re-locking pins the real digests. This keeps `write_lockfile()` valid
  pre-build without fabricating digests.
* `stats()` returns a shallow copy plus a fresh CAS snapshot; it performs no
  flushes, reloads, or counter mutations (verified by an equality test across
  repeated calls).

### Ticket #7 — Dynamic deps (dyndep)

Dynamic deps are **deliberately not part of the action key** (they are unknown
before first execution). Instead, each record persists `dyndeps` (the
workspace-relative paths the action reported via `ctx.record_dep()`) and
`dyndep_hashes` (their SHA-256 digests *at build time*). Every subsequent
cache hit — local or remote — re-hashes the recorded dyndep files and compares;
a changed or deleted dyndep forces a miss + rebuild (`dyndep_changed`). When a
rebuild stops recording an old dyndep file, the new record simply no longer
lists it, so later edits to that file cause no spurious rebuilds. This avoids
the alternative (folding dyndep digests into the key), which would force one
guaranteed-wasted rebuild immediately after every discovery.

### Ticket #8 — Profiles & tamper detection

Profile `env` merges *beneath* target `env` (target keys win); profile
`toolchain` applies only to targets whose manifest toolchain is `"default"`.
Effective targets are computed per profile and cached; because env/toolchain
are folded into the content-addressed key, switching profiles can never
produce cross-profile hits or contaminated outputs (tested both directions,
including the no-profile build as a third distinct state). Unknown profile
names raise `ManifestError` from `build`/`explain`/`write_lockfile`/
`verify_lockfile` before any state changes.

Tamper detection on cache hits compares the materialized output directory
against the record: exact file-set equality (extra or missing files count) plus
per-file SHA-256 — so an edit that preserves size *and* mtime is still caught.
Tampered targets are re-materialized from verified CAS blobs, warned about,
and counted in `stats()["tamper_events"]`. An untampered warm build skips
re-materialization entirely (fast path).

### Ticket #9 — Watch mode & shared CAS

`plan_affected()` maps changed files to targets via literal/glob source
matching (`fnmatchcase` for cross-platform determinism) *and* via the dyndep
lists recorded in the latest cache records, then expands to transitive
dependents and returns them in global topological order. `build_affected()`
builds exactly that closure (deps needed for consistency come along as cache
hits) and returns an empty ok `BuildResult` when nothing is affected.

Multi-engine shared-CAS safety relies on the CAS merge-on-flush design
(§1): buffered records, per-index-path lock, disk re-read + merge + tombstone
application, atomic rewrite, and miss-triggered reloads. Two engines
interleaved or building concurrently in threads never lose each other's
entries (verified with 2×15 concurrent targets and a third engine confirming
all 30 as cache hits).

**Tradeoff:** merge-on-flush is per-process safe by construction; cross-*process*
sharing on one host still gets atomic-replace durability, with last-writer-wins
merge semantics (acceptable for a build cache, and the on-disk format stays a
single readable JSON file).

---

## 3. Edge cases covered by the test suite

83 tests, stdlib `unittest` only, full suite runs in ~2.3 s with
`python -W error -m unittest discover -s tests` (zero warnings, no leftover
temp files — every workspace is a tracked `tempfile.mkdtemp()` removed in
`tearDown`).

| Area | Tests / edge cases |
|---|---|
| Ticket #1 | Same-second same-length edit (mtime pinned via `os.utime`) → rebuild with `source_changed`; transitive invalidation (`dep_changed` downstream); env/toolchain/action/params changes each invalidate; rename-keeping-bytes and glob add/remove invalidate; host `os.environ` sentinel never visible to actions; stale files wiped from output dirs between runs. |
| Ticket #2 | 12 diamond iterations × workers∈{4,8} with fresh caches: every target executes exactly once; D's action *asserts* B and C outputs are complete when it runs (6 iterations × 8 workers); parallel fail-fast terminates and accounts for all 5 targets (failed + transitive skips + independent); `keep_going=True` isolates failure to the tainted subtree while healthy branches build; sequential fail-fast marks remaining `SKIPPED` (`upstream_failed`/`aborted`); 40-target 8-worker CAS index stays valid JSON with all 40 entries. |
| Ticket #3 | Bit-flipped blob → detected, quarantined, evicted, rebuilt, store self-heals (blob re-verified), warning + `cache_corruptions` stat; deleted blob → rebuild + restore; `get_blob` raises typed `CacheError`; truncated `action_cache.json` → engine starts, quarantines, warns, rebuilds everything; GC preserves action-referenced + lockfile-pinned blobs (including pin-only survival after record eviction) while collecting orphans; index writes atomic with no temp-file leftovers. |
| Ticket #4 | 1,200-node chain: graph validation + full cold/warm build; 5,000-node chain with *deepest root requested first* (the ordering that broke the original recursive DFS); cyclic manifests raise `GraphError` naming both cycle members; unknown-dep `GraphError`; 20-level chained-diamond DAG (80 targets) cold+parallel warm; 2,000-target chain: cold build persists 2,000 records with **exactly one** atomic index write, no-op warm build performs **zero** index writes, all 2,000 warm hits under latency budget. |
| Ticket #5 | Push event-order spy (every blob uploaded+verified before its action record); fresh-engine `REMOTE_HIT` populates local CAS (verified) and subsequent builds hit locally; offline remote → build succeeds with warnings + `remote_errors`; corrupt remote blob → graceful local fallback with correct outputs; corrupt remote action JSON → typed error + quarantine; `sync_remote` pull/push/both summaries exact; offline sync returns errors without raising; corrupt entry tolerated while healthy siblings still pull. |
| Ticket #6 | `explain()` for `cache_hit`, `no_cache_entry`, `source_changed`, `dep_changed` (transitive — dep will rebuild), `env_changed`, `toolchain_changed`, `action_changed`, `params_changed`, `missing_output`, `corrupt_cache`, `dyndep_changed`, unknown target; `BuildResult.reasons` populated across build→edit→warm cycles; lockfile roundtrip + atomicity (no temp leaks); drift `changed`/`added`/`removed`/`missing_blobs`; missing lockfile raises; pins cover all outputs; `stats()` read-only equality + accurate build/hit/miss/fail/skip/cas counters. |
| Ticket #7 | dyndeps persisted in records; warm hit survives engine restart (new instance, same cache); same-second same-length dyndep edit → `dyndep_changed` rebuild with correct new output; dyndep deletion → rebuild; dropped dyndep → later edits cause no spurious rebuilds; dyndeps survive remote push → fresh-engine remote hit carries them → stale-dyndep remote record rejected → local rebuild; `explain()` reports `dyndep_changed` with per-file old/new digests; `plan_affected` sees discovered dyndep files only after discovery. |
| Ticket #8 | Profile env precedence (target overrides profile), profile toolchain applies to `"default"` only, explicit toolchain preserved; debug↔release↔none switching never cross-contaminates (release rebuild, debug re-hit restores exact bytes); unknown profile → `ManifestError` on all four entry points; profile lockfile write/verify + cross-profile drift detection; profiles parsed from `forge.json` on disk; tamper with size+mtime preserved → detected & re-materialized; deleted output → restored; stray extra file → removed; clean warm build produces no warnings/tamper events. |
| Ticket #9 | `plan_affected` for direct sources, globs, multi-file unions (topological order asserted), unrelated files → `[]`, dyndep files, path normalization (`./`, backslashes); `build_affected` builds only the affected closure (unaffected dep stays `CACHE_HIT`), empty-affected returns empty ok result, options pass through; two engines interleaved on one `cache_dir` keep both records; two engines × 15 targets concurrent threads × 4 workers → all 30 records present, all cache hits for a third engine; sequential interleaved builds keep hits stable. |
| Differential | Randomized (seeds 101/202/303/404) random DAGs (4–8 targets, random actions/env/params/toolchains/deps/globs) with hostile edit rounds — same-length edits with mtime pinning, glob add/remove, source deletion, — after each round the **incremental** build's outputs are compared byte-for-byte against a **from-scratch clean** build (fresh cache + build dirs); warm no-op builds must be all-hit with identical outputs. |

---

## 4. Measured before/after performance

Methodology: `bench_compare.py` (repo root) runs identical workloads against
the original starter package (`FORCE_PKG=<starter dir> python bench_compare.py`)
and the fixed package. Numbers below are wall-clock seconds on this dev
machine (Python 3.14); relative speedups are the meaningful signal.

| Workload | Original | Fixed | Delta |
|---|---|---|---|
| 2,000-target shallow DAG — cold build | 2.45 s | 0.46 s | **5.4× faster** |
| 2,000-target shallow DAG — warm rebuild | 0.29 s | 0.29 s | parity (both O(V)) |
| 1,200-node chain — cold/warm build | **`RecursionError`** | 0.27 s / 0.17 s | fixed |
| 1,200-node chain — `subgraph` with deepest root first | **`RecursionError`** | OK (also verified to 20,000) | fixed |
| 20-level chained diamond (80 targets), workers=4 — cold | 3.47 s | 0.024 s | **~145× faster** |
| 20-level chained diamond — warm rebuild | 3.44 s | 0.020 s | **~172× faster** |
| Same-second same-length edit `"v1"`→`"v2"` | `CACHE_HIT` serving stale `V1` | rebuilds to correct `V2` | fixed |

Why the original was slow on deep/diamond graphs: `compute_action_key`'s
`walk_deps` recursively re-traversed the *entire transitive* dependency graph
for every target (quadratic in chain depth), and every `put_action` rewrote the
whole `action_cache.json` (O(V²) bytes per cold build — 2.45 s vs 0.46 s on
2,000 targets). The fixed engine computes each key in O(own sources + direct
deps) using dep digests resolved once in topological order, and persists the
index with a single atomic flush per build (measured: exactly 1 index write for
a 2,000-target cold build, 0 for a no-op warm build — asserted in
`tests/test_ticket4_deep_scale.py`).

The 2,000-target warm-rebuild budget: cold 0.46 s / warm 0.29 s for 2,000
targets (content hashing included — correctness no longer trades away scale);
the test enforces warm < max(5 s, cold) and < 15 s absolute, with wide margin
on this machine.

---

## 5. Backwards compatibility

* `BuildEngine` public API (`__init__`, `load_manifest`, `register_action`,
  `output_path`, `build`, `explain`, `plan_affected`, `build_affected`,
  `sync_remote`, `write_lockfile`, `verify_lockfile`, `gc`, `clean`, `stats`)
  keeps its original signatures; new parameters are optional keyword args.
* `RemoteCache`, `LocalCAS`, `LockfileManager`, `DAGExecutor`, `parse_manifest`,
  `load_manifest_file` signatures unchanged; `verify()` return dicts are
  supersets of the original keys.
* `BuildResult`/`TargetOutcome` gained optional fields only;
  `tests/test_smoke.py` passes unmodified.
* Action-key scheme version bump (`forgebuild-action-v2`) intentionally
  invalidates pre-fix caches so stale metadata can never leak into new builds.
