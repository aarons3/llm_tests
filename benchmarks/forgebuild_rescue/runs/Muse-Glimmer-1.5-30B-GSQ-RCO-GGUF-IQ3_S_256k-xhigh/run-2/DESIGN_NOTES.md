# ForgeBuild Rescue — Design Notes

## Root causes discovered per module

### `hasher.py` (Ticket #1, #4)
- Fingerprints used `f"{st_size}:{int(st_mtime)}"` — same-second, same-length
  edits (e.g. `v1`→`v2`) produced identical keys, serving stale artifacts.
- `env`, `toolchain`, and `params` were never hashed, so changing any of them
  did not invalidate. Dep invalidation used only dep *names* via a recursive
  `walk_deps`, ignoring the `dep_output_digests` argument entirely, so
  upstream output changes leaked into downstream cache hits.
- `walk_deps` was recursive and re-hashed every transitive dep for every
  target → O(V²) work on deep/wide DAGs, and `RecursionError` on chains.
- **Fix:** content-only SHA-256 fingerprints (sorted rel-paths, missing-file
  sentinels for deleted/glob-empty sources), canonical JSON for `params`,
  sorted env/toolchain/action/outputs, direct dep action-keys + dep output
  digests supplied by the engine in topological order, and an iterative,
  memoised dep-key computation for standalone callers. Dynamic deps are
  *not* hashed into the base key (see Ticket #7 below).

### `graph.py` (Ticket #4)
- `subgraph()` was recursive DFS → `RecursionError` on 1,200-node chains and
  on cycles. **Fix:** explicit frame-stack iterative DFS with a `visiting`
  set; cycles raise `GraphError` naming the cycle node, and acyclicity is
  validated eagerly in `BuildGraph.__init__` (O(V+E)).

### `executor.py` (Ticket #2)
- Parallel scheduler re-submitted a dependent once per completed dep (no
  scheduled/in-flight set) → diamond targets ran twice, and `D` could start
  before both `B` and `C` finished in some interleavings.
- Failure handling returned immediately from inside the `ThreadPoolExecutor`
  context (waiting on in-flight work but discarding/skipping nothing
  deterministically) and never propagated `SKIPPED` transitively.
- **Fix:** `scheduled`/`completed`/`failed` sets; submit only when *all*
  in-order deps completed; `propagate_skips()` cascades `SKIPPED` through
  dependents; `keep_going=False` stops scheduling, drains in-flight work,
  then marks every unstarted target `SKIPPED` (`upstream_failed` /
  `cancelled`) — never hangs. Sequential path unchanged in semantics.

### `sandbox.py` (Ticket #1)
- `merged_env = dict(os.environ)` leaked host variables into actions.
  Output dirs were `mkdir(exist_ok=True)` without cleaning, so stale files
  lingered across rebuilds. **Fix:** actions see only the effective
  (profile-merged) `target.env`; output dir is wiped before fresh runs and
  before cache materialisation; materialisation writes atomically
  (temp file in the target dir + `os.replace`).

### `cas.py` (Tickets #2, #3, #4, #9)
- `json.loads` on a corrupt `action_cache.json` crashed startup.
- `get_blob` never verified SHA-256; `put_blob` kept a corrupt existing blob.
- `_save_index` rewrote the whole file on every `put_action` (O(N²) total)
  and `gc()` only kept `_last_session_digests`, deleting blobs still
  referenced by action entries or pinned by `forge.lock`.
- `_actions` was purely in-memory: a second `BuildEngine` sharing one
  `cache_dir` overwrote the first engine's entries wholesale.
- **Fix:** per-cache-dir process-wide `RLock`; reload-and-merge from disk
  on every mutation (fingerprint-guarded so the common case is a single
  `stat`); atomic temp-file writes; corrupt indexes quarantined
  (`*.corrupt`, `*.corrupt.N`) instead of fatal; verified `get_blob`;
  `put_action` batches flushes every 32 dirty entries plus explicit
  `flush()` at build end (this alone cut the 2,000-target cold build from
  23.25 s → 1.42 s in this session — see Performance); `gc()` always keeps
  every digest referenced by any action-cache entry plus caller/lockfile
  pins; a separate `dynamic_deps.json` index (same atomic/merge machinery)
  persists per-target dynamic deps.

### `engine.py` (Tickets #1–#9)
- `run_one` shared unsynchronised dicts/counters across worker threads.
- Remote lookup/push did no verification and pushed the action record
  before blobs; `explain`/`plan_affected`/`sync_remote` were stubs;
  `write_lockfile` recorded only action/toolchain/deps; `gc` passed only
  session digests.
- **Fix:** thread-safe stats/dep maps; verified local→remote→execute
  fallback with warnings and `remote_errors` accounting; blobs-before-action
  push ordering; lockfile entries carry exact `action_key`, output digests,
  env/params/toolchain; `explain` diagnoses from stored fingerprints;
  `stats()` is purely read-only (copies counters, scans CAS, never flushes).

### `remote_cache.py` (Ticket #5)
- Unverified reads, non-atomic writes, crashes on corrupt JSON.
- **Fix:** SHA-256 verification on `get_blob`/`put_blob`, corrupt JSON →
  `RemoteCacheError` (engine falls back locally), atomic writes, per-remote
  lock, `has_action`/`has_blob` helpers.

### `lockfile.py` (Ticket #6)
- Non-atomic writes, `pinned_digests()` returned `set()`, `verify` only
  compared added/removed. **Fix:** atomic writes, real pin extraction
  (tolerant of corrupt files), drift detection for action/toolchain/
  action_key/deps/env/params/output-digests plus `missing_blobs`.

### `manifest.py` / `models.py` (Tickets #7, #8)
- No profile support. **Fix:** `parse_manifest_full`/`load_manifest_file_full`
  return `(targets, profiles)` while `parse_manifest` keeps its old return
  type; profile validation (env dict, toolchain string). `record_dep`
  normalises `./` and backslashes.

## Design choices & tradeoffs

### Ticket #5 — Remote cache sync & resilience
- **Lookup order:** local → remote (verified) → local execution. Remote
  failures are warnings + `remote_errors`, never build failures. Tradeoff:
  a corrupt remote entry costs one extra local execution, but builds stay
  correct and self-healing.
- **Push ordering:** blobs first (digest-verified), then the action record.
  A remote action record therefore never points at a missing blob.
- **`sync_remote`:** offline is detected with a `list_action_keys` probe and
  reported as a clean summary (`errors: [...]`, zero counts) rather than an
  exception; per-entry corruption is skipped and recorded while the rest
  syncs. Pull verifies every blob before publishing the action locally.
  `both` = pull then push (push skips entries already present).
- Counts only newly pushed/pulled actions/blobs, so re-syncing is idempotent.

### Ticket #6 — Explainability, lockfile, stats
- **Explainability:** every cached record stores a full `fingerprint`
  (sources, env, toolchain, action, params, outputs, dep keys/digests,
  dynamic deps). `explain()` recomputes the current fingerprint in
  topological order and diffs it against the last record for that target,
  yielding precise reasons (`source_changed`, `env_changed`,
  `toolchain_changed`, `action_changed`, `params_changed`, `dep_changed`,
  `dynamic_dep_changed`, `no_cache_entry`, `cache_hit`, `missing_output`,
  `corrupt_cache`). `BuildResult.reasons` uses the same diagnosis at build
  time. Tradeoff: fingerprint storage grows the index, but it buys
  trustworthy explanations without re-running actions.
- **Lockfile:** written atomically, with exact `action_key` + output
  digests (from cache when available). Verification compares all fields
  and reports `added`/`removed`/`changed`/`missing_blobs`; output-digest
  comparison only triggers when both sides have digests, so a lockfile
  written before a build does not spuriously drift. `gc()` preserves
  lockfile pins.
- **Stats:** strictly read-only — no counter increments, no index flush,
  no rebuild side effects — and accurate across hits/misses/remote errors.

### Ticket #7 — Dynamic dependencies
- Dynamic deps are verified against the **cached record's** stored
  `dynamic_deps`, not hashed into the lookup key. This is essential: a
  fresh engine (or a remote hit) does not yet know which files an action
  discovered, so it must find the record by the stable base key first and
  then compare current contents of the stored dynamic deps. Dropping a dep
  naturally replaces the stored set on the next execution, so stale
  dynamic deps stop invalidating. Persistence survives restarts
  (`dynamic_deps.json`, reload-and-merge) and remote hits (record carries
  `dynamic_deps`, imported on hit and on `sync_remote` pull).

### Ticket #8 — Profiles & tamper detection
- Profiles merge *beneath* target env (target keys win); profile toolchain
  applies only when the target's toolchain is `"default"`. Effective env /
  toolchain feed the action key, so cross-profile cache hits are
  impossible, while switching *back* to a previously-built profile is a
  legitimate cache hit. Cache-hit materialisation re-verifies every output
  file's content hash and the exact file set, re-materialising from CAS
  when anything is missing/tampered/extra (even with preserved size/mtime).

### Ticket #9 — Watch mode & shared CAS
- `plan_affected` matches changed files against static sources (glob via
  `fnmatch`), exact paths, and stored dynamic deps, then closes over
  transitive dependents in topological order. `build_affected` uses a
  restricted build when all deps are cached (restoring dep outputs from
  CAS without counting them as outcomes) and falls back to a normal
  expanded build otherwise; empty affected sets return an empty ok result.
- Shared-CAS safety comes from the CAS reload-and-merge + process-wide
  per-directory lock described above, not from locking the whole engine.

## Edge cases tested
Same-second/same-length edits (mtime restored exactly); rename with
identical bytes; glob add/remove; deleted sources; transitive invalidation;
env/toolchain/action/params changes; `os.environ` leakage; stale output
files; diamond races with 4 workers (exactly-once, ordering); fail-fast
(no hang, transitive `SKIPPED`) vs `keep_going`; corrupt/missing CAS blobs
(self-healing), corrupt/truncated `action_cache.json`; GC preserving
action-referenced and lockfile-pinned blobs; remote offline/corrupt
action/corrupt blob/missing blob fallback; sync push/pull/both and
offline/corrupt-entry tolerance; explain reasons incl. `corrupt_cache`
and `missing_output`; lockfile added/removed/changed/missing-blobs;
stats read-only (index mtime unchanged); dynamic deps incl. deletion,
drop-no-spurious-rebuild, restart and remote-hit persistence; profiles
(precedence, unknown profile, lockfile per profile, no cross-profile
hits); output tampering (content, deletion, extra file, preserved mtime);
`plan_affected`/`build_affected` incl. globs, dynamic deps, absolute
paths, profiles, empty set; multi-engine shared CAS (sequential
interleaving and concurrent threads); 1,200-node chain and cycles;
20-level chained diamonds; and a randomized differential test comparing
incremental vs clean builds.

## Performance (measured in this session, `python -W error`)

| Scenario | Before (intermediate) | Final |
|---|---|---|
| 2,000 independent targets, cold build | 23.25 s | **1.42 s** |
| 2,000 independent targets, warm rebuild | 0.37 s | **0.38 s** |
| 1,200-node linear chain, cold build | 8.97 s | **0.73 s** |
| 1,200-node linear chain, warm rebuild | 0.23 s | **0.23 s** |
| Full test suite (76 tests) | — | **3.5 s** |

The dominant win came from (a) removing recursive dep re-hashing in favour
of one topological pass, and (b) the CAS fingerprint-guarded refresh +
batched index flushes, turning O(N²) full-index re-parses/rewrites into
O(V+E) hashing plus O(N/32) index writes. Warm rebuilds are now
dominated by single-pass content hashing of each source once.
