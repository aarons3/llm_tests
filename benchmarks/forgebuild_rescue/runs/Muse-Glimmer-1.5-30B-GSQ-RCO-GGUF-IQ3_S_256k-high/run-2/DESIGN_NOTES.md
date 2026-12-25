# ForgeBuild — Rescue & Evolution: Design Notes

## 1. Root causes discovered per module

### `hasher.py` (Ticket #1, #4)
- **Metadata hashing**: action keys used `st_size:int(st_mtime)` (1-second
  resolution). Same-second, same-length edits (`v1`→`v2`) produced identical
  keys → stale `CACHE_HIT`. Renames/glob changes were only partially covered.
- **Ignored inputs**: `env`, `toolchain`, `params`, and the passed
  `dep_output_digests` were never hashed, so downstream targets stayed
  cached after upstream outputs changed; `walk_deps` recursed over the whole
  transitive closure per target → O(V²) on chains and `RecursionError` risk.
- **Fix**: SHA-256 of file *contents*, sorted by relative path; canonical
  JSON for `env`/`params`; direct-dependency output digests only; missing
  literal sources recorded as a marker. Overall O(V+E + total input bytes).

### `graph.py` (Ticket #4)
- Recursive `dfs` in `subgraph()` → `RecursionError` at ~1,000 depth, and
  cycles surfaced as recursion errors rather than `GraphError`.
- **Fix**: iterative post-order DFS with explicit stack + in-path set
  (cycle message names the cycle); cycle validation now runs eagerly in
  `BuildGraph.__init__`. Added `topo_subset()` for watch-mode planning.

### `sandbox.py` (Ticket #1)
- `merged_env = dict(os.environ)` leaked host variables into actions;
  `run()` reused the previous output directory without cleaning, so stale
  files lingered. `materialize_from_bytes` wrote files directly.
- **Fix**: env is exactly the effective (profile-merged) target `env`;
  `run()` removes and recreates the output dir; materialization writes via
  temp-file + `os.replace` in the same directory. Discovered deps are kept
  in a `threading.local` so parallel `run_one` threads don't race.

### `executor.py` (Ticket #2)
- Dependents were scheduled only on the completing predecessor's event;
  skipped nodes never propagated to *their* dependents, so chains of
  dependents of a failed target could silently vanish. Fail-fast returned
  while in-flight futures were still running, and there was no `scheduled`
  set, so a dependent could be submitted more than once.
- **Fix**: explicit `scheduled`/`completed`/`failed` sets, BFS
  `propagate_skip()` for transitive `SKIPPED`, fail-fast drains in-flight
  work then marks every unstarted target `SKIPPED` (no hang, complete
  outcome map). Sequential mode likewise marks remaining targets instead of
  truncating the result.

### `cas.py` (Tickets #2, #3, #4, #9)
- `_save_index()` rewrote the whole `action_cache.json` on every `put_action`
  (O(N²) for 2,000 targets) from a stale in-memory `_actions`, clobbering
  entries written by other `BuildEngine` instances.
- `get_blob()` never verified digests; `gc()` kept only the last session's
  digests, deleting blobs referenced by action entries / lockfile.
  Corrupt JSON crashed construction.
- **Fix**: per-`cache_dir` process-wide lock; stat-fingerprint reload when
  the index changes externally; merge-on-flush (`disk + pending − deleted`);
  deferred batched flush (every 256 puts, plus explicit `flush()` at end of
  every build); atomic blob/index writes; SHA-256 verification on read;
  corrupt index quarantined to `*.corrupt-<ts>` and rebuilt empty;
  `gc()` always preserves action-referenced digests (plus lockfile pins
  passed by the engine). A separate `dyndeps.json` sidecar uses the same
  merge/flush discipline.

### `engine.py` (Tickets #1–#9)
- Cache hits never verified blobs or outputs; remote hits were fetched
  unverified and pushed action-before-blobs; `explain()` was a stub;
  `gc()` passed only last-session digests; `plan_affected()` returned `[]`;
  `sync_remote()` was a stub; `write_lockfile()` recorded no action keys /
  output digests.
- **Fix**: verified local/remote paths, corruption eviction + re-execution
  (self-healing), tamper detection by re-hashing materialized outputs,
  remote blobs-then-action push order, full `explain()`/`reasons`,
  profile-effective targets everywhere, dyndep validation on every cache
  path, restricted `build_affected`, and flush-at-end-of-build.

### `remote_cache.py` (Ticket #5)
- Direct `write_bytes`/`write_text` (non-atomic, no digest check), corrupt
  JSON propagated as raw `json` errors.
- **Fix**: atomic writes, `get_blob` verifies SHA-256, `put_blob` rejects
  digest mismatches, corrupt actions raise `RemoteCacheError`.

### `manifest.py` / `lockfile.py` (Tickets #6, #8)
- Profiles were ignored entirely; lockfile writes were non-atomic and
  `verify()` only compared name sets, `pinned_digests()` returned `∅`.
- **Fix**: validated `profiles` extraction; lockfile entries carry exact
  `action_key`, `outputs` (digests), `toolchain`, `env`, `params`, `deps`;
  atomic write; `verify()` reports `added`/`removed`/`changed`/`missing_blobs`;
  `pinned_digests()` collects locked output digests.

## 2. Design choices & tradeoffs — Tickets #5 & #6

### #5 Remote sync & resilience
- **Verification before trust**: every remote blob is SHA-256-checked in
  `RemoteCache.get_blob`; the engine only then copies it into local CAS.
  A corrupt/missing/offline remote degrades to a warning + `remote_errors`
  counter + local execution — builds never fail because of the remote.
- **Push ordering**: blobs are uploaded *and read back verified* before
  `put_action`, so a remote action record never dangles. Same order in
  `sync_remote("push")`. Tradeoff: one extra round-trip per blob (acceptable
  for correctness; local CAS is the hot path).
- **Sync summary**: `sync_remote` is best-effort per item — one corrupt
  entry appends to `errors` and the rest still sync; offline yields an
  `errors` list rather than raising (only "no remote configured" and bad
  direction raise). Pull restores dyndeps from the action record.
- Records are self-describing (fingerprint, dyndeps, seq) so a remote
  record can repopulate local dyndeps after a cold pull.

### #6 Explainability, lockfile, stats
- **Explain by exact key first**: `explain()` computes the current
  action key and looks up that exact record (so multiple profiles/records
  per target are handled), then falls back to the latest record to
  *diff* fingerprints and classify `source_changed` / `env_changed` /
  `toolchain_changed` / `action_changed` / `dep_changed`. Output tamper →
  `missing_output`/`corrupt_cache`; bad blobs → `corrupt_cache`;
  dyndep drift → `source_changed` with `changed_dyndeps` detail.
  Tradeoff: diffing needs fingerprints stored in action records (small
  overhead, big explainability win).
- **Lockfile**: entries are computed with the same key logic as a build
  (dep digests from latest records), so `verify()` detects source/toolchain
  drift via `action_key` changes. `gc()` unions action-referenced +
  lockfile-pinned + last-session digests.
- **`stats()` is read-only**: it copies counters and scans the blob dir
  without writing any file or bumping counters (verified by mtime test).

### Dynamic deps (#7) — why a sidecar
- Dyndeps cannot be folded into the action key (they're only known after
  execution), so they live in `dyndeps.json` (per-target deps + content
  hashes) *and* inside the action record (for remote transfer). Cache hits
  re-hash every recorded dyndep; a dropped dep is cleared on the next
  execution, so later edits to it no longer invalidate. This is the
  standard "depfile" model and survives restarts and remote hits.

### Profiles (#8) / Watch mode (#9)
- Profiles merge *beneath* target `env` and only fill a `"default"`
  toolchain; the effective target is what is hashed, executed and locked,
  so cross-profile hits are impossible by construction.
- `plan_affected` matches direct sources (literal + glob via `fnmatch`)
  and recorded dyndeps, then adds transitive dependents and returns a
  topological order restricted to the affected set. `build_affected`
  pre-resolves unaffected dependencies from cache and runs only the
  affected subgraph; if a needed dep has no cached record it falls back
  to a normal subgraph build (correctness over purity).

## 3. Edge cases tested

Same-second/same-length edits (mtime reset to epoch); transitive
invalidation; env/toolchain/action/params invalidation; glob add/remove
and rename; hermetic env + stale-file cleanup; diamond concurrency
(exactly-once execution, workers=8, repeated); `keep_going` vs fail-fast
(sequential + parallel, chains and independent branches); CAS corruption
(bit-flip, missing blob, truncated/non-dict index); GC preservation
(action-referenced + lockfile-pinned after record deletion); remote
offline/corrupt-blob fallback, push-then-remote-hit, sync push/pull/offline;
explain reasons incl. `dep_changed` and `missing_output`; lockfile
added/removed/changed/missing-blobs; `stats()` read-only; dyndep
change/delete/dropped-across-restart-and-remote; profiles (precedence,
isolation, unknown → `ManifestError`); output tamper (same size + mtime);
`plan_affected`/`build_affected` (glob, dyndep, empty); two engines
sharing one CAS sequentially and concurrently (20 targets, threads);
deep 1,200-node chain; 2,000-target warm rebuild; randomized
differential incremental-vs-clean builds (seeded, 30-target DAGs × 3 edit
rounds).

## 4. Measured performance (after)

Machine: local dev host, Python 3.14, `python3 -W error -m unittest
discover -s tests` — **46 tests, ~2.4 s total**.

| Workload | Result |
|---|---|
| 2,000-target fan, cold | 0.77 s |
| 2,000-target fan, warm (all `CACHE_HIT`) | **0.67 s** |
| 1,200-node chain, cold / warm | 0.22 s / 0.27 s |
| 20-level diamond DAG, workers=4, cold / warm | 0.05 s / 0.03 s |

Before: issue reports described tens of seconds for warm 2,000-target
rebuilds; code inspection showed the causes were structural — a full
`action_cache.json` rewrite per target (O(N²)), a recursive transitive
dependency walk per target (O(V·E)), and metadata-only hashing — all
removed by the fixes above (direct-dep keys, batched merge-on-flush).
