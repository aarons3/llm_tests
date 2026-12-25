# DESIGN_NOTES

## Root causes per module

- **hasher.py (#1,#4)**: Used `st_size:int(st_mtime)` instead of content; same-second/same-length edits hit stale cache. `walk_deps` recursed exponentially on diamonds and omitted env/toolchain/params/dep-output digests. Fix: SHA-256 of file contents (sorted by relative path), include env/params/toolchain/action/outputs and direct dep output digests only — O(V+E).
- **graph.py (#4)**: Recursive DFS caused RecursionError on 1,200-node chains and obscure cycle errors. Fix: iterative Kahn topological sort, cycle reported with remaining node names as `GraphError`.
- **sandbox.py (#1)**: Merged `os.environ` into action env; output dir never cleaned, stale files lingered. Fix: env = declared target env only; `run` wipes output dir first; `materialize_from_bytes` wipes and writes via temp-file + `os.replace`.
- **executor.py (#2)**: Parallel scheduler re-checked dependents on every completion without a scheduled/completed guard, could double-submit; fail-fast returned immediately leaving in-flight futures and never marking unstarted targets. Fix: scheduled set, pending-dep tracking, drain in-flight on fail-fast and mark unstarted `SKIPPED`; `keep_going` propagates skips transitively only.
- **cas.py (#2,#3,#4,#9)**: `put_blob`/`_save_index` wrote directly (corruption), `get_blob` unchecked integrity, `_load_index` crashed on corrupt JSON, `gc` kept only last-session digests. Fix: atomic temp+replace writes, SHA-256 verification on read, corrupt index quarantined, deferred batched index flush merged under a per-cache-dir thread lock with disk re-read on miss (multi-engine safety), `gc` always preserves all action-referenced blobs.
- **remote_cache.py (#5)**: Unverified blobs/actions, non-atomic writes. Fix: verified `get_blob`/`put_blob`, atomic action writes, `RemoteCacheError` on corrupt JSON.
- **engine.py (#1-9)**: Local-hit path did not verify blobs, remote path did not verify/fall back, push published action before blobs, `explain`/`plan_affected`/`sync_remote` were stubs, lockfile entries lacked keys/digests, `gc` missed lockfile pins, stats mutated nothing but CAS stats were stale. Fix: verified local/remote hits with fallback + warnings, blob-before-action push, output-tamper/stale detection via content hash, dyndep verification, profile-effective targets, `explain` fingerprint comparison, `plan_affected`/`build_affected`, `sync_remote` summary, lockfile entries with action_key/output digests/toolchain.
- **lockfile.py (#6)**: `pinned_digests` returned empty, `verify` only checked added/removed. Fix: atomic write, pinned digests from outputs, full changed/missing_blobs detection.
- **manifest.py (#8)**: No profiles. Fix: validated `profiles` parsing; engine applies profile env beneath target env and toolchain only for `default` toolchain; unknown profile raises `ManifestError`.

## Tickets #5 & #6 design choices / tradeoffs

- **Remote sync**: Local miss checks remote only after local miss; every remote blob is SHA-256 verified before entering local CAS. All remote/local failures are caught, recorded as warnings/`remote_errors`, and fall back to local execution — builds succeed offline. Push uploads blobs first, then publishes the action record, so remote action records never dangle. `sync_remote` is best-effort per entry and returns counts + `errors` instead of aborting on one corrupt entry.
- **Explainability**: Records store a `fingerprint` (action/toolchain/env/params/outputs/source digests/dep digests) alongside the action key. `explain()` recomputes the key and compares fingerprint, blobs, dyndeps, and on-disk output hashes, reporting granular reasons (`cache_hit`, `no_cache_entry`, `source_changed`, `env_changed`, `toolchain_changed`, `action_changed`, `dep_changed`, `dyndep_changed`, `missing_output`, `corrupt_cache`, `output_tampered`). This is slightly more storage per record than a bare key, but makes drift diagnosable without rebuilding.
- **Lockfile**: Entries capture exact `action_key`, output digests, toolchain, env, params, deps, and source digests. Verification compares whole entries (added/removed/changed) and checks pinned blob presence. `gc()` unions lockfile pins with all action-referenced blobs.

## Edge cases tested

Same-second/same-length edits; transitive invalidation; env/toolchain/params/glob changes; hermetic env; stale-file cleanup; diamond parallel once-only; fail-fast vs keep_going (sequential and parallel); CAS blob corruption self-heal; corrupt `action_cache.json` quarantine; GC pin preservation; deep 1,200-node chain; cycle detection; remote hit/offline/corrupt fallback; push-then-pull sync; explain reasons; lockfile drift/missing blobs; read-only stats; dyndep change and dep-drop; profiles (unknown, precedence); output tamper same-size; `plan_affected`/`build_affected` (direct, glob, dyndep); multi-engine shared CAS sequential and concurrent; randomized differential incremental-vs-clean build.

## Performance (measured on this machine)

2,000-target linear chain, warm rebuild: **~0.34s** after fixes (previously tens of seconds due to recursive dep walking and per-target full-index rewrites). Test suite total: ~2.5s for 34 tests.
