# ForgeBuild Rescue — Design Notes

## 1. Root causes discovered per module

### `hasher.py` — the stale-cache engine (Ticket #1)
- **Size+mtime-second fingerprints:** `compute_action_key` hashed
  `f"{st.st_size}:{int(st.st_mtime)}"`. A same-second, same-length edit
  (`"v1"` → `"v2"`) produces an *identical* signature, so the action key — and
  therefore the cache hit — was unchanged. Replaced with true SHA-256 content
  digests, cached by `(size, mtime_ns, ctime_ns)` for O(stat) warm rebuilds
  (`DigestCache`).
- **Ignored inputs:** the `dep_output_digests` argument was accepted but never
  folded into the key — downstream targets stayed `CACHE_HIT` while upstream
  outputs changed. `env`, `toolchain`, and `params` were also absent from the
  key, so changing any of them never invalidated. All of these now live in a
  canonical-JSON *fingerprint*; the key is `sha256("forgebuild/v2" + name + fingerprint)`.
- **Recursive dep-name walk:** transitive invalidation was approximated by
  recursively hashing *dependency names* — expensive, unbounded (recursion), and
  still not correct (names don't change when outputs change). Removed: the key
  now contains each **direct dependency's output digests**; since a rebuilt
  dependency's output digest changes, invalidation propagates transitively with
  each target hashed exactly once per build (O(V+E)).
- **Non-deterministic glob order:** `resolve_sources` deduplicated with a set and
  arbitrary `glob.glob` order; results are now sorted for byte-stable keys.

### `sandbox.py` — hermeticity leaks (Ticket #1)
- `merged_env = dict(os.environ) + target.env` leaked host variables into every
  action. Actions now see *only* declared env (profiles merge beneath targets in
  the engine layer).
- The output directory was created but **never cleaned** between runs, so files
  from a previous execution lingered and could be picked up as outputs.
  `run()` now wipes the target output dir before every execution.

### `executor.py` — parallel races (Ticket #2)
- Dependents were re-checked on every completion event with only
  `dep not in outcomes` guarding submission; two parents completing in the same
  `wait()` batch both submitted the child (diamond double-run) and a child could
  be scheduled while another dep was still unaccounted for. Replaced with a
  per-target `remaining_deps` counter + `scheduled` set: every target is
  submitted exactly once, and only when *all* deps completed successfully.
- `return` inside `with ThreadPoolExecutor` on failure skipped bookkeeping,
  leaving dependents unscheduled/uncancelled: the `with` block still waited for
  everything, and remaining targets had *no outcome at all*. Now: failures
  cascade deterministically (transitive dependents → `SKIPPED/upstream_failed`),
  queued futures are `cancel()`ed under fail-fast, and `execute()` guarantees a
  terminal outcome for every target in `order` (`SKIPPED/cancelled` filler).

### `cas.py` — corruption, lost updates, GC (Tickets #2, #3, #9)
- `put_blob` used `write_bytes` directly (torn writes visible to other
  processes); `get_blob` never verified SHA-256; `put_action` rewrote
  `action_cache.json` **wholesale from each engine's private in-memory copy** —
  the direct cause of cross-engine cache loss and dropped sibling entries.
  Fixes: temp-file + `os.replace` everywhere (same directory, Windows-safe with
  retry), SHA-256 verification on every read, and *merge-before-write* of the
  index under a portable `O_EXCL` lock file (`_IndexLock`). Staged writes
  (`stage_action`/`flush`) batch the 2,000-entry cold build into a single
  publish. `put_file` avoids re-reading known blobs.
- A corrupt/truncated `action_cache.json` raised out of `__init__`. Now it is
  quarantined (`action_cache.json.corrupt-<ns>`) and the engine starts empty.
- `gc(keep_digests)` deleted blobs still referenced by action-cache entries: the
  engine only passed *this session's* digests. Now every live action record's
  outputs are always kept, engine.gc() additionally prunes records with
  missing blobs before sweeping, and `forge.lock` pins (`pinned_digests()`) are
  protected.

### `graph.py` — recursion cliffs (Ticket #4)
- `subgraph` used recursive DFS: a 1,200-target chain crashed with
  `RecursionError`, and cycles surfaced as `RecursionError` rather than
  `GraphError`. Rewritten as an iterative post-order DFS with an explicit
  stack/path that raises `GraphError("Dependency cycle detected: a -> b -> c -> a")`.

### `engine.py` — orchestration bugs
- Cache-hit path copied blobs without integrity checks (silent corruption
  propagation), pushed remote action records **before** blobs (dangling remote
  records), kept `_last_session_digests` (single-engine GC pin model that
  destroyed other engines' blobs), and `plan_affected`/`sync_remote`/`explain`
  were stubs.

### `lockfile.py` / `remote_cache.py`
- Lockfiles carried no digests, no action keys, `pinned_digests()` returned
  `set()` (so GC could not honor pins), `verify` reported no `changed`/`missing_blobs`,
  and writes were non-atomic. RemoteCache had no digest verification, no atomic
  publishes, and let malformed JSON explode on the caller.

## 2. Design choices & tradeoffs

### Ticket #5 — Verified remote sync & offline resilience
- **Layered lookup:** local action cache → remote (only on local miss) → local
  execution. Every remote blob read verifies SHA-256 *at the boundary*
  (`RemoteCache.get_blob`), and local insertion re-verifies
  (`LocalCAS.put_verified_blob`), so a corrupt remote can never poison the
  local CAS. Any `RemoteCacheError`/`OSError`/`CacheError` during remote lookup,
  fetch, or push is converted into a `BuildResult` warning + `remote_errors`
  stat and the target simply executes locally — the build never fails because a
  cache server had a bad day.
- **Push ordering (publish-after-verify):** `put_blob` all outputs → read back
  each blob from the remote to confirm it landed intact → only then
  `put_action`. A crash mid-push leaves orphan blobs (harmless, GC-able), never
  an action record pointing at missing data. `sync_remote` enforces the same
  invariant repo-wide and skips (not aborts) corrupt/offline entries, returning
  a typed summary `{pushed_actions, pushed_blobs, pulled_actions, pulled_blobs, errors}`.
- **Tradeoff:** remote blob verification means every fetched byte is hashed
  twice (remote read + local publish). That is the price of "verified" semantics;
  it costs ~µs/KB and is negligible vs. execution. Push read-back verification
  doubles remote write traffic during `push_remote=True`; the alternative
  (trust the transport) was rejected given the ticket's "dangling action" bug.
- **Remote pulls are durable:** fetched records are published into the local
  CAS (`put_action`, immediate merged write), so dynamic deps and metadata
  survive restarts and the next build is a plain local hit.

### Ticket #6 — Explainability, lockfile, stats
- **Reason taxonomy shared between `explain()` and `BuildResult.reasons`:**
  during a build the *effective* fingerprint of each miss is compared against
  the newest cached record for the same target (`_classify_reason`) yielding
  `source_changed / env_changed / toolchain_changed / params_changed /
  action_changed / dep_changed / dynamic_dep_changed / corrupt_cache /
  no_cache_entry`. A successful hit reports `cache_hit`, `remote_hit`, or
  `output_tampered`.
- **`explain()` uses a single topological `_validity_view` pass** (O(V+E),
  iterative — safe on 1,200-node chains) that answers "would a build consider
  target X fresh?" for the whole graph; downstream `explain` then reports
  `dep_changed` even *before* the upstream rebuild happened, which the naive
  "compare latest records" approach got wrong.
  - **Tradeoff:** `_validity_view` stats+hashes every source on each `explain()`
    call. That's correct and simple; explain is a human-facing diagnostic, not
    part of the build loop, so the (cache-served) cost is acceptable.
- **Lockfile v2** stores per target: exact action key, action, deps, effective
  env (profile-resolved), toolchain, output digests, and recorded dynamic deps.
  Written atomically; `verify_lockfile` reports `added/removed/changed` (with
  per-target changed *fields*), `missing_blobs` (digest-level CAS presence), and
  `profile_mismatch`. Action keys are computed in topological order from newest
  cached dep outputs, so the lockfile is exactly the artifact graph a build
  would reproduce. `gc()` unions `pinned_digests()` into the keep set.
  - **Tradeoff:** if a target was never built, its lockfile entry has empty
    `outputs` — a lockfile is a build-time artifact, not a spec; writing one
    before ever building yields structural (not digest) verification only.
- **Stats are now strictly read-only** (snapshot under lock; `cas.stats()`
  counts only non-temp blobs). Counter semantics: `cache_hits` = local served,
  `remote_hits` = remote served (not double-counted), `cache_misses` = local
  executions, `remote_errors` = every swallowed remote fault.

### Cross-cutting decisions
- **Digest cache keyed by `(size, mtime_ns, ctime_ns)`:** nanosecond mtimes
  catch same-second edits; `ctime_ns` cannot be forged with `utime`, so
  size-and-mtime-preserving output tampering still forces a content re-hash.
  Tradeoff: a benign re-copy (mtime preserved) costs one extra hash, never a
  wrong result.
- **CAS concurrency:** a lock *file* (O_EXCL + age-based stealing) rather than
  `fcntl`/`msvcrt` byte locks — portable, no leaked fds, and CAS publishes are
  idempotent content-addressed renames, so even lock-stealing races converge.

## 3. Edge cases tested (see `tests/`)

| Area | Cases |
|---|---|
| Invalidation | same-second/same-length source edit; env/toolchain/params/action edits; glob add & remove; rename-with-identical-bytes; transitive `dep_changed` through 3-level chain (ticket #1) |
| Hermeticity | no host `os.environ` in `ctx.env`; stale output-dir files removed between runs |
| Parallel | diamond 4× repeat with per-target run counters (exactly-once, D starts only after B+C); fail-fast no-hang + complete SKIPPED set; keep-going independent branches finish, transitive dependents `SKIPPED`; 40 targets × 8 workers lose no CAS entries |
| CAS | bit-flipped blob detected on build, evicted, re-executed, cache healed; missing blob self-heals; truncated `action_cache.json` quarantined at startup, build proceeds; GC keeps action-referenced & lock-pinned blobs, collects unreferenced; two engines sequential + two engines threaded share one `cache_dir` with zero clobbering |
| Scale | 1,200-node chain cold+warm with no `RecursionError`; deep 300-node cycle and 3-cycle raise `GraphError` naming the cycle; 2,000-target 20-level mesh: warm rebuild all-cache-hit in ~1.7s and the action index file is not rewritten (mtime-verified) |
| Remote | local-miss → verified REMOTE_HIT; corrupt remote blob → warn + execute locally; offline → warn + succeed; dangling remote action record & corrupt remote action JSON skipped; push never publishes action before blobs (file-level check); `sync_remote` push/pull counts, idempotent re-push, corrupt-entry errors reported not raised; offline sync returns errors |
| Dyndep | same-second edit of recorded dep → rebuild; deleted dep → rebuild; dropped dep stops invalidating; persists across engine restart; survives remote push→pull (REMOTE_HIT then rebuild on dep edit); `plan_affected`/`explain` see dynamic deps |
| Profiles | env precedence (target > profile), toolchain default-vs-explicit; no cross-profile hit (switch = BUILT, switch back = CACHE_HIT); unknown profile raises `ManifestError` in build/explain/write/verify; profile-scoped lockfile with `profile_mismatch` |
| Tamper | same-size + faked-mtime output edit → `output_tampered` CACHE_HIT re-materialized from CAS + warning; deleted output restored; stray injected files never affect digests |
| Watch | direct/glob/dynamic-dep matching; topological order; transitive dependents; absolute paths; `build_affected` builds exactly the affected closure; no-op → empty ok result |
| Differential | 4 random DAG seeds × 3 mutation rounds: warm build outputs byte-identical to from-scratch clean build, convergence to all-CACHE_HIT, same-length mutation barrage |

## 4. Measured performance (2,000-target DAG: 20 chained levels × 100, 2 deps each; CPython 3.14, tmpfs-backed temp dirs)

| Metric | Before (original code) | After |
|---|---|---|
| 1,200-node chain | `RecursionError` (graph DFS + recursive dep-walk) | cold build ok; warm rebuild all hits **< 2 s** |
| 2,000-target cold | — (worked, but) | **8.9 s** (mostly action execution & blob writes) |
| 2,000-target warm rebuild | tens of seconds (ticket #4): per-target full-index rewrite + non-memoized recursive key walks; emulated full-index dump ≈ 0.9 ms × 2,000 dumps + 2,000 fsynced file rewrites; recursive fingerprint walk grows with graph depth | **1.7 s** sequential, **1.0 s** at 4 workers; exactly **1** index publish per build (index mtime unchanged when nothing was staged) |
| CAS index writes per 2,000-target build | 2,000 | 1 (staged + flushed; still ≤1 per *change* on interleaved engines) |
| Warm rebuild scaling | O(V·depth) hashing + O(V²) index I/O | O(V+E) hashing + O(stat) digest cache; index untouched |

Full suite: **74 tests in ~15 s** (`python -W error -m unittest discover -s tests`), zero
warnings, all workspaces created with `tempfile.mkdtemp()` and fully removed.

## 5. Backwards compatibility
- `BuildEngine`, `RemoteCache`, `LocalCAS`, `LockfileManager` public signatures
  preserved; new parameters (`profile`, `hasher`, `ctx_out`, staged CAS writes)
  are optional keyword additions. `tests/test_smoke.py` is untouched and green.
- Action-key format changed to `forgebuild/v2` (old v1 keys never validate
  against content digests anyway); a fresh build repopulates the cache once.
- Manifest `profiles` is optional; manifests without it behave exactly as before.
