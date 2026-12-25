# ForgeBuild Production Issues & Feature Backlog

---

## Ticket #1 [P0] — Silent Stale Cache Hits & Hermeticity Leaks

**Reports from build users:**
- Editing a source file within the same second without changing its byte length (e.g., changing `"v1"` to `"v2"`) frequently results in a `CACHE_HIT` serving the old artifact!
- Modifying an upstream dependency target's source (or its output) sometimes rebuilds the upstream target cleanly, yet downstream targets that depend on it still return a stale `CACHE_HIT`!
- Changing a target's `env`, `toolchain`, `action`, or `params` (or renaming a file while keeping the same bytes, or adding/removing a file matched by a glob) does not reliably invalidate the cache.
- Targets executed in the sandbox see leaked host environment variables from `os.environ` instead of only their declared `env`, and stale files from previous runs linger in the output directory across rebuilds.

---

## Ticket #2 [P0] — Parallel Executor Races, Duplicate Runs & Deadlocks

**Reports from CI (`workers=4` / `workers=8`):**
- On diamond dependency graphs (`A -> B, C -> D`), parallel builds intermittently execute `A` **twice** or start `D` before both `B` and `C` finish.
- When a target fails under `keep_going=False`, parallel builds occasionally **hang indefinitely** or fail to skip/cancel remaining unstarted targets cleanly.
- When a target fails under `keep_going=True`, independent healthy branches should still build to completion while only transitive dependents of the failed target are skipped (`SKIPPED`).
- Under concurrent workers, CAS blob writes and `action_cache.json` updates intermittently corrupt JSON or drop cache entries written by sibling workers.

---

## Ticket #3 [P0] — CAS Corruption, Unsafe Garbage Collection & Recovery

**Reports from ops:**
- Running `engine.gc()` deletes blobs that are still referenced by valid action-cache entries or pinned in `forge.lock`, causing subsequent builds to crash with `CacheError` / `FileNotFoundError`.
- A corrupted/bit-flipped blob in local CAS is silently copied straight into build outputs! Reads from CAS must verify SHA-256 integrity; if a cached blob is corrupt or missing during `build()`, the engine must detect it, evict/bypass the bad entry, re-execute the target, and self-heal the cache.
- A truncated or malformed `action_cache.json` crashes `BuildEngine` startup instead of recovering cleanly (or quarantining the corrupt index so builds still work).

---

## Ticket #4 [P1] — Deep DAG Crashes & Warm Incremental Scale Cliff

**Reports from monorepo teams:**
- Manifests with a 1,200-target linear dependency chain crash with `RecursionError` during graph validation / topological sorting.
- Cyclic manifests crash with `RecursionError` or obscure errors instead of raising `GraphError` identifying the cycle.
- On a 2,000-target DAG (or a 20-level chained diamond DAG), a warm incremental rebuild (0 files changed) takes tens of seconds — far too slow for interactive use. Hashing/cache persistence should scale cleanly in $O(V + E)$ without redundant recursive re-hashing or rewriting the full action-cache file on every single target.

---

## Ticket #5 [P1] — Feature: Verified Remote Cache Sync & Offline Resilience

`forgebuild/remote_cache.py` currently has a minimal prototype that is unsafe for production:
- **Automatic remote fallback during `build()`:** When `remote_cache` is attached to `BuildEngine`, a local cache miss should check the remote cache before executing locally. Every fetched blob must be SHA-256 verified before entering local CAS; if the remote is offline/unreachable (`RemoteCacheError` / `OSError`) or serves a corrupted/missing blob, the build MUST degrade gracefully (record the warning/stat, fall back to local execution, and succeed).
- **Atomic push ordering:** When pushing to remote (during `build(push_remote=True)` or via `engine.sync_remote(direction="push"|"pull"|"both")`), blobs MUST be uploaded and verified BEFORE publishing the action-cache entry so other builds never observe dangling remote action records.
- `sync_remote(direction=...)` should return a clean summary dict (`pushed_actions`, `pushed_blobs`, `pulled_actions`, `pulled_blobs`, `errors`, etc.) and tolerate corrupt/offline entries gracefully when appropriate.

---

## Ticket #6 [P1] — Feature: Build Explainability (`explain()`), Atomic Lockfile Verification & Read-Only `stats()`

- **Explainability:** Implement `engine.explain(target_name: str) -> dict[str, Any]` (and populate `result.reasons: dict[str, str]` on `BuildResult`) so engineers can inspect *why* a target is a cache hit or why it will rebuild / rebuilt (e.g., `cache_hit`, `no_cache_entry`, `source_changed`, `env_changed`, `toolchain_changed`, `action_changed`, `dep_changed`, `missing_output`, `corrupt_cache`), including structured details about which inputs/deps/fields changed.
- **Lockfile:** Upgrade `lockfile.py` (`engine.write_lockfile()` / `engine.verify_lockfile()`) to write `forge.lock` atomically with exact per-target action keys, output digests, and toolchain info, and verify drift accurately (`ok: bool`, `added`, `removed`, `changed`, `missing_blobs`). Ensure `gc()` preserves blobs pinned by the active lockfile!
- **Diagnostics:** Keep `engine.stats()` read-only (no unintended state mutations) and accurate across cache hits/misses, CAS blobs/bytes, remote hits/errors, and build counts.

---

## Ticket #7 [P1] — Feature: Dynamic Action-Discovered Dependencies (`dyndep` / `ctx.record_dep`)

Compilers and bundlers often discover extra input files at execution time (e.g., C `#include` headers or Python imports) that were not listed statically in `target.sources`.
- `ActionContext` exposes `ctx.record_dep(rel_path: str)` (workspace-relative path) so actions can report dynamically read source files during execution.
- ForgeBuild MUST persist a target's discovered dynamic dependencies alongside its cached action metadata (surviving engine restarts AND remote cache hits/pushes!).
- On subsequent builds (and in `explain()`), ForgeBuild MUST check the current contents of those previously discovered dynamic dependency files:
  - If any discovered dynamic dep changed (including same-second/same-length edits) or was deleted, the target MUST miss cache and rebuild!
  - If a rebuild no longer depends on an older dynamic dep (i.e., `ctx.record_dep()` is no longer called for that file), later edits to that old unused file MUST NOT cause spurious rebuilds!

---

## Ticket #8 [P1] — Feature: Build Profiles (`profiles`) & Output-Tamper Detection

- **Build Profiles:** Manifests may optionally include a top-level `"profiles"` dict:
  ```json
  {
    "profiles": {
      "debug": {"env": {"OPT": "0", "MODE": "dbg"}, "toolchain": "clang16"},
      "release": {"env": {"OPT": "3", "MODE": "rel"}, "toolchain": "clang17"}
    },
    "targets": [...]
  }
  ```
  - `build(..., profile=...)`, `explain(..., profile=...)`, `write_lockfile(..., profile=...)`, and `verify_lockfile(..., profile=...)` accept an optional `profile: str | None = None`.
  - Unknown profile name raises `ManifestError`.
  - Precedence rules: profile `env` merges *beneath* target `env` (target-declared keys override profile keys); profile `toolchain` applies to targets whose manifest `toolchain` is `"default"` (targets specifying an explicit non-`"default"` toolchain keep their own toolchain).
  - Switching profiles MUST NEVER produce stale cross-profile cache hits or cross-contaminated outputs.
- **Output-Tamper Detection:** If an external tool modifies or deletes a file inside the materialized output directory (`.forge/out/<target>/`) between builds — even preserving file size and mtime — a warm `build()` MUST detect the mismatch (via content hash verification) and cleanly re-materialize the verified artifact from CAS.

---

## Ticket #9 [P1] — Feature: Watch-Mode Incremental Builds (`plan_affected` / `build_affected`) & Multi-Engine Shared CAS Safety

- **Watch-Mode Change Planning:**
  - `engine.plan_affected(changed_files: list[str]) -> list[str]`: Given workspace-relative modified file paths (matching direct `sources`, glob patterns, OR previously discovered dynamic `ctx.record_dep()` files), return the exact topological list of affected targets (direct + transitive dependents).
  - `engine.build_affected(changed_files: list[str], workers: int = 1, keep_going: bool = False, push_remote: bool = False, profile: str | None = None) -> BuildResult`: Builds ONLY the affected subgraph (returning an empty ok `BuildResult` if no targets are affected).
- **Multi-Engine Shared CAS Safety:**
  - Two separate `BuildEngine` instances pointing at the **same `cache_dir`** (running sequentially interleaved OR concurrently across threads) MUST NEVER clobber or lose each other's action-cache entries! (Currently, `LocalCAS` holds `_actions` in memory and overwrites `action_cache.json` wholesale, wiping out entries written by another `BuildEngine` instance.)

