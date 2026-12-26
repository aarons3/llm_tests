# ForgeBuild rescue design notes

## Root causes and fixes by module

### `hasher.py` and `manifest.py`

The original key used `size:int(mtime)` instead of file contents, omitted dependency output digests and most manifest fields, and recursively walked the dependency graph. This caused same-second edits to hit stale entries, missed transitive invalidation, and recursive failures on deep graphs. Keys now hash SHA-256 content, canonical relative paths, source patterns, action/name/outputs/env/toolchain/params, the selected profile, and direct dependency output digests. Dependency traversal is no longer part of key computation. Manifest parsing also validates profile and path types and keeps profile resolution separate from the base targets.

### `graph.py`

Recursive DFS could exceed Python's recursion limit and made cycle diagnostics difficult. Graph closure, Kahn topological sorting, cycle reporting, and dependent traversal are iterative. A cycle raises `GraphError` with a cycle path rather than leaking `RecursionError`.

### `executor.py`

The old parallel scheduler could submit a target before all dependencies completed, could schedule duplicate work, and returned from inside the pool on fail-fast. It also queued the entire ready frontier, defeating fail-fast for wide graphs. The new scheduler uses an indegree/ready queue, submits only free worker slots, drains already-running work on fail-fast, and propagates skips iteratively. Keep-going continues independent branches while skipping only failed transitive dependents. Results are returned in topological order.

### `sandbox.py`

Actions inherited the host environment and reused output directories. The context now receives only declared (and profile-merged) environment values. Each execution starts with a fresh output directory; cache materialization also replaces the directory. Declared outputs are checked as regular files, and target output directories are constrained to the build root.

### `cas.py`

The original CAS trusted blob contents, wrote blobs/indexes non-atomically, kept a stale per-engine in-memory index, overwrote the whole index, crashed on malformed JSON, and collected everything except the last session's outputs. The implementation now:

- verifies SHA-256 on every blob read;
- writes blobs and JSON metadata through temporary files in the destination directory followed by `os.replace`;
- merges index updates under a shared reentrant lock, with POSIX `flock` or Windows `msvcrt` coordination for other processes;
- notices on-disk index changes without reparsing the index for every target;
- quarantines malformed indexes and starts with an empty recoverable index;
- computes GC reachability from all action records plus explicit pins;
- validates all required blobs before publishing a batched action index.

Blobs are staged immediately, while action records are merged in one batch at the end of a build. This avoids an O(V^2) sequence of full JSON rewrites. The tradeoff is a small crash window in which blobs can exist without an action record; such blobs are unreachable and GC can collect them, and batch publication refuses dangling records. Short CAS critical sections are serialized, but action execution itself remains parallel.

### `remote_cache.py` and `engine.py` remote paths

The prototype returned unverified remote data and published actions before blobs. Remote reads now verify hashes and malformed/offline responses raise `RemoteCacheError`. Engine fallback catches remote failures, records warnings/statistics, and executes locally. Fresh remote hits copy verified blobs and the complete record (including dynamic dependencies) into local CAS. Pushes upload and verify every blob before atomically publishing the action record. `sync_remote()` supports `push`, `pull`, and `both`, returns counts and per-entry errors, and skips malformed entries without aborting the whole sync. Local CAS corruption is bypassed and re-executed locally rather than allowing a remote record to hide the corruption.

### `lockfile.py` and diagnostics

The old lockfile contained only action/toolchain/deps, had no pins, and did not compare content. Lockfiles are now atomic version-2 documents containing action keys, output digests, toolchain, deps, profile, and dynamic-dep state. Verification reports added/removed/changed targets and missing or corrupt blobs, and also detects drift in an existing materialized output directory (while `clean()` itself is not drift). `explain()` performs an iterative dependency-closure analysis and returns reason, `changed_fields`, and structured before/after diffs. Output repair is distinguished from action execution: a valid CAS artifact can produce `CACHE_HIT` with `missing_output` or `output_tampered` as the repair reason.

`stats()` only reads counters and disk state; it does not repair outputs, refresh/quarantine an index, or otherwise mutate the build. `cache_misses` counts local action-key lookup misses (including a subsequent remote hit), `remote_hits` counts successful remote fallbacks, and `targets_built` counts actual local action executions.

## Tickets #5 and #6 design choices and tradeoffs

### Remote cache (#5)

The directory-backed `RemoteCache` remains the compatible backend, but integrity and publication ordering are enforced at both backend and engine boundaries. Offline and corruption are expected operational conditions, so they produce warnings and error counters rather than failed builds. A remote action is never imported until all its blobs have been fetched and verified. Push is deliberately blob-first; an old remote action therefore remains usable if a new push fails partway through. Synchronization is best-effort per entry, with errors retained in the summary for diagnostics.

### Explainability and lockfiles (#6)

Action keys are content based, while cached records retain a fingerprint for human-readable diffs. `explain()` is read-only with respect to build counters and does not execute actions or push/populate remote data. It can report that an action will run, that a verified remote artifact can be used, or that a local artifact only needs materialization repair. Lockfile verification similarly distinguishes manifest drift, output drift, and missing CAS blobs. The extra fingerprint and output verification cost is intentional: it makes the diagnostics accurate rather than merely informational.

## Dynamic dependencies, profiles, and watch mode

Dynamic dependencies are stored as a path-to-SHA-256 mapping in the action record. A `None` digest represents a file observed missing by the action. Deleting a previously present file invalidates the record; a missing file recorded as missing is stable until it reappears. Rebuilding replaces the active record, so old unused dependencies no longer cause invalidation or watch hits. Records survive restarts and remote pull/push because the complete record is copied.

Profiles are included in action keys even if two profiles happen to have identical effective settings. Profile env is merged below target env, and profile toolchain applies only to targets whose toolchain is `default`. Switching profiles therefore cannot reuse another profile's action or output.

Watch planning matches direct paths and glob segments (including `**`) and active dynamic deps, then adds transitive dependents and returns topological order. `build_affected()` exposes only affected outcomes; if an unchanged prerequisite is absent, it is built silently as a necessary prerequisite. Historical dynamic-dep records are not treated as active.

## Edge cases and verification

The standard-library `unittest` suite covers:

- same-length/same-mtime edits, glob add/remove/rename, env/toolchain/action/params changes, and transitive invalidation;
- hermetic declared environments and stale output removal;
- multi-worker diamonds, bounded fail-fast scheduling, and keep-going branch behavior;
- corrupt/missing blobs, malformed action indexes, GC reachability, lockfile pins, and read-only stats;
- fresh-cache remote hits, offline/corrupt remote fallback, push/pull summaries, and verified publication;
- explain diffs, lockfile drift, profiles, output tampering, and output deletion;
- dynamic deps across restarts and remote hits, including forgetting old deps;
- watch planning/subgraph builds, sequential and concurrent shared-CAS engines, deep 1,200-node chains, cycles, and 2,000-target warm builds;
- randomized incremental builds compared with fresh-cache clean builds.

Run with:

```text
python -W error -m unittest discover -s tests
```

The suite uses `tempfile.mkdtemp()` workspaces and removes them in `tearDown()`; atomic temporary files are cleaned up by the write helpers. The lock file `.action_cache.lock` is persistent coordination metadata, not a temporary build artifact.

## Measured 2,000-target performance

A linear 2,000-target chain was built with one-byte inputs on the development host. The baseline reproduction used the old persistence strategy of rewriting the complete action index for every target:

| Build path | Cold build | Warm build |
| --- | ---: | ---: |
| Per-target full-index-write baseline | 8.140 s | not applicable (the original recursive chain also exceeds recursion limits) |
| Current batched implementation | 0.638 s | 0.674 s |

The current implementation performs iterative O(V+E) graph/scheduling work and writes the action index once per build. Content hashing and verified output checks still cost time proportional to input/output bytes; that is necessary for the correctness guarantees. The 1,200-node chain and the 2,000-node warm case are both included in the automated suite.
