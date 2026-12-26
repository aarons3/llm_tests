# ForgeBuild rescue design notes

## Compatibility and scope

The public `BuildEngine` and `RemoteCache` entry points remain available, and the
original smoke tests are unchanged.  The implementation uses only the Python
standard library.  Paths in manifests and dynamic dependency records are
workspace-relative and are converted with `pathlib` rather than POSIX string
concatenation.  Cache, remote, and lockfile metadata are written through a
temporary file in the destination directory followed by `os.replace`.

## Root causes and fixes by module

### `hasher.py` — stale and non-hermetic keys

The original key used `size:int(mtime)` for each source and recursively walked
the dependency graph without hashing dependency outputs.  It also omitted most
action-affecting fields.  Consequently same-second/same-length edits, renames,
glob membership changes, environment/toolchain/action/params changes, and
upstream changes could all reuse an old artifact.

The new key is a canonical SHA-256 over:

* target name, action, resolved environment, toolchain, params, and output names;
* source patterns and a sorted map of relative source name to SHA-256 content;
* direct dependency names, dependency action keys, and dependency output maps.

There is no recursive graph walk in key computation.  Content hashing is linear
in the bytes actually read; graph/key metadata work is linear in vertices and
edges.  Returning to an earlier input state can legitimately reuse an earlier
content-addressed entry.

### `graph.py` and `executor.py` — recursion and scheduling races

Recursive DFS exceeded Python's recursion limit on deep chains and made cycle
errors difficult to diagnose.  The parallel executor scheduled from completion
callbacks without a complete scheduled state, could return early on fail-fast,
and did not produce outcomes for every unstarted target.

`BuildGraph` now uses iterative Kahn topological sorting, detects cycles during
order construction, and reports a concrete cycle path without changing the
original constructor behavior.  The executor tracks scheduled,
completed, blocked, and in-flight sets explicitly.  Every selected target gets
an outcome.  Fail-fast drains already-running work but skips unstarted work;
`keep_going` skips only failed targets and their transitive dependents while
allowing independent branches to finish.

### `cas.py` — corruption, atomicity, and reachability

The original store wrote blobs and `action_cache.json` directly, kept a private
in-memory index, and overwrote the whole JSON file on every update.  Readers did
not verify blob hashes, malformed JSON crashed startup, and GC knew only about
the last session's outputs.

The replacement provides:

* SHA-256 verification on every blob read and before a corrupt blob is replaced;
* atomic blob, index, and lockfile publication;
* a per-cache shared thread lock plus an OS file lock for cross-process writers;
* read/merge/write index updates, so one engine cannot erase another engine's
  entries;
* deferred action records flushed once per build instead of one full JSON rewrite
  per target;
* quarantine of a malformed index at startup and recovery on a later writer;
* GC reachability from all action records, explicit caller pins, and active
  lockfile pins.

### `sandbox.py` — environment and output leakage

Actions previously received a copy of `os.environ`, and output directories were
reused without clearing them.  Actions now receive exactly the declared/resolved
environment.  Execution starts with a fresh output directory, declared outputs
must be regular files, and undeclared files are removed.  Cache materialization
also starts fresh, so stale files cannot survive a rebuild.

### `remote_cache.py` and `engine.py` — unsafe remote prototype

Remote reads previously trusted JSON and blob bytes, and push ordering could
publish an action before its blobs.  Automatic remote lookup could raise on an
outage or corruption instead of falling back to local execution.  `sync_remote`
and several other facade methods were placeholders.

Remote action and blob reads now verify structure and SHA-256 integrity.  Remote
writes are atomic, and `RemoteCache.put_action` refuses to publish unless all
referenced remote blobs are present and verified.  The engine uploads blobs
first, verifies them, and only then publishes the action record.  Lookup and
push failures become warnings/statistics and local execution remains available.

### `lockfile.py`, `models.py`, and `manifest.py` — diagnostics and metadata

The old lockfile contained only action/toolchain/deps, had no pin set, and did
not compare changed entries.  `explain`, watch planning, and remote sync were
stubs.  Profiles and dynamic dependency metadata were not represented in the
manifest/model flow.

Lockfiles now have versioned, atomic snapshots containing action keys, output
digests, toolchain/profile data, source/dependency fingerprints, and dynamic
dependency metadata.  Verification reports `added`, `removed`, `changed`,
structured `changes`, and verified `missing_blobs`.  `stats()` reads the current
CAS/index state without writing or collecting anything.

## Ticket #5: remote sync design and tradeoffs

* A verified local hit is preferred.  A local miss triggers one remote lookup;
  a remote hit imports verified blobs and the complete action record (including
  dynamic dependencies) into local CAS before materializing output.
* Offline, malformed JSON, missing blobs, and hash mismatches are best-effort
  errors.  They add a warning and increment `remote_errors`, then local action
  execution is attempted.  A remote failure does not make an otherwise healthy
  local build fail.
* Push is deliberately best-effort during `build(push_remote=True)`.  Local
  success is not rolled back if the remote goes offline halfway through a push.
* `sync_remote("push"|"pull"|"both")` continues after individual errors and
  returns counts plus error strings.  Blob counts are unique digest counts;
  action counts are successfully published/imported records.  A pull can copy
  some blobs before a later blob fails, but it never publishes the corresponding
  action record, so there are no dangling remote/local action references.
* The directory-backed `RemoteCache` remains the standard-library simulation of
  a network backend.  Its `offline` flag is useful for deterministic outage
  tests; the verification and ordering rules are backend-independent.

## Ticket #6: explainability, lockfiles, and statistics

`explain()` performs read-only inspection and returns `target`, `profile`,
`action_key`, `would_rebuild`, `reason`, and structured `details`.  Reasons include
`cache_hit`, `remote_hit`, `no_cache_entry`, `source_changed`, `env_changed`,
`toolchain_changed`, `params_changed`, `action_changed`, `dep_changed`,
`dynamic_dep_changed`, `missing_output`, `output_tampered`, and `corrupt_cache`.
A missing/tampered output with a valid CAS entry is a repair, not an action
rebuild; it is re-materialized from verified bytes.

For a completed build, lockfile writing restores/uses verified outputs and
never silently pins a missing or tampered artifact.  A metadata-only snapshot
with null digests is still allowed before the first build for backwards
compatibility; an existing corrupt action record is not silently hidden.
Verification is read-only and compares the same snapshot fields used for GC
pinning.  The stats counters distinguish local
verified hits, remote hits, local execution misses (`cache_misses`, preserving
the original counter's meaning), all local index misses (`local_misses`), and
remote errors.  CAS blob/byte/action counts are obtained from disk without
mutating the store.

## Dynamic dependencies, profiles, watch mode, and shared CAS

* `ctx.record_dep()` stores normalized relative paths.  Each action record stores
  the discovered list and a SHA-256 (or `None` for a missing file) per path.
  Validation happens before both local and remote hits.  A rebuild replaces the
  record, so dependencies no longer discovered are forgotten.  Watch planning
  selects the record for the current action key rather than unioning historical
  records, preventing old unused includes from causing false affected targets.
* Profiles are resolved per operation.  Profile env is the base layer and target
  env wins; profile toolchain applies only to `default` target toolchains.
  Resolved values are part of the action key, preventing cross-profile artifacts.
* Output directories are checked by content hash and exact file membership on
  warm builds.  Missing/tampered files are restored from verified CAS bytes.
* `plan_affected()` matches direct paths/globs and current dynamic deps, then
  walks transitive dependents iteratively.  `build_affected()` builds exactly
  that selected set; unchanged external dependencies are resolved from verified
  cache/materialized outputs without adding them to the result.
* Shared-cache engines use the same lock/merge/atomic publication protocol.  The
  regression suite stresses sequential interleaving and concurrent writers.

## Edge cases and measurements

`tests/test_forgebuild.py` covers same-second edits with restored mtimes, renames,
glob additions/removals, all action-config fields, transitive invalidation,
hermetic env, stale outputs, diamond races and a 20-level chained diamond, fail-fast/keep-going, malformed index
quarantine, blob self-healing, GC pins, cycles, 1,200-node chains, remote outage
and corruption, push/pull sync, lock drift, read-only stats, dynamic deps across
restart/remote hits, old dynamic dep removal, profiles, output tampering, nested
watch globs, exact affected builds, multi-engine concurrency, and a seeded
randomized incremental-vs-clean differential build.

For a 2,000-node linear chain with one root source, measured on this repository
(the original recursive traversal was separately reproduced and raises
`RecursionError`):

| phase | workers | result |
| --- | ---: | --- |
| original implementation | — | failed with `RecursionError` before a warm timing was possible |
| rescued cold build | 8 | approximately 1.56 s, all 2,000 targets built |
| rescued warm build | 1 | approximately 0.24 s, all 2,000 targets `CACHE_HIT` |

The original recursive dependency walk and per-target full-index writes explain
the reported warm-scale cliff; the rescued build flushes the action index once
per build and does not rewrite it on warm hits.  The complete suite (23 tests,
including the original smoke tests) runs in approximately 3.3 s with
`python -W error -m unittest discover -s tests`, and temporary atomic files are
cleaned up.
