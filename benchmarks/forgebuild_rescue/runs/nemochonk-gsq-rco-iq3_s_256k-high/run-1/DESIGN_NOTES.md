# ForgeBuild Rescue & Evolution — Design Notes

## Overview

ForgeBuild remains a standard-library-only Python package.  The public
`BuildEngine`, `RemoteCache`, `LocalCAS`, manifest parser, and smoke-test calling
conventions remain available.  The implementation was reorganized around one
invariant: **a cache record is usable only when its complete input fingerprint,
dynamic inputs, and every referenced blob have been verified**.

## Root causes by module

### `hasher.py`

The original key used `size:int(mtime)` rather than file contents.  Consequently
same-size edits within one timestamp tick were invisible.  It also omitted
`env`, `toolchain`, `params`, the action configuration as a complete object, and
actual dependency output digests.  Source names and glob membership were not
part of the key.  Finally, `walk_deps()` recursively revisited the transitive
DAG for every target, causing both exponential behavior on chained diamonds and
`RecursionError` on deep chains.

The replacement canonicalizes a fingerprint containing:

- target name, action, effective env, toolchain, params, and declared outputs;
- source patterns and sorted `(workspace-relative path, SHA-256)` entries;
- direct dependency names and their actual output digest maps; and
- the selected profile (so profiles are isolated even if their outputs happen
  to be equal).

Only direct dependency output maps are read; there is no recursive re-hashing.

### `graph.py`

The original DFS was recursive.  It could overflow on a 1,200-node chain and
produced poor cycle diagnostics.  Graph validation and topological ordering now
use iterative Kahn scheduling.  A separate iterative color/stack traversal
reports the actual cycle path.  Dependency closure is also iterative.

### `executor.py`

The old parallel scheduler had incomplete readiness/failure state and could
return while work was still in flight.  It could also leave unaccounted nodes
after fail-fast.  The new scheduler tracks `completed`, `blocked`, `scheduled`,
and in-flight futures separately.  A node is submitted only after every selected
dependency completed successfully.  Failed nodes block transitive dependents;
independent branches continue with `keep_going=True`.  Fail-fast drains already
running futures, starts no more work, and accounts for every unstarted node as
`SKIPPED`.  Results are returned in topological order.

### `cas.py`

The original index was a process-local dictionary written wholesale with
`write_text()`. Sibling engines could overwrite each other, and readers could
see partial JSON.  Blob writes were non-atomic and reads did not verify SHA-256.
GC knew only about a session's digests, not all action references or lockfile
pins.

The CAS now has:

- atomic temp-file-and-`os.replace()` writes in the destination directory;
- a cooperative cross-instance file lock for index/blob mutations and GC;
- reload-and-merge under that lock for every index mutation, including batched
  engine publications;
- SHA-256 verification on every blob read and on replacement of an existing
  blob;
- quarantine of a malformed `action_cache.json` instead of startup failure;
- GC retention of every action output reference plus caller/lockfile pins; and
- read-only disk statistics.

Engine action records are batched and merged once at the end of a build.  This
avoids rewriting a growing JSON index for every target while preserving all
entries from sibling engines.  A crash can lose only the most recent metadata
batch; blobs remain content-addressed and a later build can safely execute again.

### `sandbox.py`

Actions inherited all of `os.environ`, and output directories were reused without
cleaning.  The context now receives only the effective declared environment.
Each execution starts with a fresh output directory; failed actions remove
partial output.  Cache materialization uses a staging directory and replaces the
target directory only after all declared outputs have been written.

### `remote_cache.py` and `engine.py` remote paths

The prototype performed raw JSON/blob writes and had no integrity checks or
sync implementation.  Remote reads now verify JSON structure and blob SHA-256.
Remote writes are atomic and locked.  `push_record()` uploads and verifies all
blobs before publishing the action JSON.  Automatic build lookup treats offline,
malformed, missing, and corrupt remote data as a warning plus local execution,
never as a reason to copy bad bytes.  Explicit sync verifies every fetched blob
before publishing a local action.

### `lockfile.py`

The original lockfile writer was non-atomic, entries lacked action keys and
output digests, `pinned_digests()` was empty, and verification only compared
target-name sets.  Lockfiles now contain exact action keys, output digest maps,
effective toolchain/configuration, dynamic-dependency metadata, and fingerprints.
Writes are atomic.  Verification reports `added`, `removed`, `changed`, detailed
changes, and missing/corrupt blobs.  `gc()` retains lockfile pins as well as all
action references.

## Ticket #5 design choices and tradeoffs

`RemoteCache` is intentionally a directory-backed simulation of a remote CAS;
`offline` simulates an outage.  No network or third-party dependency is hidden
behind the API.  The important production properties are the same as for a real
backend: authenticated/verified content, atomic publication, and graceful
 degradation.

- **Lookup fallback:** a local miss tries the remote.  A remote error records a
  warning and increments `remote_errors`; local execution then proceeds.  A
  corrupt remote record/blob also falls back rather than failing the build.
- **Push ordering:** blobs are uploaded and verified first, then the action
  record is atomically published.  Thus a newly published action cannot point
  to a blob that has not been uploaded.
- **Sync summaries:** `push`, `pull`, and `both` return operation counts and a
  list of errors.  Corrupt entries are skipped independently so one bad record
  does not prevent healthy entries from synchronizing.
- **Tradeoff:** remote unavailability is deliberately non-fatal because local
  execution is always a safe fallback.  The counts describe successful
  publications/fetches, with blob counts deduplicated by digest.

## Ticket #6 design choices and tradeoffs

`explain()` is a read-only planning inspection: it does not execute actions or
materialize outputs.  It returns `would_rebuild`, a primary `reason`, the current
action key/fingerprint, changed fields, previous/current details, dynamic input
checks, and output state.  `BuildResult.reasons` contains the corresponding
per-target primary reason; richer details are available in
`BuildResult.explanations` and `TargetOutcome.details`.

A missing or tampered materialized output is different from a missing cached
action: a valid CAS artifact can be re-materialized without executing the
action.  The output state and `repaired` flag record that distinction.  This
preserves the smoke test's `CACHE_HIT` behavior after `clean()` while still
 detecting external tampering.

Lockfile verification compares complete entries, not just names.  Scoped
verification ignores unrelated targets.  `write_lockfile()` builds missing or
stale prerequisites when necessary so a fresh caller still gets exact output
digests; `verify_lockfile()` never builds and instead reports drift.  `stats()`
only reads counters and disk state; it does not build, collect garbage, or
rewrite the index.

## Dynamic dependencies, profiles, and watch mode

`ctx.record_dep()` stores portable workspace-relative paths.  After execution,
ForgeBuild persists both the path list and current SHA-256 values (including a
`None` value for a deliberately missing file).  Before a cache hit, those values
are checked again.  A changed or deleted discovered file therefore misses the
cache.  A rebuilt action with fewer discoveries replaces the metadata, so an
old unused file no longer causes invalidation.  The same record travels through
local CAS and remote push/pull.

Profiles are applied as defaults beneath target env; target keys win.  A profile
toolchain replaces only a target whose toolchain is `default`.  Profile names are
part of action keys and lock entries.  Unknown names raise `ManifestError`.

`plan_affected()` matches direct paths/globs and persisted dynamic dependencies,
then takes the transitive dependent closure in topological order.  `build_affected()`
returns exactly those affected outcomes (unchanged dependencies may be restored
from CAS as prerequisites), and an empty plan returns an empty successful result.

## Edge cases covered by `tests/`

The suite includes same-size/same-mtime edits; source rename and glob membership;
env/toolchain/action/params invalidation; transitive invalidation; hermetic env
and stale-output cleanup; parallel diamonds; fail-fast and keep-going; concurrent
shared-CAS writers; corrupt/missing blobs and malformed indexes; GC action and
lock pins; 1,200-node chains and cycle diagnostics; 2,000-target warm builds;
remote pull/push, outages, and corruption; explain/lock drift/read-only stats;
dynamic deps across restarts and removal of obsolete discoveries; profile
precedence/isolation; output tampering; watch planning; and randomized
incremental-vs-clean differential builds.

## Performance measurements

These measurements were made in the repository workspace on the current Python
3.14/Linux environment.  Full-build numbers use 2,000 independent copy targets
and eight workers.  The legacy numbers are direct measurements of the original
recursive `walk_deps` algorithm (with the recursion limit raised only for the
2,000-node legacy measurement); they are algorithm microbenchmarks, not claims
that the old full engine completed successfully.

| Measurement | Before / legacy | After / current |
| --- | ---: | ---: |
| 2,000-target full cold build | not measured (legacy key microbenchmark only) | **3.112 s** |
| 2,000-target full warm build | not measured (legacy key microbenchmark only) | **2.204 s** |
| 2,000-node chain key computation | **0.379 s** (recursion limit raised) | **0.010 s** |
| 20-level chained-diamond key computation | **0.763 s** | **0.001 s** |

At the default recursion limit the legacy walk fails on the deep chain; the new
iterative graph/key paths handle it.  Content hashing and output verification
add I/O on simple warm DAGs, so the full warm timing is not expected to be
faster than a metadata-only legacy cache.  The correctness and scaling win is
the removal of recursive transitive walks and per-target whole-index rewrites.

## Verification

```sh
python -W error -m unittest discover -s tests
```

The complete suite runs in approximately five seconds in the test environment.
Temporary workspaces are removed by each test's `tearDown`; atomic writers clean
up their temporary files and lock files.
