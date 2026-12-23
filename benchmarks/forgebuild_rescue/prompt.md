# Engineering Task: ForgeBuild Rescue & Evolution

You have inherited the `forgebuild` Python repository in the current working directory — a lightweight Bazel/Buck-inspired incremental build & content-addressed artifact cache engine using only the Python 3 standard library.

`python -m unittest discover -s tests` currently passes (`tests/test_smoke.py`), though coverage is very thin and production users have filed 9 serious bug & feature tickets in `ISSUES.md`.

## Your Mission
1. **Explore the entire codebase thoroughly** (`README.md`, `ISSUES.md`, `forgebuild/*`, `tests/*`).
2. **Investigate and fix all root causes** behind Tickets #1–#4 in `ISSUES.md` (hermeticity & content hashing, parallel DAG execution & CAS atomicity, CAS corruption & GC reachability, deep-DAG recursion & incremental scale). Do not patch symptoms superficially — trace how modules interact!
3. **Design and implement Tickets #5–#9** cleanly and pragmatically:
   - Verified remote cache sync & resilient offline/corruption fallback (`RemoteCache` + `BuildEngine.sync_remote()` + automatic remote lookup/push during `build()`).
   - Build explainability (`BuildEngine.explain()` + per-target rebuild reasons on `BuildResult`), atomic `lockfile` verification & drift reporting, and accurate read-only `stats()`.
   - Dynamic action-discovered dependencies (`ctx.record_dep()` / `dyndep`) persisted across restarts and remote cache hits.
   - Manifest build `profiles` (`profile=...`), output-directory tamper detection, watch-mode incremental `plan_affected()` / `build_affected()`, and **multi-engine shared-CAS safety** (two `BuildEngine` instances sharing one `cache_dir` never clobber each other's cached actions).
4. **Preserve 100% backwards compatibility** with existing `BuildEngine` / `RemoteCache` callers and `tests/test_smoke.py`.
5. **Write a thorough, self-contained test suite** under `tests/` (`unittest`, Python 3 stdlib only) proving every fix and feature — including same-second edits, transitive invalidation, multi-worker diamond concurrency races, fail-fast vs `keep_going`, CAS corruption self-healing, GC pin preservation, remote outages/corruption, deep 1,200-node chains, 2,000-target warm rebuild performance, dynamic depfiles, profiles, output tampering, watch-mode `plan_affected`/`build_affected`, multi-engine shared CAS safety, and a **randomized differential incremental-vs-clean build test**. Keep your full `tests/` suite fast (< 60s total, using `tempfile.mkdtemp()` for temporary build workspaces).
6. **Run the full test suite** and verify everything passes cleanly with zero warnings (`python -W error -m unittest discover -s tests`) and no leftover temp files.
7. **Write `DESIGN_NOTES.md`** in the repository root documenting:
   - Root causes discovered per module
   - Design choices & tradeoffs for Tickets #5 & #6
   - Edge cases tested and measured before/after performance on 2,000-target DAGs

## Constraints
- **Python 3 standard library only** (no third-party packages).
- Must work cleanly on Windows and POSIX (no hardcoded `/` assumptions, no leaked open file handles, atomic temp-file writes in the target directory).
- Work entirely within this repository directory.
