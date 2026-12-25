# ForgeBuild

ForgeBuild is a pure-Python incremental build system and content-addressed artifact cache (CAS).

## Package Layout
- `forgebuild/errors.py` — Exception hierarchy
- `forgebuild/models.py` — Core dataclasses (`Target`, `BuildResult`, `TargetOutcome`, `ActionContext`, etc.)
- `forgebuild/manifest.py` — Manifest parsing & validation (`forge.json` or Python dict)
- `forgebuild/graph.py` — Build dependency DAG & topological ordering
- `forgebuild/hasher.py` — Input/action digest calculation
- `forgebuild/cas.py` — Local Content-Addressed Store (blobs + action cache + GC)
- `forgebuild/remote_cache.py` — Shared/remote CAS cache backend
- `forgebuild/sandbox.py` — Action staging, execution, and output materialization
- `forgebuild/executor.py` — Parallel DAG executor
- `forgebuild/lockfile.py` — Build lockfile generation & verification
- `forgebuild/engine.py` — Top-level `BuildEngine` facade
- `forgebuild/cli.py` — CLI entry point

## Running Tests
```powershell
python -m unittest discover -s tests -v
```

The suite is stdlib-only and fast (~2.5s); it passes with zero warnings under
`python -W error -m unittest discover -s tests`. Temporary workspaces are
created with `tempfile.mkdtemp()` and always cleaned up.

## Other documents
- `ISSUES.md` — the original production ticket backlog (#1–#9), all addressed.
- `DESIGN_NOTES.md` — root-cause analysis, design choices/tradeoffs, tested
  edge cases, and measured before/after performance on large DAGs.
- `bench_compare.py` — benchmark harness used for the performance numbers
  (run with `FORCE_PKG=<path-to-pristine-package>` to benchmark another copy).
