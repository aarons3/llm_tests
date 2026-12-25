"""Before/after benchmark: run with PYTHONPATH pointing at either the
original (starter) or the fixed package."""

from __future__ import annotations

import json
import os
import shutil
import sys
import tempfile
import time
from pathlib import Path

# Allow benchmarking a pristine copy of the package (e.g. the original
# starter code) regardless of the script's own directory.
_FORCE = os.environ.get("FORCE_PKG")
if _FORCE:
    sys.path.insert(0, _FORCE)


def shallow2000_manifest():
    targets = []
    for i in range(20):
        targets.append({"name": f"t{i:04d}", "action": "copy", "sources": ["src.txt"], "outputs": [f"t{i}.out"]})
    for i in range(20, 2000):
        targets.append({
            "name": f"t{i:04d}", "action": "copy", "sources": ["src.txt"],
            "outputs": [f"t{i}.out"], "deps": [f"t{i % 20:04d}"],
        })
    return {"targets": targets}


def chain_manifest(n):
    targets = []
    for i in range(n):
        t = {"name": f"c{i:05d}", "action": "copy", "sources": ["src.txt"], "outputs": [f"c{i}.out"]}
        if i:
            t["deps"] = [f"c{i-1:05d}"]
        targets.append(t)
    return {"targets": targets}


def diamond20_manifest(levels=20):
    targets = []
    for i in range(levels):
        prev = f"d{i-1}" if i else None
        targets += [
            {"name": f"a{i}", "action": "copy", "sources": ["src.txt"], "outputs": [f"a{i}.out"],
             "deps": [prev] if prev else []},
            {"name": f"b{i}", "action": "copy", "sources": ["src.txt"], "outputs": [f"b{i}.out"], "deps": [f"a{i}"]},
            {"name": f"c{i}", "action": "copy", "sources": ["src.txt"], "outputs": [f"c{i}.out"], "deps": [f"a{i}"]},
            {"name": f"d{i}", "action": "concat", "sources": [], "outputs": [f"d{i}.out"], "deps": [f"b{i}", f"c{i}"]},
        ]
    return {"targets": targets}


def timed(fn):
    t0 = time.perf_counter()
    try:
        r = fn()
        return (time.perf_counter() - t0), r
    except RecursionError:
        return (time.perf_counter() - t0), "RECURSIONERROR"
    except Exception as exc:
        return (time.perf_counter() - t0), f"ERROR:{type(exc).__name__}:{exc}"


def main():
    import forgebuild
    from forgebuild import BuildEngine

    print(f"package: {forgebuild.__file__}")
    results = {}

    # --- Scenario 1: 2000-target shallow DAG ------------------------------
    tmp = Path(tempfile.mkdtemp(prefix="bench_"))
    try:
        (tmp / "src.txt").write_text("shared-source-payload", encoding="utf-8")
        man = shallow2000_manifest()
        eng = BuildEngine(tmp, manifest=man)
        cold, r1 = timed(lambda: eng.build())
        warm, r2 = timed(lambda: eng.build())
        results["shallow2000"] = {
            "cold_s": round(cold, 3),
            "warm_s": round(warm, 3),
            "cold_ok": getattr(r1, "ok", None),
            "warm_hits": sum(1 for o in getattr(r2, "outcomes", {}).values() if o.status.value == "CACHE_HIT") if hasattr(r2, "outcomes") else None,
        }
    finally:
        shutil.rmtree(tmp, ignore_errors=True)

    # --- Scenario 2: 1200-node chain --------------------------------------
    tmp = Path(tempfile.mkdtemp(prefix="bench_"))
    try:
        (tmp / "src.txt").write_text("payload", encoding="utf-8")
        eng = BuildEngine(tmp, manifest=chain_manifest(1200))
        cold, r1 = timed(lambda: eng.build())
        warm, r2 = timed(lambda: eng.build())
        results["chain1200"] = {
            "cold_s": round(cold, 3),
            "warm_s": round(warm, 3),
            "cold": r1 if isinstance(r1, str) else "OK",
            "warm": r2 if isinstance(r2, str) else "OK",
        }
    finally:
        shutil.rmtree(tmp, ignore_errors=True)

    # --- Scenario 2b: raw graph validation depth probe ---------------------
    try:
        from forgebuild.graph import BuildGraph
        from forgebuild.models import Target

        n = 1200
        targets = {}
        for i in range(n):
            deps = [f"c{i-1:05d}"] if i else []
            targets[f"c{i:05d}"] = Target(name=f"c{i:05d}", action="copy", sources=["src.txt"], outputs=["o"], deps=deps)
        order = BuildGraph(targets).subgraph([f"c{n-1:05d}"])  # deep root first
        assert len(order) == n and order[0] == "c00000"
        results["graph1200_validation"] = "OK"
    except RecursionError:
        results["graph1200_validation"] = "RECURSIONERROR"
    except Exception as exc:
        results["graph1200_validation"] = f"ERROR:{type(exc).__name__}"

    # --- Scenario 3: 20-level chained diamonds, parallel -------------------
    tmp = Path(tempfile.mkdtemp(prefix="bench_"))
    try:
        (tmp / "src.txt").write_text("s", encoding="utf-8")
        eng = BuildEngine(tmp, manifest=diamond20_manifest(20))
        cold, r1 = timed(lambda: eng.build(workers=4))
        warm, r2 = timed(lambda: eng.build(workers=4))
        results["diamond20x4w"] = {"cold_s": round(cold, 3), "warm_s": round(warm, 3)}
    finally:
        shutil.rmtree(tmp, ignore_errors=True)

    # --- Scenario 4: same-second same-length stale-hit probe ---------------
    tmp = Path(tempfile.mkdtemp(prefix="bench_"))
    try:
        p = tmp / "a.txt"
        p.write_text("v1", encoding="utf-8")
        man = {"targets": [{"name": "lib", "action": "upper", "sources": ["a.txt"], "outputs": ["a.out"]}]}
        eng = BuildEngine(tmp, manifest=man)
        eng.build()
        st = p.stat()
        p.write_text("v2", encoding="utf-8")
        os.utime(p, ns=(st.st_atime_ns, st.st_mtime_ns))  # identical mtime & size
        r = eng.build()
        out = eng.output_path("lib").read_text(encoding="utf-8")
        results["same_second_edit"] = {
            "status": r.status_of("lib").value,
            "output": out,
            "correct": out == "V2",
        }
    finally:
        shutil.rmtree(tmp, ignore_errors=True)

    print(json.dumps(results, indent=2))


if __name__ == "__main__":
    main()
