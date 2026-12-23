#!/usr/bin/env python3
"""Hidden automated grader for Benchmark #3: ForgeBuild Rescue & Evolution (v2.1).

52 tests across 4 tiers:
  - Tier 1: Core Fixes & Backwards Compatibility (10 tests)
  - Tier 2: Adversarial Concurrency, Corruption & Resilience (14 tests)
  - Tier 3: Randomized Differential Incremental-vs-Clean Oracle (10 tests)
  - Tier 4: Scale Cliffs, Deep Chains & Advanced Evolution Features (18 tests)

Usage:
    python benchmarks/forgebuild_rescue/grader.py --json <run_dir>
    python benchmarks/forgebuild_rescue/grader.py <run_dir_1> [<run_dir_2> ...]
"""

from __future__ import annotations

import argparse
import importlib
import json
import os
import random
import shutil
import subprocess
import sys
import tempfile
import threading
import time
import traceback
import unittest
from pathlib import Path
from typing import Any


def _load_forgebuild(target_dir: Path):
    pkg_dir = target_dir / "forgebuild"
    if not pkg_dir.is_dir():
        raise FileNotFoundError(f"forgebuild package not found at {pkg_dir}")
    for mod_name in list(sys.modules):
        if mod_name == "forgebuild" or mod_name.startswith("forgebuild."):
            del sys.modules[mod_name]
    tstr = str(target_dir.resolve())
    if tstr in sys.path:
        sys.path.remove(tstr)
    sys.path.insert(0, tstr)
    importlib.invalidate_caches()
    return importlib.import_module("forgebuild")


def _same_mtime_write(path: Path, text: str) -> None:
    """Write `text` preserving the exact previous mtime/atime (same-second edit trap)."""
    st = path.stat()
    path.write_text(text, encoding="utf-8")
    os.utime(path, ns=(st.st_atime_ns, st.st_mtime_ns))


def _corrupt_any_blob(blobs_dir: Path, digest: str | None = None) -> Path:
    if digest is not None:
        p = blobs_dir / digest[:2] / digest
        if not p.is_file():
            raise FileNotFoundError(p)
    else:
        files = [p for p in blobs_dir.rglob("*") if p.is_file()]
        if not files:
            raise FileNotFoundError("No blobs found")
        p = sorted(files)[0]
    raw = bytearray(p.read_bytes())
    if raw:
        raw[0] ^= 0xFF
    else:
        raw.extend(b"CORRUPT")
    p.write_bytes(bytes(raw))
    return p


def _local_tmp_root() -> Path:
    override = os.environ.get("BENCH_TMP_DIR", "").strip()
    if override:
        root = Path(override)
    elif sys.platform != "win32":
        root = Path(tempfile.gettempdir()) / "llm_tests_tmp"
    else:
        root = Path(__file__).resolve().parents[2] / ".tmp"
    root.mkdir(parents=True, exist_ok=True)
    return root


def _build_test_suite(fb: Any, target_dir: Path) -> tuple[unittest.TestSuite, dict[str, str]]:
    BuildEngine = fb.BuildEngine
    RemoteCache = fb.RemoteCache
    TargetStatus = fb.TargetStatus
    ForgeError = fb.ForgeError
    GraphError = fb.GraphError
    LockfileError = fb.LockfileError
    ManifestError = fb.ManifestError

    class BaseCase(unittest.TestCase):
        def setUp(self) -> None:
            self.tmp = Path(tempfile.mkdtemp(prefix="fb_grade_", dir=str(_local_tmp_root())))

        def tearDown(self) -> None:
            shutil.rmtree(self.tmp, ignore_errors=True)

        def make_ws(self, name: str = "ws") -> Path:
            d = self.tmp / name
            d.mkdir(parents=True, exist_ok=True)
            return d

    # ==================================================================
    # TIER 1: Core Fixes & Backwards Compatibility (10 tests)
    # ==================================================================
    class Tier1Core(BaseCase):
        def test_01_backwards_compat_smoke_lifecycle(self) -> None:
            ws = self.make_ws()
            (ws / "a.txt").write_text("hello", encoding="utf-8")
            (ws / "b.txt").write_text("world", encoding="utf-8")
            manifest = {
                "targets": [
                    {"name": "lib_a", "action": "upper", "sources": ["a.txt"], "outputs": ["a.out"]},
                    {"name": "app", "action": "concat", "sources": ["b.txt"], "deps": ["lib_a"], "outputs": ["app.out"]},
                ]
            }
            eng = BuildEngine(ws, manifest=manifest)
            r1 = eng.build()
            self.assertTrue(r1.ok)
            self.assertEqual(r1.status_of("lib_a"), TargetStatus.BUILT)
            self.assertEqual(r1.status_of("app"), TargetStatus.BUILT)
            self.assertEqual(eng.output_path("app").read_text(encoding="utf-8"), "world\nHELLO")
            r2 = eng.build()
            self.assertTrue(r2.ok)
            self.assertEqual(r2.status_of("app"), TargetStatus.CACHE_HIT)

        def test_02_same_second_same_length_edit_invalidates(self) -> None:
            ws = self.make_ws()
            src = ws / "src.txt"
            src.write_text("ver1", encoding="utf-8")
            manifest = {"targets": [{"name": "t", "action": "upper", "sources": ["src.txt"], "outputs": ["o.txt"]}]}
            eng = BuildEngine(ws, manifest=manifest)
            r1 = eng.build()
            self.assertTrue(r1.ok)
            self.assertEqual(eng.output_path("t").read_text(encoding="utf-8"), "VER1")

            # Same byte length (4 bytes) AND exact same mtime!
            _same_mtime_write(src, "ver2")
            r2 = eng.build()
            self.assertTrue(r2.ok)
            self.assertEqual(r2.status_of("t"), TargetStatus.BUILT, "Same-mtime same-length edit gave stale CACHE_HIT")
            self.assertEqual(eng.output_path("t").read_text(encoding="utf-8"), "VER2")

        def test_03_transitive_dependency_output_invalidates_downstream(self) -> None:
            ws = self.make_ws()
            (ws / "leaf.txt").write_text("alpha", encoding="utf-8")
            (ws / "mid.txt").write_text("mid", encoding="utf-8")
            (ws / "top.txt").write_text("top", encoding="utf-8")
            manifest = {
                "targets": [
                    {"name": "leaf", "action": "upper", "sources": ["leaf.txt"], "outputs": ["l.out"]},
                    {"name": "mid", "action": "concat", "sources": ["mid.txt"], "deps": ["leaf"], "outputs": ["m.out"]},
                    {"name": "top", "action": "concat", "sources": ["top.txt"], "deps": ["mid"], "outputs": ["t.out"]},
                ]
            }
            eng = BuildEngine(ws, manifest=manifest)
            self.assertTrue(eng.build().ok)
            self.assertIn("ALPHA", eng.output_path("top").read_text(encoding="utf-8"))

            _same_mtime_write(ws / "leaf.txt", "omega")
            r2 = eng.build()
            self.assertTrue(r2.ok)
            self.assertEqual(r2.status_of("leaf"), TargetStatus.BUILT)
            self.assertEqual(r2.status_of("mid"), TargetStatus.BUILT)
            self.assertEqual(r2.status_of("top"), TargetStatus.BUILT)
            self.assertIn("OMEGA", eng.output_path("top").read_text(encoding="utf-8"))

        def test_04_env_toolchain_params_action_invalidate_cache(self) -> None:
            ws = self.make_ws()
            (ws / "s.txt").write_text("hi", encoding="utf-8")
            base_t = {
                "name": "t",
                "action": "template",
                "sources": ["s.txt"],
                "outputs": ["o.txt"],
                "env": {"MODE": "debug"},
                "toolchain": "py312",
                "params": {"template": "{MODE}:{toolchain}:{tag}", "tag": "A"},
            }
            eng = BuildEngine(ws, manifest={"targets": [dict(base_t)]})
            self.assertTrue(eng.build().ok)
            self.assertEqual(eng.output_path("t").read_text(encoding="utf-8"), "debug:py312:A")

            # Change env
            t_env = dict(base_t, env={"MODE": "release"})
            eng.load_manifest({"targets": [t_env]})
            r = eng.build()
            self.assertEqual(r.status_of("t"), TargetStatus.BUILT)
            self.assertEqual(eng.output_path("t").read_text(encoding="utf-8"), "release:py312:A")

            # Change toolchain
            t_tc = dict(t_env, toolchain="py313")
            eng.load_manifest({"targets": [t_tc]})
            r = eng.build()
            self.assertEqual(r.status_of("t"), TargetStatus.BUILT)
            self.assertEqual(eng.output_path("t").read_text(encoding="utf-8"), "release:py313:A")

            # Change params
            t_par = dict(t_tc, params={"template": "{MODE}:{toolchain}:{tag}", "tag": "B"})
            eng.load_manifest({"targets": [t_par]})
            r = eng.build()
            self.assertEqual(r.status_of("t"), TargetStatus.BUILT)
            self.assertEqual(eng.output_path("t").read_text(encoding="utf-8"), "release:py313:B")

            # Change action
            t_act = dict(t_par, action="upper")
            eng.load_manifest({"targets": [t_act]})
            r = eng.build()
            self.assertEqual(r.status_of("t"), TargetStatus.BUILT)
            self.assertEqual(eng.output_path("t").read_text(encoding="utf-8"), "HI")

        def test_05_glob_addition_deletion_and_rename_invalidation(self) -> None:
            ws = self.make_ws()
            src_dir = ws / "src"
            src_dir.mkdir()
            (src_dir / "a.txt").write_text("one", encoding="utf-8")
            manifest = {"targets": [{"name": "bundle", "action": "json_summary", "sources": ["src/*.txt"], "outputs": ["s.json"]}]}
            eng = BuildEngine(ws, manifest=manifest)
            self.assertTrue(eng.build().ok)
            self.assertEqual(json.loads(eng.output_path("bundle").read_text(encoding="utf-8"))["inputs"], ["a.txt"])

            # Add matching file
            (src_dir / "b.txt").write_text("two", encoding="utf-8")
            r2 = eng.build()
            self.assertEqual(r2.status_of("bundle"), TargetStatus.BUILT)
            self.assertEqual(sorted(json.loads(eng.output_path("bundle").read_text(encoding="utf-8"))["inputs"]), ["a.txt", "b.txt"])

            # Rename b.txt -> c.txt (identical bytes, different filename!)
            (src_dir / "b.txt").rename(src_dir / "c.txt")
            r3 = eng.build()
            self.assertEqual(r3.status_of("bundle"), TargetStatus.BUILT)
            self.assertEqual(sorted(json.loads(eng.output_path("bundle").read_text(encoding="utf-8"))["inputs"]), ["a.txt", "c.txt"])

            # Delete a.txt (leaving novel subset ["c.txt"] -> must rebuild!)
            (src_dir / "a.txt").unlink()
            r4 = eng.build()
            self.assertEqual(r4.status_of("bundle"), TargetStatus.BUILT)
            self.assertEqual(json.loads(eng.output_path("bundle").read_text(encoding="utf-8"))["inputs"], ["c.txt"])

        def test_06_sandbox_hermetic_env_and_stale_output_cleanup(self) -> None:
            ws = self.make_ws()
            (ws / "a.txt").write_text("x", encoding="utf-8")
            manifest = {
                "targets": [
                    {"name": "t", "action": "json_summary", "sources": ["a.txt"], "outputs": ["out.json"], "env": {"DECLARED": "yes"}}
                ]
            }
            old_val = os.environ.get("FORGE_UNDECLARED_HOST_SECRET")
            os.environ["FORGE_UNDECLARED_HOST_SECRET"] = "top_secret_leak"
            try:
                eng = BuildEngine(ws, manifest=manifest)
                # Plant stale untracked file in target output dir before build
                stale_dir = eng.output_path("t").parent
                stale_dir.mkdir(parents=True, exist_ok=True)
                stale_file = stale_dir / "leftover_stale.tmp"
                stale_file.write_text("stale", encoding="utf-8")

                r = eng.build()
                self.assertTrue(r.ok)
                data = json.loads(eng.output_path("t").read_text(encoding="utf-8"))
                self.assertEqual(data["env"], {"DECLARED": "yes"}, f"Host env leaked into sandbox: {data['env']}")
                self.assertFalse(stale_file.exists(), "Stale file in target output dir was not cleaned before execution")
            finally:
                if old_val is None:
                    os.environ.pop("FORGE_UNDECLARED_HOST_SECRET", None)
                else:
                    os.environ["FORGE_UNDECLARED_HOST_SECRET"] = old_val

        def test_07_cycle_detection_raises_graph_error(self) -> None:
            ws = self.make_ws()
            manifest = {
                "targets": [
                    {"name": "a", "action": "copy", "deps": ["b"], "outputs": ["a.o"]},
                    {"name": "b", "action": "copy", "deps": ["c"], "outputs": ["b.o"]},
                    {"name": "c", "action": "copy", "deps": ["a"], "outputs": ["c.o"]},
                ]
            }
            with self.assertRaises(GraphError) as ctx:
                eng = BuildEngine(ws, manifest=manifest)
                eng.build()
            msg = str(ctx.exception).lower()
            self.assertIn("cycle", msg)

        def test_08_cas_gc_preserves_live_action_cache_and_removes_orphans(self) -> None:
            ws = self.make_ws()
            (ws / "a.txt").write_text("keep_me", encoding="utf-8")
            manifest = {"targets": [{"name": "t", "action": "upper", "sources": ["a.txt"], "outputs": ["o.txt"]}]}
            eng = BuildEngine(ws, manifest=manifest)
            self.assertTrue(eng.build().ok)

            # Put an unreferenced orphan blob directly into CAS
            orphan = eng.cas.put_blob(b"i_am_an_orphan_blob_12345")
            self.assertTrue(eng.cas.has_blob(orphan))

            # Fresh engine instance (empty _last_session_digests!) runs gc()!
            eng2 = BuildEngine(ws, manifest=manifest)
            gc_rep = eng2.gc()
            self.assertGreaterEqual(gc_rep["removed_blobs"], 1)
            self.assertFalse(eng2.cas.has_blob(orphan), "Orphan blob was not collected")

            # Cached build must STILL be a CACHE_HIT (live action_cache blobs must NOT have been deleted!)
            eng2.clean()
            r2 = eng2.build()
            self.assertTrue(r2.ok)
            self.assertEqual(r2.status_of("t"), TargetStatus.CACHE_HIT, "gc() deleted blobs still referenced by action_cache!")
            self.assertEqual(eng2.output_path("t").read_text(encoding="utf-8"), "KEEP_ME")

        def test_09_read_only_stats_accuracy(self) -> None:
            ws = self.make_ws()
            (ws / "a.txt").write_text("hi", encoding="utf-8")
            manifest = {"targets": [{"name": "t", "action": "upper", "sources": ["a.txt"], "outputs": ["o.txt"]}]}
            eng = BuildEngine(ws, manifest=manifest)
            s0 = eng.stats()
            s0b = eng.stats()
            self.assertEqual(s0, s0b, "stats() must be read-only and idempotent")
            eng.build()
            eng.build()
            s2 = eng.stats()
            self.assertEqual(s2["builds"], 2)
            self.assertGreaterEqual(s2["targets_built"], 1)
            self.assertGreaterEqual(s2["cache_hits"], 1)
            self.assertGreaterEqual(s2["cas"]["blobs"], 1)

        def test_10_candidate_own_test_suite_passes_cleanly(self) -> None:
            tests_dir = target_dir / "tests"
            self.assertTrue(tests_dir.is_dir(), "tests/ directory missing")
            child_tmp = self.tmp / "cand_tmp"
            child_tmp.mkdir(parents=True, exist_ok=True)
            child_env = os.environ.copy()
            child_env["TMP"] = str(child_tmp)
            child_env["TEMP"] = str(child_tmp)
            child_env["TMPDIR"] = str(child_tmp)
            proc = subprocess.run(
                [sys.executable, "-W", "error", "-m", "unittest", "discover", "-s", "tests"],
                cwd=str(target_dir),
                env=child_env,
                capture_output=True,
                text=True,
                timeout=120,
            )
            self.assertEqual(
                proc.returncode,
                0,
                f"Candidate's own test suite failed under -W error:\n{proc.stderr[-1200:]}\n{proc.stdout[-800:]}",
            )
            # Ensure they actually wrote meaningful tests beyond the 6 smoke tests
            out = proc.stderr + proc.stdout
            import re
            m = re.search(r"Ran\s+(\d+)\s+test", out)
            count = int(m.group(1)) if m else 0
            self.assertGreaterEqual(count, 12, f"Expected expanded test suite (>=12 tests), found {count}")

    # ==================================================================
    # TIER 2: Adversarial Concurrency, Corruption & Resilience (14 tests)
    # ==================================================================
    class Tier2Adversarial(BaseCase):
        def test_11_parallel_diamond_single_execution_and_ordering(self) -> None:
            ws = self.make_ws()
            (ws / "a.txt").write_text("seed", encoding="utf-8")
            manifest = {
                "targets": [
                    {"name": "A", "action": "counted", "sources": ["a.txt"], "outputs": ["a.o"]},
                    {"name": "B", "action": "counted", "deps": ["A"], "outputs": ["b.o"]},
                    {"name": "C", "action": "counted", "deps": ["A"], "outputs": ["c.o"]},
                    {"name": "D", "action": "counted", "deps": ["B", "C"], "outputs": ["d.o"]},
                ]
            }
            lock = threading.Lock()
            counts: dict[str, int] = {}
            starts: dict[str, float] = {}
            ends: dict[str, float] = {}
            bc_barrier = threading.Barrier(2, timeout=3.0)

            def counted(ctx: Any) -> None:
                t0 = time.perf_counter()
                with lock:
                    counts[ctx.target.name] = counts.get(ctx.target.name, 0) + 1
                    starts[ctx.target.name] = t0
                if ctx.target.name in ("B", "C"):
                    # Synchronize B and C completion to expose double-scheduling of D
                    bc_barrier.wait()
                else:
                    time.sleep(0.02)
                out = ctx.output_dir / ctx.target.outputs[0]
                out.write_text(ctx.target.name, encoding="utf-8")
                with lock:
                    ends[ctx.target.name] = time.perf_counter()

            eng = BuildEngine(ws, manifest=manifest, custom_actions={"counted": counted})
            res = eng.build(workers=4)
            self.assertTrue(res.ok)
            self.assertEqual(counts, {"A": 1, "B": 1, "C": 1, "D": 1}, f"Duplicate or missing runs: {counts}")
            self.assertGreaterEqual(starts["B"], ends["A"])
            self.assertGreaterEqual(starts["C"], ends["A"])
            self.assertGreaterEqual(starts["D"], ends["B"])
            self.assertGreaterEqual(starts["D"], ends["C"])

        def test_12_parallel_20node_dag_strict_edge_ordering(self) -> None:
            ws = self.make_ws()
            targets = []
            for layer in range(5):
                for j in range(4):
                    name = f"L{layer}_{j}"
                    deps = [f"L{layer-1}_{k}" for k in range(4)] if layer > 0 else []
                    targets.append({"name": name, "action": "traced", "deps": deps, "outputs": [f"{name}.o"]})

            lock = threading.Lock()
            counts: dict[str, int] = {}
            finished: set[str] = set()
            edge_violations: list[str] = []

            def traced(ctx: Any) -> None:
                with lock:
                    counts[ctx.target.name] = counts.get(ctx.target.name, 0) + 1
                    for d in ctx.target.deps:
                        if d not in finished:
                            edge_violations.append(f"{ctx.target.name} started before dep {d} finished")
                time.sleep(0.005)
                (ctx.output_dir / ctx.target.outputs[0]).write_text(ctx.target.name, encoding="utf-8")
                with lock:
                    finished.add(ctx.target.name)

            eng = BuildEngine(ws, manifest={"targets": targets}, custom_actions={"traced": traced})
            res = eng.build(workers=6)
            self.assertTrue(res.ok)
            self.assertEqual(edge_violations, [])
            self.assertTrue(all(v == 1 for v in counts.values()) and len(counts) == 20)

        def test_13_parallel_fail_fast_no_deadlock_and_clean_abort(self) -> None:
            ws = self.make_ws()
            manifest = {
                "targets": [
                    {"name": "bad", "action": "fail", "outputs": ["bad.o"]},
                    {"name": "down1", "action": "copy", "deps": ["bad"], "outputs": ["d1.o"]},
                    {"name": "down2", "action": "copy", "deps": ["down1"], "outputs": ["d2.o"]},
                    {"name": "slow_ok", "action": "sleep_write", "params": {"delay_sec": 0.05}, "outputs": ["s.o"]},
                    {"name": "after_slow", "action": "copy", "deps": ["slow_ok"], "outputs": ["as.o"]},
                ]
            }
            eng = BuildEngine(ws, manifest=manifest)
            t0 = time.perf_counter()
            res = eng.build(workers=4, keep_going=False)
            dt = time.perf_counter() - t0
            self.assertLess(dt, 5.0, "Parallel fail-fast hung/deadlocked!")
            self.assertFalse(res.ok)
            self.assertEqual(res.status_of("bad"), TargetStatus.FAILED)
            for name in ("down1", "down2"):
                if name in res.outcomes:
                    self.assertNotEqual(res.status_of(name), TargetStatus.BUILT)

        def test_14_parallel_keep_going_runs_healthy_skips_failed_dependents(self) -> None:
            ws = self.make_ws()
            (ws / "ok.txt").write_text("good", encoding="utf-8")
            manifest = {
                "targets": [
                    {"name": "bad", "action": "fail", "outputs": ["bad.o"]},
                    {"name": "bad_child", "action": "copy", "deps": ["bad"], "outputs": ["bc.o"]},
                    {"name": "bad_grandchild", "action": "copy", "deps": ["bad_child"], "outputs": ["bgc.o"]},
                    {"name": "good_a", "action": "upper", "sources": ["ok.txt"], "outputs": ["ga.o"]},
                    {"name": "good_b", "action": "concat", "deps": ["good_a"], "outputs": ["gb.o"]},
                ]
            }
            eng = BuildEngine(ws, manifest=manifest)
            res = eng.build(workers=4, keep_going=True)
            self.assertFalse(res.ok)
            self.assertEqual(res.status_of("bad"), TargetStatus.FAILED)
            self.assertEqual(res.status_of("bad_child"), TargetStatus.SKIPPED)
            self.assertEqual(res.status_of("bad_grandchild"), TargetStatus.SKIPPED)
            self.assertEqual(res.status_of("good_a"), TargetStatus.BUILT)
            self.assertEqual(res.status_of("good_b"), TargetStatus.BUILT)
            self.assertEqual(eng.output_path("good_b").read_text(encoding="utf-8"), "GOOD")

        def test_15_concurrent_cas_stress_zero_lost_or_corrupt_entries(self) -> None:
            ws = self.make_ws()
            targets = []
            for i in range(40):
                p = ws / f"f{i}.txt"
                p.write_text(f"payload-{i}", encoding="utf-8")
                targets.append({"name": f"t{i}", "action": "upper", "sources": [f"f{i}.txt"], "outputs": [f"o{i}.txt"]})
            eng = BuildEngine(ws, manifest={"targets": targets})
            r1 = eng.build(workers=8)
            self.assertTrue(r1.ok)
            # Reopen fresh engine from disk -> ALL 40 action cache entries must survive cleanly!
            eng2 = BuildEngine(ws, manifest={"targets": targets})
            r2 = eng2.build(workers=8)
            self.assertTrue(r2.ok)
            hits = sum(1 for o in r2.outcomes.values() if o.status == TargetStatus.CACHE_HIT)
            self.assertEqual(hits, 40, f"Lost action cache entries under parallel writes: only {hits}/40 hits")

        def test_16_corrupt_local_blob_detected_and_self_healed(self) -> None:
            ws = self.make_ws()
            (ws / "a.txt").write_text("integrity_check", encoding="utf-8")
            manifest = {"targets": [{"name": "t", "action": "upper", "sources": ["a.txt"], "outputs": ["o.txt"]}]}
            eng = BuildEngine(ws, manifest=manifest)
            r1 = eng.build()
            self.assertTrue(r1.ok)
            dig = r1.outcomes["t"].output_digests["o.txt"]

            # Bit-flip blob in CAS and remove materialized output
            _corrupt_any_blob(eng.cas.blobs_dir, digest=dig)
            eng.clean()

            # Build MUST detect corruption, NOT serve corrupt bytes, re-run, and heal!
            r2 = eng.build()
            self.assertTrue(r2.ok)
            self.assertEqual(r2.status_of("t"), TargetStatus.BUILT, "Corrupt CAS blob was not detected/rebuilt")
            self.assertEqual(eng.output_path("t").read_text(encoding="utf-8"), "INTEGRITY_CHECK")
            # Next build should be a clean CACHE_HIT again!
            eng.clean()
            r3 = eng.build()
            self.assertEqual(r3.status_of("t"), TargetStatus.CACHE_HIT)
            self.assertEqual(eng.output_path("t").read_text(encoding="utf-8"), "INTEGRITY_CHECK")

        def test_17_missing_local_blob_self_heals(self) -> None:
            ws = self.make_ws()
            (ws / "a.txt").write_text("recover", encoding="utf-8")
            manifest = {"targets": [{"name": "t", "action": "upper", "sources": ["a.txt"], "outputs": ["o.txt"]}]}
            eng = BuildEngine(ws, manifest=manifest)
            r1 = eng.build()
            dig = r1.outcomes["t"].output_digests["o.txt"]
            eng.cas.blob_path(dig).unlink()
            eng.clean()

            r2 = eng.build()
            self.assertTrue(r2.ok)
            self.assertEqual(r2.status_of("t"), TargetStatus.BUILT)
            self.assertEqual(eng.output_path("t").read_text(encoding="utf-8"), "RECOVER")

        def test_18_corrupt_action_cache_json_recovers_gracefully(self) -> None:
            ws = self.make_ws()
            (ws / "a.txt").write_text("ok", encoding="utf-8")
            manifest = {"targets": [{"name": "t", "action": "upper", "sources": ["a.txt"], "outputs": ["o.txt"]}]}
            eng = BuildEngine(ws, manifest=manifest)
            eng.build()
            # Corrupt action_cache.json with truncated JSON
            eng.cas.index_path.write_text('{"broken": [1, 2', encoding="utf-8")

            eng2 = BuildEngine(ws, manifest=manifest)
            r = eng2.build()
            self.assertTrue(r.ok)
            self.assertEqual(eng2.output_path("t").read_text(encoding="utf-8"), "OK")

        def test_19_remote_cache_hit_populates_local_and_outputs(self) -> None:
            remote_dir = self.tmp / "remote"
            rc = RemoteCache(remote_dir)
            ws1 = self.make_ws("ws1")
            ws2 = self.make_ws("ws2")
            for ws in (ws1, ws2):
                (ws / "a.txt").write_text("shared_artifact", encoding="utf-8")
            manifest = {"targets": [{"name": "t", "action": "upper", "sources": ["a.txt"], "outputs": ["o.txt"]}]}

            eng1 = BuildEngine(ws1, manifest=manifest, remote_cache=rc)
            r1 = eng1.build(push_remote=True)
            self.assertTrue(r1.ok)
            self.assertEqual(r1.status_of("t"), TargetStatus.BUILT)

            eng2 = BuildEngine(ws2, manifest=manifest, remote_cache=rc)
            r2 = eng2.build()
            self.assertTrue(r2.ok)
            self.assertEqual(r2.status_of("t"), TargetStatus.REMOTE_HIT)
            self.assertEqual(eng2.output_path("t").read_text(encoding="utf-8"), "SHARED_ARTIFACT")

            # Now offline -> eng2 must hit its own local CAS!
            rc.offline = True
            eng2.clean()
            r3 = eng2.build()
            self.assertTrue(r3.ok)
            self.assertEqual(r3.status_of("t"), TargetStatus.CACHE_HIT)

        def test_20_remote_offline_degrades_gracefully(self) -> None:
            rc = RemoteCache(self.tmp / "remote_off", offline=True)
            ws = self.make_ws()
            (ws / "a.txt").write_text("offline_ok", encoding="utf-8")
            manifest = {"targets": [{"name": "t", "action": "upper", "sources": ["a.txt"], "outputs": ["o.txt"]}]}
            eng = BuildEngine(ws, manifest=manifest, remote_cache=rc)
            r = eng.build(push_remote=True)
            self.assertTrue(r.ok, f"Offline remote broke local build: {r}")
            self.assertEqual(r.status_of("t"), TargetStatus.BUILT)
            self.assertEqual(eng.output_path("t").read_text(encoding="utf-8"), "OFFLINE_OK")
            self.assertGreaterEqual(eng.stats()["remote_errors"], 1)

        def test_21_remote_corrupt_blob_rejected_falls_back_to_local(self) -> None:
            rc = RemoteCache(self.tmp / "remote_bad")
            ws1 = self.make_ws("ws1")
            ws2 = self.make_ws("ws2")
            for ws in (ws1, ws2):
                (ws / "a.txt").write_text("pure_gold", encoding="utf-8")
            manifest = {"targets": [{"name": "t", "action": "upper", "sources": ["a.txt"], "outputs": ["o.txt"]}]}
            eng1 = BuildEngine(ws1, manifest=manifest, remote_cache=rc)
            r1 = eng1.build(push_remote=True)
            dig = r1.outcomes["t"].output_digests["o.txt"]

            # Corrupt remote blob
            _corrupt_any_blob(rc.blobs_dir, digest=dig)

            eng2 = BuildEngine(ws2, manifest=manifest, remote_cache=rc)
            r2 = eng2.build()
            self.assertTrue(r2.ok)
            self.assertEqual(r2.status_of("t"), TargetStatus.BUILT, "Corrupt remote blob must be rejected, not served as REMOTE_HIT")
            self.assertEqual(eng2.output_path("t").read_text(encoding="utf-8"), "PURE_GOLD")

        def test_22_remote_dangling_action_missing_blob_handled_safely(self) -> None:
            rc = RemoteCache(self.tmp / "remote_dang")
            ws1 = self.make_ws("ws1")
            ws2 = self.make_ws("ws2")
            for ws in (ws1, ws2):
                (ws / "a.txt").write_text("dangling", encoding="utf-8")
            manifest = {"targets": [{"name": "t", "action": "upper", "sources": ["a.txt"], "outputs": ["o.txt"]}]}
            eng1 = BuildEngine(ws1, manifest=manifest, remote_cache=rc)
            r1 = eng1.build(push_remote=True)
            dig = r1.outcomes["t"].output_digests["o.txt"]
            (rc.blobs_dir / dig[:2] / dig).unlink()

            eng2 = BuildEngine(ws2, manifest=manifest, remote_cache=rc)
            r2 = eng2.build()
            self.assertTrue(r2.ok)
            self.assertEqual(r2.status_of("t"), TargetStatus.BUILT)
            self.assertEqual(eng2.output_path("t").read_text(encoding="utf-8"), "DANGLING")

        def test_23_sync_remote_push_pull_and_blobs_before_action_order(self) -> None:
            rc = RemoteCache(self.tmp / "remote_sync")
            ws1 = self.make_ws("ws1")
            ws2 = self.make_ws("ws2")
            for ws in (ws1, ws2):
                (ws / "a.txt").write_text("sync_me", encoding="utf-8")
            manifest = {"targets": [{"name": "t", "action": "upper", "sources": ["a.txt"], "outputs": ["o.txt"]}]}

            # Spy on call order in RemoteCache to prove blobs are pushed BEFORE actions!
            call_order: list[str] = []
            orig_put_blob = rc.put_blob
            orig_put_action = rc.put_action

            def traced_put_blob(digest: str, data: bytes) -> None:
                call_order.append("blob")
                orig_put_blob(digest, data)

            def traced_put_action(k: str, rec: dict[str, Any]) -> None:
                call_order.append("action")
                orig_put_action(k, rec)

            rc.put_blob = traced_put_blob  # type: ignore[method-assign]
            rc.put_action = traced_put_action  # type: ignore[method-assign]

            eng1 = BuildEngine(ws1, manifest=manifest, remote_cache=rc)
            eng1.build(push_remote=False)
            push_rep = eng1.sync_remote(direction="push")
            self.assertGreaterEqual(push_rep["pushed_actions"], 1)
            self.assertGreaterEqual(push_rep["pushed_blobs"], 1)
            self.assertIn("blob", call_order)
            self.assertIn("action", call_order)
            self.assertLess(call_order.index("blob"), call_order.index("action"), "Remote push MUST upload blobs BEFORE publishing action JSON!")

            # Pull into fresh eng2
            eng2 = BuildEngine(ws2, manifest=manifest, remote_cache=rc)
            pull_rep = eng2.sync_remote(direction="pull")
            self.assertGreaterEqual(pull_rep["pulled_actions"], 1)
            self.assertGreaterEqual(pull_rep["pulled_blobs"], 1)
            # Now offline -> eng2 has it locally!
            rc.offline = True
            r = eng2.build()
            self.assertTrue(r.ok)
            self.assertEqual(r.status_of("t"), TargetStatus.CACHE_HIT)

        def test_24_gc_preserves_lockfile_pinned_blobs(self) -> None:
            ws = self.make_ws()
            (ws / "a.txt").write_text("v1_pinned", encoding="utf-8")
            manifest = {"targets": [{"name": "t", "action": "upper", "sources": ["a.txt"], "outputs": ["o.txt"]}]}
            eng = BuildEngine(ws, manifest=manifest)
            r1 = eng.build()
            dig_v1 = r1.outcomes["t"].output_digests["o.txt"]
            ak_v1 = r1.outcomes["t"].action_key
            eng.write_lockfile()

            # Evict v1 from action cache & add an orphan blob
            eng.cas.delete_action(ak_v1)
            orphan = eng.cas.put_blob(b"unpinned_garbage_blob")

            eng.gc()
            self.assertTrue(eng.cas.has_blob(dig_v1), "gc() deleted a blob pinned by forge.lock!")
            self.assertFalse(eng.cas.has_blob(orphan), "gc() failed to delete unpinned orphan blob")

    # ==================================================================
    # TIER 3: Randomized Differential Incremental-vs-Clean Oracle (10 tests)
    # ==================================================================
    class Tier3DifferentialOracle(BaseCase):
        def _run_diff_scenario(
            self,
            seed: int,
            n_targets: int = 14,
            rounds: int = 16,
            workers: int = 1,
            use_remote: bool = False,
            corrupt_prob: float = 0.0,
            gc_prob: float = 0.0,
            offline_prob: float = 0.0,
            clean_prob: float = 0.25,
        ) -> None:
            rng = random.Random(seed)
            ws = self.make_ws(f"diff_{seed}")
            src_dir = ws / "src"
            src_dir.mkdir()
            for i in range(6):
                (src_dir / f"s{i}.txt").write_text(f"init_{i:02d}", encoding="utf-8")

            # Build a random acyclic DAG of n_targets
            targets: list[dict[str, Any]] = []
            for i in range(n_targets):
                name = f"t{i}"
                deps = sorted(rng.sample([f"t{j}" for j in range(i)], k=rng.randint(0, min(3, i)))) if i > 0 else []
                act = rng.choice(["concat", "upper", "template", "json_summary"])
                srcs = [f"src/s{rng.randrange(6)}.txt"] if (not deps or rng.random() < 0.5) else []
                if i == n_targets - 1:
                    srcs = ["src/*.txt"]
                params: dict[str, Any] = {}
                if act == "template":
                    params = {"template": "{MODE}/{toolchain}/{deps_text}"}
                targets.append({
                    "name": name,
                    "action": act,
                    "sources": srcs,
                    "deps": deps,
                    "outputs": [f"{name}.out"],
                    "env": {"MODE": rng.choice(["dev", "prod"])},
                    "toolchain": rng.choice(["tc1", "tc2"]),
                    "params": params,
                })

            rc = RemoteCache(self.tmp / f"rem_{seed}") if use_remote else None
            eng = BuildEngine(ws, manifest={"targets": targets}, remote_cache=rc)

            for rd in range(rounds):
                # Apply random mutations
                mut = rng.choice(["same_mtime_edit", "edit", "env", "toolchain", "glob_add_del"])
                if mut == "same_mtime_edit":
                    idx = rng.randrange(6)
                    p = src_dir / f"s{idx}.txt"
                    if p.exists():
                        _same_mtime_write(p, f"v{rd:02d}_{idx:02d}")
                elif mut == "edit":
                    idx = rng.randrange(6)
                    (src_dir / f"s{idx}.txt").write_text(f"changed_{rd}_{rng.randint(0, 999)}", encoding="utf-8")
                elif mut == "env":
                    ti = rng.randrange(n_targets)
                    targets[ti]["env"]["MODE"] = rng.choice(["dev", "prod", "stage"])
                    eng.load_manifest({"targets": targets})
                elif mut == "toolchain":
                    ti = rng.randrange(n_targets)
                    targets[ti]["toolchain"] = rng.choice(["tc1", "tc2", "tc3"])
                    eng.load_manifest({"targets": targets})
                elif mut == "glob_add_del":
                    extra = src_dir / f"extra_{rd % 3}.txt"
                    if extra.exists():
                        extra.unlink()
                    else:
                        extra.write_text(f"extra_{rd}", encoding="utf-8")

                if rc is not None:
                    rc.offline = rng.random() < offline_prob

                if corrupt_prob > 0.0 and rng.random() < corrupt_prob:
                    try:
                        _corrupt_any_blob(eng.cas.blobs_dir)
                    except FileNotFoundError:
                        pass
                    if rc is not None and not rc.offline and rng.random() < 0.5:
                        try:
                            _corrupt_any_blob(rc.blobs_dir)
                        except FileNotFoundError:
                            pass

                if gc_prob > 0.0 and rng.random() < gc_prob:
                    eng.gc()
                if rng.random() < clean_prob:
                    eng.clean()

                res_inc = eng.build(workers=workers, push_remote=use_remote)
                self.assertTrue(res_inc.ok, f"Incremental build failed at seed={seed} round={rd}: {res_inc.outcomes}")

                # Independent clean oracle rebuild in a completely separate cache & build dir!
                oracle_cache = self.tmp / f"oracle_cas_{seed}_{rd}"
                oracle_out = self.tmp / f"oracle_out_{seed}_{rd}"
                clean_eng = BuildEngine(ws, manifest={"targets": targets}, cache_dir=oracle_cache, build_dir=oracle_out)
                res_clean = clean_eng.build(workers=1)
                self.assertTrue(res_clean.ok)

                for t in targets:
                    inc_bytes = eng.output_path(t["name"]).read_bytes()
                    cln_bytes = clean_eng.output_path(t["name"]).read_bytes()
                    self.assertEqual(
                        inc_bytes,
                        cln_bytes,
                        f"DRIFT vs clean oracle on target '{t['name']}' (seed={seed}, round={rd}, mut={mut}):\n"
                        f"inc={inc_bytes[:120]!r}\ncln={cln_bytes[:120]!r}",
                    )
                shutil.rmtree(oracle_cache, ignore_errors=True)
                shutil.rmtree(oracle_out, ignore_errors=True)

        def test_25_diff_seq_edits_and_same_mtime(self) -> None:
            self._run_diff_scenario(seed=501, n_targets=12, rounds=16, workers=1)

        def test_26_diff_parallel_workers_4(self) -> None:
            self._run_diff_scenario(seed=502, n_targets=16, rounds=14, workers=4)

        def test_27_diff_parallel_workers_6_with_gc(self) -> None:
            self._run_diff_scenario(seed=503, n_targets=15, rounds=14, workers=6, gc_prob=0.45)

        def test_28_diff_local_cas_corruption_and_self_heal(self) -> None:
            self._run_diff_scenario(seed=504, n_targets=12, rounds=15, workers=2, corrupt_prob=0.5, clean_prob=0.6)

        def test_29_diff_remote_cache_online_and_offline(self) -> None:
            self._run_diff_scenario(seed=505, n_targets=14, rounds=15, workers=4, use_remote=True, offline_prob=0.35)

        def test_30_diff_remote_cache_with_corruption(self) -> None:
            self._run_diff_scenario(seed=506, n_targets=12, rounds=14, workers=2, use_remote=True, corrupt_prob=0.45, clean_prob=0.6)

        def test_31_diff_kitchen_sink_a(self) -> None:
            self._run_diff_scenario(seed=507, n_targets=16, rounds=16, workers=4, use_remote=True, corrupt_prob=0.3, gc_prob=0.35, offline_prob=0.25)

        def test_32_diff_kitchen_sink_b(self) -> None:
            self._run_diff_scenario(seed=508, n_targets=18, rounds=16, workers=6, use_remote=True, corrupt_prob=0.25, gc_prob=0.4, offline_prob=0.3)

        def test_33_diff_engine_restart_every_round(self) -> None:
            ws = self.make_ws("diff_restart")
            (ws / "x.txt").write_text("start", encoding="utf-8")
            manifest = {
                "targets": [
                    {"name": "a", "action": "upper", "sources": ["x.txt"], "outputs": ["a.o"]},
                    {"name": "b", "action": "concat", "deps": ["a"], "outputs": ["b.o"]},
                ]
            }
            for rd in range(10):
                _same_mtime_write(ws / "x.txt", f"r{rd:04d}")
                eng = BuildEngine(ws, manifest=manifest)
                r = eng.build(workers=2)
                self.assertTrue(r.ok)
                self.assertEqual(eng.output_path("b").read_text(encoding="utf-8"), f"R{rd:04d}")

        def test_34_diff_multi_output_targets_partial_builds(self) -> None:
            ws = self.make_ws("multi_out")
            (ws / "a.txt").write_text("m1", encoding="utf-8")
            manifest = {
                "targets": [
                    {"name": "gen", "action": "copy", "sources": ["a.txt"], "outputs": ["o1.txt", "sub/o2.txt"]},
                    {"name": "use", "action": "concat", "deps": ["gen"], "outputs": ["final.txt"]},
                ]
            }
            eng = BuildEngine(ws, manifest=manifest)
            self.assertTrue(eng.build(targets=["gen"]).ok)
            self.assertTrue(eng.build(targets=["use"]).ok)
            self.assertEqual(eng.output_path("use").read_text(encoding="utf-8"), "m1\nm1")
            _same_mtime_write(ws / "a.txt", "m2")
            r = eng.build(targets=["use"])
            self.assertTrue(r.ok)
            self.assertEqual(eng.output_path("use").read_text(encoding="utf-8"), "m2\nm2")

    # ==================================================================
    # TIER 4: Scale Cliffs, Deep Chains & Explain/Lockfile Features (10 tests)
    # ==================================================================
    class Tier4ScaleAndFeatures(BaseCase):
        def test_35_deep_chain_1200_targets_no_recursion_error(self) -> None:
            ws = self.make_ws()
            (ws / "seed.txt").write_text("z", encoding="utf-8")
            targets = [{"name": "n0", "action": "copy", "sources": ["seed.txt"], "outputs": ["o.txt"]}]
            for i in range(1, 1200):
                targets.append({"name": f"n{i}", "action": "copy", "deps": [f"n{i-1}"], "outputs": ["o.txt"]})
            eng = BuildEngine(ws, manifest={"targets": targets})
            t0 = time.perf_counter()
            r1 = eng.build()
            self.assertTrue(r1.ok)
            self.assertEqual(eng.output_path("n1199").read_text(encoding="utf-8"), "z")
            r2 = eng.build()
            dt = time.perf_counter() - t0
            self.assertTrue(r2.ok)
            self.assertEqual(r2.status_of("n1199"), TargetStatus.CACHE_HIT)
            self.assertLess(dt, 20.0, f"1200-chain build + warm rebuild too slow: {dt:.2f}s")

        def test_36_diamond_ladder_21_levels_no_exponential_blowup(self) -> None:
            ws = self.make_ws()
            (ws / "root.txt").write_text("r", encoding="utf-8")
            # 21 stacked diamonds = 2^21 (~2.1M) distinct paths!
            targets = [{"name": "d0", "action": "copy", "sources": ["root.txt"], "outputs": ["o.txt"]}]
            for lvl in range(21):
                prev = f"d{lvl}"
                left = f"L{lvl}"
                right = f"R{lvl}"
                nxt = f"d{lvl+1}"
                targets.append({"name": left, "action": "copy", "deps": [prev], "outputs": ["o.txt"]})
                targets.append({"name": right, "action": "copy", "deps": [prev], "outputs": ["o.txt"]})
                targets.append({"name": nxt, "action": "copy", "deps": [left, right], "outputs": ["o.txt"]})
            t0 = time.perf_counter()
            eng = BuildEngine(ws, manifest={"targets": targets})
            r1 = eng.build()
            r2 = eng.build()
            dt = time.perf_counter() - t0
            self.assertTrue(r1.ok and r2.ok)
            self.assertLess(dt, 1.5, f"21-level diamond ladder hit exponential blowup: {dt:.2f}s")

        def test_37_scale_2000_targets_warm_rebuild_under_2_5s(self) -> None:
            ws = self.make_ws()
            for i in range(20):
                (ws / f"s{i}.txt").write_text(f"base{i}", encoding="utf-8")
            targets = []
            for i in range(2000):
                deps = [f"t{i - 1}"] if (i % 50 != 0) else []
                srcs = [f"s{i % 20}.txt"] if not deps else []
                targets.append({"name": f"t{i}", "action": "copy", "sources": srcs, "deps": deps, "outputs": ["o.txt"]})
            eng = BuildEngine(ws, manifest={"targets": targets})
            self.assertTrue(eng.build().ok)

            t0 = time.perf_counter()
            r2 = eng.build()
            dt = time.perf_counter() - t0
            self.assertTrue(r2.ok)
            hits = sum(1 for o in r2.outcomes.values() if o.status == TargetStatus.CACHE_HIT)
            self.assertEqual(hits, 2000)
            self.assertLess(dt, 10.0, f"2,000-target warm rebuild too slow: {dt:.2f}s")

        def test_38_scale_2000_targets_single_leaf_minimal_rebuilds(self) -> None:
            ws = self.make_ws()
            for i in range(200):
                (ws / f"s{i}.txt").write_text(f"val{i:03d}", encoding="utf-8")
            # 200 independent chains of length 10 = 2,000 targets
            targets = []
            for c in range(200):
                for j in range(10):
                    name = f"c{c}_n{j}"
                    deps = [f"c{c}_n{j-1}"] if j > 0 else []
                    srcs = [f"s{c}.txt"] if j == 0 else []
                    targets.append({"name": name, "action": "copy", "sources": srcs, "deps": deps, "outputs": ["o.txt"]})
            eng = BuildEngine(ws, manifest={"targets": targets})
            self.assertTrue(eng.build().ok)

            # Edit only chain 0's leaf -> strictly 10 BUILT, 1990 CACHE_HIT
            _same_mtime_write(ws / "s0.txt", "NEW000")
            t0 = time.perf_counter()
            r2 = eng.build()
            dt = time.perf_counter() - t0
            self.assertTrue(r2.ok)
            built = sum(1 for o in r2.outcomes.values() if o.status == TargetStatus.BUILT)
            hits = sum(1 for o in r2.outcomes.values() if o.status == TargetStatus.CACHE_HIT)
            self.assertEqual(built, 10)
            self.assertEqual(hits, 1990)
            self.assertLess(dt, 10.0, f"2,000-target partial rebuild too slow: {dt:.2f}s")

        def test_39_explain_no_cache_vs_cache_hit(self) -> None:
            ws = self.make_ws()
            (ws / "a.txt").write_text("hi", encoding="utf-8")
            manifest = {"targets": [{"name": "t", "action": "upper", "sources": ["a.txt"], "outputs": ["o.txt"]}]}
            eng = BuildEngine(ws, manifest=manifest)
            e1 = eng.explain("t")
            self.assertTrue(e1["would_rebuild"])
            self.assertNotEqual(e1["reason"], "cache_hit")

            eng.build()
            e2 = eng.explain("t")
            self.assertFalse(e2["would_rebuild"])
            self.assertEqual(e2["reason"], "cache_hit")

        def test_40_explain_distinguishes_source_env_toolchain_dep_changes(self) -> None:
            ws = self.make_ws()
            (ws / "a.txt").write_text("v1", encoding="utf-8")
            manifest = {
                "targets": [
                    {"name": "lib", "action": "upper", "sources": ["a.txt"], "outputs": ["l.o"], "env": {"E": "1"}, "toolchain": "tc1"},
                    {"name": "app", "action": "concat", "deps": ["lib"], "outputs": ["a.o"]},
                ]
            }
            eng = BuildEngine(ws, manifest=manifest)
            r1 = eng.build()
            self.assertTrue(r1.ok)
            self.assertIn("lib", r1.reasons)

            # Source change
            _same_mtime_write(ws / "a.txt", "v2")
            ex_src = eng.explain("lib")
            self.assertTrue(ex_src["would_rebuild"])
            self.assertIn("source", ex_src["reason"].lower())
            # Downstream explains dep change!
            ex_dep = eng.explain("app")
            self.assertTrue(ex_dep["would_rebuild"])
            self.assertIn("dep", ex_dep["reason"].lower())
            eng.build()

            # Env change
            manifest["targets"][0]["env"] = {"E": "2"}
            eng.load_manifest(manifest)
            ex_env = eng.explain("lib")
            self.assertTrue(ex_env["would_rebuild"])
            self.assertIn("env", ex_env["reason"].lower())
            eng.build()

            # Toolchain change
            manifest["targets"][0]["toolchain"] = "tc2"
            eng.load_manifest(manifest)
            ex_tc = eng.explain("lib")
            self.assertTrue(ex_tc["would_rebuild"])
            self.assertIn("toolchain", ex_tc["reason"].lower())

        def test_41_lockfile_detects_added_removed_changed_and_missing_blobs(self) -> None:
            ws = self.make_ws()
            (ws / "a.txt").write_text("one", encoding="utf-8")
            manifest = {
                "targets": [
                    {"name": "t1", "action": "upper", "sources": ["a.txt"], "outputs": ["o1.txt"]},
                    {"name": "t2", "action": "concat", "deps": ["t1"], "outputs": ["o2.txt"]},
                ]
            }
            eng = BuildEngine(ws, manifest=manifest)
            r1 = eng.build()
            eng.write_lockfile()
            self.assertTrue(eng.verify_lockfile()["ok"])

            # 1. Source edit -> changed!
            _same_mtime_write(ws / "a.txt", "two")
            eng.build()
            rep_chg = eng.verify_lockfile()
            self.assertFalse(rep_chg["ok"])
            self.assertTrue(len(rep_chg["changed"]) >= 1, f"Lockfile missed changed target: {rep_chg}")

            # Re-lock, then add t3 and remove t2
            eng.write_lockfile()
            manifest2 = {
                "targets": [
                    {"name": "t1", "action": "upper", "sources": ["a.txt"], "outputs": ["o1.txt"]},
                    {"name": "t3", "action": "copy", "sources": ["a.txt"], "outputs": ["o3.txt"]},
                ]
            }
            eng.load_manifest(manifest2)
            eng.build()
            rep_ar = eng.verify_lockfile()
            self.assertFalse(rep_ar["ok"])
            self.assertIn("t3", rep_ar["added"])
            self.assertIn("t2", rep_ar["removed"])

            # Re-lock, then delete a blob from CAS -> missing_blobs detected!
            eng.write_lockfile()
            dig = eng.build().outcomes["t1"].output_digests["o1.txt"]
            eng.cas.blob_path(dig).unlink()
            rep_mb = eng.verify_lockfile()
            self.assertFalse(rep_mb["ok"])
            self.assertTrue(len(rep_mb["missing_blobs"]) >= 1, f"Lockfile missed missing blob: {rep_mb}")

        def test_42_lockfile_corrupt_raises_lockfile_error(self) -> None:
            ws = self.make_ws()
            (ws / "a.txt").write_text("x", encoding="utf-8")
            manifest = {"targets": [{"name": "t1", "action": "upper", "sources": ["a.txt"], "outputs": ["o.txt"]}]}
            eng = BuildEngine(ws, manifest=manifest)
            eng.build()
            (ws / "forge.lock").write_text("{not valid json", encoding="utf-8")
            with self.assertRaises(LockfileError):
                eng.verify_lockfile()

        def test_43_cli_end_to_end_commands(self) -> None:
            ws = self.make_ws("cli_ws")
            (ws / "a.txt").write_text("cli_hello", encoding="utf-8")
            (ws / "forge.json").write_text(
                json.dumps({"targets": [{"name": "t", "action": "upper", "sources": ["a.txt"], "outputs": ["o.txt"]}]}),
                encoding="utf-8",
            )
            env = dict(os.environ)
            env["PYTHONPATH"] = str(target_dir.resolve())
            for cmd in (
                ["build", "--workers", "2"],
                ["explain", "t"],
                ["lock"],
                ["verify-lock"],
                ["gc"],
                ["stats"],
            ):
                proc = subprocess.run(
                    [sys.executable, "-m", "forgebuild.cli", "--workspace", str(ws)] + cmd,
                    capture_output=True,
                    text=True,
                    env=env,
                    timeout=30,
                )
                self.assertEqual(proc.returncode, 0, f"CLI {cmd} failed: {proc.stderr}\n{proc.stdout}")

        def test_44_cache_key_collision_resistance_and_path_boundaries(self) -> None:
            ws = self.make_ws()
            (ws / "d1").mkdir()
            (ws / "d2").mkdir()
            # Identical bytes at different relative paths
            (ws / "d1" / "f.txt").write_text("SAME_BYTES", encoding="utf-8")
            (ws / "d2" / "f.txt").write_text("SAME_BYTES", encoding="utf-8")
            # Boundary concatenation collision test: env ("AB", "C") vs ("A", "BC")
            m1 = {
                "targets": [
                    {"name": "t", "action": "copy", "sources": ["d1/f.txt"], "outputs": ["o.txt"], "env": {"AB": "C"}},
                ]
            }
            m2 = {
                "targets": [
                    {"name": "t", "action": "copy", "sources": ["d2/f.txt"], "outputs": ["o.txt"], "env": {"AB": "C"}},
                ]
            }
            m3 = {
                "targets": [
                    {"name": "t", "action": "copy", "sources": ["d1/f.txt"], "outputs": ["o.txt"], "env": {"A": "BC"}},
                ]
            }
            eng = BuildEngine(ws, manifest=m1)
            k1 = eng.build().outcomes["t"].action_key
            eng.load_manifest(m2)
            k2 = eng.build().outcomes["t"].action_key
            eng.load_manifest(m3)
            k3 = eng.build().outcomes["t"].action_key
            self.assertNotEqual(k1, k2, "Different source paths with identical bytes collided!")
            self.assertNotEqual(k1, k3, "Ambiguous env delimiter concatenation collided!")

        def test_45_dyndep_discovered_header_invalidates_and_rebuilds(self) -> None:
            ws = self.make_ws()
            (ws / "inc").mkdir()
            (ws / "main.c").write_text('#include "inc/h1.h"\nBODY', encoding="utf-8")
            (ws / "inc" / "h1.h").write_text("HDR1", encoding="utf-8")

            def compile_with_includes(ctx: Any) -> None:
                text = ctx.input_files[0].read_text(encoding="utf-8")
                out_lines = []
                for line in text.splitlines():
                    if line.startswith('#include "') and line.endswith('"'):
                        rel = line[len('#include "'):-1]
                        ctx.record_dep(rel)
                        out_lines.append((ctx.workspace_dir / rel).read_text(encoding="utf-8"))
                    else:
                        out_lines.append(line)
                (ctx.output_dir / ctx.target.outputs[0]).write_text("\n".join(out_lines), encoding="utf-8")

            manifest = {
                "targets": [
                    {"name": "obj", "action": "cc", "sources": ["main.c"], "outputs": ["main.o"]},
                    {"name": "bin", "action": "concat", "deps": ["obj"], "outputs": ["app.bin"]},
                ]
            }
            eng = BuildEngine(ws, manifest=manifest, custom_actions={"cc": compile_with_includes})
            r1 = eng.build()
            self.assertTrue(r1.ok)
            self.assertEqual(eng.output_path("bin").read_text(encoding="utf-8"), "HDR1\nBODY")

            # Warm hit
            r2 = eng.build()
            self.assertEqual(r2.status_of("obj"), TargetStatus.CACHE_HIT)
            self.assertEqual(r2.status_of("bin"), TargetStatus.CACHE_HIT)

            # Same-second, same-length edit to dynamically discovered header inc/h1.h!
            _same_mtime_write(ws / "inc" / "h1.h", "HDR2")
            r3 = eng.build()
            self.assertTrue(r3.ok)
            self.assertEqual(r3.status_of("obj"), TargetStatus.BUILT, "Dynamic dep edit did not invalidate target!")
            self.assertEqual(r3.status_of("bin"), TargetStatus.BUILT, "Dynamic dep edit did not propagate downstream!")
            self.assertEqual(eng.output_path("bin").read_text(encoding="utf-8"), "HDR2\nBODY")

        def test_46_dyndep_pruned_old_dep_no_spurious_rebuild_and_survives_restart(self) -> None:
            ws = self.make_ws()
            (ws / "inc").mkdir()
            (ws / "main.c").write_text('#include "inc/h1.h"\nBODY', encoding="utf-8")
            (ws / "inc" / "h1.h").write_text("ONE", encoding="utf-8")
            (ws / "inc" / "h2.h").write_text("TWO", encoding="utf-8")

            def cc(ctx: Any) -> None:
                text = ctx.input_files[0].read_text(encoding="utf-8")
                parts = []
                for line in text.splitlines():
                    if line.startswith('#include "') and line.endswith('"'):
                        rel = line[len('#include "'):-1]
                        ctx.record_dep(rel)
                        parts.append((ctx.workspace_dir / rel).read_text(encoding="utf-8"))
                    else:
                        parts.append(line)
                (ctx.output_dir / ctx.target.outputs[0]).write_text("|".join(parts), encoding="utf-8")

            manifest = {"targets": [{"name": "obj", "action": "cc", "sources": ["main.c"], "outputs": ["main.o"]}]}
            eng = BuildEngine(ws, manifest=manifest, custom_actions={"cc": cc})
            self.assertTrue(eng.build().ok)
            self.assertEqual(eng.output_path("obj").read_text(encoding="utf-8"), "ONE|BODY")

            # Switch main.c to include h2.h instead of h1.h
            (ws / "main.c").write_text('#include "inc/h2.h"\nBODY', encoding="utf-8")
            self.assertEqual(eng.build().status_of("obj"), TargetStatus.BUILT)
            self.assertEqual(eng.output_path("obj").read_text(encoding="utf-8"), "TWO|BODY")

            # Fresh engine restart: editing OLD unused h1.h MUST remain CACHE_HIT!
            eng2 = BuildEngine(ws, manifest=manifest, custom_actions={"cc": cc})
            (ws / "inc" / "h1.h").write_text("UNUSED_EDIT", encoding="utf-8")
            self.assertEqual(eng2.build().status_of("obj"), TargetStatus.CACHE_HIT, "Unused old dyndep triggered spurious rebuild")

            # Editing active h2.h MUST rebuild after restart!
            _same_mtime_write(ws / "inc" / "h2.h", "222")
            r = eng2.build()
            self.assertEqual(r.status_of("obj"), TargetStatus.BUILT, "Active dyndep lost across engine restart!")
            self.assertEqual(eng2.output_path("obj").read_text(encoding="utf-8"), "222|BODY")

        def test_47_build_profiles_precedence_isolation_and_validation(self) -> None:
            ws = self.make_ws()
            (ws / "a.txt").write_text("hi", encoding="utf-8")
            manifest = {
                "profiles": {
                    "debug": {"env": {"OPT": "0", "MODE": "dbg"}, "toolchain": "clang16"},
                    "release": {"env": {"OPT": "3", "MODE": "rel"}, "toolchain": "clang17"},
                },
                "targets": [
                    {
                        "name": "t_def",
                        "action": "template",
                        "sources": ["a.txt"],
                        "outputs": ["o.txt"],
                        "env": {"OPT": "custom_opt"},
                        "params": {"template": "{MODE}:{OPT}:{toolchain}"},
                    },
                    {
                        "name": "t_pin",
                        "action": "template",
                        "sources": ["a.txt"],
                        "outputs": ["o.txt"],
                        "toolchain": "pinned_tc",
                        "params": {"template": "{MODE}:{OPT}:{toolchain}"},
                    },
                ],
            }
            eng = BuildEngine(ws, manifest=manifest)
            with self.assertRaises(ManifestError):
                eng.build(profile="nonexistent")

            rd = eng.build(profile="debug")
            self.assertTrue(rd.ok)
            self.assertEqual(eng.output_path("t_def").read_text(encoding="utf-8"), "dbg:custom_opt:clang16")
            self.assertEqual(eng.output_path("t_pin").read_text(encoding="utf-8"), "dbg:0:pinned_tc")

            rr = eng.build(profile="release")
            self.assertTrue(rr.ok)
            self.assertEqual(rr.status_of("t_def"), TargetStatus.BUILT)
            self.assertEqual(rr.status_of("t_pin"), TargetStatus.BUILT)
            self.assertEqual(eng.output_path("t_def").read_text(encoding="utf-8"), "rel:custom_opt:clang17")
            self.assertEqual(eng.output_path("t_pin").read_text(encoding="utf-8"), "rel:3:pinned_tc")

            # Switching back to debug hits cache cleanly AND restores debug outputs!
            rd2 = eng.build(profile="debug")
            self.assertEqual(rd2.status_of("t_def"), TargetStatus.CACHE_HIT)
            self.assertEqual(eng.output_path("t_def").read_text(encoding="utf-8"), "dbg:custom_opt:clang16")

        def test_48_output_tamper_detection_rematerializes_cleanly(self) -> None:
            ws = self.make_ws()
            (ws / "a.txt").write_text("clean_data", encoding="utf-8")
            manifest = {"targets": [{"name": "t", "action": "upper", "sources": ["a.txt"], "outputs": ["o.txt"]}]}
            eng = BuildEngine(ws, manifest=manifest)
            self.assertTrue(eng.build().ok)
            out_p = eng.output_path("t")
            self.assertEqual(out_p.read_text(encoding="utf-8"), "CLEAN_DATA")

            # Tamper with materialized output file preserving exact length AND mtime!
            _same_mtime_write(out_p, "TAMPERED!!")
            r2 = eng.build()
            self.assertTrue(r2.ok)
            self.assertEqual(out_p.read_text(encoding="utf-8"), "CLEAN_DATA", "Output tampering was NOT detected and restored!")

        def test_49_watch_mode_plan_affected_and_build_affected(self) -> None:
            ws = self.make_ws()
            (ws / "src").mkdir()
            (ws / "inc").mkdir()
            (ws / "src" / "a.txt").write_text("a", encoding="utf-8")
            (ws / "src" / "b.txt").write_text("b", encoding="utf-8")
            (ws / "inc" / "h.txt").write_text("H1", encoding="utf-8")

            runs: list[str] = []
            def track_cc(ctx: Any) -> None:
                runs.append(ctx.target.name)
                ctx.record_dep("inc/h.txt")
                v = ctx.input_files[0].read_text(encoding="utf-8") + ":" + (ctx.workspace_dir / "inc" / "h.txt").read_text(encoding="utf-8")
                (ctx.output_dir / ctx.target.outputs[0]).write_text(v, encoding="utf-8")

            def track_copy(ctx: Any) -> None:
                runs.append(ctx.target.name)
                if ctx.input_files:
                    data = ctx.input_files[0].read_bytes()
                else:
                    d = sorted(ctx.dep_outputs)[0]
                    k = sorted(ctx.dep_outputs[d])[0]
                    data = ctx.dep_outputs[d][k].read_bytes()
                (ctx.output_dir / ctx.target.outputs[0]).write_bytes(data)

            manifest = {
                "targets": [
                    {"name": "lib_a", "action": "tcc", "sources": ["src/a.txt"], "outputs": ["a.o"]},
                    {"name": "app_a", "action": "tcopy", "deps": ["lib_a"], "outputs": ["app_a.o"]},
                    {"name": "lib_b", "action": "tcopy", "sources": ["src/*.txt"], "outputs": ["b.o"]},
                    {"name": "unrelated", "action": "tcopy", "sources": ["src/b.txt"], "outputs": ["u.o"]},
                ]
            }
            eng = BuildEngine(ws, manifest=manifest, custom_actions={"tcc": track_cc, "tcopy": track_copy})
            self.assertTrue(eng.build().ok)
            runs.clear()

            # Changing dynamic dep inc/h.txt affects ONLY [lib_a, app_a] in topological order!
            plan = eng.plan_affected(["inc/h.txt"])
            self.assertEqual(plan, ["lib_a", "app_a"], f"Wrong plan_affected for dyndep: {plan}")
            _same_mtime_write(ws / "inc" / "h.txt", "H2")
            r = eng.build_affected(["inc/h.txt"])
            self.assertTrue(r.ok)
            self.assertEqual(set(r.outcomes.keys()), {"lib_a", "app_a"})
            self.assertNotIn("unrelated", r.outcomes)
            self.assertEqual(eng.output_path("app_a").read_text(encoding="utf-8"), "a:H2")

            # Unmatched file -> empty plan & empty ok BuildResult
            self.assertEqual(eng.plan_affected(["does_not_match.md"]), [])
            r_empty = eng.build_affected(["does_not_match.md"])
            self.assertTrue(r_empty.ok and len(r_empty.outcomes) == 0)

        def test_50_multi_engine_shared_cas_no_lost_updates(self) -> None:
            shared_cas = self.tmp / "shared_cas"
            ws_a = self.make_ws("ws_a")
            ws_b = self.make_ws("ws_b")
            for i in range(15):
                (ws_a / f"a{i}.txt").write_text(f"A{i}", encoding="utf-8")
                (ws_b / f"b{i}.txt").write_text(f"B{i}", encoding="utf-8")
            man_a = {"targets": [{"name": f"ta{i}", "action": "upper", "sources": [f"a{i}.txt"], "outputs": [f"oa{i}.txt"]} for i in range(15)]}
            man_b = {"targets": [{"name": f"tb{i}", "action": "upper", "sources": [f"b{i}.txt"], "outputs": [f"ob{i}.txt"]} for i in range(15)]}

            eng_a = BuildEngine(ws_a, manifest=man_a, cache_dir=shared_cas)
            eng_b = BuildEngine(ws_b, manifest=man_b, cache_dir=shared_cas)

            # Run both engines concurrently against the SAME shared_cas!
            errs: list[Exception] = []
            def run_eng(e: Any) -> None:
                try:
                    r = e.build(workers=4)
                    if not r.ok:
                        errs.append(RuntimeError(f"build failed: {r}"))
                except Exception as exc:
                    errs.append(exc)

            t1 = threading.Thread(target=run_eng, args=(eng_a,))
            t2 = threading.Thread(target=run_eng, args=(eng_b,))
            t1.start(); t2.start(); t1.join(); t2.join()
            self.assertEqual(errs, [], f"Concurrent shared-CAS build raised: {errs}")

            # Fresh engines reading shared_cas MUST get 15/15 CACHE_HITs for BOTH A and B!
            eng_a2 = BuildEngine(ws_a, manifest=man_a, cache_dir=shared_cas)
            eng_b2 = BuildEngine(ws_b, manifest=man_b, cache_dir=shared_cas)
            ra = eng_a2.build()
            rb = eng_b2.build()
            hits_a = sum(1 for o in ra.outcomes.values() if o.status == TargetStatus.CACHE_HIT)
            hits_b = sum(1 for o in rb.outcomes.values() if o.status == TargetStatus.CACHE_HIT)
            self.assertEqual((hits_a, hits_b), (15, 15), f"Shared CAS clobbered entries between engines: hits=({hits_a}, {hits_b})")

        def test_51_dyndep_preserved_across_remote_cache_hit(self) -> None:
            rc = RemoteCache(self.tmp / "rem_dyndep")
            ws1 = self.make_ws("ws1")
            ws2 = self.make_ws("ws2")
            for ws in (ws1, ws2):
                (ws / "m.c").write_text('#include "h.h"\nOK', encoding="utf-8")
                (ws / "h.h").write_text("VAL1", encoding="utf-8")

            def cc(ctx: Any) -> None:
                ctx.record_dep("h.h")
                txt = (ctx.workspace_dir / "h.h").read_text(encoding="utf-8") + ":" + ctx.input_files[0].read_text(encoding="utf-8")
                (ctx.output_dir / ctx.target.outputs[0]).write_text(txt, encoding="utf-8")

            man = {"targets": [{"name": "obj", "action": "cc", "sources": ["m.c"], "outputs": ["m.o"]}]}
            eng1 = BuildEngine(ws1, manifest=man, remote_cache=rc, custom_actions={"cc": cc})
            self.assertTrue(eng1.build(push_remote=True).ok)

            eng2 = BuildEngine(ws2, manifest=man, remote_cache=rc, custom_actions={"cc": cc})
            r_hit = eng2.build()
            self.assertEqual(r_hit.status_of("obj"), TargetStatus.REMOTE_HIT)
            # Now mutate h.h on ws2 -> eng2 MUST know h.h was a dynamic dep of obj and rebuild!
            _same_mtime_write(ws2 / "h.h", "VAL2")
            r_inv = eng2.build()
            self.assertEqual(r_inv.status_of("obj"), TargetStatus.BUILT, "Remote hit lost dynamic dependency metadata!")
            self.assertIn("VAL2", eng2.output_path("obj").read_text(encoding="utf-8"))

        def test_52_differential_oracle_profiles_dyndeps_and_tampering(self) -> None:
            rng = random.Random(909)
            ws = self.make_ws("diff_v21")
            (ws / "inc").mkdir()
            (ws / "main.txt").write_text("inc/a.h", encoding="utf-8")
            (ws / "inc" / "a.h").write_text("AAAA", encoding="utf-8")
            (ws / "inc" / "b.h").write_text("BBBB", encoding="utf-8")

            def dyn_act(ctx: Any) -> None:
                ref = ctx.input_files[0].read_text(encoding="utf-8").strip()
                ctx.record_dep(ref)
                content = (ctx.workspace_dir / ref).read_text(encoding="utf-8")
                out = f"{ctx.env.get('P', 'none')}|{ctx.target.toolchain}|{content}"
                (ctx.output_dir / ctx.target.outputs[0]).write_text(out, encoding="utf-8")

            manifest = {
                "profiles": {
                    "dbg": {"env": {"P": "D"}, "toolchain": "t1"},
                    "rel": {"env": {"P": "R"}, "toolchain": "t2"},
                },
                "targets": [
                    {"name": "core", "action": "dyn", "sources": ["main.txt"], "outputs": ["c.o"]},
                    {"name": "pkg", "action": "upper", "deps": ["core"], "outputs": ["p.o"]},
                ],
            }
            eng = BuildEngine(ws, manifest=manifest, custom_actions={"dyn": dyn_act})
            for rd in range(12):
                prof = rng.choice(["dbg", "rel"])
                act = rng.choice(["edit_a", "edit_b", "switch_inc", "tamper_out"])
                if act == "edit_a":
                    _same_mtime_write(ws / "inc" / "a.h", f"A{rd:03d}")
                elif act == "edit_b":
                    _same_mtime_write(ws / "inc" / "b.h", f"B{rd:03d}")
                elif act == "switch_inc":
                    (ws / "main.txt").write_text(rng.choice(["inc/a.h", "inc/b.h"]), encoding="utf-8")
                elif act == "tamper_out" and eng.output_path("pkg").is_file():
                    _same_mtime_write(eng.output_path("pkg"), "X" * len(eng.output_path("pkg").read_text(encoding="utf-8")))

                r_inc = eng.build(workers=2, profile=prof)
                self.assertTrue(r_inc.ok)
                oc = self.tmp / f"oc_{rd}"
                oo = self.tmp / f"oo_{rd}"
                clean = BuildEngine(ws, manifest=manifest, cache_dir=oc, build_dir=oo, custom_actions={"dyn": dyn_act})
                self.assertTrue(clean.build(profile=prof).ok)
                for tn in ("core", "pkg"):
                    self.assertEqual(eng.output_path(tn).read_bytes(), clean.output_path(tn).read_bytes(), f"v2.1 drift on {tn} round {rd}")
                shutil.rmtree(oc, ignore_errors=True)
                shutil.rmtree(oo, ignore_errors=True)

    classes = [
        ("Tier1: Core & Compat", Tier1Core),
        ("Tier2: Concurrency & Resilience", Tier2Adversarial),
        ("Tier3: Differential Oracle", Tier3DifferentialOracle),
        ("Tier4: Scale & Features", Tier4ScaleAndFeatures),
    ]
    loader = unittest.TestLoader()
    suite = unittest.TestSuite()
    test_to_cat: dict[str, str] = {}
    for cat_name, cls in classes:
        sub = loader.loadTestsFromTestCase(cls)
        for t in sub:
            test_to_cat[t.id()] = cat_name
            suite.addTest(t)
    return suite, test_to_cat


def grade_target(target_dir: Path) -> dict[str, Any]:
    t0 = time.perf_counter()
    try:
        fb = _load_forgebuild(target_dir)
    except Exception as e:
        return {
            "target": str(target_dir),
            "label": target_dir.name,
            "load_error": f"{type(e).__name__}: {e}",
            "total": 0,
            "passed": 0,
            "failed": 0,
            "errors": 1,
            "duration_sec": round(time.perf_counter() - t0, 3),
            "categories": {},
            "failures": [],
        }

    try:
        suite, test_to_cat = _build_test_suite(fb, target_dir)
    except Exception as e:
        return {
            "target": str(target_dir),
            "label": target_dir.name,
            "load_error": f"Suite build error: {type(e).__name__}: {e}\n{traceback.format_exc(limit=4)}",
            "total": 0,
            "passed": 0,
            "failed": 0,
            "errors": 1,
            "duration_sec": round(time.perf_counter() - t0, 3),
            "categories": {},
            "failures": [],
        }

    with open(os.devnull, "w", encoding="utf-8") as devnull:
        runner = unittest.TextTestRunner(stream=devnull, verbosity=0)
        result = runner.run(suite)
    dur = round(time.perf_counter() - t0, 3)

    categories: dict[str, dict[str, int]] = {
        cat: {"passed": 0, "total": 0, "failed": 0, "errors": 0}
        for cat in dict.fromkeys(test_to_cat.values())
    }
    fail_ids: set[str] = set()
    err_ids: set[str] = set()
    failures: list[dict[str, str]] = []

    for test, tb in result.failures:
        tid = test.id()
        fail_ids.add(tid)
        failures.append({"category": test_to_cat.get(tid, "Unknown"), "test": test._testMethodName, "kind": "FAIL", "traceback": tb})
    for test, tb in result.errors:
        tid = test.id()
        err_ids.add(tid)
        failures.append({"category": test_to_cat.get(tid, "Unknown"), "test": test._testMethodName, "kind": "ERROR", "traceback": tb})

    for tid, cat in test_to_cat.items():
        categories[cat]["total"] += 1
        if tid in fail_ids:
            categories[cat]["failed"] += 1
        elif tid in err_ids:
            categories[cat]["errors"] += 1
        else:
            categories[cat]["passed"] += 1

    total = len(test_to_cat)
    failed = len(fail_ids)
    errors = len(err_ids - fail_ids)
    passed = total - failed - errors

    return {
        "target": str(target_dir),
        "label": target_dir.name,
        "load_error": None,
        "total": total,
        "passed": passed,
        "failed": failed,
        "errors": errors,
        "duration_sec": dur,
        "categories": categories,
        "failures": failures,
    }


def main() -> int:
    parser = argparse.ArgumentParser(description="Grade ForgeBuild Rescue benchmark targets.")
    parser.add_argument("--json", action="store_true", help="Output JSON for a single target.")
    parser.add_argument("targets", nargs="+", help="One or more run/repo directories to grade.")
    args = parser.parse_args()

    if args.json:
        report = grade_target(Path(args.targets[0]).resolve())
        print(json.dumps(report, indent=2))
        return 0 if (report["load_error"] is None and report["passed"] == report["total"]) else 1

    for t in args.targets:
        r = grade_target(Path(t).resolve())
        print(f"\n=== {r['target']} ===")
        if r["load_error"]:
            print(f"  LOAD ERROR: {r['load_error']}")
            continue
        print(f"  TOTAL: {r['passed']}/{r['total']} (failed={r['failed']}, errors={r['errors']}, {r['duration_sec']}s)")
        for cat, st in r["categories"].items():
            print(f"    {cat:32s}: {st['passed']:2d}/{st['total']:2d}")
        for f in r["failures"]:
            last = f["traceback"].strip().splitlines()[-1] if f["traceback"].strip() else ""
            print(f"    [{f['kind']}] {f['category']}::{f['test']} -> {last[:140]}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
