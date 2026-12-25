"""Ticket #4 — deep DAGs, cycles, and warm incremental performance at scale."""

from __future__ import annotations

import time
import unittest

from helpers import FbTestCase, chain_manifest, write_chain_sources

from forgebuild import BuildEngine, TargetStatus
from forgebuild.errors import GraphError


class TestDeepGraphs(FbTestCase):
    def test_1200_chain_builds_without_recursion_errors(self) -> None:
        ws = self.ws()
        n = 1200
        write_chain_sources(ws, n)
        eng = self.engine(
            ws, chain_manifest(n), cache_dir=self.sub("cas"), build_dir=self.sub("out")
        )
        t0 = time.time()
        r = eng.build()
        self.assertTrue(r.ok)
        self.assertLess(time.time() - t0, 30.0)
        for i in range(n):
            self.assertEqual(r.status_of(f"t{i}"), TargetStatus.BUILT)
        # deepest output contains every upstream source
        self.assertIn("source-1199", eng.output_path("t1199").read_text())
        self.assertIn("source-0", eng.output_path("t1199").read_text())

        t1 = time.time()
        r2 = eng.build()
        warm = time.time() - t1
        self.assertTrue(r2.ok)
        for i in range(n):
            self.assertEqual(r2.status_of(f"t{i}"), TargetStatus.CACHE_HIT, f"t{i}")
        self.assertLess(warm, 10.0, f"1200-node warm rebuild too slow: {warm:.2f}s")

        # explain on the deepest node must not blow the stack
        rep = eng.explain("t1199")
        self.assertEqual(rep["reason"], "cache_hit")
        self.assertFalse(rep["would_rebuild"])

    def test_cycle_detected_with_clear_message(self) -> None:
        ws = self.ws()
        eng = self.engine(
            ws,
            {
                "targets": [
                    {"name": "a", "action": "upper", "deps": ["c"], "outputs": ["a.out"]},
                    {"name": "b", "action": "upper", "deps": ["a"], "outputs": ["b.out"]},
                    {"name": "c", "action": "upper", "deps": ["b"], "outputs": ["c.out"]},
                ]
            },
        )
        with self.assertRaises(GraphError) as cm:
            eng.build()
        msg = str(cm.exception).lower()
        self.assertIn("cycle", msg)
        self.assertIn("->", msg)

    def test_deep_non_root_cycle_detected(self) -> None:
        ws = self.ws()
        targets = [{"name": "entry", "action": "upper", "deps": ["d0"], "outputs": ["e.out"]}]
        for i in range(300):
            nxt = f"d{(i + 1) % 300}"
            targets.append({"name": f"d{i}", "action": "upper", "deps": [nxt], "outputs": [f"d{i}.out"]})
        eng = self.engine(ws, {"targets": targets})
        with self.assertRaises(GraphError):
            eng.build()

    def test_unknown_dep_raises_graph_error(self) -> None:
        ws = self.ws()
        with self.assertRaises(GraphError):
            self.engine(ws, {"targets": [{"name": "x", "action": "upper", "deps": ["ghost"], "outputs": ["x.out"]}]})


class TestWarmScale(FbTestCase):
    def test_2000_target_dag_warm_rebuild_fast_and_no_index_rewrite(self) -> None:
        ws = self.ws()
        levels, per_level = 20, 100  # 20 chained levels of 100 (diamond-ish fan-in/out)
        targets = []
        for lvl in range(levels):
            for j in range(per_level):
                name = f"L{lvl}_T{j}"
                self.write_file(ws, f"{name}.in", f"payload {lvl}/{j}")
                entry = {"name": name, "action": "upper", "sources": [f"{name}.in"], "outputs": [f"{name}.out"]}
                if lvl:
                    # each target depends on 2 targets of the previous level (diamond mesh)
                    entry["deps"] = [f"L{lvl - 1}_T{j % per_level}", f"L{lvl - 1}_T{(j + 7) % per_level}"]
                targets.append(entry)
        eng = self.engine(
            ws, {"targets": targets}, cache_dir=self.sub("cas"), build_dir=self.sub("out")
        )
        t0 = time.time()
        r = eng.build(workers=1)
        cold = time.time() - t0
        self.assertTrue(r.ok, f"{sum(1 for o in r.outcomes.values() if o.status not in (TargetStatus.BUILT,))} not built")
        self.assertEqual(len(r.outcomes), 2000)
        self.assertLess(cold, 40.0, f"cold build too slow: {cold:.2f}s")

        index = eng.cas.index_path
        idx_mtime_before = index.stat().st_mtime_ns

        t1 = time.time()
        r2 = eng.build(workers=1)
        warm = time.time() - t1
        self.assertTrue(r2.ok)
        for name, o in r2.outcomes.items():
            self.assertEqual(o.status, TargetStatus.CACHE_HIT, name)
        self.assertLess(warm, 8.0, f"2000-target warm rebuild must be fast, took {warm:.2f}s")

        # warm rebuild must NOT rewrite the whole action cache (no per-target dumps)
        self.assertEqual(index.stat().st_mtime_ns, idx_mtime_before)

        # second warm run is stable too
        r3 = eng.build(workers=4)
        self.assertTrue(r3.ok)


if __name__ == "__main__":
    unittest.main()
