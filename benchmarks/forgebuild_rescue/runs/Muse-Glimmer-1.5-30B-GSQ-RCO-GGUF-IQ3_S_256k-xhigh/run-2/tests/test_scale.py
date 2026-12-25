from __future__ import annotations

import time

from forgebuild import BuildEngine, GraphError, TargetStatus
from helpers import TempWorkspace


class TestScale(TempWorkspace):
    def test_deep_chain_1200_no_recursion(self):
        targets = []
        for i in range(1200):
            self.write(f"c{i}.txt", "x")
            targets.append({"name": f"c{i}", "action": "concat", "sources": [f"c{i}.txt"],
                            "deps": [f"c{i-1}"] if i else [], "outputs": [f"c{i}.out"]})
        eng = BuildEngine(self.tmp, manifest={"targets": targets})
        t0 = time.perf_counter()
        r = eng.build()
        self.assertTrue(r.ok)
        self.assertLess(time.perf_counter() - t0, 10)
        t0 = time.perf_counter()
        r2 = eng.build()
        self.assertTrue(r2.ok)
        self.assertLess(time.perf_counter() - t0, 5)
        self.assertEqual(r2.status_of("c1199"), TargetStatus.CACHE_HIT)

    def test_cycle_raises_graph_error_not_recursion(self):
        with self.assertRaises(GraphError):
            BuildEngine(self.tmp, manifest={"targets": [
                {"name": "a", "action": "upper", "sources": [], "deps": ["b"], "outputs": ["a.out"]},
                {"name": "b", "action": "upper", "sources": [], "deps": ["a"], "outputs": ["b.out"]},
            ]})

    def test_self_cycle_raises_graph_error(self):
        with self.assertRaises(GraphError):
            BuildEngine(self.tmp, manifest={"targets": [
                {"name": "a", "action": "upper", "sources": [], "deps": ["a"], "outputs": ["a.out"]},
            ]})

    def test_2000_target_warm_rebuild_fast(self):
        targets = []
        for i in range(2000):
            self.write(f"s{i}.txt", f"data{i}")
            targets.append({"name": f"t{i}", "action": "upper", "sources": [f"s{i}.txt"],
                            "outputs": [f"t{i}.out"]})
        eng = BuildEngine(self.tmp, manifest={"targets": targets})
        t0 = time.perf_counter()
        self.assertTrue(eng.build().ok)
        cold = time.perf_counter() - t0
        t0 = time.perf_counter()
        r2 = eng.build()
        warm = time.perf_counter() - t0
        self.assertTrue(r2.ok)
        self.assertEqual(len(r2.outcomes), 2000)
        self.assertTrue(all(o.status == TargetStatus.CACHE_HIT for o in r2.outcomes.values()))
        self.assertLess(warm, 10, f"warm rebuild too slow: {warm:.2f}s")
        self.assertLess(cold, 15, f"cold build too slow: {cold:.2f}s")

    def test_chained_diamond_20_levels(self):
        # 20 levels, each level: two targets depending on previous level's two.
        targets = []
        prev = []
        for level in range(20):
            cur = []
            for k in range(2):
                name = f"L{level}_{k}"
                self.write(f"l{level}_{k}.txt", f"v{level}{k}")
                targets.append({"name": name, "action": "concat",
                                "sources": [f"l{level}_{k}.txt"], "deps": list(prev),
                                "outputs": [f"{name}.out"]})
                cur.append(name)
            prev = cur
        eng = BuildEngine(self.tmp, manifest={"targets": targets})
        self.assertTrue(eng.build().ok)
        r2 = eng.build()
        self.assertTrue(all(o.status == TargetStatus.CACHE_HIT for o in r2.outcomes.values()))
