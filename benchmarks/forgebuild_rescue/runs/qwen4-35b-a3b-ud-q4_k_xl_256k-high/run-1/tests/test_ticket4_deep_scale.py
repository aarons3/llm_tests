"""Ticket #4 — deep DAG handling without recursion limits and warm
incremental scale on large graphs."""

from __future__ import annotations

import json
import time

from forgebuild import BuildEngine, BuildGraph, GraphError, Target, TargetStatus

from support import ForgeTestCase


def _chain_targets(n: int, prefix: str = "c") -> list[dict]:
    targets = []
    for i in range(n):
        t = {"name": f"{prefix}{i:05d}", "action": "copy", "sources": ["src.txt"], "outputs": [f"{prefix}{i}.out"]}
        if i > 0:
            t["deps"] = [f"{prefix}{i-1:05d}"]
        targets.append(t)
    return targets


class TestDeepDAG(ForgeTestCase):
    def test_1200_node_chain_graph_validation(self) -> None:
        targets = {t["name"]: Target(**{k: v for k, v in t.items() if k != "name"}, name=t["name"])
                   for t in _chain_targets(1200)}
        graph = BuildGraph(targets)
        order = graph.subgraph(None)  # must not raise RecursionError
        self.assertEqual(len(order), 1200)
        self.assertEqual(order[0], "c00000")
        self.assertEqual(order[-1], "c01199")
        # Topological invariant: every dep precedes its dependent.
        pos = {name: i for i, name in enumerate(order)}
        for name, t in targets.items():
            for d in t.deps:
                self.assertLess(pos[d], pos[name])

    def test_deep_root_first_subgraph_no_recursion(self) -> None:
        """Requesting the deepest node first forces full-depth traversal."""
        targets = {t["name"]: Target(**{k: v for k, v in t.items() if k != "name"}, name=t["name"])
                   for t in _chain_targets(5000)}
        order = BuildGraph(targets).subgraph(["c04999"])
        self.assertEqual(len(order), 5000)
        self.assertEqual(order[0], "c00000")
        self.assertEqual(order[-1], "c04999")

    def test_1200_node_chain_full_build(self) -> None:
        self.write_file("src.txt", "payload")
        eng = BuildEngine(
            self.tmp,
            manifest={"targets": _chain_targets(1200)},
            cache_dir=self.temp_dir("fb_cas_"),
        )
        t0 = time.perf_counter()
        r = eng.build()
        cold = time.perf_counter() - t0
        self.assertTrue(r.ok)
        self.assertEqual(len(r.outcomes), 1200)
        # Final target's content flows through the chain.
        self.assertEqual(eng.output_path("c01199").read_text(encoding="utf-8"), "payload")

        t0 = time.perf_counter()
        r2 = eng.build()
        warm = time.perf_counter() - t0
        self.assertTrue(r2.ok)
        for o in r2.outcomes.values():
            self.assertEqual(o.status, TargetStatus.CACHE_HIT)
        self.assertLess(warm, cold)

    def test_cycle_raises_graph_error_not_recursion_error(self) -> None:
        eng = BuildEngine(
            self.tmp,
            manifest={
                "targets": [
                    {"name": "x", "action": "copy", "sources": ["a.txt"], "outputs": ["x.out"], "deps": ["y"]},
                    {"name": "y", "action": "copy", "sources": ["a.txt"], "outputs": ["y.out"], "deps": ["x"]},
                ]
            },
        )
        self.write_file("a.txt", "v")
        with self.assertRaises(GraphError) as cm:
            eng.build()
        msg = str(cm.exception)
        self.assertIn("cycle", msg.lower())
        self.assertIn("x", msg)
        self.assertIn("y", msg)

    def test_unknown_dep_raises_graph_error(self) -> None:
        with self.assertRaises(GraphError):
            BuildGraph({"a": Target(name="a", action="copy", deps=["ghost"], outputs=["o"])})


class TestScale(ForgeTestCase):
    def _big_diamond_chain_manifest(self, levels: int = 20) -> dict:
        """20-level chained diamond DAG: A_i -> {B_i, C_i} -> D_i, D_i -> A_{i+1}."""
        targets = []
        for i in range(levels):
            prev = f"d{i-1}" if i > 0 else None
            a_deps = [prev] if prev else []
            targets += [
                {"name": f"a{i}", "action": "copy", "sources": ["src.txt"], "outputs": [f"a{i}.out"],
                 "deps": list(a_deps)},
                {"name": f"b{i}", "action": "copy", "sources": ["src.txt"], "outputs": [f"b{i}.out"],
                 "deps": [f"a{i}"]},
                {"name": f"c{i}", "action": "copy", "sources": ["src.txt"], "outputs": [f"c{i}.out"],
                 "deps": [f"a{i}"]},
                {"name": f"d{i}", "action": "concat", "sources": [], "outputs": [f"d{i}.out"],
                 "deps": [f"b{i}", f"c{i}"]},
            ]
        return {"targets": targets}

    def test_chained_diamonds_parallel(self) -> None:
        self.write_file("src.txt", "s")
        eng = BuildEngine(
            self.tmp,
            manifest=self._big_diamond_chain_manifest(20),
            cache_dir=self.temp_dir("fb_cas_"),
        )
        r = eng.build(workers=4)
        self.assertTrue(r.ok)
        self.assertEqual(len(r.outcomes), 80)
        r2 = eng.build(workers=4)
        self.assertTrue(r2.ok)
        for o in r2.outcomes.values():
            self.assertEqual(o.status, TargetStatus.CACHE_HIT)

    def test_2000_target_warm_rebuild_is_fast_and_single_index_write(self) -> None:
        self.write_file("src.txt", "shared-source")
        manifest = {"targets": _chain_targets(2000, prefix="t")}
        cache_dir = self.temp_dir("fb_cas_")
        eng = BuildEngine(self.tmp, manifest=manifest, cache_dir=cache_dir)

        # Count full-index rewrites: persistence must batch to a single
        # atomic flush per build, never one rewrite per target.
        from forgebuild.cas import LocalCAS

        writes = {"n": 0}
        original = LocalCAS._atomic_write_text

        def counting_write(self, path, text):
            if path.name == "action_cache.json":
                writes["n"] += 1
            return original(self, path, text)

        LocalCAS._atomic_write_text = counting_write
        try:
            t0 = time.perf_counter()
            r1 = eng.build()
            cold = time.perf_counter() - t0
            cold_writes = writes["n"]

            writes["n"] = 0
            t0 = time.perf_counter()
            r2 = eng.build()
            warm = time.perf_counter() - t0
            warm_writes = writes["n"]
        finally:
            LocalCAS._atomic_write_text = original

        self.assertTrue(r1.ok)
        self.assertEqual(len(r1.outcomes), 2000)
        self.assertTrue(r2.ok)
        for o in r2.outcomes.values():
            self.assertEqual(o.status, TargetStatus.CACHE_HIT)
        # Cold build: 2000 buffered records persisted with ONE atomic write.
        self.assertEqual(cold_writes, 1)
        # No-op warm build: nothing changed, so nothing is rewritten.
        self.assertEqual(warm_writes, 0)
        # Warm rebuild must stay well inside interactive latency budgets.
        self.assertLess(warm, max(5.0, cold))
        self.assertLess(warm, 15.0)

        # Index on disk is intact and complete.
        index = json.loads((cache_dir / "action_cache.json").read_text(encoding="utf-8"))
        self.assertEqual(len(index), 2000)


if __name__ == "__main__":
    import unittest as _u

    _u.main()
