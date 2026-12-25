import shutil
import tempfile
import time
import unittest
from pathlib import Path

from forgebuild import BuildEngine, GraphError


class Ticket4(unittest.TestCase):
    def setUp(self):
        self.tmp = Path(tempfile.mkdtemp(prefix="fb_t4_"))

    def tearDown(self):
        shutil.rmtree(self.tmp, ignore_errors=True)

    def _chain(self, n):
        (self.tmp / "seed.txt").write_text("seed", encoding="utf-8")
        targets = []
        for i in range(n):
            if i == 0:
                targets.append({"name": f"t{i}", "action": "copy", "sources": ["seed.txt"], "outputs": [f"t{i}.out"]})
            else:
                targets.append({"name": f"t{i}", "action": "concat", "sources": [], "deps": [f"t{i-1}"], "outputs": [f"t{i}.out"]})
        return {"targets": targets}

    def test_deep_chain_1200(self):
        eng = BuildEngine(self.tmp, manifest=self._chain(1200))
        r = eng.build()
        self.assertTrue(r.ok)
        self.assertEqual(len(r.outcomes), 1200)
        r2 = eng.build()
        self.assertTrue(r2.ok)

    def test_cycle_raises_graph_error(self):
        (self.tmp / "a.txt").write_text("a", encoding="utf-8")
        with self.assertRaises(GraphError) as ctx:
            BuildEngine(self.tmp, manifest={"targets": [
                {"name": "A", "action": "copy", "sources": ["a.txt"], "deps": ["B"], "outputs": ["A.out"]},
                {"name": "B", "action": "copy", "sources": ["a.txt"], "deps": ["A"], "outputs": ["B.out"]},
            ]})
        self.assertIn("cycle", str(ctx.exception).lower())

    def test_self_cycle(self):
        (self.tmp / "a.txt").write_text("a", encoding="utf-8")
        with self.assertRaises(GraphError):
            BuildEngine(self.tmp, manifest={"targets": [
                {"name": "A", "action": "copy", "sources": ["a.txt"], "deps": ["A"], "outputs": ["A.out"]}]})

    def test_unknown_dep_raises_graph_error(self):
        (self.tmp / "a.txt").write_text("a", encoding="utf-8")
        with self.assertRaises(GraphError):
            BuildEngine(self.tmp, manifest={"targets": [
                {"name": "A", "action": "copy", "sources": ["a.txt"], "deps": ["missing"], "outputs": ["A.out"]}]})

    def test_warm_2000_chain_fast(self):
        eng = BuildEngine(self.tmp, manifest=self._chain(2000))
        self.assertTrue(eng.build().ok)
        t0 = time.perf_counter()
        r = eng.build()
        elapsed = time.perf_counter() - t0
        self.assertTrue(r.ok)
        self.assertEqual(len(r.outcomes), 2000)
        # Generous bound: previously tens of seconds; should be well under this
        self.assertLess(elapsed, 10.0, f"warm 2000 rebuild took {elapsed:.2f}s")

    def test_diamond_20_levels(self):
        (self.tmp / "seed.txt").write_text("seed", encoding="utf-8")
        targets = [{"name": "L0_0", "action": "copy", "sources": ["seed.txt"], "outputs": ["L0_0.out"]},
                   {"name": "L0_1", "action": "copy", "sources": ["seed.txt"], "outputs": ["L0_1.out"]}]
        for level in range(1, 21):
            prev = [f"L{level-1}_0", f"L{level-1}_1"]
            for idx in (0, 1):
                targets.append({"name": f"L{level}_{idx}", "action": "concat", "sources": [], "deps": prev, "outputs": [f"L{level}_{idx}.out"]})
        eng = BuildEngine(self.tmp, manifest={"targets": targets})
        t0 = time.perf_counter()
        self.assertTrue(eng.build().ok)
        self.assertLess(time.perf_counter() - t0, 10.0)
        t0 = time.perf_counter()
        self.assertTrue(eng.build().ok)
        self.assertLess(time.perf_counter() - t0, 10.0)


if __name__ == "__main__":
    unittest.main()
