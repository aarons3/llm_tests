import shutil
import tempfile
import time
import unittest
from collections import Counter
from pathlib import Path

from forgebuild import BuildEngine, TargetStatus


class Ticket2(unittest.TestCase):
    def setUp(self):
        self.tmp = Path(tempfile.mkdtemp(prefix="fb_t2_"))

    def tearDown(self):
        shutil.rmtree(self.tmp, ignore_errors=True)

    def _diamond(self):
        for ch in "abcd":
            (self.tmp / f"{ch}.txt").write_text(ch * 3, encoding="utf-8")
        return {"targets": [
            {"name": "A", "action": "copy", "sources": ["a.txt"], "outputs": ["A.out"]},
            {"name": "B", "action": "concat", "sources": ["b.txt"], "deps": ["A"], "outputs": ["B.out"]},
            {"name": "C", "action": "concat", "sources": ["c.txt"], "deps": ["A"], "outputs": ["C.out"]},
            {"name": "D", "action": "concat", "sources": ["d.txt"], "deps": ["B", "C"], "outputs": ["D.out"]},
        ]}

    def test_diamond_parallel_runs_each_once(self):
        for _ in range(5):
            counts = Counter()
            done_at = {}

            def act(ctx):
                counts[ctx.target.name] += 1
                (ctx.output_dir / ctx.target.outputs[0]).write_text(f"done-{ctx.target.name}", encoding="utf-8")
                done_at[ctx.target.name] = time.perf_counter()

            eng = BuildEngine(self.tmp, manifest=self._diamond())
            eng.register_action("copy", act)
            eng.register_action("concat", act)
            r = eng.build(workers=4)
            self.assertTrue(r.ok)
            self.assertEqual(dict(counts), {"A": 1, "B": 1, "C": 1, "D": 1})
            # D must finish after both B and C (it depends on them)
            self.assertGreater(done_at["D"], done_at["B"])
            self.assertGreater(done_at["D"], done_at["C"])
            eng.clean()
            # clear cache for a fresh cold run each iteration
            shutil.rmtree(self.tmp / ".forge" / "cas", ignore_errors=True)

    def test_keep_going_parallel_and_sequential(self):
        (self.tmp / "a.txt").write_text("a", encoding="utf-8")
        (self.tmp / "b.txt").write_text("b", encoding="utf-8")
        (self.tmp / "c.txt").write_text("c", encoding="utf-8")
        manifest = {"targets": [
            {"name": "bad", "action": "fail", "sources": ["a.txt"], "outputs": ["bad.out"]},
            {"name": "down", "action": "concat", "sources": ["b.txt"], "deps": ["bad"], "outputs": ["down.out"]},
            {"name": "good", "action": "copy", "sources": ["c.txt"], "outputs": ["good.out"]},
        ]}
        for workers in (1, 4, 8):
            eng = BuildEngine(self.tmp, manifest=manifest)
            r = eng.build(workers=workers, keep_going=True)
            self.assertFalse(r.ok)
            self.assertEqual(r.status_of("bad"), TargetStatus.FAILED)
            self.assertEqual(r.status_of("down"), TargetStatus.SKIPPED)
            self.assertIn(r.status_of("good"), (TargetStatus.BUILT, TargetStatus.CACHE_HIT))
            eng.clean()
            shutil.rmtree(self.tmp / ".forge" / "cas", ignore_errors=True)

    def test_fail_fast_parallel_terminates(self):
        (self.tmp / "a.txt").write_text("a", encoding="utf-8")
        (self.tmp / "b.txt").write_text("b", encoding="utf-8")
        (self.tmp / "c.txt").write_text("c", encoding="utf-8")
        manifest = {"targets": [
            {"name": "bad", "action": "fail", "sources": ["a.txt"], "outputs": ["bad.out"]},
            {"name": "down", "action": "concat", "sources": ["b.txt"], "deps": ["bad"], "outputs": ["down.out"]},
            {"name": "good", "action": "copy", "sources": ["c.txt"], "outputs": ["good.out"]},
        ]}
        eng = BuildEngine(self.tmp, manifest=manifest)
        t0 = time.perf_counter()
        r = eng.build(workers=4, keep_going=False)
        self.assertLess(time.perf_counter() - t0, 10)
        self.assertFalse(r.ok)
        self.assertEqual(r.status_of("bad"), TargetStatus.FAILED)
        self.assertEqual(r.status_of("down"), TargetStatus.SKIPPED)
        self.assertEqual(len(r.outcomes), 3)

    def test_fail_fast_sequential_skips_rest(self):
        (self.tmp / "a.txt").write_text("a", encoding="utf-8")
        (self.tmp / "c.txt").write_text("c", encoding="utf-8")
        manifest = {"targets": [
            {"name": "bad", "action": "fail", "sources": ["a.txt"], "outputs": ["bad.out"]},
            {"name": "good", "action": "copy", "sources": ["c.txt"], "outputs": ["good.out"]},
        ]}
        eng = BuildEngine(self.tmp, manifest=manifest)
        r = eng.build(workers=1, keep_going=False)
        self.assertEqual(r.status_of("bad"), TargetStatus.FAILED)
        self.assertEqual(r.status_of("good"), TargetStatus.SKIPPED)

    def test_concurrent_cas_put_action_no_loss(self):
        # Two engines, same cache_dir, distinct targets, interleaved builds
        (self.tmp / "a.txt").write_text("aaa", encoding="utf-8")
        (self.tmp / "b.txt").write_text("bbb", encoding="utf-8")
        cache = self.tmp / "shared"
        e1 = BuildEngine(self.tmp, manifest={"targets": [
            {"name": "t1", "action": "copy", "sources": ["a.txt"], "outputs": ["o1"]}]}, cache_dir=cache)
        e2 = BuildEngine(self.tmp, manifest={"targets": [
            {"name": "t2", "action": "copy", "sources": ["b.txt"], "outputs": ["o2"]}]}, cache_dir=cache)
        e1.build()
        e2.build()
        self.assertEqual(e1.build().status_of("t1"), TargetStatus.CACHE_HIT)
        self.assertEqual(e2.build().status_of("t2"), TargetStatus.CACHE_HIT)
        self.assertEqual(len(e1.cas.all_actions()), 2)


if __name__ == "__main__":
    unittest.main()
