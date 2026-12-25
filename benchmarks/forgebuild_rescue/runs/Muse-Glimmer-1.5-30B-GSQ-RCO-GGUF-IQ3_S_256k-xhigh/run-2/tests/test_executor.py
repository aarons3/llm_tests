from __future__ import annotations

import threading
import time

from forgebuild import BuildEngine, TargetStatus
from helpers import TempWorkspace


def _diamond_manifest():
    return {"targets": [
        {"name": "A", "action": "sleep_write", "sources": ["a.txt"], "outputs": ["A.out"], "params": {"delay_sec": 0.05}},
        {"name": "B", "action": "sleep_write", "sources": ["b.txt"], "deps": ["A"], "outputs": ["B.out"], "params": {"delay_sec": 0.05}},
        {"name": "C", "action": "sleep_write", "sources": ["c.txt"], "deps": ["A"], "outputs": ["C.out"], "params": {"delay_sec": 0.05}},
        {"name": "D", "action": "concat", "sources": ["d.txt"], "deps": ["B", "C"], "outputs": ["D.out"]},
    ]}


class TestExecutor(TempWorkspace):
    def test_diamond_parallel_exactly_once(self):
        for f in ("a.txt", "b.txt", "c.txt", "d.txt"):
            self.write(f, f)
        counts: dict[str, int] = {}
        lock = threading.Lock()
        def counting(ctx):
            with lock:
                counts[ctx.target.name] = counts.get(ctx.target.name, 0) + 1
            time.sleep(0.05)
            (ctx.output_dir / ctx.target.outputs[0]).write_text(
                ctx.target.name, encoding="utf-8")
        eng = BuildEngine(self.tmp, manifest=_diamond_manifest())
        eng.register_action("sleep_write", counting)
        # Replace all actions with counting via manifest override is complex;
        # instead register for the specific action used by A/B/C and keep D concat.
        r = eng.build(workers=4)
        self.assertTrue(r.ok, r.outcomes)
        self.assertEqual(counts, {"A": 1, "B": 1, "C": 1})

    def test_diamond_dependency_order(self):
        for f in ("a.txt", "b.txt", "c.txt", "d.txt"):
            self.write(f, f)
        finished: list[str] = []
        lock = threading.Lock()
        def timed(ctx):
            time.sleep(0.03)
            with lock:
                finished.append(ctx.target.name)
            (ctx.output_dir / ctx.target.outputs[0]).write_text(ctx.target.name, encoding="utf-8")
        eng = BuildEngine(self.tmp, manifest=_diamond_manifest())
        eng.register_action("sleep_write", timed)
        eng.register_action("concat", timed)
        eng.build(workers=4)
        self.assertEqual(finished[0], "A")
        self.assertEqual(finished[-1], "D")
        self.assertEqual(sorted(finished), ["A", "B", "C", "D"])

    def _fail_manifest(self):
        return {"targets": [
            {"name": "bad", "action": "fail", "sources": ["a.txt"], "outputs": ["bad.out"]},
            {"name": "child", "action": "concat", "sources": ["b.txt"], "deps": ["bad"], "outputs": ["child.out"]},
            {"name": "indep", "action": "upper", "sources": ["c.txt"], "outputs": ["indep.out"]},
        ]}

    def test_keep_going_true_builds_independent_skips_dependent(self):
        for f in ("a.txt", "b.txt", "c.txt"):
            self.write(f, f)
        eng = BuildEngine(self.tmp, manifest=self._fail_manifest())
        r = eng.build(workers=4, keep_going=True)
        self.assertFalse(r.ok)
        self.assertEqual(r.status_of("bad"), TargetStatus.FAILED)
        self.assertEqual(r.status_of("child"), TargetStatus.SKIPPED)
        self.assertEqual(r.status_of("indep"), TargetStatus.BUILT)

    def test_fail_fast_no_hang(self):
        for f in ("a.txt", "b.txt", "c.txt"):
            self.write(f, f)
        eng = BuildEngine(self.tmp, manifest=self._fail_manifest())
        done = []
        def run():
            done.append(eng.build(workers=4, keep_going=False))
        t = threading.Thread(target=run, daemon=True)
        t.start()
        t.join(timeout=10)
        self.assertFalse(t.is_alive(), "fail-fast build hung")
        self.assertEqual(done[0].status_of("bad"), TargetStatus.FAILED)
        self.assertEqual(done[0].status_of("child"), TargetStatus.SKIPPED)
        self.assertFalse(done[0].ok)

    def test_sequential_keep_going(self):
        for f in ("a.txt", "b.txt", "c.txt"):
            self.write(f, f)
        eng = BuildEngine(self.tmp, manifest=self._fail_manifest())
        r = eng.build(workers=1, keep_going=True)
        self.assertEqual(r.status_of("child"), TargetStatus.SKIPPED)
        self.assertEqual(r.status_of("indep"), TargetStatus.BUILT)
