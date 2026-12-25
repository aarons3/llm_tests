"""Ticket #2 — parallel executor races, duplicate runs, failure semantics."""

from __future__ import annotations

import threading
import time
import unittest

from helpers import FbTestCase

from forgebuild import BuildEngine, TargetStatus


class TestParallelExecutor(FbTestCase):
    def diamond(self, tag: str = "a") -> tuple[BuildEngine, dict]:
        ws = self.ws(f"ws_{tag}_{time.time_ns()}")
        self.write_file(ws, "a.txt", "A")
        counters = {"runs": {}, "completed": set(), "lock": threading.Lock(), "order_violations": []}

        def counted(name: str, delay: float = 0.03):
            def handler(ctx):
                with counters["lock"]:
                    counters["runs"][name] = counters["runs"].get(name, 0) + 1
                    if name == "D":
                        done = set(counters["completed"])
                        if not {"B", "C"} <= done:
                            counters["order_violations"].append(sorted(done))
                time.sleep(delay)
                parts = [p.read_bytes() for p in ctx.input_files]
                for dn in sorted(ctx.dep_outputs):
                    for r in sorted(ctx.dep_outputs[dn]):
                        parts.append(ctx.dep_outputs[dn][r].read_bytes())
                (ctx.output_dir / ctx.target.outputs[0]).write_bytes(b"|".join(parts))
                with counters["lock"]:
                    counters["completed"].add(name)
            return handler

        manifest = {
            "targets": [
                {"name": "A", "action": "mkA", "sources": ["a.txt"], "outputs": ["a.out"]},
                {"name": "B", "action": "mkB", "sources": [], "deps": ["A"], "outputs": ["b.out"]},
                {"name": "C", "action": "mkC", "sources": [], "deps": ["A"], "outputs": ["c.out"]},
                {"name": "D", "action": "mkD", "sources": [], "deps": ["B", "C"], "outputs": ["d.out"]},
            ]
        }
        eng = self.engine(ws, manifest)
        for name in ("A", "B", "C", "D"):
            eng.register_action(f"mk{name}", counted(name))
        return eng, counters

    def test_diamond_no_double_run_and_ordering(self) -> None:
        for attempt in range(5):
            eng, counters = self.diamond(tag=f"attempt{attempt}")
            r = eng.build(workers=4)
            self.assertTrue(r.ok, f"attempt {attempt}: {r.outcomes}")
            self.assertEqual(
                counters["runs"], {"A": 1, "B": 1, "C": 1, "D": 1}, f"attempt {attempt}"
            )
            self.assertEqual(counters["order_violations"], [], f"attempt {attempt}")

    def test_diamond_parallel_repeat_from_scratch_each_time(self) -> None:
        ws = self.ws()
        self.write_file(ws, "a.txt", "A")
        eng = self.engine(
            ws,
            {
                "targets": [
                    {"name": "A", "action": "sleep_write", "sources": ["a.txt"], "outputs": ["a.out"], "params": {"delay_sec": 0.02}},
                    {"name": "B", "action": "sleep_write", "sources": [], "deps": ["A"], "outputs": ["b.out"], "params": {"delay_sec": 0.02}},
                    {"name": "C", "action": "sleep_write", "sources": [], "deps": ["A"], "outputs": ["c.out"], "params": {"delay_sec": 0.02}},
                    {"name": "D", "action": "sleep_write", "sources": [], "deps": ["B", "C"], "outputs": ["d.out"], "params": {"delay_sec": 0.02}},
                ]
            },
            cache_dir=self.sub("cas"),
            build_dir=self.sub("out"),
        )
        r1 = eng.build(workers=4)
        r2 = eng.build(workers=4)
        self.assertTrue(r1.ok and r2.ok)
        for name in ("A", "B", "C", "D"):
            self.assertEqual(r2.status_of(name), TargetStatus.CACHE_HIT, name)

    def test_fail_fast_terminates_and_skips_remaining(self) -> None:
        ws = self.ws()
        self.write_file(ws, "a.txt", "A")
        manifest = {
            "targets": [
                {"name": "t1", "action": "upper", "sources": ["a.txt"], "outputs": ["o1.out"]},
                {"name": "t2", "action": "fail", "deps": ["t1"], "outputs": ["o2.out"]},
                {"name": "t3", "action": "upper", "deps": ["t2"], "outputs": ["o3.out"]},
                {"name": "t4", "action": "upper", "deps": ["t3"], "outputs": ["o4.out"]},
            ]
        }
        eng = self.engine(ws, manifest)
        t0 = time.time()
        r = eng.build(workers=4, keep_going=False)
        self.assertLess(time.time() - t0, 5.0, "fail-fast must not hang")
        self.assertFalse(r.ok)
        self.assertEqual(set(r.outcomes), {"t1", "t2", "t3", "t4"})
        self.assertEqual(r.status_of("t1"), TargetStatus.BUILT)
        self.assertEqual(r.status_of("t2"), TargetStatus.FAILED)
        for name in ("t3", "t4"):
            self.assertEqual(r.status_of(name), TargetStatus.SKIPPED, name)

    def test_keep_going_builds_independent_branches(self) -> None:
        ws = self.ws()
        self.write_file(ws, "a.txt", "A")
        manifest = {
            "targets": [
                {"name": "root", "action": "upper", "sources": ["a.txt"], "outputs": ["r.out"]},
                {"name": "bad", "action": "fail", "deps": ["root"], "outputs": ["bad.out"]},
                {"name": "child_of_bad", "action": "upper", "deps": ["bad"], "outputs": ["cb.out"]},
                {"name": "healthy", "action": "upper", "deps": ["root"], "outputs": ["h.out"]},
                {"name": "grand", "action": "upper", "deps": ["healthy"], "outputs": ["g.out"]},
            ]
        }
        eng = self.engine(ws, manifest)
        r = eng.build(workers=4, keep_going=True)
        self.assertFalse(r.ok)
        self.assertEqual(r.status_of("bad"), TargetStatus.FAILED)
        self.assertEqual(r.status_of("child_of_bad"), TargetStatus.SKIPPED)
        self.assertEqual(r.outcomes["child_of_bad"].reason, "upstream_failed")
        for name in ("root", "healthy", "grand"):
            self.assertEqual(r.status_of(name), TargetStatus.BUILT, name)

    def test_keep_going_parallel_matches_sequential(self) -> None:
        ws = self.ws()
        self.write_file(ws, "a.txt", "A")
        manifest = {
            "targets": [
                {"name": "root", "action": "upper", "sources": ["a.txt"], "outputs": ["r.out"]},
                {"name": "bad", "action": "fail", "deps": ["root"], "outputs": ["bad.out"]},
                {"name": "child_of_bad", "action": "upper", "deps": ["bad"], "outputs": ["cb.out"]},
                {"name": "healthy", "action": "upper", "deps": ["root"], "outputs": ["h.out"]},
            ]
        }
        eng = self.engine(ws, manifest)
        r = eng.build(workers=8, keep_going=True)
        self.assertEqual(r.status_of("healthy"), TargetStatus.BUILT)
        self.assertEqual(r.status_of("child_of_bad"), TargetStatus.SKIPPED)

    def test_many_workers_no_lost_cache_entries(self) -> None:
        ws = self.ws()
        n = 40
        for i in range(n):
            self.write_file(ws, f"f{i}.txt", f"content-{i}")
        manifest = {
            "targets": [
                {"name": f"t{i}", "action": "upper", "sources": [f"f{i}.txt"], "outputs": [f"o{i}.out"]}
                for i in range(n)
            ]
        }
        eng = self.engine(ws, manifest, cache_dir=self.sub("cas"), build_dir=self.sub("out"))
        r = eng.build(workers=8)
        self.assertTrue(r.ok)
        acts = eng.cas.all_actions()
        recorded = {rec.get("target") for rec in acts.values()}
        self.assertEqual(recorded, {f"t{i}" for i in range(n)})
        r2 = eng.build(workers=8)
        self.assertTrue(r2.ok)
        for i in range(n):
            self.assertEqual(r2.status_of(f"t{i}"), TargetStatus.CACHE_HIT, f"t{i}")


if __name__ == "__main__":
    unittest.main()
