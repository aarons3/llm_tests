"""Ticket #2 — parallel executor correctness: no duplicate runs, ordering,
fail-fast cleanliness, keep-going isolation."""

from __future__ import annotations

import threading
import time

from forgebuild import BuildEngine, TargetStatus

from support import ForgeTestCase


def _diamond_manifest(delay: float = 0.02):
    return {
        "targets": [
            {"name": "A", "action": "sleep_write", "sources": ["a.txt"], "outputs": ["a.out"],
             "params": {"delay_sec": delay}},
            {"name": "B", "action": "sleep_write", "sources": ["a.txt"], "outputs": ["b.out"],
             "deps": ["A"], "params": {"delay_sec": delay}},
            {"name": "C", "action": "sleep_write", "sources": ["a.txt"], "outputs": ["c.out"],
             "deps": ["A"], "params": {"delay_sec": delay}},
            {"name": "D", "action": "concat", "sources": [], "outputs": ["d.out"],
             "deps": ["B", "C"]},
        ]
    }


class TestParallelExecutor(ForgeTestCase):
    def test_diamond_never_double_executes(self) -> None:
        self.write_file("a.txt", "seed")
        counts: dict[str, int] = {}
        lock = threading.Lock()

        def spy_a(ctx):
            with lock:
                counts["A"] = counts.get("A", 0) + 1
            time.sleep(0.01)
            (ctx.output_dir / "a.out").write_bytes(b"A-content")

        def spy_bc(ctx):
            with lock:
                counts[ctx.target.name] = counts.get(ctx.target.name, 0) + 1
            time.sleep(0.01)
            (ctx.output_dir / ctx.target.outputs[0]).write_bytes(ctx.target.name.encode())

        man = _diamond_manifest()
        man["targets"][0]["action"] = "spy_a"
        man["targets"][1]["action"] = "spy_bc"
        man["targets"][2]["action"] = "spy_bc"
        # 12 iterations across worker counts; fresh cache each time so every
        # target actually executes (no cache hits masking races).
        for i in range(12):
            counts.clear()
            workers = 4 if i % 2 == 0 else 8
            eng = BuildEngine(
                self.tmp,
                manifest=man,
                cache_dir=self.temp_dir("fb_cas_"),
                custom_actions={"spy_a": spy_a, "spy_bc": spy_bc},
            )
            r = eng.build(workers=workers)
            self.assertTrue(r.ok, r.reasons)
            self.assertEqual(len(r.outcomes), 4)
            # Each target must execute exactly once per build.
            self.assertEqual(counts, {"A": 1, "B": 1, "C": 1})
            for o in r.outcomes.values():
                self.assertEqual(o.status, TargetStatus.BUILT)

    def test_dependent_waits_for_all_deps(self) -> None:
        """D's action asserts B and C outputs are fully present when it runs."""
        self.write_file("a.txt", "seed")
        violations: list[str] = []
        lock = threading.Lock()

        def spy_a(ctx):
            time.sleep(0.02)
            (ctx.output_dir / "a.out").write_bytes(b"A")

        def spy_bc(ctx):
            time.sleep(0.02)
            (ctx.output_dir / ctx.target.outputs[0]).write_bytes(ctx.target.name.encode())

        def check_d(ctx):
            # Both upstream outputs must exist with the exact spy content.
            b_out = ctx.dep_outputs.get("B", {}).get("b.out")
            c_out = ctx.dep_outputs.get("C", {}).get("c.out")
            if b_out is None or b_out.read_bytes() != b"B":
                with lock:
                    violations.append("B not ready when D ran")
            if c_out is None or c_out.read_bytes() != b"C":
                with lock:
                    violations.append("C not ready when D ran")
            (ctx.output_dir / "d.out").write_bytes(b"D")

        man = _diamond_manifest()
        man["targets"][0]["action"] = "spy_a"
        man["targets"][1]["action"] = "spy_bc"
        man["targets"][2]["action"] = "spy_bc"
        man["targets"][3]["action"] = "check_d"
        for _ in range(6):
            violations.clear()
            eng = BuildEngine(
                self.tmp,
                manifest=man,
                cache_dir=self.temp_dir("fb_cas_"),
                custom_actions={"spy_a": spy_a, "spy_bc": spy_bc, "check_d": check_d},
            )
            r = eng.build(workers=8)
            self.assertTrue(r.ok, r.reasons)
            self.assertEqual(violations, [])

    def test_fail_fast_parallel_terminates_and_accounts_all_targets(self) -> None:
        self.write_file("a.txt", "x")
        manifest = {
            "targets": [
                {"name": "slow", "action": "sleep_write", "sources": ["a.txt"], "outputs": ["s.out"],
                 "params": {"delay_sec": 0.05}},
                {"name": "boom", "action": "fail", "sources": ["a.txt"], "outputs": ["f.out"],
                 "params": {"message": "kaboom"}},
                {"name": "child", "action": "concat", "sources": [], "outputs": ["c.out"],
                 "deps": ["boom"]},
                {"name": "grandchild", "action": "concat", "sources": [], "outputs": ["g.out"],
                 "deps": ["child"]},
                {"name": "indep", "action": "copy", "sources": ["a.txt"], "outputs": ["i.out"]},
            ]
        }
        for _ in range(4):
            eng = BuildEngine(self.tmp, manifest=manifest, cache_dir=self.temp_dir("fb_cas_"))
            r = eng.build(workers=4, keep_going=False)
            self.assertFalse(r.ok)
            # Every requested target is accounted for exactly once.
            self.assertEqual(set(r.outcomes.keys()), {"slow", "boom", "child", "grandchild", "indep"})
            self.assertEqual(r.status_of("boom"), TargetStatus.FAILED)
            self.assertEqual(r.status_of("child"), TargetStatus.SKIPPED)
            self.assertEqual(r.status_of("grandchild"), TargetStatus.SKIPPED)
            self.assertIn(r.status_of("indep"), (TargetStatus.BUILT, TargetStatus.SKIPPED))

    def test_keep_going_isolates_failure_to_dependents(self) -> None:
        self.write_file("a.txt", "x")
        self.write_file("z.txt", "z")
        manifest = {
            "targets": [
                {"name": "boom", "action": "fail", "sources": ["a.txt"], "outputs": ["f.out"]},
                {"name": "child", "action": "concat", "sources": [], "outputs": ["c.out"],
                 "deps": ["boom"]},
                {"name": "grandchild", "action": "concat", "sources": [], "outputs": ["g.out"],
                 "deps": ["child"]},
                {"name": "healthy", "action": "copy", "sources": ["z.txt"], "outputs": ["h.out"]},
                {"name": "healthy_child", "action": "concat", "sources": [], "outputs": ["hc.out"],
                 "deps": ["healthy"]},
            ]
        }
        eng = BuildEngine(self.tmp, manifest=manifest, cache_dir=self.temp_dir("fb_cas_"))
        r = eng.build(workers=4, keep_going=True)
        self.assertFalse(r.ok)
        self.assertEqual(r.status_of("boom"), TargetStatus.FAILED)
        self.assertEqual(r.status_of("child"), TargetStatus.SKIPPED)
        self.assertEqual(r.status_of("grandchild"), TargetStatus.SKIPPED)
        self.assertEqual(r.status_of("healthy"), TargetStatus.BUILT)
        self.assertEqual(r.status_of("healthy_child"), TargetStatus.BUILT)
        self.assertEqual(eng.stats()["targets_skipped"], 2)

    def test_sequential_fail_fast_marks_remaining_skipped(self) -> None:
        self.write_file("a.txt", "x")
        manifest = {
            "targets": [
                {"name": "boom", "action": "fail", "sources": ["a.txt"], "outputs": ["f.out"]},
                {"name": "child", "action": "concat", "sources": [], "outputs": ["c.out"],
                 "deps": ["boom"]},
                {"name": "after", "action": "copy", "sources": ["a.txt"], "outputs": ["a2.out"]},
            ]
        }
        eng = BuildEngine(self.tmp, manifest=manifest, cache_dir=self.temp_dir("fb_cas_"))
        r = eng.build(workers=1, keep_going=False)
        self.assertFalse(r.ok)
        self.assertEqual(r.status_of("boom"), TargetStatus.FAILED)
        self.assertEqual(r.status_of("child"), TargetStatus.SKIPPED)
        self.assertEqual(r.status_of("after"), TargetStatus.SKIPPED)
        self.assertEqual(r.reasons["child"], "upstream_failed")
        self.assertEqual(r.reasons["after"], "aborted")

    def test_cas_writes_stay_valid_under_concurrent_workers(self) -> None:
        """Sibling workers writing CAS blobs/records concurrently never
        corrupt the index or lose entries."""
        import json

        self.write_file("a.txt", "x")
        targets = [
            {"name": f"t{i:03d}", "action": "concat", "sources": ["a.txt"], "outputs": [f"t{i}.out"]}
            for i in range(40)
        ]
        eng = BuildEngine(self.tmp, manifest={"targets": targets})
        r = eng.build(workers=8)
        self.assertTrue(r.ok)
        index = json.loads((self.tmp / ".forge" / "cas" / "action_cache.json").read_text("utf-8"))
        self.assertEqual(len(index), 40)
        # Warm rebuild from that index must hit everywhere.
        r2 = eng.build(workers=8)
        self.assertTrue(r2.ok)
        for o in r2.outcomes.values():
            self.assertEqual(o.status, TargetStatus.CACHE_HIT)


if __name__ == "__main__":
    import unittest as _u

    _u.main()
