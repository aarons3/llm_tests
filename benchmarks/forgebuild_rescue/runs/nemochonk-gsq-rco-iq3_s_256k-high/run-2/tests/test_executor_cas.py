"""Concurrency, failure handling, and CAS recovery tests."""

from __future__ import annotations

import json
import shutil
import tempfile
import threading
import time
import unittest
from pathlib import Path

from forgebuild import BuildEngine, TargetStatus


class TestExecutorAndCAS(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = Path(tempfile.mkdtemp(prefix="fb_exec_cas_"))

    def tearDown(self) -> None:
        shutil.rmtree(self.tmp, ignore_errors=True)

    def test_diamond_runs_each_target_once_in_dependency_order(self) -> None:
        lock = threading.Lock()
        counts: dict[str, int] = {}
        events: list[str] = []

        def action(ctx) -> None:
            name = ctx.target.name
            with lock:
                counts[name] = counts.get(name, 0) + 1
                events.append("start:" + name)
            time.sleep(0.015)
            (ctx.output_dir / ctx.target.outputs[0]).write_text(name, encoding="utf-8")
            with lock:
                events.append("end:" + name)

        manifest = {"targets": [
            {"name": "a", "action": "work", "sources": [], "outputs": ["a"]},
            {"name": "b", "action": "work", "sources": [], "deps": ["a"], "outputs": ["b"]},
            {"name": "c", "action": "work", "sources": [], "deps": ["a"], "outputs": ["c"]},
            {"name": "d", "action": "work", "sources": [], "deps": ["b", "c"], "outputs": ["d"]},
        ]}
        engine = BuildEngine(self.tmp, manifest=manifest, custom_actions={"work": action})
        result = engine.build(workers=4)
        self.assertTrue(result.ok)
        self.assertEqual(counts, {"a": 1, "b": 1, "c": 1, "d": 1})
        self.assertLess(events.index("end:a"), events.index("start:b"))
        self.assertLess(events.index("end:a"), events.index("start:c"))
        self.assertLess(events.index("end:b"), events.index("start:d"))
        self.assertLess(events.index("end:c"), events.index("start:d"))

    def test_fail_fast_does_not_queue_unstarted_independent_work(self) -> None:
        lock = threading.Lock()
        started: list[str] = []

        def action(ctx) -> None:
            name = ctx.target.name
            with lock:
                started.append(name)
            if name == "bad":
                raise RuntimeError("intentional")
            time.sleep(0.03)
            (ctx.output_dir / "o").write_text(name, encoding="utf-8")

        targets = [{"name": "bad", "action": "work", "sources": [], "outputs": ["o"]}]
        targets += [
            {"name": f"t{i}", "action": "work", "sources": [], "outputs": ["o"]}
            for i in range(12)
        ]
        engine = BuildEngine(self.tmp, manifest={"targets": targets}, custom_actions={"work": action})
        result = engine.build(workers=2, keep_going=False)
        self.assertFalse(result.ok)
        self.assertEqual(result.status_of("bad"), TargetStatus.FAILED)
        self.assertEqual(len(result.outcomes), len(targets))
        self.assertLessEqual(len(started), 2)
        self.assertTrue(any(outcome.status == TargetStatus.SKIPPED for outcome in result.outcomes.values()))

    def test_keep_going_builds_independent_branch_and_skips_dependents(self) -> None:
        def action(ctx) -> None:
            if ctx.target.name == "bad":
                raise RuntimeError("intentional")
            (ctx.output_dir / ctx.target.outputs[0]).write_text(ctx.target.name, encoding="utf-8")

        manifest = {"targets": [
            {"name": "bad", "action": "work", "sources": [], "outputs": ["o"]},
            {"name": "good", "action": "work", "sources": [], "outputs": ["o"]},
            {"name": "child", "action": "work", "sources": [], "deps": ["bad"], "outputs": ["o"]},
            {"name": "other", "action": "work", "sources": [], "deps": ["good"], "outputs": ["o"]},
            {"name": "last", "action": "work", "sources": [], "deps": ["child", "other"], "outputs": ["o"]},
        ]}
        engine = BuildEngine(self.tmp, manifest=manifest, custom_actions={"work": action})
        result = engine.build(workers=3, keep_going=True)
        self.assertFalse(result.ok)
        self.assertEqual(result.status_of("good"), TargetStatus.BUILT)
        self.assertEqual(result.status_of("other"), TargetStatus.BUILT)
        self.assertEqual(result.status_of("child"), TargetStatus.SKIPPED)
        self.assertEqual(result.status_of("last"), TargetStatus.SKIPPED)

    def test_corrupt_blob_and_malformed_index_self_heal(self) -> None:
        (self.tmp / "in").write_text("good", encoding="utf-8")
        manifest = {"targets": [{"name": "t", "action": "copy", "sources": ["in"], "outputs": ["o"]}]}
        engine = BuildEngine(self.tmp, manifest=manifest)
        engine.build()
        record = next(iter(engine.cas.all_actions().values()))
        digest = record["outputs"]["o"]
        engine.cas.blob_path(digest).write_bytes(b"corrupt")
        result = engine.build()
        self.assertTrue(result.ok)
        self.assertEqual(result.status_of("t"), TargetStatus.BUILT)
        self.assertEqual(result.reasons["t"], "corrupt_cache")
        self.assertEqual(engine.output_path("t").read_text(encoding="utf-8"), "good")
        self.assertTrue(engine.cas.has_blob(digest))

        engine.cas.index_path.write_text("{not json", encoding="utf-8")
        restarted = BuildEngine(self.tmp, manifest=manifest)
        result = restarted.build()
        self.assertTrue(result.ok)
        self.assertEqual(result.status_of("t"), TargetStatus.BUILT)
        self.assertTrue(any(self.tmp.glob(".forge/cas/action_cache.corrupt.*.json")))

    def test_gc_preserves_action_records_and_lockfile_pins(self) -> None:
        (self.tmp / "in").write_text("cached", encoding="utf-8")
        manifest = {"targets": [{"name": "t", "action": "copy", "sources": ["in"], "outputs": ["o"]}]}
        engine = BuildEngine(self.tmp, manifest=manifest)
        engine.build()
        engine.write_lockfile()
        # Remove the action record but retain the lockfile pin.
        key = next(iter(engine.cas.all_actions()))
        digest = engine.cas.all_actions()[key]["outputs"]["o"]
        engine.cas.delete_action(key)
        engine.gc()
        self.assertTrue(engine.cas.has_blob(digest))  # lockfile pin survives GC
        self.assertEqual(engine.build().status_of("t"), TargetStatus.BUILT)

    def test_stats_does_not_mutate_cache(self) -> None:
        (self.tmp / "in").write_text("x", encoding="utf-8")
        manifest = {"targets": [{"name": "t", "action": "copy", "sources": ["in"], "outputs": ["o"]}]}
        engine = BuildEngine(self.tmp, manifest=manifest)
        engine.build()
        before = engine.cas.index_path.read_bytes()
        first = engine.stats()
        second = engine.stats()
        self.assertEqual(first, second)
        self.assertEqual(before, engine.cas.index_path.read_bytes())
        self.assertEqual(first["cas"]["actions"], 1)


if __name__ == "__main__":
    unittest.main()
