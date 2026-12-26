"""Watch-mode, shared-CAS, scale, and differential incremental tests."""

from __future__ import annotations

import random
import shutil
import tempfile
import threading
import time
import unittest
from pathlib import Path

from forgebuild import BuildEngine, GraphError, TargetStatus


class TestWatchAndScale(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = Path(tempfile.mkdtemp(prefix="fb_watch_scale_"))

    def tearDown(self) -> None:
        shutil.rmtree(self.tmp, ignore_errors=True)

    def test_watch_plan_and_build_affected_only_return_affected_targets(self) -> None:
        (self.tmp / "a").write_text("a", encoding="utf-8")
        (self.tmp / "b").write_text("b", encoding="utf-8")
        (self.tmp / "glob").mkdir()
        (self.tmp / "glob" / "x.txt").write_text("x", encoding="utf-8")
        (self.tmp / "glob" / ".hidden.txt").write_text("hidden", encoding="utf-8")
        (self.tmp / "dynamic").write_text("d", encoding="utf-8")

        def dynamic_action(ctx) -> None:
            ctx.record_dep("dynamic")
            (ctx.output_dir / ctx.target.outputs[0]).write_text(
                (ctx.workspace_dir / "dynamic").read_text(encoding="utf-8"), encoding="utf-8"
            )

        manifest = {"targets": [
            {"name": "a", "action": "copy", "sources": ["a"], "outputs": ["ao"]},
            {"name": "b", "action": "copy", "sources": ["b"], "outputs": ["bo"]},
            {"name": "app", "action": "concat", "sources": ["glob/*.txt"], "deps": ["a"], "outputs": ["ao"]},
            {"name": "dyn", "action": "dynamic", "sources": [], "outputs": ["do"]},
        ]}
        engine = BuildEngine(self.tmp, manifest=manifest, custom_actions={"dynamic": dynamic_action})
        self.assertTrue(engine.build().ok)
        self.assertEqual(engine.plan_affected(["a"]), ["a", "app"])
        self.assertEqual(engine.plan_affected(["glob/x.txt"]), ["app"])
        self.assertEqual(engine.plan_affected(["glob/.hidden.txt"]), [])
        self.assertEqual(engine.plan_affected(["dynamic"]), ["dyn"])
        self.assertEqual(engine.plan_affected(["unrelated"]), [])
        result = engine.build_affected(["b"])
        self.assertTrue(result.ok)
        self.assertEqual(list(result.outcomes), ["b"])
        empty = engine.build_affected(["unrelated"])
        self.assertTrue(empty.ok)
        self.assertEqual(empty.outcomes, {})

    def test_shared_cas_engines_merge_sequential_and_concurrent_writes(self) -> None:
        (self.tmp / "a").write_text("a", encoding="utf-8")
        (self.tmp / "b").write_text("b", encoding="utf-8")
        manifest = {"targets": [
            {"name": "a", "action": "copy", "sources": ["a"], "outputs": ["ao"]},
            {"name": "b", "action": "copy", "sources": ["b"], "outputs": ["bo"]},
        ]}
        cache = self.tmp / "shared-cas"
        first = BuildEngine(self.tmp, manifest=manifest, cache_dir=cache, build_dir=self.tmp / "out1")
        second = BuildEngine(self.tmp, manifest=manifest, cache_dir=cache, build_dir=self.tmp / "out2")
        self.assertTrue(first.build(targets=["a"]).ok)
        self.assertTrue(second.build(targets=["b"]).ok)
        self.assertEqual(len(first.cas.all_actions()), 2)
        self.assertEqual(len(second.cas.all_actions()), 2)

        engines = [
            BuildEngine(self.tmp, manifest=manifest, cache_dir=cache, build_dir=self.tmp / f"concurrent{i}")
            for i in range(4)
        ]
        errors: list[BaseException] = []

        def run(index: int, engine: BuildEngine) -> None:
            try:
                result = engine.build(targets=["a" if index % 2 == 0 else "b"])
                if not result.ok:
                    errors.append(RuntimeError(f"build {index} failed"))
            except BaseException as exc:  # propagate thread failures to the test
                errors.append(exc)

        threads = [threading.Thread(target=run, args=(i, engine)) for i, engine in enumerate(engines)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join()
        self.assertEqual(errors, [])
        self.assertEqual(len(first.cas.all_actions()), 2)
        self.assertEqual(len(second.cas.all_actions()), 2)

    def test_deep_chain_cycle_and_large_warm_build(self) -> None:
        (self.tmp / "in").write_text("x", encoding="utf-8")
        count = 1200
        targets = [{"name": "t0", "action": "copy", "sources": ["in"], "outputs": ["o0"]}]
        targets += [
            {"name": f"t{i}", "action": "copy", "sources": [], "deps": [f"t{i-1}"], "outputs": [f"o{i}"]}
            for i in range(1, count)
        ]
        engine = BuildEngine(self.tmp, manifest={"targets": targets})
        self.assertTrue(engine.build(workers=4).ok)
        started = time.perf_counter()
        warm = engine.build(workers=4)
        elapsed = time.perf_counter() - started
        self.assertTrue(warm.ok)
        self.assertEqual(len(warm.outcomes), count)
        self.assertLess(elapsed, 10.0)

        cyclic = BuildEngine(self.tmp, manifest={"targets": [
            {"name": "a", "action": "copy", "sources": [], "deps": ["b"], "outputs": ["a"]},
            {"name": "b", "action": "copy", "sources": [], "deps": ["a"], "outputs": ["b"]},
        ]})
        with self.assertRaises(GraphError) as caught:
            cyclic.build()
        self.assertIn("cycle", str(caught.exception).lower())

        # A separate 2,000-target chain exercises warm scale without keeping the
        # 1,200-target workspace's outputs in the comparison.
        large_dir = self.tmp / "large"
        large_dir.mkdir()
        (large_dir / "in").write_text("x", encoding="utf-8")
        large_targets = [{"name": "t0", "action": "copy", "sources": ["in"], "outputs": ["o0"]}]
        large_targets += [
            {"name": f"t{i}", "action": "copy", "sources": [], "deps": [f"t{i-1}"], "outputs": [f"o{i}"]}
            for i in range(1, 2000)
        ]
        large = BuildEngine(large_dir, manifest={"targets": large_targets})
        self.assertTrue(large.build(workers=4).ok)
        started = time.perf_counter()
        warm = large.build(workers=4)
        elapsed = time.perf_counter() - started
        self.assertTrue(warm.ok)
        self.assertEqual(len(warm.outcomes), 2000)
        self.assertLess(elapsed, 10.0)

    def test_randomized_incremental_matches_fresh_clean_build(self) -> None:
        for seed in range(6):
            rng = random.Random(seed)
            workspace = self.tmp / f"diff{seed}"
            workspace.mkdir()
            for index in range(4):
                (workspace / f"s{index}").write_text(str(rng.randrange(3)), encoding="utf-8")
            manifest = {"targets": [
                {"name": "t0", "action": "copy", "sources": ["s0"], "outputs": ["o0"]},
                {"name": "t1", "action": "concat", "sources": ["s1"], "outputs": ["o1"]},
                {"name": "t2", "action": "concat", "sources": ["s2"], "deps": ["t0", "t1"], "outputs": ["o2"]},
                {"name": "t3", "action": "upper", "sources": ["s3"], "deps": ["t2"], "outputs": ["o3"]},
            ]}
            incremental = BuildEngine(workspace, manifest=manifest)
            self.assertTrue(incremental.build().ok)
            for step in range(6):
                index = rng.randrange(4)
                (workspace / f"s{index}").write_text(str(rng.randrange(4)), encoding="utf-8")
                self.assertTrue(incremental.build().ok)
                fresh = BuildEngine(
                    workspace, manifest=manifest,
                    cache_dir=workspace / f"fresh-cas-{seed}-{step}",
                    build_dir=workspace / f"fresh-out-{seed}-{step}",
                )
                self.assertTrue(fresh.build().ok)
                for target in manifest["targets"]:
                    name = target["name"]
                    self.assertEqual(
                        incremental.output_path(name).read_bytes(),
                        fresh.output_path(name).read_bytes(),
                        f"seed={seed} step={step} target={name}",
                    )


if __name__ == "__main__":
    unittest.main()
