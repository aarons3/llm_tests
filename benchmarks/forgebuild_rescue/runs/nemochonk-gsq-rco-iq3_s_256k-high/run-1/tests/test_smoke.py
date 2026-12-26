"""Thin smoke tests for ForgeBuild (must remain passing!)."""

from __future__ import annotations

import shutil
import tempfile
import unittest
from pathlib import Path

from forgebuild import BuildEngine, TargetStatus


class TestSmoke(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = Path(tempfile.mkdtemp(prefix="fb_smoke_"))
        (self.tmp / "a.txt").write_text("hello", encoding="utf-8")
        (self.tmp / "b.txt").write_text("world", encoding="utf-8")
        self.manifest = {
            "targets": [
                {
                    "name": "lib_a",
                    "action": "upper",
                    "sources": ["a.txt"],
                    "outputs": ["a.out"],
                },
                {
                    "name": "app",
                    "action": "concat",
                    "sources": ["b.txt"],
                    "deps": ["lib_a"],
                    "outputs": ["app.out"],
                },
            ]
        }

    def tearDown(self) -> None:
        shutil.rmtree(self.tmp, ignore_errors=True)

    def test_basic_build_and_warm_cache_hit(self) -> None:
        eng = BuildEngine(self.tmp, manifest=self.manifest)
        r1 = eng.build()
        self.assertTrue(r1.ok)
        self.assertEqual(r1.status_of("lib_a"), TargetStatus.BUILT)
        self.assertEqual(r1.status_of("app"), TargetStatus.BUILT)
        self.assertEqual(eng.output_path("app").read_text(encoding="utf-8"), "world\nHELLO")

        r2 = eng.build()
        self.assertTrue(r2.ok)
        self.assertEqual(r2.status_of("lib_a"), TargetStatus.CACHE_HIT)
        self.assertEqual(r2.status_of("app"), TargetStatus.CACHE_HIT)

    def test_clean_rebuilds_from_cache(self) -> None:
        eng = BuildEngine(self.tmp, manifest=self.manifest)
        eng.build()
        eng.clean()
        self.assertFalse(eng.output_path("app").exists())
        r2 = eng.build()
        self.assertTrue(r2.ok)
        self.assertEqual(r2.status_of("app"), TargetStatus.CACHE_HIT)
        self.assertEqual(eng.output_path("app").read_text(encoding="utf-8"), "world\nHELLO")

    def test_partial_target_build(self) -> None:
        eng = BuildEngine(self.tmp, manifest=self.manifest)
        r = eng.build(targets=["lib_a"])
        self.assertTrue(r.ok)
        self.assertEqual(list(r.outcomes.keys()), ["lib_a"])

    def test_stats_returns_dict(self) -> None:
        eng = BuildEngine(self.tmp, manifest=self.manifest)
        eng.build()
        st = eng.stats()
        self.assertEqual(st["builds"], 1)
        self.assertIn("cas", st)

    def test_custom_action_registration(self) -> None:
        eng = BuildEngine(
            self.tmp,
            manifest={
                "targets": [
                    {"name": "t1", "action": "reverse", "sources": ["a.txt"], "outputs": ["rev.txt"]}
                ]
            },
        )
        eng.register_action(
            "reverse",
            lambda ctx: (ctx.output_dir / "rev.txt").write_text(
                ctx.input_files[0].read_text(encoding="utf-8")[::-1], encoding="utf-8"
            ),
        )
        r = eng.build()
        self.assertTrue(r.ok)
        self.assertEqual(eng.output_path("t1").read_text(encoding="utf-8"), "olleh")

    def test_lockfile_write_and_verify_basic(self) -> None:
        eng = BuildEngine(self.tmp, manifest=self.manifest)
        eng.build()
        p = eng.write_lockfile()
        self.assertTrue(p.is_file())
        rep = eng.verify_lockfile()
        self.assertTrue(rep["ok"])


if __name__ == "__main__":
    unittest.main()
