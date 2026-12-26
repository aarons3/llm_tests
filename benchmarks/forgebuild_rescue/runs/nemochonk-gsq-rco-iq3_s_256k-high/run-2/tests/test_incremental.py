"""Regression tests for content-based incremental and hermetic builds."""

from __future__ import annotations

import copy
import os
import shutil
import tempfile
import unittest
from pathlib import Path

from forgebuild import BuildEngine, TargetStatus


class TestIncremental(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = Path(tempfile.mkdtemp(prefix="fb_incremental_"))

    def tearDown(self) -> None:
        shutil.rmtree(self.tmp, ignore_errors=True)

    def test_same_second_same_length_edit_and_transitive_invalidation(self) -> None:
        source = self.tmp / "source.txt"
        source.write_text("v1", encoding="utf-8")
        stat = source.stat()
        manifest = {
            "targets": [
                {"name": "up", "action": "copy", "sources": ["source.txt"], "outputs": ["up.out"]},
                {"name": "down", "action": "concat", "sources": [], "deps": ["up"], "outputs": ["down.out"]},
            ]
        }
        engine = BuildEngine(self.tmp, manifest=manifest)
        self.assertTrue(engine.build().ok)
        self.assertEqual(engine.build().status_of("up"), TargetStatus.CACHE_HIT)
        source.write_text("v2", encoding="utf-8")
        os.utime(source, ns=(stat.st_atime_ns, stat.st_mtime_ns))
        result = engine.build()
        self.assertTrue(result.ok)
        self.assertEqual(result.status_of("up"), TargetStatus.BUILT)
        self.assertEqual(result.reasons["up"], "source_changed")
        self.assertEqual(result.status_of("down"), TargetStatus.BUILT)
        self.assertEqual(result.reasons["down"], "dep_changed")
        self.assertEqual(engine.output_path("up").read_text(encoding="utf-8"), "v2")
        self.assertEqual(engine.output_path("down").read_text(encoding="utf-8"), "v2")

    def test_glob_add_remove_and_rename_invalidate(self) -> None:
        (self.tmp / "inputs").mkdir()
        (self.tmp / "inputs" / "a.txt").write_text("a", encoding="utf-8")
        manifest = {
            "targets": [{"name": "t", "action": "concat", "sources": ["inputs/*.txt"], "outputs": ["o"]}]
        }
        engine = BuildEngine(self.tmp, manifest=manifest)
        engine.build()
        (self.tmp / "inputs" / "b.txt").write_text("b", encoding="utf-8")
        result = engine.build()
        self.assertEqual(result.reasons["t"], "source_changed")
        self.assertEqual(result.status_of("t"), TargetStatus.BUILT)
        (self.tmp / "inputs" / "b.txt").unlink()
        # Reverting to a previously cached input set may legitimately hit the
        # old record; the important part is that the stale new artifact is not used.
        result = engine.build()
        self.assertEqual(engine.output_path("t").read_text(encoding="utf-8"), "a")
        self.assertIn(result.status_of("t"), {TargetStatus.BUILT, TargetStatus.CACHE_HIT})
        # A rename with identical bytes is still a different input set.
        (self.tmp / "inputs" / "a.txt").rename(self.tmp / "inputs" / "z.txt")
        result = engine.build()
        self.assertEqual(result.status_of("t"), TargetStatus.BUILT)
        self.assertEqual(result.reasons["t"], "source_changed")

    def test_action_env_toolchain_and_params_invalidate(self) -> None:
        (self.tmp / "in").write_text("abc", encoding="utf-8")
        base = {
            "targets": [{
                "name": "t", "action": "template", "sources": ["in"], "outputs": ["o"],
                "env": {"MODE": "base"}, "toolchain": "default",
                "params": {"template": "{MODE}:{toolchain}"},
            }]
        }
        for field, value, expected in [
            ("env", {"MODE": "changed"}, "env_changed"),
            ("toolchain", "clang-test", "toolchain_changed"),
            ("action", "upper", "action_changed"),
            ("params", {"template": "changed"}, "params_changed"),
        ]:
            with self.subTest(field=field):
                # Use a fresh cache for each field so the expected diff is unambiguous.
                workspace = self.tmp / field
                workspace.mkdir()
                (workspace / "in").write_text("abc", encoding="utf-8")
                manifest = copy.deepcopy(base)
                manifest["targets"][0][field] = value
                previous = copy.deepcopy(manifest)
                if field == "env":
                    previous["targets"][0]["env"] = {"MODE": "base"}
                elif field == "toolchain":
                    previous["targets"][0]["toolchain"] = "default"
                elif field == "action":
                    previous["targets"][0]["action"] = "template"
                else:
                    previous["targets"][0]["params"] = {"template": "{MODE}:{toolchain}"}
                engine = BuildEngine(workspace, manifest=previous)
                # Build the old definition, then restore the changed definition.
                engine.build()
                engine.load_manifest(manifest)
                result = engine.build()
                self.assertEqual(result.status_of("t"), TargetStatus.BUILT)
                self.assertEqual(result.reasons["t"], expected)

    def test_declared_env_is_hermetic_and_stale_outputs_are_removed(self) -> None:
        (self.tmp / "in").write_text("one", encoding="utf-8")
        seen_env: list[dict[str, str]] = []

        def action(ctx) -> None:
            seen_env.append(dict(ctx.env))
            (ctx.output_dir / "o").write_text(ctx.input_files[0].read_text(encoding="utf-8"), encoding="utf-8")
            if ctx.input_files[0].read_text(encoding="utf-8") == "one":
                (ctx.output_dir / "stale").write_text("old", encoding="utf-8")

        manifest = {
            "targets": [{
                "name": "t", "action": "custom", "sources": ["in"], "outputs": ["o"],
                "env": {"DECLARED": "yes"},
            }]
        }
        engine = BuildEngine(self.tmp, manifest=manifest, custom_actions={"custom": action})
        engine.build()
        (self.tmp / "in").write_text("two", encoding="utf-8")
        engine.build()
        self.assertEqual(seen_env, [{"DECLARED": "yes"}, {"DECLARED": "yes"}])
        self.assertFalse((self.tmp / ".forge" / "out" / "t" / "stale").exists())


if __name__ == "__main__":
    unittest.main()
