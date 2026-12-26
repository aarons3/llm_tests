"""Explainability, lockfiles, profiles, dynamic deps, and tamper tests."""

from __future__ import annotations

import copy
import json
import os
import shutil
import tempfile
import unittest
from pathlib import Path

from forgebuild import BuildEngine, ManifestError, TargetStatus


class TestFeatures(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = Path(tempfile.mkdtemp(prefix="fb_features_"))

    def tearDown(self) -> None:
        shutil.rmtree(self.tmp, ignore_errors=True)

    def test_explain_and_lockfile_drift(self) -> None:
        (self.tmp / "a").write_text("a", encoding="utf-8")
        manifest = {"targets": [
            {"name": "up", "action": "copy", "sources": ["a"], "outputs": ["u"]},
            {"name": "down", "action": "concat", "sources": [], "deps": ["up"], "outputs": ["d"]},
        ]}
        engine = BuildEngine(self.tmp, manifest=manifest)
        self.assertEqual(engine.explain("up")["reason"], "no_cache_entry")
        engine.build()
        self.assertFalse(engine.explain("up")["would_rebuild"])
        self.assertEqual(engine.explain("up")["reason"], "cache_hit")
        lock_path = engine.write_lockfile()
        locked = json.loads(lock_path.read_text(encoding="utf-8"))
        self.assertIn("action_key", locked["targets"]["up"])
        self.assertIn("outputs", locked["targets"]["up"])
        self.assertEqual(locked["targets"]["up"]["toolchain"], "default")
        self.assertTrue(engine.verify_lockfile()["ok"])

        (self.tmp / "a").write_text("b", encoding="utf-8")
        explanation = engine.explain("up")
        self.assertEqual(explanation["reason"], "source_changed")
        self.assertEqual(explanation["details"]["changes"]["sources"]["changed"], ["a"])
        self.assertEqual(engine.explain("down")["reason"], "dep_changed")
        report = engine.verify_lockfile()
        self.assertFalse(report["ok"])
        self.assertIn("up", report["changed"])

        engine.build()
        engine.write_lockfile()
        digest = json.loads(lock_path.read_text(encoding="utf-8"))["targets"]["up"]["outputs"]["u"]
        engine.cas.evict_blob(digest)
        report = engine.verify_lockfile()
        self.assertFalse(report["ok"])
        self.assertIn(digest, report["missing_blobs"])

    def test_profiles_precedence_isolation_and_unknown_profile(self) -> None:
        (self.tmp / "in").write_text("x", encoding="utf-8")
        manifest = {
            "profiles": {
                "debug": {"env": {"OPT": "0", "MODE": "dbg"}, "toolchain": "clang16"},
                "release": {"env": {"OPT": "3", "MODE": "rel"}, "toolchain": "clang17"},
            },
            "targets": [
                {
                    "name": "t", "action": "template", "sources": ["in"], "outputs": ["o"],
                    "env": {"MODE": "target"}, "params": {"template": "{OPT}:{MODE}:{toolchain}"},
                },
                {
                    "name": "explicit", "action": "template", "sources": ["in"], "outputs": ["e"],
                    "toolchain": "explicit-tool", "params": {"template": "{toolchain}"},
                },
            ],
        }
        engine = BuildEngine(self.tmp, manifest=manifest)
        self.assertTrue(engine.build(profile="debug").ok)
        self.assertEqual(engine.output_path("t").read_text(encoding="utf-8"), "0:target:clang16")
        self.assertEqual(engine.output_path("explicit").read_text(encoding="utf-8"), "explicit-tool")
        self.assertTrue(engine.build(profile="release").ok)
        self.assertEqual(engine.output_path("t").read_text(encoding="utf-8"), "3:target:clang17")
        self.assertEqual(engine.build(profile="debug").status_of("t"), TargetStatus.CACHE_HIT)
        self.assertEqual(engine.output_path("t").read_text(encoding="utf-8"), "0:target:clang16")
        engine.write_lockfile(profile="debug")
        self.assertTrue(engine.verify_lockfile(profile="debug")["ok"])
        self.assertFalse(engine.verify_lockfile(profile="release")["ok"])
        for operation in (
            lambda: engine.build(profile="unknown"),
            lambda: engine.explain("t", profile="unknown"),
            lambda: engine.write_lockfile(profile="unknown"),
            lambda: engine.verify_lockfile(profile="unknown"),
        ):
            with self.assertRaises(ManifestError):
                operation()

    def test_output_tamper_and_missing_output_are_repaired_from_cas(self) -> None:
        (self.tmp / "in").write_text("good", encoding="utf-8")
        manifest = {"targets": [{"name": "t", "action": "copy", "sources": ["in"], "outputs": ["o"]}]}
        engine = BuildEngine(self.tmp, manifest=manifest)
        engine.build()
        output = engine.output_path("t")
        stat = output.stat()
        output.write_text("evil", encoding="utf-8")  # same length and restored mtime
        os.utime(output, ns=(stat.st_atime_ns, stat.st_mtime_ns))
        result = engine.build()
        self.assertEqual(result.status_of("t"), TargetStatus.CACHE_HIT)
        self.assertEqual(result.reasons["t"], "output_tampered")
        self.assertEqual(output.read_text(encoding="utf-8"), "good")
        output.unlink()
        result = engine.build()
        self.assertEqual(result.reasons["t"], "missing_output")
        self.assertEqual(output.read_text(encoding="utf-8"), "good")

    def test_dynamic_deps_survive_restart_and_old_deps_are_forgotten(self) -> None:
        (self.tmp / "mode").write_text("h1", encoding="utf-8")
        (self.tmp / "h1").write_text("one", encoding="utf-8")
        (self.tmp / "h2").write_text("two", encoding="utf-8")

        def action(ctx) -> None:
            header = ctx.input_files[0].read_text(encoding="utf-8")
            ctx.record_dep(header)
            (ctx.output_dir / "o").write_text(
                (ctx.workspace_dir / header).read_text(encoding="utf-8"), encoding="utf-8"
            )

        manifest = {"targets": [{"name": "t", "action": "dyn", "sources": ["mode"], "outputs": ["o"]}]}
        engine = BuildEngine(self.tmp, manifest=manifest, custom_actions={"dyn": action})
        engine.build()
        restarted = BuildEngine(self.tmp, manifest=manifest, custom_actions={"dyn": action})
        self.assertEqual(restarted.build().status_of("t"), TargetStatus.CACHE_HIT)
        (self.tmp / "h1").write_text("ONE", encoding="utf-8")
        result = restarted.build()
        self.assertEqual(result.status_of("t"), TargetStatus.BUILT)
        self.assertEqual(result.reasons["t"], "dynamic_dep_changed")
        self.assertEqual(restarted.output_path("t").read_text(encoding="utf-8"), "ONE")

        (self.tmp / "mode").write_text("h2", encoding="utf-8")
        restarted.build()
        (self.tmp / "h1").write_text("unused-edit", encoding="utf-8")
        self.assertEqual(restarted.plan_affected(["h1"]), [])
        self.assertEqual(restarted.build().status_of("t"), TargetStatus.CACHE_HIT)

    def test_dynamic_deps_are_persisted_through_remote_cache(self) -> None:
        (self.tmp / "header").write_text("before", encoding="utf-8")

        def action(ctx) -> None:
            ctx.record_dep("header")
            (ctx.output_dir / "o").write_text(
                (ctx.workspace_dir / "header").read_text(encoding="utf-8"), encoding="utf-8"
            )

        from forgebuild import RemoteCache
        remote = RemoteCache(self.tmp / "remote")
        manifest = {"targets": [{"name": "t", "action": "dyn", "sources": [], "outputs": ["o"]}]}
        first = BuildEngine(self.tmp, manifest=manifest, custom_actions={"dyn": action}, remote_cache=remote)
        first.build(push_remote=True)
        second = BuildEngine(
            self.tmp, manifest=manifest, custom_actions={"dyn": action}, remote_cache=remote,
            cache_dir=self.tmp / "fresh-cas", build_dir=self.tmp / "fresh-out",
        )
        self.assertEqual(second.build().status_of("t"), TargetStatus.REMOTE_HIT)
        (self.tmp / "header").write_text("after", encoding="utf-8")
        result = second.build()
        self.assertEqual(result.status_of("t"), TargetStatus.BUILT)
        self.assertEqual(result.reasons["t"], "dynamic_dep_changed")
        self.assertEqual(second.output_path("t").read_text(encoding="utf-8"), "after")


if __name__ == "__main__":
    unittest.main()
