"""Ticket #1 — hermeticity, content hashing and reliable invalidation."""

from __future__ import annotations

import os
import unittest

from helpers import FbTestCase

from forgebuild import BuildEngine, TargetStatus


class TestContentHashing(FbTestCase):
    MANIFEST = {
        "targets": [
            {"name": "lib", "action": "upper", "sources": ["a.txt"], "outputs": ["a.out"]},
            {"name": "app", "action": "concat", "sources": ["b.txt"], "deps": ["lib"], "outputs": ["app.out"]},
        ]
    }

    def build_pair(self) -> BuildEngine:
        ws = self.ws()
        self.write_file(ws, "a.txt", "v1")
        self.write_file(ws, "b.txt", "b")
        return self.engine(ws, dict(self.MANIFEST))

    def test_same_second_same_length_edit_rebuilds(self) -> None:
        eng = self.build_pair()
        r1 = eng.build()
        self.assertEqual(r1.status_of("lib"), TargetStatus.BUILT)
        self.assertEqual(eng.output_path("lib").read_text(), "V1")

        ws = eng.workspace_dir
        target = ws / "a.txt"
        before = os.stat(target)
        target.write_text("v2", encoding="utf-8")  # same byte length!
        after = os.stat(target)
        self.assertEqual(before.st_size, after.st_size)

        r2 = eng.build()
        self.assertEqual(r2.status_of("lib"), TargetStatus.BUILT)
        self.assertEqual(r2.reasons["lib"], "source_changed")
        self.assertEqual(eng.output_path("lib").read_text(), "V2")
        self.assertEqual(r2.status_of("app"), TargetStatus.BUILT)  # transitive

    def test_transitive_invalidation_downstream_no_stale_hit(self) -> None:
        eng = self.build_pair()
        eng.build()
        # deep chain check: edit upstream, downstream must never serve stale
        eng2 = self.engine(
            eng.workspace_dir,
            {
                "targets": [
                    {"name": "a", "action": "upper", "sources": ["a.txt"], "outputs": ["a.out"]},
                    {"name": "b", "action": "concat", "sources": [], "deps": ["a"], "outputs": ["b.out"]},
                    {"name": "c", "action": "concat", "sources": [], "deps": ["b"], "outputs": ["c.out"]},
                ]
            },
        )
        eng2.build()
        self.write_file(eng.workspace_dir, "a.txt", "changed!!")
        r = eng2.build()
        for name in ("a", "b", "c"):
            self.assertEqual(r.status_of(name), TargetStatus.BUILT, name)
        self.assertEqual(r.reasons["b"], "dep_changed")
        self.assertEqual(r.reasons["c"], "dep_changed")
        self.assertEqual(eng2.output_path("c").read_text().upper(), "CHANGED!!")

    def test_env_toolchain_params_action_changes_invalidate(self) -> None:
        ws = self.ws()
        self.write_file(ws, "s.txt", "x")
        base = {
            "name": "t",
            "action": "template",
            "sources": ["s.txt"],
            "outputs": ["o.txt"],
            "params": {"template": "{MODE}|{toolchain}|{X}", "X": "1"},
            "env": {"MODE": "dev"},
        }
        eng = self.engine(ws, {"targets": [dict(base)]})
        r = eng.build()
        self.assertEqual(r.status_of("t"), TargetStatus.BUILT)

        variants = [
            ("env_changed", {**base, "env": {"MODE": "prod"}}),
            ("toolchain_changed", {**base, "env": {"MODE": "prod"}, "toolchain": "clang17"}),
            ("params_changed", {**base, "env": {"MODE": "prod"}, "toolchain": "clang17", "params": {"template": "{MODE}|{toolchain}|{X}", "X": "2"}}),
            ("action_changed", {**base, "action": "upper", "params": {}, "env": {}}),
        ]
        for reason, spec in variants:
            eng.load_manifest({"targets": [spec]})
            r = eng.build()
            self.assertEqual(r.status_of("t"), TargetStatus.BUILT, reason)
            self.assertEqual(r.reasons["t"], reason)

    def test_glob_add_and_remove_file_invalidates(self) -> None:
        ws = self.ws()
        self.write_file(ws, "src/a1.txt", "one")
        eng = self.engine(
            ws,
            {"targets": [{"name": "g", "action": "concat", "sources": ["src/*.txt"], "outputs": ["g.out"]}]},
        )
        self.assertEqual(eng.build().status_of("g"), TargetStatus.BUILT)
        self.assertEqual(eng.build().status_of("g"), TargetStatus.CACHE_HIT)

        self.write_file(ws, "src/a2.txt", "two")
        r = eng.build()
        self.assertEqual(r.status_of("g"), TargetStatus.BUILT)
        self.assertIn("two", eng.output_path("g").read_text())

        (ws / "src" / "a2.txt").unlink()
        r = eng.build()
        # inputs are byte-identical to the first build -> original cache entry is reused
        self.assertIn(r.status_of("g"), (TargetStatus.BUILT, TargetStatus.CACHE_HIT))
        self.assertEqual(eng.output_path("g").read_text(), "one")

    def test_rename_same_bytes_invalidates(self) -> None:
        ws = self.ws()
        self.write_file(ws, "old.txt", "payload")
        eng = self.engine(
            ws,
            {"targets": [{"name": "r", "action": "copy", "sources": ["*.txt"], "outputs": ["r.out"]}]},
        )
        self.assertEqual(eng.build().status_of("r"), TargetStatus.BUILT)
        (ws / "old.txt").rename(ws / "new.txt")
        r = eng.build()
        self.assertEqual(r.status_of("r"), TargetStatus.BUILT)

    def test_sandbox_env_is_declared_env_only(self) -> None:
        ws = self.ws()
        self.write_file(ws, "s.txt", "x")
        os.environ["FB_HOST_SECRET"] = "host-leak"
        self.addCleanup(os.environ.pop, "FB_HOST_SECRET", None)

        seen: dict[str, object] = {}

        def probe(ctx):
            seen["env"] = dict(ctx.env)
            (ctx.output_dir / "o.txt").write_text("ok", encoding="utf-8")

        eng = self.engine(
            ws,
            {"targets": [{"name": "e", "action": "probe", "sources": ["s.txt"], "outputs": ["o.txt"], "env": {"DECLARED": "yes"}}]},
        )
        eng.register_action("probe", probe)
        self.assertTrue(eng.build().ok)
        self.assertEqual(seen["env"], {"DECLARED": "yes"})

    def test_stale_files_removed_between_rebuilds(self) -> None:
        ws = self.ws()
        self.write_file(ws, "s.txt", "x")

        def writer(ctx):
            (ctx.output_dir / "o1.out").write_text("fresh", encoding="utf-8")
            if ctx.params.get("extra"):
                (ctx.output_dir / "stray.tmp").write_text("stale-run", encoding="utf-8")

        eng = self.engine(
            ws,
            {"targets": [{"name": "s", "action": "writer", "sources": ["s.txt"], "outputs": ["o1.out"], "params": {"extra": True}}]},
        )
        eng.register_action("writer", writer)
        eng.build()
        stray = eng.sandbox.target_output_dir("s") / "stray.tmp"
        self.assertTrue(stray.is_file())

        eng.load_manifest(
            {"targets": [{"name": "s", "action": "writer", "sources": ["s.txt"], "outputs": ["o1.out"]}]}
        )
        r = eng.build()
        self.assertEqual(r.status_of("s"), TargetStatus.BUILT)
        self.assertFalse(stray.exists(), "stale file from previous run lingered")


if __name__ == "__main__":
    unittest.main()
