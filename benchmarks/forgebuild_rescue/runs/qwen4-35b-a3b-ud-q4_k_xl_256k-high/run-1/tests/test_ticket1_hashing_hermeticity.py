"""Ticket #1 — content hashing correctness & hermetic sandbox execution."""

from __future__ import annotations

import os

from forgebuild import BuildEngine, TargetStatus

from support import ForgeTestCase


def _manifest():
    return {
        "targets": [
            {"name": "lib_a", "action": "upper", "sources": ["a.txt"], "outputs": ["a.out"]},
            {
                "name": "app",
                "action": "concat",
                "sources": ["b.txt"],
                "deps": ["lib_a"],
                "outputs": ["app.out"],
            },
        ]
    }


class TestContentHashing(ForgeTestCase):
    def test_same_second_same_length_edit_invalidates(self) -> None:
        p = self.write_file("a.txt", "v1")
        self.write_file("b.txt", "world")
        eng = BuildEngine(self.tmp, manifest=_manifest())
        r1 = eng.build()
        self.assertTrue(r1.ok)

        st = p.stat()
        p.write_text("v2", encoding="utf-8")  # same byte length
        os.utime(p, ns=(st.st_atime_ns, st.st_mtime_ns))  # identical mtime
        st2 = p.stat()
        self.assertEqual(st2.st_size, st.st_size)
        self.assertEqual(st2.st_mtime_ns, st.st_mtime_ns)

        r2 = eng.build()
        self.assertTrue(r2.ok)
        self.assertEqual(r2.status_of("lib_a"), TargetStatus.BUILT)
        self.assertEqual(r2.reasons["lib_a"], "source_changed")
        # Downstream must NOT serve a stale cache hit.
        self.assertEqual(r2.status_of("app"), TargetStatus.BUILT)
        self.assertIn("V2", eng.output_path("app").read_text(encoding="utf-8").upper())

    def test_transitive_invalidation_through_deps(self) -> None:
        self.write_file("a.txt", "v1")
        self.write_file("b.txt", "world")
        eng = BuildEngine(self.tmp, manifest=_manifest())
        eng.build()
        # Editing the *upstream* source must rebuild both levels.
        self.write_file("a.txt", "v2")
        r = eng.build()
        self.assertEqual(r.status_of("lib_a"), TargetStatus.BUILT)
        self.assertEqual(r.status_of("app"), TargetStatus.BUILT)
        self.assertEqual(r.reasons["app"], "dep_changed")
        self.assertIn("V2", eng.output_path("app").read_text(encoding="utf-8"))

    def test_env_change_invalidates(self) -> None:
        self.write_file("a.txt", "v1")
        eng = BuildEngine(
            self.tmp,
            manifest={
                "targets": [
                    {
                        "name": "t",
                        "action": "template",
                        "sources": ["a.txt"],
                        "outputs": ["t.out"],
                        "env": {"MODE": "dbg"},
                        "params": {"template": "M={MODE}"},
                    }
                ]
            },
        )
        eng.build()
        eng.load_manifest(
            {
                "targets": [
                    {
                        "name": "t",
                        "action": "template",
                        "sources": ["a.txt"],
                        "outputs": ["t.out"],
                        "env": {"MODE": "rel"},
                        "params": {"template": "M={MODE}"},
                    }
                ]
            }
        )
        r = eng.build()
        self.assertEqual(r.status_of("t"), TargetStatus.BUILT)
        self.assertEqual(r.reasons["t"], "env_changed")
        self.assertEqual(eng.output_path("t").read_text(encoding="utf-8"), "M=rel")

    def test_toolchain_and_params_and_action_changes_invalidate(self) -> None:
        self.write_file("a.txt", "v1")

        def make(toolchain: str, params: dict, action: str = "json_summary"):
            return {
                "targets": [
                    {
                        "name": "t",
                        "action": action,
                        "sources": ["a.txt"],
                        "outputs": ["t.out"],
                        "toolchain": toolchain,
                        "params": params,
                    }
                ]
            }

        eng = BuildEngine(self.tmp, manifest=make("tc1", {"k": 1}))
        eng.build()

        eng.load_manifest(make("tc2", {"k": 1}))
        r = eng.build()
        self.assertEqual(r.reasons["t"], "toolchain_changed")

        eng.load_manifest(make("tc2", {"k": 2}))
        r = eng.build()
        self.assertEqual(r.reasons["t"], "params_changed")

        eng.load_manifest(make("tc2", {"k": 2}, action="upper"))
        r = eng.build()
        self.assertEqual(r.reasons["t"], "action_changed")

    def test_rename_same_bytes_and_glob_membership_changes_invalidate(self) -> None:
        self.write_file("src/a.txt", "content")
        self.write_file("src/b.txt", "other")
        manifest = {
            "targets": [
                {"name": "g", "action": "upper", "sources": ["src/*.txt"], "outputs": ["g.out"]}
            ]
        }
        eng = BuildEngine(self.tmp, manifest=manifest)
        r = eng.build()
        self.assertEqual(r.status_of("g"), TargetStatus.BUILT)

        # Rename a.txt -> c.txt keeping identical bytes: glob membership changes.
        (self.tmp / "src" / "c.txt").write_bytes((self.tmp / "src" / "a.txt").read_bytes())
        (self.tmp / "src" / "a.txt").unlink()
        r = eng.build()
        self.assertEqual(r.status_of("g"), TargetStatus.BUILT)
        self.assertEqual(r.reasons["g"], "source_changed")

        # Literal source renamed away (same bytes elsewhere) must also rebuild.
        self.write_file("lit.txt", "same")
        eng.load_manifest(
            {"targets": [{"name": "l", "action": "copy", "sources": ["lit.txt"], "outputs": ["l.out"]}]}
        )
        eng.build()
        (self.tmp / "lit2.txt").write_bytes((self.tmp / "lit.txt").read_bytes())
        (self.tmp / "lit.txt").unlink()
        r = eng.build()
        self.assertEqual(r.status_of("l"), TargetStatus.BUILT)


class TestHermeticSandbox(ForgeTestCase):
    def test_host_env_not_leaked(self) -> None:
        self.write_file("a.txt", "x")
        captured: dict = {}

        def spy(ctx):
            captured.update(ctx.env)
            (ctx.output_dir / "s.out").write_text("ok", encoding="utf-8")

        os.environ["FORGEBUILD_LEAK_SENTINEL"] = "secret-value"
        try:
            eng = BuildEngine(
                self.tmp,
                manifest={
                    "targets": [
                        {
                            "name": "s",
                            "action": "spy",
                            "sources": ["a.txt"],
                            "outputs": ["s.out"],
                            "env": {"DECLARED": "1"},
                        }
                    ]
                },
                custom_actions={"spy": spy},
            )
            r = eng.build()
            self.assertTrue(r.ok)
            self.assertEqual(captured.get("DECLARED"), "1")
            self.assertNotIn("FORGEBUILD_LEAK_SENTINEL", captured)
            self.assertNotIn("PATH", captured)
        finally:
            os.environ.pop("FORGEBUILD_LEAK_SENTINEL", None)

    def test_stale_outputs_cleared_between_runs(self) -> None:
        self.write_file("a.txt", "v1")
        eng = BuildEngine(
            self.tmp,
            manifest={
                "targets": [
                    {"name": "t", "action": "copy", "sources": ["a.txt"], "outputs": ["t.out"]}
                ]
            },
        )
        eng.build()
        out_dir = eng.sandbox.target_output_dir("t")
        (out_dir / "stale.txt").write_text("leftover", encoding="utf-8")
        # Force a rebuild.
        self.write_file("a.txt", "v2")
        r = eng.build()
        self.assertEqual(r.status_of("t"), TargetStatus.BUILT)
        self.assertFalse((out_dir / "stale.txt").exists())
        self.assertEqual(sorted(p.name for p in out_dir.iterdir()), ["t.out"])


if __name__ == "__main__":
    import unittest as _u

    _u.main()
