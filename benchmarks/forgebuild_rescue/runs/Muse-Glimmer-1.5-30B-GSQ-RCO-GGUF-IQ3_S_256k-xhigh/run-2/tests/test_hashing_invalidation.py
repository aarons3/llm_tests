from __future__ import annotations

import os
from pathlib import Path

from forgebuild import BuildEngine, TargetStatus
from helpers import TempWorkspace


def _manifest(targets):
    return {"targets": targets}


class TestHashingInvalidation(TempWorkspace):
    def test_same_second_same_length_edit_invalidates(self):
        self.write("a.txt", "v1")
        eng = BuildEngine(self.tmp, manifest=_manifest([
            {"name": "t", "action": "upper", "sources": ["a.txt"], "outputs": ["t.out"]},
        ]))
        self.assertEqual(eng.build().status_of("t"), TargetStatus.BUILT)
        st = (self.tmp / "a.txt").stat()
        self.write("a.txt", "v2")  # same length
        # Restore the exact original mtime (same second, even same ns).
        os.utime(self.tmp / "a.txt", ns=(st.st_atime_ns, st.st_mtime_ns))
        self.assertEqual(eng.build().status_of("t"), TargetStatus.BUILT)
        self.assertEqual(eng.output_path("t").read_text(encoding="utf-8"), "V2")

    def test_transitive_invalidation(self):
        self.write("lib.txt", "hello")
        self.write("app.txt", "world")
        eng = BuildEngine(self.tmp, manifest=_manifest([
            {"name": "lib", "action": "upper", "sources": ["lib.txt"], "outputs": ["lib.out"]},
            {"name": "app", "action": "concat", "sources": ["app.txt"], "deps": ["lib"], "outputs": ["app.out"]},
        ]))
        eng.build()
        self.write("lib.txt", "HELLO2")
        r = eng.build()
        self.assertEqual(r.status_of("lib"), TargetStatus.BUILT)
        self.assertEqual(r.status_of("app"), TargetStatus.BUILT)
        self.assertIn("HELLO2", eng.output_path("app").read_text(encoding="utf-8"))

    def test_env_toolchain_action_params_invalidate(self):
        self.write("a.txt", "x")
        base = {"name": "t", "action": "json_summary", "sources": ["a.txt"], "outputs": ["t.out"]}
        eng = BuildEngine(self.tmp, manifest=_manifest([dict(base)]))
        self.assertEqual(eng.build().status_of("t"), TargetStatus.BUILT)

        for changed in (
            dict(base, env={"MODE": "dbg"}),
            dict(base, toolchain="clang16"),
            dict(base, params={"extra": 1}),
            dict(base, action="upper"),
        ):
            eng2 = BuildEngine(self.tmp, manifest=_manifest([changed]))
            self.assertEqual(eng2.build().status_of("t"), TargetStatus.BUILT,
                             f"expected rebuild for {changed}")

    def test_renamed_file_same_bytes_invalidates(self):
        self.write("a.txt", "same")
        self.write("b.txt", "same")
        eng = BuildEngine(self.tmp, manifest=_manifest([
            {"name": "t", "action": "upper", "sources": ["a.txt"], "outputs": ["t.out"]},
        ]))
        eng.build()
        eng2 = BuildEngine(self.tmp, manifest=_manifest([
            {"name": "t", "action": "upper", "sources": ["b.txt"], "outputs": ["t.out"]},
        ]))
        self.assertEqual(eng2.build().status_of("t"), TargetStatus.BUILT)

    def test_glob_add_and_remove_invalidates(self):
        self.write("src/one.txt", "one")
        eng = BuildEngine(self.tmp, manifest=_manifest([
            {"name": "t", "action": "concat", "sources": ["src/*.txt"], "outputs": ["t.out"]},
        ]))
        eng.build()
        self.write("src/two.txt", "two")
        self.assertEqual(eng.build().status_of("t"), TargetStatus.BUILT)
        self.assertIn("two", eng.output_path("t").read_text(encoding="utf-8"))
        (self.tmp / "src/two.txt").unlink()
        # Returning to the exact earlier state is a legitimate cache hit,
        # and must restore the earlier (one-file) output.
        self.assertEqual(eng.build().status_of("t"), TargetStatus.CACHE_HIT)
        self.assertNotIn("two", eng.output_path("t").read_text(encoding="utf-8"))

    def test_deleted_source_rebuilds(self):
        self.write("a.txt", "x")
        eng = BuildEngine(self.tmp, manifest=_manifest([
            {"name": "t", "action": "upper", "sources": ["a.txt"], "outputs": ["t.out"]},
        ]))
        eng.build()
        (self.tmp / "a.txt").unlink()
        # Action will fail on missing input; key must not be a stale hit.
        r = eng.build()
        self.assertNotEqual(r.status_of("t"), TargetStatus.CACHE_HIT)

    def test_hermetic_env_no_os_environ_leak(self):
        self.write("a.txt", "x")
        old = os.environ.get("FB_LEAKED")
        os.environ["FB_LEAKED"] = "secret"
        try:
            def handler(ctx):
                (ctx.output_dir / "t.out").write_text(
                    "LEAKED" if "FB_LEAKED" in ctx.env else "clean", encoding="utf-8")
            eng = BuildEngine(self.tmp, manifest=_manifest([
                {"name": "t", "action": "probe", "sources": ["a.txt"], "outputs": ["t.out"],
                 "env": {"DECLARED": "yes"}},
            ]))
            eng.register_action("probe", handler)
            eng.build()
            self.assertEqual(eng.output_path("t").read_text(encoding="utf-8"), "clean")
        finally:
            if old is None:
                os.environ.pop("FB_LEAKED", None)
            else:
                os.environ["FB_LEAKED"] = old

    def test_stale_files_removed_on_rebuild(self):
        self.write("a.txt", "first")
        calls = {"n": 0}
        def handler(ctx):
            calls["n"] += 1
            (ctx.output_dir / "t.out").write_text(ctx.input_files[0].read_text(encoding="utf-8"), encoding="utf-8")
            if calls["n"] == 1:
                (ctx.output_dir / "stray.txt").write_text("stale", encoding="utf-8")
        eng = BuildEngine(self.tmp, manifest=_manifest([
            {"name": "t", "action": "maybe_stray", "sources": ["a.txt"], "outputs": ["t.out"]},
        ]))
        eng.register_action("maybe_stray", handler)
        eng.build()
        self.assertTrue((eng.sandbox.target_output_dir("t") / "stray.txt").exists())
        self.write("a.txt", "second")
        eng.build()
        self.assertFalse((eng.sandbox.target_output_dir("t") / "stray.txt").exists())
