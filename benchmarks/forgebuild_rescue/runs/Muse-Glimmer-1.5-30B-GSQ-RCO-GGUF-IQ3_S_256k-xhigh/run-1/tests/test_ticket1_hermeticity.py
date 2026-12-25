import os
import shutil
import tempfile
import unittest
from pathlib import Path

from forgebuild import BuildEngine, TargetStatus


class Ticket1(unittest.TestCase):
    def setUp(self):
        self.tmp = Path(tempfile.mkdtemp(prefix="fb_t1_"))

    def tearDown(self):
        shutil.rmtree(self.tmp, ignore_errors=True)

    def test_same_second_same_length_edit_rebuilds(self):
        (self.tmp / "a.txt").write_text("v1", encoding="utf-8")
        eng = BuildEngine(self.tmp, manifest={"targets": [
            {"name": "t", "action": "copy", "sources": ["a.txt"], "outputs": ["out.txt"]}]})
        self.assertEqual(eng.build().status_of("t"), TargetStatus.BUILT)
        # Same length, no sleep: mtime/size unchanged in practice
        (self.tmp / "a.txt").write_text("v2", encoding="utf-8")
        r = eng.build()
        self.assertEqual(r.status_of("t"), TargetStatus.BUILT)
        self.assertEqual(r.reasons["t"], "source_changed")
        self.assertEqual(eng.output_path("t").read_text(encoding="utf-8"), "v2")

    def test_transitive_invalidation(self):
        (self.tmp / "a.txt").write_text("hello", encoding="utf-8")
        (self.tmp / "b.txt").write_text("world", encoding="utf-8")
        manifest = {"targets": [
            {"name": "lib", "action": "upper", "sources": ["a.txt"], "outputs": ["a.out"]},
            {"name": "app", "action": "concat", "sources": ["b.txt"], "deps": ["lib"], "outputs": ["app.out"]},
        ]}
        eng = BuildEngine(self.tmp, manifest=manifest)
        eng.build()
        (self.tmp / "a.txt").write_text("bye!", encoding="utf-8")
        r = eng.build()
        self.assertEqual(r.status_of("lib"), TargetStatus.BUILT)
        self.assertEqual(r.status_of("app"), TargetStatus.BUILT)
        self.assertEqual(r.reasons["app"], "dep_changed")
        self.assertEqual(eng.output_path("app").read_text(encoding="utf-8"), "world\nBYE!")

    def test_env_toolchain_action_params_invalidate(self):
        (self.tmp / "a.txt").write_text("hi", encoding="utf-8")
        base = {"targets": [{"name": "t", "action": "json_summary", "sources": ["a.txt"], "outputs": ["out"],
                             "env": {"X": "1"}, "toolchain": "tc1", "params": {"k": 1}}]}
        eng = BuildEngine(self.tmp, manifest=base)
        eng.build()
        # env
        m = {"targets": [{"name": "t", "action": "json_summary", "sources": ["a.txt"], "outputs": ["out"],
                          "env": {"X": "2"}, "toolchain": "tc1", "params": {"k": 1}}]}
        eng.load_manifest(m)
        r = eng.build()
        self.assertEqual(r.status_of("t"), TargetStatus.BUILT)
        self.assertEqual(r.reasons["t"], "env_changed")
        # toolchain
        m["targets"][0]["env"] = {"X": "2"}
        m["targets"][0]["toolchain"] = "tc2"
        eng.load_manifest(m)
        self.assertEqual(eng.build().reasons["t"], "toolchain_changed")
        # params
        m["targets"][0]["params"] = {"k": 2}
        eng.load_manifest(m)
        self.assertEqual(eng.build().status_of("t"), TargetStatus.BUILT)
        # action
        m["targets"][0]["action"] = "upper"
        eng.load_manifest(m)
        self.assertEqual(eng.build().reasons["t"], "action_changed")

    def test_rename_and_glob_add_remove(self):
        (self.tmp / "src").mkdir()
        (self.tmp / "src" / "a.txt").write_text("a", encoding="utf-8")
        eng = BuildEngine(self.tmp, manifest={"targets": [
            {"name": "t", "action": "concat", "sources": ["src/*.txt"], "outputs": ["out"]}]})
        eng.build()
        (self.tmp / "src" / "b.txt").write_text("b", encoding="utf-8")
        r = eng.build()
        self.assertEqual(r.status_of("t"), TargetStatus.BUILT)
        self.assertEqual(eng.output_path("t").read_text(encoding="utf-8"), "a\nb")
        (self.tmp / "src" / "b.txt").unlink()
        # Reverting to original content is a legitimate cache hit (content-addressed)
        self.assertEqual(eng.build().status_of("t"), TargetStatus.CACHE_HIT)
        # Rename a file keeping same bytes, manifest follows
        (self.tmp / "src" / "a.txt").rename(self.tmp / "src" / "renamed.txt")
        eng.load_manifest({"targets": [
            {"name": "t", "action": "concat", "sources": ["src/renamed.txt"], "outputs": ["out"]}]})
        self.assertEqual(eng.build().status_of("t"), TargetStatus.BUILT)

    def test_sandbox_env_is_hermetic(self):
        old = os.environ.get("FB_LEAKED")
        os.environ["FB_LEAKED"] = "should-not-leak"
        try:
            (self.tmp / "a.txt").write_text("x", encoding="utf-8")
            seen = {}

            def act(ctx):
                seen["env"] = dict(ctx.env)
                (ctx.output_dir / "out.txt").write_text("ok", encoding="utf-8")

            eng = BuildEngine(self.tmp, manifest={"targets": [
                {"name": "t", "action": "my", "sources": ["a.txt"], "outputs": ["out.txt"], "env": {"MY": "1"}}]})
            eng.register_action("my", act)
            eng.build()
            self.assertEqual(seen["env"], {"MY": "1"})
            self.assertNotIn("FB_LEAKED", seen["env"])
        finally:
            if old is None:
                os.environ.pop("FB_LEAKED", None)
            else:
                os.environ["FB_LEAKED"] = old

    def test_stale_files_removed_on_rebuild(self):
        (self.tmp / "a.txt").write_text("v1", encoding="utf-8")

        def act(ctx):
            (ctx.output_dir / "out.txt").write_text(ctx.input_files[0].read_text(encoding="utf-8"), encoding="utf-8")
            if ctx.input_files[0].read_text(encoding="utf-8") == "v1":
                (ctx.output_dir / "extra.txt").write_text("stale", encoding="utf-8")

        eng = BuildEngine(self.tmp, manifest={"targets": [
            {"name": "t", "action": "my", "sources": ["a.txt"], "outputs": ["out.txt"]}]})
        eng.register_action("my", act)
        eng.build()
        self.assertTrue((self.tmp / ".forge" / "out" / "t" / "extra.txt").exists())
        (self.tmp / "a.txt").write_text("v2", encoding="utf-8")
        eng.build()
        self.assertFalse((self.tmp / ".forge" / "out" / "t" / "extra.txt").exists())
        self.assertEqual(eng.output_path("t").read_text(encoding="utf-8"), "v2")


if __name__ == "__main__":
    unittest.main()
