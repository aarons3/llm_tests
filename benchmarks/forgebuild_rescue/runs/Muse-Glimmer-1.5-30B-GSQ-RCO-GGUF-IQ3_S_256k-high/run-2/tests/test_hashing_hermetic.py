import os, shutil, tempfile, unittest
from pathlib import Path
from forgebuild import BuildEngine, TargetStatus


class Base(unittest.TestCase):
    def setUp(self):
        self.tmp = Path(tempfile.mkdtemp(prefix="fb_hash_"))
    def tearDown(self):
        shutil.rmtree(self.tmp, ignore_errors=True)
    def write(self, name, text):
        p = self.tmp / name; p.parent.mkdir(parents=True, exist_ok=True); p.write_text(text, encoding="utf-8"); return p


class TestHashing(Base):
    def test_same_second_same_length_edit(self):
        self.write("a.txt", "v1")
        eng = BuildEngine(self.tmp, manifest={"targets":[{"name":"t","action":"upper","sources":["a.txt"],"outputs":["t.out"]}]})
        self.assertEqual(eng.build().status_of("t"), TargetStatus.BUILT)
        p = self.tmp / "a.txt"; p.write_text("v2", encoding="utf-8"); os.utime(p, (0, 0))
        r = eng.build()
        self.assertEqual(r.status_of("t"), TargetStatus.BUILT)
        self.assertEqual(eng.output_path("t").read_text(encoding="utf-8"), "V2")

    def test_transitive_invalidation(self):
        self.write("a.txt", "hello"); self.write("b.txt", "world")
        man = {"targets":[
            {"name":"lib","action":"upper","sources":["a.txt"],"outputs":["a.out"]},
            {"name":"app","action":"concat","sources":["b.txt"],"deps":["lib"],"outputs":["app.out"]}]}
        eng = BuildEngine(self.tmp, manifest=man); eng.build()
        self.write("a.txt", "HELLO2")
        r = eng.build()
        self.assertEqual(r.status_of("lib"), TargetStatus.BUILT)
        self.assertEqual(r.status_of("app"), TargetStatus.BUILT)
        self.assertIn("HELLO2", eng.output_path("app").read_text(encoding="utf-8"))

    def test_env_toolchain_action_params_invalidate(self):
        self.write("a.txt", "hi")
        base = {"targets":[{"name":"t","action":"json_summary","sources":["a.txt"],"outputs":["t.json"],"env":{"X":"1"},"toolchain":"tc1","params":{"p":"1"}}]}
        eng = BuildEngine(self.tmp, manifest=base); eng.build()
        self.assertEqual(eng.build().status_of("t"), TargetStatus.CACHE_HIT)
        for change in [{"env":{"X":"2"}}, {"toolchain":"tc2"}, {"action":"upper"}, {"params":{"p":"2"}}]:
            m = {"targets":[dict(base["targets"][0], **change)]}
            if change.get("action") == "upper":
                m["targets"][0]["outputs"] = ["t.out"]
            eng.load_manifest(m)
            self.assertEqual(eng.build().status_of("t"), TargetStatus.BUILT, change)
            # restore for next iteration
            eng.load_manifest(base)

    def test_glob_add_remove_and_rename(self):
        self.write("src/one.txt", "one"); self.write("src/two.txt", "two")
        man = {"targets":[{"name":"t","action":"concat","sources":["src/*.txt"],"outputs":["t.out"]}]}
        eng = BuildEngine(self.tmp, manifest=man); eng.build()
        self.write("src/three.txt", "three")
        self.assertEqual(eng.build().status_of("t"), TargetStatus.BUILT)
        (self.tmp / "src" / "three.txt").unlink()
        # Inputs revert to the first build's exact state -> legitimate CACHE_HIT
        self.assertEqual(eng.build().status_of("t"), TargetStatus.CACHE_HIT)
        # Rename with same bytes: change pattern to explicit file
        man2 = {"targets":[{"name":"t","action":"concat","sources":["src/one.txt"],"outputs":["t.out"]}]}
        eng.load_manifest(man2)
        self.assertEqual(eng.build().status_of("t"), TargetStatus.BUILT)

    def test_hermetic_env_and_stale_files(self):
        self.write("a.txt", "hi")
        os.environ["FB_LEAKED"] = "secret"
        try:
            def handler(ctx):
                # Only declared env should be visible; write stale marker on first call via flag file
                (ctx.output_dir / "t.out").write_text(ctx.env.get("X", "none"), encoding="utf-8")
                if (ctx.workspace_dir / "first").exists():
                    (ctx.output_dir / "stale.txt").write_text("stale", encoding="utf-8")
            eng = BuildEngine(self.tmp, manifest={"targets":[{"name":"t","action":"mine","sources":["a.txt"],"outputs":["t.out"],"env":{"X":"declared"}}]})
            eng.register_action("mine", handler)
            (self.tmp / "first").write_text("1", encoding="utf-8")
            eng.build()
            self.assertTrue((eng.sandbox.target_output_dir("t") / "stale.txt").exists())
            (self.tmp / "first").unlink()
            # Force rebuild via source change; stale file must be gone
            self.write("a.txt", "hi2")
            eng.build()
            self.assertFalse((eng.sandbox.target_output_dir("t") / "stale.txt").exists())
            self.assertEqual(eng.output_path("t").read_text(encoding="utf-8"), "declared")
        finally:
            os.environ.pop("FB_LEAKED", None)
        # json_summary must not leak host env
        eng2 = BuildEngine(self.tmp, manifest={"targets":[{"name":"j","action":"json_summary","sources":["a.txt"],"outputs":["j.json"],"env":{"ONLY":"yes"}}]})
        eng2.build()
        import json
        data = json.loads(eng2.output_path("j").read_text(encoding="utf-8"))
        self.assertEqual(data["env"], {"ONLY": "yes"})


if __name__ == "__main__":
    unittest.main()
