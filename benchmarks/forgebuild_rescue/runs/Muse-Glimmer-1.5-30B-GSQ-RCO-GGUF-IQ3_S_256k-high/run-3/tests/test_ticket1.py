import os, shutil, tempfile, threading, time, unittest
from pathlib import Path
from forgebuild import BuildEngine, TargetStatus

class Base(unittest.TestCase):
    def setUp(self):
        self.tmp = Path(tempfile.mkdtemp(prefix="fb1_"))
    def tearDown(self):
        shutil.rmtree(self.tmp, ignore_errors=True)
    def write(self, name, content):
        p = self.tmp / name; p.parent.mkdir(parents=True, exist_ok=True); p.write_text(content, encoding="utf-8"); return p

class TestHermetic(Base):
    def test_same_second_same_length_edit(self):
        self.write("a.txt", "v1")
        eng = BuildEngine(self.tmp, manifest={"targets":[{"name":"t","action":"upper","sources":["a.txt"],"outputs":["o.txt"]}]})
        self.assertTrue(eng.build().ok)
        p = self.tmp/"a.txt"; p.write_text("v2", encoding="utf-8"); os.utime(p, (p.stat().st_mtime, p.stat().st_mtime))
        r = eng.build()
        self.assertEqual(r.status_of("t"), TargetStatus.BUILT)
        self.assertEqual(eng.output_path("t").read_text(), "V2")

    def test_transitive_invalidation(self):
        self.write("a.txt","v1"); self.write("b.txt","B")
        man={"targets":[{"name":"lib","action":"upper","sources":["a.txt"],"outputs":["l.out"]},{"name":"app","action":"concat","sources":["b.txt"],"deps":["lib"],"outputs":["a.out"]}]}
        eng=BuildEngine(self.tmp, manifest=man); eng.build()
        self.write("a.txt","v2")
        r=eng.build()
        self.assertEqual(r.status_of("lib"), TargetStatus.BUILT)
        self.assertEqual(r.status_of("app"), TargetStatus.BUILT)
        self.assertIn("V2", eng.output_path("app").read_text())

    def test_env_toolchain_action_params_invalidate(self):
        self.write("a.txt","x")
        base={"targets":[{"name":"t","action":"json_summary","sources":["a.txt"],"outputs":["o.json"],"env":{"K":"1"},"params":{}}]}
        eng=BuildEngine(self.tmp, manifest=base); eng.build()
        for changed in [
            {"targets":[{"name":"t","action":"json_summary","sources":["a.txt"],"outputs":["o.json"],"env":{"K":"2"},"params":{}}]},
            {"targets":[{"name":"t","action":"json_summary","sources":["a.txt"],"outputs":["o.json"],"env":{"K":"1"},"params":{},"toolchain":"gcc9"}]},
            {"targets":[{"name":"t","action":"json_summary","sources":["a.txt"],"outputs":["o.json"],"env":{"K":"1"},"params":{"extra":1}}]},
            {"targets":[{"name":"t","action":"copy","sources":["a.txt"],"outputs":["o.json"],"env":{"K":"1"},"params":{}}]},
        ]:
            eng.load_manifest(changed)
            r=eng.build()
            self.assertEqual(r.status_of("t"), TargetStatus.BUILT, changed)

    def test_rename_and_glob_add_remove(self):
        self.write("src/a.txt","A"); self.write("src/b.txt","B")
        man={"targets":[{"name":"t","action":"concat","sources":["src/*.txt"],"outputs":["o.txt"]}]}
        eng=BuildEngine(self.tmp, manifest=man); eng.build()
        self.write("src/c.txt","C")
        self.assertEqual(eng.build().status_of("t"), TargetStatus.BUILT)
        (self.tmp/"src"/"c.txt").unlink()
        r=eng.build()
        self.assertTrue(r.ok)
        self.assertNotIn("C", eng.output_path("t").read_text())  # restored original set
        # rename same content: a.txt -> d.txt, glob set changes
        (self.tmp/"src"/"a.txt").rename(self.tmp/"src"/"d.txt")
        self.assertEqual(eng.build().status_of("t"), TargetStatus.BUILT)

    def test_no_env_leak_and_stale_files_cleaned(self):
        os.environ["FORGE_LEAK"]="secret"
        try:
            self.write("a.txt","hi")
            eng=BuildEngine(self.tmp, manifest={"targets":[{"name":"t","action":"json_summary","sources":["a.txt"],"outputs":["o.json"],"env":{"ONLY":"yes"}}]})
            eng.build()
            import json
            data=json.loads(eng.output_path("t").read_text())
            self.assertEqual(data["env"], {"ONLY":"yes"})
            self.assertNotIn("FORGE_LEAK", data["env"])
        finally:
            os.environ.pop("FORGE_LEAK", None)
        # stale file: custom action writes stray on first, not on second
        calls={"n":0}
        def act(ctx):
            calls["n"]+=1
            (ctx.output_dir/"o.txt").write_text(ctx.input_files[0].read_text(), encoding="utf-8")
            if calls["n"]==1:
                (ctx.output_dir/"stray.txt").write_text("stale", encoding="utf-8")
        eng2=BuildEngine(self.tmp, manifest={"targets":[{"name":"s","action":"my","sources":["a.txt"],"outputs":["o.txt"]}]})
        eng2.register_action("my", act); eng2.build()
        self.assertTrue((eng2.output_path("s").parent/"stray.txt").exists())
        self.write("a.txt","changed")
        eng2.build()
        self.assertFalse((eng2.output_path("s").parent/"stray.txt").exists())

if __name__=="__main__": unittest.main()
