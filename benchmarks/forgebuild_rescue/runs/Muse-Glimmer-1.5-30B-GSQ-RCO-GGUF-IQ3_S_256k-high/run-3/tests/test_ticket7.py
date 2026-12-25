import shutil, tempfile, unittest
from pathlib import Path
from forgebuild import BuildEngine, RemoteCache, TargetStatus

def dyn_action(ctx):
    hdr = ctx.workspace_dir / "hdr.txt"
    if hdr.is_file():
        ctx.record_dep("hdr.txt")
        content = hdr.read_text(encoding="utf-8")
    else:
        content = "no-hdr"
    (ctx.output_dir / ctx.target.outputs[0]).write_text(f"{ctx.input_files[0].read_text(encoding='utf-8')}|{content}", encoding="utf-8")

class Base(unittest.TestCase):
    def setUp(self):
        self.tmp=Path(tempfile.mkdtemp(prefix="fb7_"))
        (self.tmp/"main.txt").write_text("main")
        (self.tmp/"hdr.txt").write_text("h1")
        self.manifest={"targets":[{"name":"t","action":"dyn","sources":["main.txt"],"outputs":["o.txt"]}]}
    def tearDown(self): shutil.rmtree(self.tmp, ignore_errors=True)
    def make(self, **kw):
        eng=BuildEngine(self.tmp, manifest=self.manifest, **kw)
        eng.register_action("dyn", dyn_action)
        return eng

class TestDyndep(Base):
    def test_dyndep_change_same_length_and_delete(self):
        eng=self.make(); self.assertTrue(eng.build().ok)
        self.assertEqual(eng.build().status_of("t"), TargetStatus.CACHE_HIT)
        (self.tmp/"hdr.txt").write_text("h2")
        self.assertEqual(eng.build().status_of("t"), TargetStatus.BUILT)
        (self.tmp/"hdr.txt").unlink()
        self.assertEqual(eng.build().status_of("t"), TargetStatus.BUILT)

    def test_dyndep_persists_restart(self):
        self.make().build()
        eng2=self.make()
        (self.tmp/"hdr.txt").write_text("h9")
        self.assertEqual(eng2.build().status_of("t"), TargetStatus.BUILT)

    def test_old_dyndep_not_trigger(self):
        # action records hdr only if params use_hdr truthy
        def act(ctx):
            if ctx.params.get("use_hdr"):
                ctx.record_dep("hdr.txt")
            (ctx.output_dir/ctx.target.outputs[0]).write_text(ctx.input_files[0].read_text(encoding="utf-8"), encoding="utf-8")
        man={"targets":[{"name":"t","action":"dyn2","sources":["main.txt"],"outputs":["o.txt"],"params":{"use_hdr":True}}]}
        eng=BuildEngine(self.tmp, manifest=man); eng.register_action("dyn2", act); eng.build()
        man["targets"][0]["params"]={"use_hdr":False}
        eng.load_manifest(man); eng.build()  # rebuild, now no dyndep
        (self.tmp/"hdr.txt").write_text("changed!")
        self.assertEqual(eng.build().status_of("t"), TargetStatus.CACHE_HIT)

    def test_remote_hit_preserves_dyndep(self):
        rc=RemoteCache(self.tmp/"remote")
        self.make(remote_cache=rc).build(push_remote=True)
        eng2=self.make(cache_dir=self.tmp/"cas2", build_dir=self.tmp/"out2", remote_cache=rc)
        self.assertEqual(eng2.build().status_of("t"), TargetStatus.REMOTE_HIT)
        (self.tmp/"hdr.txt").write_text("hX")
        self.assertEqual(eng2.build().status_of("t"), TargetStatus.BUILT)

if __name__=="__main__": unittest.main()
