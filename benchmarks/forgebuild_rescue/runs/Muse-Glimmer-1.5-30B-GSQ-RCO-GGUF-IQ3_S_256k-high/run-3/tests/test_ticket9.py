import shutil, tempfile, threading, unittest
from pathlib import Path
from forgebuild import BuildEngine, TargetStatus

class Base(unittest.TestCase):
    def setUp(self):
        self.tmp=Path(tempfile.mkdtemp(prefix="fb9_"))
        (self.tmp/"a.txt").write_text("A"); (self.tmp/"b.txt").write_text("B")
        self.manifest={"targets":[
            {"name":"lib","action":"upper","sources":["a.txt"],"outputs":["l.out"]},
            {"name":"app","action":"concat","sources":["b.txt"],"deps":["lib"],"outputs":["a.out"]},
            {"name":"other","action":"copy","sources":["b.txt"],"outputs":["o.out"]},
        ]}
    def tearDown(self): shutil.rmtree(self.tmp, ignore_errors=True)

class TestWatch(Base):
    def test_plan_affected(self):
        eng=BuildEngine(self.tmp, manifest=self.manifest); eng.build()
        self.assertEqual(eng.plan_affected(["a.txt"]), ["lib","app"])
        self.assertEqual(eng.plan_affected(["b.txt"]), ["app","other"])
        self.assertEqual(eng.plan_affected(["unknown.txt"]), [])
        self.assertEqual(eng.plan_affected([]), [])

    def test_build_affected_only(self):
        eng=BuildEngine(self.tmp, manifest=self.manifest); eng.build()
        (self.tmp/"a.txt").write_text("A2")
        r=eng.build_affected(["a.txt"])
        self.assertTrue(r.ok)
        self.assertEqual(set(r.outcomes), {"lib","app"})
        self.assertEqual(r.status_of("lib"), TargetStatus.BUILT)
        self.assertEqual(r.status_of("app"), TargetStatus.BUILT)
        # empty affected
        r2=eng.build_affected(["nope.txt"])
        self.assertTrue(r2.ok); self.assertEqual(r2.outcomes, {})

    def test_plan_affected_glob(self):
        (self.tmp/"src").mkdir(); (self.tmp/"src"/"x.txt").write_text("x")
        man={"targets":[{"name":"g","action":"copy","sources":["src/*.txt"],"outputs":["g.out"]}]}
        eng=BuildEngine(self.tmp, manifest=man); eng.build()
        self.assertEqual(eng.plan_affected(["src/x.txt"]), ["g"])

class TestMultiEngine(Base):
    def test_sequential_interleaved_shared_cas(self):
        (self.tmp/"a.txt").write_text("A"); (self.tmp/"b.txt").write_text("B")
        man1={"targets":[{"name":"t1","action":"upper","sources":["a.txt"],"outputs":["1.out"]}]}
        man2={"targets":[{"name":"t2","action":"upper","sources":["b.txt"],"outputs":["2.out"]}]}
        e1=BuildEngine(self.tmp, manifest=man1); e1.build()
        e2=BuildEngine(self.tmp, manifest=man2); e2.build()
        # e1 rebuilds t1 should hit (its entry preserved) and e2 t2 hit
        self.assertEqual(e1.build().status_of("t1"), TargetStatus.CACHE_HIT)
        self.assertEqual(e2.build().status_of("t2"), TargetStatus.CACHE_HIT)
        # e1 now building t2 (new manifest) should hit e2's entry
        e1.load_manifest(man2)
        self.assertEqual(e1.build().status_of("t2"), TargetStatus.CACHE_HIT)

    def test_concurrent_threads_shared_cas(self):
        (self.tmp/"a.txt").write_text("A"); (self.tmp/"b.txt").write_text("B")
        man1={"targets":[{"name":"t1","action":"upper","sources":["a.txt"],"outputs":["1.out"]}]}
        man2={"targets":[{"name":"t2","action":"upper","sources":["b.txt"],"outputs":["2.out"]}]}
        e1=BuildEngine(self.tmp, manifest=man1); e2=BuildEngine(self.tmp, manifest=man2)
        # separate build dirs to avoid output races, shared cache_dir
        e1.build_dir=self.tmp/"out1"; e2.build_dir=self.tmp/"out2"
        # rebuild sandbox with new build_dir
        from forgebuild.sandbox import SandboxRunner
        e1.sandbox=SandboxRunner(self.tmp, e1.build_dir); e2.sandbox=SandboxRunner(self.tmp, e2.build_dir)
        threads=[threading.Thread(target=e1.build), threading.Thread(target=e2.build)]
        for t in threads: t.start()
        for t in threads: t.join(10)
        self.assertTrue(all(not t.is_alive() for t in threads))
        # both entries present: fresh engines hit
        self.assertEqual(BuildEngine(self.tmp, manifest=man1, build_dir=self.tmp/"out1").build().status_of("t1"), TargetStatus.CACHE_HIT)
        self.assertEqual(BuildEngine(self.tmp, manifest=man2, build_dir=self.tmp/"out2").build().status_of("t2"), TargetStatus.CACHE_HIT)

if __name__=="__main__": unittest.main()
