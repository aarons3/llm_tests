import shutil, tempfile, threading, unittest
from pathlib import Path
from forgebuild import BuildEngine, TargetStatus


class Base(unittest.TestCase):
    def setUp(self):
        self.tmp = Path(tempfile.mkdtemp(prefix="fb_watch_"))
    def tearDown(self):
        shutil.rmtree(self.tmp, ignore_errors=True)
    def write(self, n, t):
        p = self.tmp / n; p.parent.mkdir(parents=True, exist_ok=True); p.write_text(t, encoding="utf-8")


class TestWatch(Base):
    def test_plan_affected_direct_transitive_glob(self):
        self.write("a.txt", "a"); self.write("src/x.txt", "x"); self.write("c.txt", "c")
        man = {"targets":[
            {"name":"A","action":"upper","sources":["a.txt"],"outputs":["A.out"]},
            {"name":"B","action":"upper","sources":["src/*.txt"],"deps":["A"],"outputs":["B.out"]},
            {"name":"C","action":"upper","sources":["c.txt"],"outputs":["C.out"]},
        ]}
        eng = BuildEngine(self.tmp, manifest=man); eng.build()
        self.assertEqual(eng.plan_affected(["a.txt"]), ["A", "B"])
        self.assertEqual(eng.plan_affected(["src/x.txt"]), ["B"])
        self.assertEqual(eng.plan_affected(["c.txt"]), ["C"])
        self.assertEqual(eng.plan_affected(["nope.txt"]), [])

    def test_build_affected_only(self):
        self.write("a.txt", "a"); self.write("b.txt", "b"); self.write("c.txt", "c")
        man = {"targets":[
            {"name":"A","action":"upper","sources":["a.txt"],"outputs":["A.out"]},
            {"name":"B","action":"upper","sources":["b.txt"],"deps":["A"],"outputs":["B.out"]},
            {"name":"C","action":"upper","sources":["c.txt"],"outputs":["C.out"]},
        ]}
        eng = BuildEngine(self.tmp, manifest=man); eng.build()
        self.write("a.txt", "a2")
        r = eng.build_affected(["a.txt"])
        self.assertEqual(set(r.outcomes), {"A", "B"})
        self.assertTrue(r.ok)
        r2 = eng.build_affected(["unknown.txt"])
        self.assertTrue(r2.ok); self.assertEqual(r2.outcomes, {})


class TestMultiEngine(Base):
    def test_sequential_interleaved(self):
        self.write("a.txt", "hello"); self.write("b.txt", "world")
        man = {"targets":[
            {"name":"lib","action":"upper","sources":["a.txt"],"outputs":["a.out"]},
            {"name":"app","action":"concat","sources":["b.txt"],"deps":["lib"],"outputs":["app.out"]},
        ]}
        e1 = BuildEngine(self.tmp, manifest=man)
        e2 = BuildEngine(self.tmp, manifest=man)
        e1.build(targets=["lib"])
        r = e2.build()
        self.assertEqual(r.status_of("lib"), TargetStatus.CACHE_HIT)
        self.assertEqual(r.status_of("app"), TargetStatus.BUILT)
        self.assertEqual(len(e1.cas.all_actions()), 2)
        self.assertEqual(len(e2.cas.all_actions()), 2)

    def test_concurrent_threads_shared_cas(self):
        for i in range(20): self.write(f"f{i}.txt", f"x{i}")
        man = {"targets":[{"name":f"t{i}","action":"upper","sources":[f"f{i}.txt"],"outputs":[f"o{i}"]} for i in range(20)]}
        e1 = BuildEngine(self.tmp, manifest=man)
        e2 = BuildEngine(self.tmp, manifest=man, build_dir=self.tmp / "out2")
        def run(eng, name): eng.build(targets=[name])
        threads = [threading.Thread(target=run, args=(e1, f"t{i}")) for i in range(10)]
        threads += [threading.Thread(target=run, args=(e2, f"t{i+10}")) for i in range(10)]
        for t in threads: t.start()
        for t in threads: t.join()
        self.assertEqual(len(e1.cas.all_actions()), 20)
        self.assertEqual(len(e2.cas.all_actions()), 20)
        fresh = BuildEngine(self.tmp, manifest=man)
        self.assertTrue(all(v.status == TargetStatus.CACHE_HIT for v in fresh.build().outcomes.values()))


if __name__ == "__main__":
    unittest.main()
