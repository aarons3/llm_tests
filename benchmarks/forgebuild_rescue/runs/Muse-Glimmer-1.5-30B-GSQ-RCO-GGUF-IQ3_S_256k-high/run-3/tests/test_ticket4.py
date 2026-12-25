import shutil, tempfile, time, unittest
from pathlib import Path
from forgebuild import BuildEngine, GraphError, TargetStatus

class Base(unittest.TestCase):
    def setUp(self): self.tmp=Path(tempfile.mkdtemp(prefix="fb4_"))
    def tearDown(self): shutil.rmtree(self.tmp, ignore_errors=True)

class TestDeepAndScale(Base):
    def test_chain_1200(self):
        (self.tmp/"in.txt").write_text("x")
        targets=[{"name":"t0","action":"copy","sources":["in.txt"],"outputs":["t0.out"]}]
        for i in range(1,1200):
            targets.append({"name":f"t{i}","action":"copy","sources":[],"deps":[f"t{i-1}"],"outputs":[f"t{i}.out"]})
        eng=BuildEngine(self.tmp, manifest={"targets":targets})
        r=eng.build()
        self.assertTrue(r.ok)
        self.assertEqual(len(r.outcomes), 1200)

    def test_cycle_raises_graph_error(self):
        with self.assertRaises(GraphError) as cm:
            BuildEngine(self.tmp, manifest={"targets":[
                {"name":"a","action":"copy","sources":[],"deps":["b"],"outputs":["a.out"]},
                {"name":"b","action":"copy","sources":[],"deps":["a"],"outputs":["b.out"]},
            ]})
        self.assertIn("cycle", str(cm.exception).lower())

    def test_warm_2000_fast(self):
        for i in range(2000):
            (self.tmp/f"f{i}.txt").write_text(f"data{i}")
        targets=[{"name":f"t{i}","action":"copy","sources":[f"f{i}.txt"],"outputs":[f"t{i}.out"]} for i in range(2000)]
        eng=BuildEngine(self.tmp, manifest={"targets":targets})
        self.assertTrue(eng.build().ok)
        start=time.perf_counter(); r=eng.build(); elapsed=time.perf_counter()-start
        self.assertTrue(r.ok)
        self.assertTrue(all(v.status==TargetStatus.CACHE_HIT for v in r.outcomes.values()))
        self.assertLess(elapsed, 10.0, f"warm rebuild too slow: {elapsed}")

    def test_diamond_chain_20_levels(self):
        (self.tmp/"in.txt").write_text("x")
        targets=[{"name":"L0a","action":"copy","sources":["in.txt"],"outputs":["L0a.out"]},
                 {"name":"L0b","action":"copy","sources":["in.txt"],"outputs":["L0b.out"]}]
        for lvl in range(1,20):
            targets.append({"name":f"L{lvl}a","action":"copy","sources":[],"deps":[f"L{lvl-1}a",f"L{lvl-1}b"],"outputs":[f"L{lvl}a.out"]})
            targets.append({"name":f"L{lvl}b","action":"copy","sources":[],"deps":[f"L{lvl-1}a",f"L{lvl-1}b"],"outputs":[f"L{lvl}b.out"]})
        eng=BuildEngine(self.tmp, manifest={"targets":targets})
        self.assertTrue(eng.build().ok)
        self.assertTrue(eng.build().ok)

if __name__=="__main__": unittest.main()
