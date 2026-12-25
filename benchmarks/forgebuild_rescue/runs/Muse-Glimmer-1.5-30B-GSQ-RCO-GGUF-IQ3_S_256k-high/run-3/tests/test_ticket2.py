import shutil, tempfile, threading, time, unittest
from pathlib import Path
from forgebuild import BuildEngine, TargetStatus

class Base(unittest.TestCase):
    def setUp(self): self.tmp=Path(tempfile.mkdtemp(prefix="fb2_"))
    def tearDown(self): shutil.rmtree(self.tmp, ignore_errors=True)

def diamond(tmp, counts, lock):
    (tmp/"a.txt").write_text("A"); (tmp/"b.txt").write_text("B"); (tmp/"c.txt").write_text("C")
    def counting(ctx):
        with lock: counts[ctx.target.name]=counts.get(ctx.target.name,0)+1
        (ctx.output_dir/ctx.target.outputs[0]).write_text(ctx.target.name, encoding="utf-8")
    man={"targets":[
        {"name":"A","action":"cnt","sources":["a.txt"],"outputs":["A.out"]},
        {"name":"B","action":"cnt","sources":["b.txt"],"deps":["A"],"outputs":["B.out"]},
        {"name":"C","action":"cnt","sources":["c.txt"],"deps":["A"],"outputs":["C.out"]},
        {"name":"D","action":"cnt","sources":[],"deps":["B","C"],"outputs":["D.out"]},
    ]}
    eng=BuildEngine(tmp, manifest=man); eng.register_action("cnt", counting); return eng

class TestParallel(Base):
    def test_diamond_no_duplicates_workers(self):
        for _ in range(15):
            counts={}; lock=threading.Lock()
            eng=diamond(self.tmp, counts, lock)
            r=eng.build(workers=4)
            self.assertTrue(r.ok, r.outcomes)
            self.assertEqual(counts, {"A":1,"B":1,"C":1,"D":1}, counts)
            shutil.rmtree(self.tmp/".forge", ignore_errors=True)

    def test_fail_fast_no_hang(self):
        (self.tmp/"a.txt").write_text("A")
        man={"targets":[
            {"name":"bad","action":"fail","sources":[],"outputs":["bad.out"]},
            {"name":"good","action":"copy","sources":["a.txt"],"outputs":["g.out"]},
            {"name":"down","action":"copy","sources":["a.txt"],"deps":["bad"],"outputs":["d.out"]},
        ]}
        eng=BuildEngine(self.tmp, manifest=man)
        start=time.time(); r=eng.build(workers=4, keep_going=False)
        self.assertLess(time.time()-start, 5)
        self.assertFalse(r.ok)
        self.assertEqual(r.status_of("bad"), TargetStatus.FAILED)
        self.assertEqual(r.status_of("down"), TargetStatus.SKIPPED)

    def test_keep_going_independent_branches(self):
        (self.tmp/"a.txt").write_text("A")
        man={"targets":[
            {"name":"bad","action":"fail","sources":[],"outputs":["bad.out"]},
            {"name":"good","action":"copy","sources":["a.txt"],"outputs":["g.out"]},
            {"name":"down","action":"copy","sources":["a.txt"],"deps":["bad"],"outputs":["d.out"]},
            {"name":"down2","action":"copy","sources":["a.txt"],"deps":["down"],"outputs":["d2.out"]},
        ]}
        eng=BuildEngine(self.tmp, manifest=man)
        r=eng.build(workers=4, keep_going=True)
        self.assertFalse(r.ok)
        self.assertEqual(r.status_of("good"), TargetStatus.BUILT)
        self.assertEqual(r.status_of("down"), TargetStatus.SKIPPED)
        self.assertEqual(r.status_of("down2"), TargetStatus.SKIPPED)

if __name__=="__main__": unittest.main()
