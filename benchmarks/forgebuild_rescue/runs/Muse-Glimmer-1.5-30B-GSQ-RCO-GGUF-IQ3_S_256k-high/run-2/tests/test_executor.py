import shutil, tempfile, threading, time, unittest
from pathlib import Path
from forgebuild import BuildEngine, TargetStatus


class Base(unittest.TestCase):
    def setUp(self):
        self.tmp = Path(tempfile.mkdtemp(prefix="fb_exec_"))
    def tearDown(self):
        shutil.rmtree(self.tmp, ignore_errors=True)
    def write(self, n, t):
        (self.tmp / n).write_text(t, encoding="utf-8")


class TestParallel(Base):
    def test_diamond_no_duplicate_runs(self):
        for n in "abcd": self.write(f"{n}.txt", n)
        man = {"targets":[
            {"name":"A","action":"sleep_write","sources":["a.txt"],"outputs":["A.out"],"params":{"delay_sec":0.01}},
            {"name":"B","action":"sleep_write","sources":["b.txt"],"deps":["A"],"outputs":["B.out"],"params":{"delay_sec":0.01}},
            {"name":"C","action":"sleep_write","sources":["c.txt"],"deps":["A"],"outputs":["C.out"],"params":{"delay_sec":0.01}},
            {"name":"D","action":"sleep_write","sources":["d.txt"],"deps":["B","C"],"outputs":["D.out"],"params":{"delay_sec":0.01}},
        ]}
        eng = BuildEngine(self.tmp, manifest=man)
        counts = {}
        lock = threading.Lock()
        orig = eng.sandbox.actions["sleep_write"]
        def counting(ctx):
            with lock: counts[ctx.target.name] = counts.get(ctx.target.name, 0) + 1
            orig(ctx)
        eng.register_action("sleep_write", counting)
        for _ in range(3):
            eng.clean()
            # fresh cache per iteration via new engine sharing same sandbox? Use new engine + register again
            eng2 = BuildEngine(self.tmp, manifest=man, cache_dir=self.tmp / f"cas{_}", build_dir=self.tmp / f"out{_}")
            eng2.register_action("sleep_write", counting)
            r = eng2.build(workers=8)
            self.assertTrue(r.ok)
            self.assertEqual(set(counts), {"A","B","C","D"})
        # Each cold build should run each target exactly once -> 3 total
        self.assertEqual(counts, {"A":3,"B":3,"C":3,"D":3})

    def test_keep_going_independent_branch(self):
        self.write("a.txt", "a"); self.write("c.txt", "c")
        man = {"targets":[
            {"name":"A","action":"fail","sources":["a.txt"],"outputs":["A.out"]},
            {"name":"B","action":"concat","sources":["a.txt"],"deps":["A"],"outputs":["B.out"]},
            {"name":"C","action":"concat","sources":["c.txt"],"outputs":["C.out"]},
        ]}
        eng = BuildEngine(self.tmp, manifest=man)
        r = eng.build(workers=4, keep_going=True)
        self.assertFalse(r.ok)
        self.assertEqual(r.status_of("A"), TargetStatus.FAILED)
        self.assertEqual(r.status_of("B"), TargetStatus.SKIPPED)
        self.assertEqual(r.status_of("C"), TargetStatus.BUILT)

    def test_fail_fast_chain_no_hang(self):
        self.write("a.txt", "a")
        man = {"targets":[
            {"name":"A","action":"fail","sources":["a.txt"],"outputs":["A.out"]},
            {"name":"B","action":"concat","sources":["a.txt"],"deps":["A"],"outputs":["B.out"]},
            {"name":"C","action":"concat","sources":["a.txt"],"deps":["B"],"outputs":["C.out"]},
        ]}
        eng = BuildEngine(self.tmp, manifest=man)
        r = eng.build(workers=4, keep_going=False)
        self.assertFalse(r.ok)
        self.assertEqual(r.status_of("A"), TargetStatus.FAILED)
        self.assertEqual(r.status_of("B"), TargetStatus.SKIPPED)
        self.assertEqual(r.status_of("C"), TargetStatus.SKIPPED)
        self.assertEqual(len(r.outcomes), 3)

    def test_sequential_keep_going(self):
        self.write("a.txt", "a"); self.write("c.txt", "c")
        man = {"targets":[
            {"name":"A","action":"fail","sources":["a.txt"],"outputs":["A.out"]},
            {"name":"B","action":"concat","sources":["a.txt"],"deps":["A"],"outputs":["B.out"]},
            {"name":"C","action":"concat","sources":["c.txt"],"outputs":["C.out"]},
        ]}
        eng = BuildEngine(self.tmp, manifest=man)
        r = eng.build(workers=1, keep_going=True)
        self.assertEqual(r.status_of("C"), TargetStatus.BUILT)
        self.assertEqual(r.status_of("B"), TargetStatus.SKIPPED)


if __name__ == "__main__":
    unittest.main()
