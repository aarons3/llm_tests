import random, shutil, tempfile, time, unittest
from pathlib import Path
from forgebuild import BuildEngine, TargetStatus
from forgebuild.errors import GraphError


class Base(unittest.TestCase):
    def setUp(self):
        self.tmp = Path(tempfile.mkdtemp(prefix="fb_scale_"))
    def tearDown(self):
        shutil.rmtree(self.tmp, ignore_errors=True)


class TestScale(Base):
    def test_deep_chain_1200(self):
        (self.tmp / "s.txt").write_text("seed", encoding="utf-8")
        targets = [{"name":"t0","action":"copy","sources":["s.txt"],"outputs":["o0"]}]
        for i in range(1, 1200):
            targets.append({"name":f"t{i}","action":"copy","deps":[f"t{i-1}"],"outputs":[f"o{i}"]})
        eng = BuildEngine(self.tmp, manifest={"targets":targets})
        self.assertEqual(len(eng.graph.subgraph()), 1200)
        self.assertTrue(eng.build().ok)
        self.assertTrue(eng.build().ok)

    def test_warm_2000_performance(self):
        for i in range(2000):
            (self.tmp / f"f{i}.txt").write_text(f"v{i}", encoding="utf-8")
        man = {"targets":[{"name":f"t{i}","action":"upper","sources":[f"f{i}.txt"],"outputs":[f"o{i}"]} for i in range(2000)]}
        eng = BuildEngine(self.tmp, manifest=man)
        self.assertTrue(eng.build().ok)
        t0 = time.perf_counter()
        r = eng.build()
        elapsed = time.perf_counter() - t0
        self.assertTrue(r.ok)
        self.assertTrue(all(v.status == TargetStatus.CACHE_HIT for v in r.outcomes.values()))
        self.assertLess(elapsed, 5.0)

    def test_randomized_differential(self):
        rng = random.Random(42)
        n = 30
        for i in range(n):
            (self.tmp / f"s{i}.txt").write_text(f"seed-{i}-{rng.randint(0,999)}", encoding="utf-8")
        targets = []
        for i in range(n):
            deps = []
            if i > 0:
                deps = [f"t{rng.randrange(i)}"] if rng.random() < 0.7 else []
            action = rng.choice(["upper", "concat", "copy"])
            targets.append({"name":f"t{i}","action":action,"sources":[f"s{i}.txt"],"deps":deps,"outputs":[f"o{i}"]})
        man = {"targets":targets}
        eng = BuildEngine(self.tmp, manifest=man)
        self.assertTrue(eng.build().ok)
        def snapshot(e):
            return {name: (e.sandbox.target_output_dir(name) / t["outputs"][0]).read_bytes()
                    for name, t in zip([t["name"] for t in targets], targets)}
        first = snapshot(eng)
        # Clean outputs, rebuild from cache -> same content
        eng.clean()
        self.assertTrue(eng.build().ok)
        self.assertEqual(snapshot(eng), first)
        # Random edits, incremental vs cold fresh engine
        for round_no in range(3):
            for i in rng.sample(range(n), 3):
                (self.tmp / f"s{i}.txt").write_text(f"edit-{round_no}-{i}-xyz", encoding="utf-8")
            self.assertTrue(eng.build().ok)
            inc = snapshot(eng)
            fresh = BuildEngine(self.tmp, manifest=man, cache_dir=self.tmp / f"cold{round_no}", build_dir=self.tmp / f"coldout{round_no}")
            self.assertTrue(fresh.build().ok)
            self.assertEqual(inc, snapshot(fresh))


if __name__ == "__main__":
    unittest.main()
