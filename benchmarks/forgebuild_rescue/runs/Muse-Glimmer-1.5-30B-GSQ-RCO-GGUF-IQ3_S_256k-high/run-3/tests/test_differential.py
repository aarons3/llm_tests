import random, shutil, tempfile, unittest
from pathlib import Path
from forgebuild import BuildEngine

class TestDifferential(unittest.TestCase):
    def setUp(self): self.tmp=Path(tempfile.mkdtemp(prefix="fbdiff_"))
    def tearDown(self): shutil.rmtree(self.tmp, ignore_errors=True)

    def test_random_incremental_vs_clean(self):
        rng=random.Random(42)
        # Build a DAG: t_i depends on up to 2 earlier targets
        N=30
        for i in range(N):
            (self.tmp/f"src{i}.txt").write_text(f"v{i}-initial")
        targets=[]
        actions=["upper","concat","copy"]
        for i in range(N):
            deps=[]
            if i>=1:
                deps.append(f"t{rng.randrange(i)}")
            if i>=3 and rng.random()<0.5:
                d2=f"t{rng.randrange(i)}"
                if d2 not in deps: deps.append(d2)
            targets.append({"name":f"t{i}", "action":actions[i%3], "sources":[f"src{i}.txt"], "deps":deps, "outputs":[f"t{i}.out"]})
        manifest={"targets":targets}
        eng=BuildEngine(self.tmp, manifest=manifest)
        self.assertTrue(eng.build().ok)
        # mutate some sources (same-length edits possible)
        mutated=[]
        for i in range(N):
            if rng.random()<0.4:
                (self.tmp/f"src{i}.txt").write_text(f"v{i}-changed")
                mutated.append(i)
        r_inc=eng.build()
        self.assertTrue(r_inc.ok)
        incremental_outputs={name: eng.output_path(name).read_text(encoding="utf-8") for name in [t["name"] for t in targets]}
        # Clean build from scratch in separate cache/build dirs
        eng2=BuildEngine(self.tmp, manifest=manifest, cache_dir=self.tmp/"cas-clean", build_dir=self.tmp/"out-clean")
        self.assertTrue(eng2.build().ok)
        for name, content in incremental_outputs.items():
            self.assertEqual(content, eng2.output_path(name).read_text(encoding="utf-8"), f"mismatch {name}")

if __name__=="__main__": unittest.main()
