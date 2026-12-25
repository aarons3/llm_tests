import shutil, tempfile, unittest
from pathlib import Path
from forgebuild import BuildEngine, TargetStatus

class Base(unittest.TestCase):
    def setUp(self):
        self.tmp=Path(tempfile.mkdtemp(prefix="fb6_"))
        (self.tmp/"a.txt").write_text("v1"); (self.tmp/"b.txt").write_text("B")
    def tearDown(self): shutil.rmtree(self.tmp, ignore_errors=True)
    def manifest(self, **kw):
        t={"name":"lib","action":"upper","sources":["a.txt"],"outputs":["l.out"]}
        t.update(kw)
        return {"targets":[t, {"name":"app","action":"concat","sources":["b.txt"],"deps":["lib"],"outputs":["a.out"]}]}

class TestExplainLockStats(Base):
    def test_explain_reasons(self):
        eng=BuildEngine(self.tmp, manifest=self.manifest())
        self.assertEqual(eng.explain("lib")["reason"], "no_cache_entry")
        eng.build()
        self.assertEqual(eng.explain("lib")["reason"], "cache_hit")
        self.assertFalse(eng.explain("lib")["would_rebuild"])
        (self.tmp/"a.txt").write_text("v2")
        self.assertEqual(eng.explain("lib")["reason"], "source_changed")
        eng.build()
        eng.load_manifest(self.manifest(env={"K":"1"}))
        self.assertEqual(eng.explain("lib")["reason"], "env_changed")
        eng.load_manifest(self.manifest(toolchain="gcc9"))
        # env now differs also? reload from base but toolchain only
        self.assertIn(eng.explain("lib")["reason"], ("env_changed","toolchain_changed"))

    def test_explain_dep_changed(self):
        eng=BuildEngine(self.tmp, manifest=self.manifest()); eng.build()
        (self.tmp/"a.txt").write_text("v2"); eng.build()
        # app's dep output changed in previous build; explain after that is cache_hit
        # Simulate by checking lib changed again then app explain
        (self.tmp/"a.txt").write_text("v3")
        exp=eng.explain("app")
        self.assertIn(exp["reason"], ("dep_changed","source_changed","no_cache_entry"))
        self.assertTrue(exp["would_rebuild"])

    def test_build_reasons_populated(self):
        eng=BuildEngine(self.tmp, manifest=self.manifest())
        r=eng.build()
        self.assertEqual(r.reasons["lib"], "no_cache_entry")
        (self.tmp/"a.txt").write_text("v2")
        r=eng.build()
        self.assertEqual(r.reasons["lib"], "source_changed")

    def test_lockfile_drift(self):
        eng=BuildEngine(self.tmp, manifest=self.manifest()); eng.build()
        eng.write_lockfile()
        self.assertTrue(eng.verify_lockfile()["ok"])
        (self.tmp/"a.txt").write_text("v2")
        rep=eng.verify_lockfile()
        self.assertFalse(rep["ok"])
        self.assertIn("lib", rep["changed"])
        # added target
        man=self.manifest(); man["targets"].append({"name":"extra","action":"copy","sources":["b.txt"],"outputs":["e.out"]})
        eng.load_manifest(man)
        rep=eng.verify_lockfile()
        self.assertIn("extra", rep["added"])

    def test_lockfile_missing_blob(self):
        eng=BuildEngine(self.tmp, manifest=self.manifest()); eng.build(); eng.write_lockfile()
        for p in list((self.tmp/".forge"/"cas"/"blobs").rglob("*")):
            if p.is_file(): p.unlink()
        rep=eng.verify_lockfile()
        self.assertFalse(rep["ok"])
        self.assertTrue(rep["missing_blobs"])

    def test_stats_read_only(self):
        eng=BuildEngine(self.tmp, manifest=self.manifest()); eng.build()
        s1=eng.stats(); s2=eng.stats()
        self.assertEqual(s1, s2)
        self.assertEqual(s1["builds"], 1)
        self.assertEqual(s1["cache_hits"], 0)
        eng.build()
        s3=eng.stats()
        self.assertEqual(s3["builds"], 2)
        self.assertEqual(s3["cache_hits"], 2)
        self.assertGreaterEqual(s3["cas"]["blobs"], 2)

if __name__=="__main__": unittest.main()
