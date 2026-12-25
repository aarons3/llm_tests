import json, shutil, tempfile, unittest
from pathlib import Path
from forgebuild import BuildEngine, TargetStatus
from forgebuild.cas import LocalCAS

class Base(unittest.TestCase):
    def setUp(self): self.tmp=Path(tempfile.mkdtemp(prefix="fb3_"))
    def tearDown(self): shutil.rmtree(self.tmp, ignore_errors=True)
    def manifest(self):
        (self.tmp/"a.txt").write_text("hello")
        return {"targets":[{"name":"t","action":"upper","sources":["a.txt"],"outputs":["o.txt"]}]}

class TestCAS(Base):
    def test_corrupt_blob_self_heals(self):
        eng=BuildEngine(self.tmp, manifest=self.manifest()); eng.build()
        # corrupt every blob
        for p in (self.tmp/".forge"/"cas"/"blobs").rglob("*"):
            if p.is_file(): p.write_bytes(b"corrupted!")
        r=eng.build()
        self.assertTrue(r.ok)
        self.assertEqual(r.status_of("t"), TargetStatus.BUILT)
        self.assertEqual(eng.output_path("t").read_text(), "HELLO")
        # second build hits again
        self.assertEqual(eng.build().status_of("t"), TargetStatus.CACHE_HIT)

    def test_missing_blob_self_heals(self):
        eng=BuildEngine(self.tmp, manifest=self.manifest()); eng.build()
        for p in list((self.tmp/".forge"/"cas"/"blobs").rglob("*")):
            if p.is_file(): p.unlink()
        r=eng.build()
        self.assertTrue(r.ok); self.assertEqual(eng.output_path("t").read_text(), "HELLO")

    def test_corrupt_action_cache_recovers(self):
        eng=BuildEngine(self.tmp, manifest=self.manifest()); eng.build()
        idx=self.tmp/".forge"/"cas"/"action_cache.json"
        idx.write_text("{ truncated json", encoding="utf-8")
        eng2=BuildEngine(self.tmp, manifest=self.manifest())
        r=eng2.build()
        self.assertTrue(r.ok)
        self.assertEqual(r.status_of("t"), TargetStatus.BUILT)

    def test_gc_preserves_action_and_lockfile(self):
        eng=BuildEngine(self.tmp, manifest=self.manifest()); eng.build()
        # orphan blob
        cas=LocalCAS(self.tmp/".forge"/"cas")
        orphan=cas.put_blob(b"orphan-data")
        eng.write_lockfile()
        res=eng.gc()
        self.assertGreaterEqual(res["removed_blobs"], 1)
        self.assertTrue(cas.has_blob(eng.cas.all_actions()[list(eng.cas.all_actions())[0]]["outputs"]["o.txt"]))
        self.assertFalse(cas.has_blob(orphan))
        # still cache hit after gc
        self.assertEqual(eng.build().status_of("t"), TargetStatus.CACHE_HIT)

if __name__=="__main__": unittest.main()
