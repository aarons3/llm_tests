import shutil, tempfile, unittest
from pathlib import Path
from forgebuild import BuildEngine, RemoteCache, TargetStatus

class Base(unittest.TestCase):
    def setUp(self):
        self.tmp=Path(tempfile.mkdtemp(prefix="fb5_"))
        self.remote_dir=self.tmp/"remote"
        (self.tmp/"a.txt").write_text("hello")
    def tearDown(self): shutil.rmtree(self.tmp, ignore_errors=True)
    def manifest(self): return {"targets":[{"name":"t","action":"upper","sources":["a.txt"],"outputs":["o.txt"]}]}

class TestRemote(Base):
    def test_remote_hit_and_push(self):
        rc=RemoteCache(self.remote_dir)
        eng=BuildEngine(self.tmp, manifest=self.manifest(), remote_cache=rc)
        self.assertTrue(eng.build(push_remote=True).ok)
        # new engine, empty local CAS
        eng2=BuildEngine(self.tmp, manifest=self.manifest(), cache_dir=self.tmp/"cas2", build_dir=self.tmp/"out2", remote_cache=rc)
        r=eng2.build()
        self.assertEqual(r.status_of("t"), TargetStatus.REMOTE_HIT)
        self.assertEqual(eng2.output_path("t").read_text(), "HELLO")

    def test_offline_fallback(self):
        rc=RemoteCache(self.remote_dir)
        eng=BuildEngine(self.tmp, manifest=self.manifest(), remote_cache=rc)
        eng.build(push_remote=True)
        rc.offline=True
        eng2=BuildEngine(self.tmp, manifest=self.manifest(), cache_dir=self.tmp/"cas2", build_dir=self.tmp/"out2", remote_cache=rc)
        r=eng2.build()
        self.assertTrue(r.ok)
        self.assertEqual(r.status_of("t"), TargetStatus.BUILT)
        self.assertGreaterEqual(eng2.stats()["remote_errors"], 1)

    def test_corrupt_remote_blob_fallback(self):
        rc=RemoteCache(self.remote_dir)
        eng=BuildEngine(self.tmp, manifest=self.manifest(), remote_cache=rc)
        eng.build(push_remote=True)
        for p in (self.remote_dir/"blobs").rglob("*"):
            if p.is_file(): p.write_bytes(b"bad")
        eng2=BuildEngine(self.tmp, manifest=self.manifest(), cache_dir=self.tmp/"cas2", build_dir=self.tmp/"out2", remote_cache=rc)
        r=eng2.build()
        self.assertTrue(r.ok)
        self.assertEqual(r.status_of("t"), TargetStatus.BUILT)
        self.assertEqual(eng2.output_path("t").read_text(), "HELLO")

    def test_sync_push_pull(self):
        rc=RemoteCache(self.remote_dir)
        eng=BuildEngine(self.tmp, manifest=self.manifest(), remote_cache=rc)
        eng.build()
        summary=eng.sync_remote(direction="push")
        self.assertEqual(summary["pushed_actions"], 1)
        self.assertEqual(summary["pushed_blobs"], 1)
        self.assertEqual(summary["errors"], [])
        eng2=BuildEngine(self.tmp, manifest=self.manifest(), cache_dir=self.tmp/"cas2", build_dir=self.tmp/"out2", remote_cache=rc)
        summary2=eng2.sync_remote(direction="pull")
        self.assertEqual(summary2["pulled_actions"], 1)
        self.assertEqual(summary2["pulled_blobs"], 1)
        self.assertEqual(eng2.build().status_of("t"), TargetStatus.CACHE_HIT)

    def test_sync_offline_tolerated(self):
        rc=RemoteCache(self.remote_dir, offline=True)
        eng=BuildEngine(self.tmp, manifest=self.manifest(), remote_cache=rc)
        eng.build()
        summary=eng.sync_remote(direction="both")
        self.assertEqual(summary["pushed_actions"], 0)
        self.assertTrue(summary["errors"])

if __name__=="__main__": unittest.main()
