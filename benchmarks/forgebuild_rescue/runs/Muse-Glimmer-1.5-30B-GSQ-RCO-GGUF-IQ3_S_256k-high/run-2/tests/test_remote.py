import shutil, tempfile, unittest
from pathlib import Path
from forgebuild import BuildEngine, RemoteCache, TargetStatus


class Base(unittest.TestCase):
    def setUp(self):
        self.tmp = Path(tempfile.mkdtemp(prefix="fb_remote_"))
    def tearDown(self):
        shutil.rmtree(self.tmp, ignore_errors=True)
    def write(self, n, t): (self.tmp / n).write_text(t, encoding="utf-8")


class TestRemote(Base):
    def test_remote_hit_and_push_order(self):
        self.write("a.txt", "hello")
        man = {"targets":[{"name":"t","action":"upper","sources":["a.txt"],"outputs":["t.out"]}]}
        remote = RemoteCache(self.tmp / "remote")
        e1 = BuildEngine(self.tmp, manifest=man, remote_cache=remote)
        self.assertEqual(e1.build(push_remote=True).status_of("t"), TargetStatus.BUILT)
        e2 = BuildEngine(self.tmp, manifest=man, cache_dir=self.tmp / "cas2", remote_cache=remote)
        self.assertEqual(e2.build().status_of("t"), TargetStatus.REMOTE_HIT)
        self.assertEqual(e2.stats()["remote_hits"], 1)

    def test_offline_fallback(self):
        self.write("a.txt", "hello")
        man = {"targets":[{"name":"t","action":"upper","sources":["a.txt"],"outputs":["t.out"]}]}
        remote = RemoteCache(self.tmp / "remote", offline=True)
        eng = BuildEngine(self.tmp, manifest=man, remote_cache=remote)
        r = eng.build()
        self.assertTrue(r.ok)
        self.assertEqual(r.status_of("t"), TargetStatus.BUILT)
        self.assertGreaterEqual(eng.stats()["remote_errors"], 1)
        self.assertTrue(r.warnings)

    def test_corrupt_remote_blob_fallback(self):
        self.write("a.txt", "hello")
        man = {"targets":[{"name":"t","action":"upper","sources":["a.txt"],"outputs":["t.out"]}]}
        remote = RemoteCache(self.tmp / "remote")
        e1 = BuildEngine(self.tmp, manifest=man, remote_cache=remote)
        e1.build(push_remote=True)
        for p in remote.blobs_dir.rglob("*"):
            if p.is_file(): p.write_bytes(b"corrupted!")
        e2 = BuildEngine(self.tmp, manifest=man, cache_dir=self.tmp / "cas2", remote_cache=remote)
        r = e2.build()
        self.assertTrue(r.ok)
        self.assertEqual(r.status_of("t"), TargetStatus.BUILT)
        self.assertEqual(e2.output_path("t").read_text(encoding="utf-8"), "HELLO")

    def test_sync_push_pull_and_offline(self):
        self.write("a.txt", "hello")
        man = {"targets":[{"name":"t","action":"upper","sources":["a.txt"],"outputs":["t.out"]}]}
        remote = RemoteCache(self.tmp / "remote")
        e1 = BuildEngine(self.tmp, manifest=man, remote_cache=remote); e1.build()
        res = e1.sync_remote("push")
        self.assertEqual(res["pushed_actions"], 1)
        self.assertEqual(res["pushed_blobs"], 1)
        self.assertEqual(res["errors"], [])
        e2 = BuildEngine(self.tmp, manifest=man, cache_dir=self.tmp / "cas2", remote_cache=remote)
        res2 = e2.sync_remote("pull")
        self.assertEqual(res2["pulled_actions"], 1)
        self.assertEqual(e2.build().status_of("t"), TargetStatus.CACHE_HIT)
        remote.offline = True
        res3 = e1.sync_remote("both")
        self.assertTrue(res3["errors"])
        self.assertEqual(res3["pushed_actions"], 0)
        with self.assertRaises(Exception):
            e1.sync_remote("bogus")


if __name__ == "__main__":
    unittest.main()
