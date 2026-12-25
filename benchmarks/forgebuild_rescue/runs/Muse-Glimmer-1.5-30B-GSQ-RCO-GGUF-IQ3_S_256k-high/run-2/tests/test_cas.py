import json, shutil, tempfile, unittest
from pathlib import Path
from forgebuild import BuildEngine, TargetStatus
from forgebuild.cas import LocalCAS
from forgebuild.errors import CacheError


class Base(unittest.TestCase):
    def setUp(self):
        self.tmp = Path(tempfile.mkdtemp(prefix="fb_cas_"))
    def tearDown(self):
        shutil.rmtree(self.tmp, ignore_errors=True)
    def write(self, n, t): (self.tmp / n).write_text(t, encoding="utf-8")


class TestCAS(Base):
    def test_corrupt_blob_self_heals(self):
        self.write("a.txt", "hello")
        man = {"targets":[{"name":"t","action":"upper","sources":["a.txt"],"outputs":["t.out"]}]}
        eng = BuildEngine(self.tmp, manifest=man); eng.build()
        for rec in eng.cas.all_actions().values():
            for d in rec["outputs"].values():
                eng.cas.blob_path(d).write_bytes(b"bit-flipped!!")
        r = eng.build()
        self.assertEqual(r.status_of("t"), TargetStatus.BUILT)
        self.assertEqual(eng.output_path("t").read_text(encoding="utf-8"), "HELLO")
        self.assertEqual(eng.build().status_of("t"), TargetStatus.CACHE_HIT)

    def test_missing_blob_rebuilds(self):
        self.write("a.txt", "hello")
        man = {"targets":[{"name":"t","action":"upper","sources":["a.txt"],"outputs":["t.out"]}]}
        eng = BuildEngine(self.tmp, manifest=man); eng.build()
        for rec in eng.cas.all_actions().values():
            for d in rec["outputs"].values():
                eng.cas.blob_path(d).unlink()
        r = eng.build()
        self.assertEqual(r.status_of("t"), TargetStatus.BUILT)

    def test_get_blob_verifies(self):
        cas = LocalCAS(self.tmp / "cas")
        dig = cas.put_blob(b"data")
        cas.blob_path(dig).write_bytes(b"bad!")
        with self.assertRaises(CacheError):
            cas.get_blob(dig)

    def test_corrupt_index_recovers(self):
        self.write("a.txt", "hi")
        man = {"targets":[{"name":"t","action":"upper","sources":["a.txt"],"outputs":["t.out"]}]}
        eng = BuildEngine(self.tmp, manifest=man); eng.build()
        eng.cas.index_path.write_text("{truncated", encoding="utf-8")
        eng2 = BuildEngine(self.tmp, manifest=man)
        self.assertTrue(eng2.build().ok)
        # Also malformed (non-dict JSON)
        eng2.cas.index_path.write_text("[1,2]", encoding="utf-8")
        eng3 = BuildEngine(self.tmp, manifest=man)
        self.assertTrue(eng3.build().ok)

    def test_gc_preserves_action_referenced_and_lockfile_pinned(self):
        self.write("a.txt", "hello"); self.write("b.txt", "world")
        man = {"targets":[{"name":"lib","action":"upper","sources":["a.txt"],"outputs":["a.out"]},
                          {"name":"app","action":"concat","sources":["b.txt"],"deps":["lib"],"outputs":["app.out"]}]}
        eng = BuildEngine(self.tmp, manifest=man); eng.build()
        orphan = eng.cas.put_blob(b"orphan")
        eng.write_lockfile()
        # Delete one action record; its blob is still pinned by lockfile.
        key = next(iter(eng.cas.all_actions()))
        pinned_before = eng.lockfile.pinned_digests()
        self.assertTrue(pinned_before)
        eng.cas.delete_action(key)
        res = eng.gc()
        self.assertFalse(eng.cas.has_blob(orphan))
        for d in pinned_before:
            self.assertTrue(eng.cas.has_blob(d), d)
        self.assertEqual(res["removed_blobs"], 1)

    def test_gc_preserves_all_action_blobs(self):
        self.write("a.txt", "x")
        man = {"targets":[{"name":"t","action":"upper","sources":["a.txt"],"outputs":["t.out"]}]}
        eng = BuildEngine(self.tmp, manifest=man); eng.build()
        digs = {d for rec in eng.cas.all_actions().values() for d in rec["outputs"].values()}
        eng.gc()
        for d in digs: self.assertTrue(eng.cas.has_blob(d))


if __name__ == "__main__":
    unittest.main()
