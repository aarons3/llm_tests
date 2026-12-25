import shutil
import tempfile
import unittest
from pathlib import Path

from forgebuild import BuildEngine, CacheError, TargetStatus
from forgebuild.cas import LocalCAS


class Ticket3(unittest.TestCase):
    def setUp(self):
        self.tmp = Path(tempfile.mkdtemp(prefix="fb_t3_"))
        (self.tmp / "a.txt").write_text("hello", encoding="utf-8")
        self.manifest = {"targets": [
            {"name": "t", "action": "copy", "sources": ["a.txt"], "outputs": ["out.txt"]}]}

    def tearDown(self):
        shutil.rmtree(self.tmp, ignore_errors=True)

    def _blob_files(self, eng):
        return [p for p in eng.cas.blobs_dir.rglob("*") if p.is_file()]

    def test_corrupt_blob_self_heals(self):
        eng = BuildEngine(self.tmp, manifest=self.manifest)
        eng.build()
        for p in self._blob_files(eng):
            p.write_bytes(b"corrupt!")
        r = eng.build()
        self.assertTrue(r.ok)
        self.assertEqual(r.status_of("t"), TargetStatus.BUILT)
        self.assertEqual(r.reasons["t"], "corrupt_cache")
        self.assertEqual(eng.output_path("t").read_text(encoding="utf-8"), "hello")
        # Healed cache hits next time
        self.assertEqual(eng.build().status_of("t"), TargetStatus.CACHE_HIT)

    def test_missing_blob_self_heals(self):
        eng = BuildEngine(self.tmp, manifest=self.manifest)
        eng.build()
        for p in self._blob_files(eng):
            p.unlink()
        r = eng.build()
        self.assertTrue(r.ok)
        self.assertEqual(r.status_of("t"), TargetStatus.BUILT)
        self.assertIn(r.reasons["t"], ("missing_output", "no_cache_entry", "corrupt_cache"))
        self.assertEqual(eng.output_path("t").read_text(encoding="utf-8"), "hello")

    def test_corrupt_action_cache_index_recovers(self):
        eng = BuildEngine(self.tmp, manifest=self.manifest)
        eng.build()
        idx = self.tmp / ".forge" / "cas" / "action_cache.json"
        idx.write_text("{ truncated json", encoding="utf-8")
        eng2 = BuildEngine(self.tmp, manifest=self.manifest)  # must not crash
        r = eng2.build()
        self.assertTrue(r.ok)
        self.assertEqual(eng2.output_path("t").read_text(encoding="utf-8"), "hello")
        # Quarantined corrupt file exists (or at least index is valid now)
        self.assertTrue(idx.is_file())
        import json
        json.loads(idx.read_text(encoding="utf-8"))

    def test_get_blob_verifies_integrity(self):
        cas = LocalCAS(self.tmp / "cas1")
        dig = cas.put_blob(b"good-data")
        self.assertEqual(cas.get_blob(dig), b"good-data")
        cas.blob_path(dig).write_bytes(b"bad!")
        with self.assertRaises(CacheError):
            cas.get_blob(dig)

    def test_gc_preserves_action_and_lockfile_pins(self):
        eng = BuildEngine(self.tmp, manifest=self.manifest)
        eng.build()
        eng.write_lockfile()
        orphan = eng.cas.put_blob(b"orphan-data-xyz")
        self.assertTrue(eng.cas.has_blob(orphan))
        eng.gc()
        self.assertFalse(eng.cas.has_blob(orphan))
        # Pinned / referenced blob survives
        r = eng.build()
        self.assertEqual(r.status_of("t"), TargetStatus.CACHE_HIT)
        self.assertTrue(eng.verify_lockfile()["ok"])

    def test_gc_preserves_other_engine_entries(self):
        (self.tmp / "b.txt").write_text("bbb", encoding="utf-8")
        cache = self.tmp / "shared"
        e1 = BuildEngine(self.tmp, manifest=self.manifest, cache_dir=cache)
        e1.build()
        e2 = BuildEngine(self.tmp, manifest={"targets": [
            {"name": "t2", "action": "copy", "sources": ["b.txt"], "outputs": ["o2"]}]}, cache_dir=cache)
        e2.build()
        e1.gc()
        self.assertEqual(e2.build().status_of("t2"), TargetStatus.CACHE_HIT)


if __name__ == "__main__":
    unittest.main()
