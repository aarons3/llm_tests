from __future__ import annotations

import json

from forgebuild import BuildEngine, CacheError, LocalCAS, TargetStatus
from forgebuild.hasher import sha256_bytes
from helpers import TempWorkspace


class TestCAS(TempWorkspace):
    def _eng(self):
        self.write("a.txt", "hello")
        return BuildEngine(self.tmp, manifest={"targets": [
            {"name": "t", "action": "upper", "sources": ["a.txt"], "outputs": ["t.out"]},
        ]})

    def test_get_blob_verifies_and_missing_raises(self):
        cas = LocalCAS(self.tmp / "cas")
        digest = cas.put_blob(b"payload")
        self.assertEqual(cas.get_blob(digest), b"payload")
        blob = cas.blob_path(digest)
        blob.write_bytes(b"corrupt!")
        with self.assertRaises(CacheError):
            cas.get_blob(digest)
        with self.assertRaises(CacheError):
            cas.get_blob("0" * 64)

    def test_corrupt_blob_self_heals(self):
        eng = self._eng()
        eng.build()
        key = list(eng.cas.all_actions())[0]
        digest = eng.cas.all_actions()[key]["outputs"]["t.out"]
        eng.cas.blob_path(digest).write_bytes(b"bit-flipped")
        r = eng.build()
        self.assertEqual(r.status_of("t"), TargetStatus.BUILT)
        self.assertEqual(eng.output_path("t").read_text(encoding="utf-8"), "HELLO")
        self.assertEqual(eng.cas.get_blob(digest), b"HELLO")

    def test_missing_blob_self_heals(self):
        eng = self._eng()
        eng.build()
        key = list(eng.cas.all_actions())[0]
        digest = eng.cas.all_actions()[key]["outputs"]["t.out"]
        eng.cas.blob_path(digest).unlink()
        r = eng.build()
        self.assertEqual(r.status_of("t"), TargetStatus.BUILT)
        self.assertTrue(eng.cas.has_blob(digest))

    def test_corrupt_action_cache_recovers(self):
        eng = self._eng()
        eng.build()
        eng.cas.index_path.write_text("{not json", encoding="utf-8")
        eng2 = BuildEngine(self.tmp, manifest={"targets": [
            {"name": "t", "action": "upper", "sources": ["a.txt"], "outputs": ["t.out"]},
        ]})
        r = eng2.build()
        self.assertTrue(r.ok)
        self.assertEqual(r.status_of("t"), TargetStatus.BUILT)

    def test_truncated_action_cache_recovers(self):
        eng = self._eng()
        eng.build()
        eng.cas.index_path.write_text('{"abc": ', encoding="utf-8")
        eng2 = BuildEngine(self.tmp, manifest={"targets": [
            {"name": "t", "action": "upper", "sources": ["a.txt"], "outputs": ["t.out"]},
        ]})
        self.assertTrue(eng2.build().ok)

    def test_gc_preserves_action_referenced_blobs(self):
        eng = self._eng()
        eng.build()
        orphan = eng.cas.put_blob(b"orphan-data")
        self.assertTrue(eng.cas.has_blob(orphan))
        eng.gc()
        self.assertFalse(eng.cas.has_blob(orphan))
        # Referenced blob survives; warm build still hits.
        self.assertEqual(eng.build().status_of("t"), TargetStatus.CACHE_HIT)

    def test_gc_preserves_lockfile_pins_after_cache_eviction(self):
        eng = self._eng()
        eng.build()
        eng.write_lockfile()
        for key in list(eng.cas.all_actions()):
            eng.cas.delete_action(key)
        self.assertEqual(eng.cas.all_actions(), {})
        eng.gc()
        # Blob pinned by lockfile must survive even though action cache is empty.
        pinned = eng.lockfile.pinned_digests()
        self.assertTrue(pinned)
        for d in pinned:
            self.assertTrue(eng.cas.has_blob(d), d)

    def test_put_action_roundtrip_and_stats(self):
        cas = LocalCAS(self.tmp / "cas2")
        cas.put_action("k1", {"target": "t", "outputs": {"o": "abc"}})
        self.assertEqual(cas.get_action("k1")["target"], "t")
        self.assertEqual(cas.stats()["actions"], 1)
        cas.flush()
        cas2 = LocalCAS(self.tmp / "cas2")
        self.assertEqual(cas2.get_action("k1")["target"], "t")
