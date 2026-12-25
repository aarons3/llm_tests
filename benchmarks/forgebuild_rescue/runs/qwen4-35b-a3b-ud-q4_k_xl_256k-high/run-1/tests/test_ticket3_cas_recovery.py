"""Ticket #3 — CAS integrity verification, self-healing, safe GC, index
corruption recovery."""

from __future__ import annotations

import json

from forgebuild import BuildEngine, CacheError, TargetStatus
from forgebuild.cas import LocalCAS

from support import ForgeTestCase


def _manifest():
    return {
        "targets": [
            {"name": "lib_a", "action": "upper", "sources": ["a.txt"], "outputs": ["a.out"]},
            {
                "name": "app",
                "action": "concat",
                "sources": ["b.txt"],
                "deps": ["lib_a"],
                "outputs": ["app.out"],
            },
        ]
    }


class TestBlobIntegrity(ForgeTestCase):
    def _build(self, **kw):
        self.write_file("a.txt", "v1")
        self.write_file("b.txt", "world")
        eng = BuildEngine(self.tmp, manifest=_manifest(), **kw)
        r = eng.build()
        self.assertTrue(r.ok)
        return eng

    def test_corrupt_blob_is_detected_quarantined_and_self_healed(self) -> None:
        eng = self._build()
        rec = [r for r in eng.cas.all_actions().values() if r["target"] == "lib_a"][0]
        digest = rec["outputs"]["a.out"]
        blob = eng.cas.blob_path(digest)
        original = blob.read_bytes()
        blob.write_bytes(original + b"bit-rot")  # flip content, keep path

        r = eng.build()
        self.assertTrue(r.ok)
        self.assertEqual(r.status_of("lib_a"), TargetStatus.BUILT)  # not a stale hit
        self.assertEqual(eng.output_path("lib_a").read_text(encoding="utf-8"), "V1")
        # The corrupt blob was quarantined and the store self-healed.
        self.assertTrue(eng.cas.verify_blob(digest))
        self.assertEqual(eng.cas.blob_path(digest).read_bytes(), original)
        self.assertTrue(eng.cas.corrupt_dir.is_dir())
        self.assertGreaterEqual(len(list(eng.cas.corrupt_dir.iterdir())), 1)
        self.assertEqual(eng.stats()["cache_corruptions"], 1)
        self.assertTrue(any("corrupt" in w.lower() for w in r.warnings))

    def test_missing_blob_triggers_rebuild_and_restore(self) -> None:
        eng = self._build()
        rec = [r for r in eng.cas.all_actions().values() if r["target"] == "app"][0]
        digest = rec["outputs"]["app.out"]
        eng.cas.blob_path(digest).unlink()

        r = eng.build()
        self.assertTrue(r.ok)
        self.assertEqual(r.status_of("app"), TargetStatus.BUILT)
        self.assertTrue(eng.cas.verify_blob(digest))

    def test_get_blob_raises_on_corruption(self) -> None:
        eng = self._build()
        rec = [r for r in eng.cas.all_actions().values() if r["target"] == "lib_a"][0]
        digest = rec["outputs"]["a.out"]
        eng.cas.blob_path(digest).write_bytes(b"junk")
        with self.assertRaises(CacheError):
            eng.cas.get_blob(digest)

    def test_corrupt_index_is_quarantined_not_fatal(self) -> None:
        eng = self._build()
        index = eng.cas.index_path
        raw = index.read_text(encoding="utf-8")
        index.write_text(raw[: len(raw) // 2], encoding="utf-8")  # truncate -> malformed

        eng2 = BuildEngine(self.tmp, manifest=_manifest())  # must not crash
        r = eng2.build()
        self.assertTrue(r.ok)
        self.assertIsNotNone(eng2.cas.index_quarantine)
        self.assertTrue(any("quarantine" in w.lower() for w in r.warnings))
        # Corrupt index moved aside; a fresh valid one is usable afterwards.
        self.assertTrue(eng2.cas.index_path.is_file())
        json.loads(eng2.cas.index_path.read_text(encoding="utf-8"))
        corrupt_files = list(eng2.cas.corrupt_dir.glob("action_cache.json*"))
        self.assertEqual(len(corrupt_files), 1)
        # Everything rebuilt (index was lost) and outputs are correct.
        self.assertEqual(eng2.output_path("app").read_text(encoding="utf-8"), "world\nV1")


class TestSafeGC(ForgeTestCase):
    def test_gc_preserves_referenced_and_pinned_blobs(self) -> None:
        self.write_file("a.txt", "v1")
        self.write_file("b.txt", "world")
        eng = BuildEngine(self.tmp, manifest=_manifest())
        eng.build()
        eng.write_lockfile()

        referenced = set()
        for rec in eng.cas.all_actions().values():
            referenced.update(rec["outputs"].values())
        pinned = eng.lockfile.pinned_digests()
        self.assertTrue(pinned.issubset(referenced))
        self.assertTrue(pinned)

        # An orphan blob nobody references must be collectible.
        orphan = eng.cas.put_blob(b"orphan-data-nobody-references")
        self.assertTrue(eng.cas.has_blob(orphan))

        result = eng.gc()
        self.assertGreaterEqual(result["removed_blobs"], 1)
        self.assertFalse(eng.cas.has_blob(orphan))
        for digest in referenced:
            self.assertTrue(eng.cas.has_blob(digest), f"referenced blob {digest} was collected!")

        # Builds still work after GC (cache hits preserved).
        r = eng.build()
        self.assertTrue(r.ok)
        for o in r.outcomes.values():
            self.assertEqual(o.status, TargetStatus.CACHE_HIT)

    def test_gc_keeps_blob_pinned_only_by_lockfile(self) -> None:
        """A blob pinned in forge.lock survives even if no action record
        references it (e.g. hand-pinned or record evicted)."""
        self.write_file("a.txt", "v1")
        eng = BuildEngine(
            self.tmp,
            manifest={"targets": [{"name": "t", "action": "copy", "sources": ["a.txt"], "outputs": ["t.out"]}]},
        )
        eng.build()
        rec = [r for r in eng.cas.all_actions().values() if r["target"] == "t"][0]
        digest = rec["outputs"]["t.out"]
        # Pin the digest in a lockfile but drop the action record.
        eng.lockfile.write({"t": {"outputs": {"t.out": digest}, "action_key": "x"}})
        for key in list(eng.cas.all_actions()):
            eng.cas.delete_action(key)
        eng.cas.flush()  # persist the eviction so only the pin can save the blob
        # A *fresh* engine has no session digests, so the blob can only
        # survive via the lockfile pin.
        eng2 = BuildEngine(
            self.tmp,
            manifest={"targets": [{"name": "t", "action": "copy", "sources": ["a.txt"], "outputs": ["t.out"]}]},
        )
        eng2.gc()
        self.assertTrue(eng2.cas.has_blob(digest))

    def test_index_writes_are_atomic_and_parseable(self) -> None:
        self.write_file("a.txt", "v1")
        cas = LocalCAS(self.tmp / "cas")
        for i in range(25):
            cas.put_action(f"k{i}", {"target": f"t{i}", "outputs": {"o": f"d{i}"}})
        cas.flush()
        data = json.loads(cas.index_path.read_text(encoding="utf-8"))
        self.assertEqual(len(data), 25)
        # No temp files left behind next to the index.
        leftovers = [p.name for p in cas.index_path.parent.iterdir() if ".tmp-" in p.name]
        self.assertEqual(leftovers, [])


if __name__ == "__main__":
    import unittest as _u

    _u.main()
