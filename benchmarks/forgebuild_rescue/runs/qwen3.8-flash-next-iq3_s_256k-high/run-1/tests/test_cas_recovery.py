"""Ticket #3 & #9 — CAS integrity, corruption self-healing, safe GC, shared CAS."""

from __future__ import annotations

import json
import unittest

from helpers import FbTestCase

from forgebuild import BuildEngine, TargetStatus


class TestCasIntegrity(FbTestCase):
    def build_simple(self) -> tuple[BuildEngine, str]:
        ws = self.ws()
        self.write_file(ws, "s.txt", "payload-v1")
        eng = self.engine(
            ws,
            {"targets": [{"name": "t", "action": "upper", "sources": ["s.txt"], "outputs": ["o.out"]}]},
            cache_dir=self.sub("cas"),
            build_dir=self.sub("out"),
        )
        r = eng.build()
        self.assertEqual(r.status_of("t"), TargetStatus.BUILT)
        digest = next(iter(next(iter(eng.cas.all_actions().values()))["outputs"].values()))
        return eng, digest

    def test_corrupt_blob_detected_and_self_healed(self) -> None:
        eng, digest = self.build_simple()
        blob = eng.cas.blob_path(digest)
        original = blob.read_bytes()
        blob.write_bytes(b"X" * len(original))  # bit-flipped blob, same length

        r = eng.build()
        self.assertTrue(r.ok)
        self.assertEqual(r.status_of("t"), TargetStatus.BUILT)
        self.assertEqual(r.reasons["t"], "corrupt_cache")
        self.assertTrue(any("corrupt" in w for w in r.warnings))
        # healed: blob now verifies and outputs are correct again
        self.assertEqual(eng.cas.get_blob(digest), original)
        self.assertEqual(eng.output_path("t").read_text(), "PAYLOAD-V1")
        # and the following build is a clean cache hit
        r2 = eng.build()
        self.assertEqual(r2.status_of("t"), TargetStatus.CACHE_HIT)

    def test_missing_blob_self_heals(self) -> None:
        eng, digest = self.build_simple()
        eng.cas.blob_path(digest).unlink()
        r = eng.build()
        self.assertTrue(r.ok)
        self.assertEqual(r.status_of("t"), TargetStatus.BUILT)
        self.assertEqual(eng.output_path("t").read_text(), "PAYLOAD-V1")
        self.assertTrue(eng.cas.has_blob(digest), "repaired blob must be restored")

    def test_corrupt_action_cache_json_recovers_at_startup(self) -> None:
        eng, digest = self.build_simple()
        index = eng.cas.index_path
        index.write_text('{"t": {"outputs": ', encoding="utf-8")  # truncated JSON

        eng2 = self.engine(
            eng.workspace_dir,
            {"targets": [{"name": "t", "action": "upper", "sources": ["s.txt"], "outputs": ["o.out"]}]},
            cache_dir=self.sub("cas"),  # separate cache dir to avoid touching eng's
            build_dir=self.sub("out2"),
        )
        # real target: reopen the SAME corrupt cache dir; engine must not crash
        eng3 = self.engine(
            eng.workspace_dir,
            {"targets": [{"name": "t", "action": "upper", "sources": ["s.txt"], "outputs": ["o.out"]}]},
            cache_dir=index.parent,
            build_dir=self.sub("out3"),
        )
        self.assertIsNone(eng3.cas.get_action("anything"))
        r = eng3.build()
        self.assertTrue(r.ok)
        self.assertEqual(r.status_of("t"), TargetStatus.BUILT)
        # index was quarantined and rewritten valid
        self.assertTrue(any(p.name.startswith("action_cache.json.corrupt-") for p in index.parent.iterdir()))
        json.loads(index.read_text(encoding="utf-8"))  # must parse now

    def test_gc_preserves_referenced_blobs(self) -> None:
        eng, digest = self.build_simple()
        stray = eng.cas.put_blob(b"nobody references me")
        stats = eng.gc()
        self.assertTrue(eng.cas.has_blob(digest), "GC deleted a blob still referenced by the action cache!")
        self.assertFalse(eng.cas.has_blob(stray), "unreferenced blob should be collected")
        self.assertEqual(stats["removed_blobs"], 1)

    def test_gc_preserves_lockfile_pinned_blobs(self) -> None:
        eng, digest = self.build_simple()
        eng.write_lockfile()
        key = next(iter(eng.cas.all_actions()))
        eng.cas.delete_action(key)  # simulate lost action index: blobs now only pinned by lock
        eng.gc()
        self.assertTrue(eng.cas.has_blob(digest), "GC deleted a blob pinned by forge.lock!")


class TestSharedCasSafety(FbTestCase):
    def _engine(self, ws_name: str, cache_dir, target: str, content: str) -> BuildEngine:
        ws = self.ws(ws_name)
        self.write_file(ws, "s.txt", content)
        return self.engine(
            ws,
            {"targets": [{"name": target, "action": "upper", "sources": ["s.txt"], "outputs": ["o.out"]}]},
            cache_dir=cache_dir,
            build_dir=ws / "out",
        )

    def test_sequential_engines_keep_each_others_entries(self) -> None:
        cache = self.sub("shared_cas")
        e1 = self._engine("w1", cache, "one", "A")
        e2 = self._engine("w2", cache, "two", "B")
        e1.build()
        e2.build()
        r1 = e1.build()
        r2 = e2.build()
        self.assertEqual(r1.status_of("one"), TargetStatus.CACHE_HIT)
        self.assertEqual(r2.status_of("two"), TargetStatus.CACHE_HIT)
        targets = {rec["target"] for rec in e1.cas.all_actions().values()}
        self.assertIn("one", targets)
        self.assertIn("two", targets)

    def test_concurrent_engines_never_clobber(self) -> None:
        import threading

        cache = self.sub("shared_cas2")
        n = 12
        engines = []
        for ws_name, prefix, content in (("wa", "a", "AA"), ("wb", "b", "BB")):
            ws = self.ws(ws_name)
            for i in range(n):
                self.write_file(ws, f"f{i}.txt", f"{content}{i}")
            manifest = {
                "targets": [
                    {"name": f"{prefix}{i}", "action": "upper", "sources": [f"f{i}.txt"], "outputs": [f"o{i}.out"]}
                    for i in range(n)
                ]
            }
            engines.append(self.engine(ws, manifest, cache_dir=cache, build_dir=ws / "out"))
        threads = [threading.Thread(target=e.build, kwargs={"workers": 3}) for e in engines]
        for t in threads:
            t.start()
        for t in threads:
            t.join(timeout=30)
        recorded = {rec["target"] for rec in engines[0].cas.all_actions().values()}
        expected = {f"{p}{i}" for p in "ab" for i in range(n)}
        self.assertEqual(recorded & expected, expected, "shared-CAS entries were lost")
        for e in engines:
            r = e.build()
            self.assertTrue(r.ok)
            for name, o in r.outcomes.items():
                self.assertEqual(o.status, TargetStatus.CACHE_HIT, name)


if __name__ == "__main__":
    unittest.main()
