import json
import shutil
import tempfile
import unittest
from pathlib import Path

from forgebuild import BuildEngine, RemoteCache, TargetStatus


class Ticket5(unittest.TestCase):
    def setUp(self):
        self.base = Path(tempfile.mkdtemp(prefix="fb_t5_"))

    def tearDown(self):
        shutil.rmtree(self.base, ignore_errors=True)

    def _ws(self, name, content="hello"):
        d = self.base / name
        d.mkdir()
        (d / "a.txt").write_text(content, encoding="utf-8")
        return d

    def _manifest(self):
        return {"targets": [{"name": "t", "action": "copy", "sources": ["a.txt"], "outputs": ["out.txt"]}]}

    def test_push_remote_then_remote_hit(self):
        remote = RemoteCache(self.base / "remote")
        eng = BuildEngine(self._ws("ws1"), manifest=self._manifest(), remote_cache=remote)
        eng.build(push_remote=True)
        self.assertEqual(len(remote.list_action_keys()), 1)
        eng2 = BuildEngine(self._ws("ws2"), manifest=self._manifest(), remote_cache=remote)
        r = eng2.build()
        self.assertEqual(r.status_of("t"), TargetStatus.REMOTE_HIT)
        self.assertEqual(eng2.output_path("t").read_text(encoding="utf-8"), "hello")
        self.assertEqual(eng2.stats()["remote_hits"], 1)

    def test_offline_remote_falls_back_locally(self):
        remote = RemoteCache(self.base / "remote", offline=True)
        eng = BuildEngine(self._ws("ws"), manifest=self._manifest(), remote_cache=remote)
        r = eng.build()
        self.assertTrue(r.ok)
        self.assertEqual(r.status_of("t"), TargetStatus.BUILT)
        self.assertTrue(r.warnings)
        self.assertGreaterEqual(eng.stats()["remote_errors"], 1)

    def test_corrupt_remote_blob_falls_back(self):
        remote = RemoteCache(self.base / "remote")
        BuildEngine(self._ws("ws1"), manifest=self._manifest(), remote_cache=remote).build(push_remote=True)
        for p in remote.blobs_dir.rglob("*"):
            if p.is_file():
                p.write_bytes(b"corrupt-blob!")
        eng = BuildEngine(self._ws("ws2"), manifest=self._manifest(), remote_cache=remote)
        r = eng.build()
        self.assertTrue(r.ok)
        self.assertEqual(r.status_of("t"), TargetStatus.BUILT)
        self.assertEqual(eng.output_path("t").read_text(encoding="utf-8"), "hello")

    def test_corrupt_remote_action_falls_back(self):
        remote = RemoteCache(self.base / "remote")
        BuildEngine(self._ws("ws1"), manifest=self._manifest(), remote_cache=remote).build(push_remote=True)
        for p in remote.actions_dir.glob("*.json"):
            p.write_text("{ bad json", encoding="utf-8")
        eng = BuildEngine(self._ws("ws2"), manifest=self._manifest(), remote_cache=remote)
        r = eng.build()
        self.assertTrue(r.ok)
        self.assertEqual(r.status_of("t"), TargetStatus.BUILT)

    def test_sync_push_pull_both(self):
        remote = RemoteCache(self.base / "remote")
        eng = BuildEngine(self._ws("ws1"), manifest=self._manifest(), remote_cache=remote)
        eng.build()
        summary = eng.sync_remote(direction="push")
        self.assertEqual(summary["pushed_actions"], 1)
        self.assertEqual(summary["pushed_blobs"], 1)
        self.assertEqual(summary["errors"], [])

        eng2 = BuildEngine(self._ws("ws2"), manifest=self._manifest(), remote_cache=remote)
        summary2 = eng2.sync_remote(direction="pull")
        self.assertEqual(summary2["pulled_actions"], 1)
        self.assertEqual(summary2["pulled_blobs"], 1)
        self.assertEqual(eng2.build().status_of("t"), TargetStatus.CACHE_HIT)

    def test_sync_offline_returns_errors_not_raise(self):
        remote = RemoteCache(self.base / "remote", offline=True)
        eng = BuildEngine(self._ws("ws"), manifest=self._manifest(), remote_cache=remote)
        eng.build()
        summary = eng.sync_remote(direction="both")
        self.assertEqual(summary["pushed_actions"], 0)
        self.assertEqual(summary["pulled_actions"], 0)
        self.assertTrue(summary["errors"])

    def test_sync_tolerates_corrupt_remote_entry(self):
        remote = RemoteCache(self.base / "remote")
        BuildEngine(self._ws("ws1"), manifest=self._manifest(), remote_cache=remote).build(push_remote=True)
        # Corrupt a remote blob
        for p in remote.blobs_dir.rglob("*"):
            if p.is_file():
                p.write_bytes(b"bad")
        eng = BuildEngine(self._ws("ws2"), manifest=self._manifest(), remote_cache=remote)
        summary = eng.sync_remote(direction="pull")
        self.assertEqual(summary["pulled_actions"], 0)
        self.assertTrue(summary["errors"])
        # Local build still works from source
        self.assertTrue(eng.build().ok)


if __name__ == "__main__":
    unittest.main()
