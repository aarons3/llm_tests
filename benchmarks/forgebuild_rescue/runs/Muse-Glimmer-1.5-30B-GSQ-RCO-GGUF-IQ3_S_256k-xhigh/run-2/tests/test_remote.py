from __future__ import annotations

import json
from pathlib import Path

from forgebuild import BuildEngine, RemoteCache, RemoteCacheError, TargetStatus
from forgebuild.hasher import sha256_bytes
from helpers import TempWorkspace


def _manifest():
    return {"targets": [
        {"name": "t", "action": "upper", "sources": ["a.txt"], "outputs": ["t.out"]},
        {"name": "u", "action": "concat", "sources": ["b.txt"], "deps": ["t"], "outputs": ["u.out"]},
    ]}


class TestRemote(TempWorkspace):
    def setUp(self) -> None:
        super().setUp()
        self.write("a.txt", "hello")
        self.write("b.txt", "world")
        self.remote_dir = self.tmp / "remote"

    def _eng(self, cache_name="cas", remote=None):
        return BuildEngine(self.tmp, manifest=_manifest(),
                           cache_dir=self.tmp / cache_name, remote_cache=remote)

    def test_remote_hit_after_push(self):
        remote = RemoteCache(self.remote_dir)
        eng1 = self._eng("cas1", remote)
        eng1.build(push_remote=True)
        self.assertEqual(len(remote.list_action_keys()), 2)
        eng2 = self._eng("cas2", remote)
        r = eng2.build()
        self.assertTrue(r.ok)
        self.assertEqual(r.status_of("t"), TargetStatus.REMOTE_HIT)
        self.assertEqual(r.status_of("u"), TargetStatus.REMOTE_HIT)
        self.assertEqual(eng2.output_path("u").read_text(encoding="utf-8"), "world\nHELLO")

    def test_offline_remote_falls_back_to_local(self):
        remote = RemoteCache(self.remote_dir, offline=True)
        eng = self._eng("cas1", remote)
        r = eng.build(push_remote=True)
        self.assertTrue(r.ok)
        self.assertEqual(r.status_of("t"), TargetStatus.BUILT)
        self.assertGreaterEqual(eng.stats()["remote_errors"], 1)

    def test_corrupt_remote_blob_falls_back(self):
        remote = RemoteCache(self.remote_dir)
        self._eng("cas1", remote).build(push_remote=True)
        # Corrupt every remote blob.
        for p in remote.blobs_dir.rglob("*"):
            if p.is_file():
                p.write_bytes(b"corrupt")
        eng2 = self._eng("cas2", remote)
        r = eng2.build()
        self.assertTrue(r.ok)
        self.assertEqual(r.status_of("t"), TargetStatus.BUILT)
        self.assertEqual(eng2.output_path("t").read_text(encoding="utf-8"), "HELLO")

    def test_missing_remote_blob_falls_back(self):
        remote = RemoteCache(self.remote_dir)
        self._eng("cas1", remote).build(push_remote=True)
        for p in list(remote.blobs_dir.rglob("*")):
            if p.is_file():
                p.unlink()
        eng2 = self._eng("cas2", remote)
        r = eng2.build()
        self.assertTrue(r.ok)
        self.assertEqual(r.status_of("t"), TargetStatus.BUILT)

    def test_corrupt_remote_action_json_falls_back(self):
        remote = RemoteCache(self.remote_dir)
        self._eng("cas1", remote).build(push_remote=True)
        for p in remote.actions_dir.glob("*.json"):
            p.write_text("{broken", encoding="utf-8")
        eng2 = self._eng("cas2", remote)
        r = eng2.build()
        self.assertTrue(r.ok)
        self.assertEqual(r.status_of("t"), TargetStatus.BUILT)

    def test_sync_push_then_pull(self):
        remote = RemoteCache(self.remote_dir)
        eng1 = self._eng("cas1", remote)
        eng1.build()
        summary = eng1.sync_remote(direction="push")
        self.assertEqual(summary["pushed_actions"], 2)
        self.assertGreaterEqual(summary["pushed_blobs"], 2)
        self.assertEqual(summary["errors"], [])
        eng2 = self._eng("cas2", remote)
        summary2 = eng2.sync_remote(direction="pull")
        self.assertEqual(summary2["pulled_actions"], 2)
        self.assertGreaterEqual(summary2["pulled_blobs"], 2)
        r = eng2.build()
        self.assertEqual(r.status_of("t"), TargetStatus.CACHE_HIT)

    def test_sync_both_and_offline_summary(self):
        remote = RemoteCache(self.remote_dir)
        eng = self._eng("cas1", remote)
        eng.build()
        s = eng.sync_remote(direction="both")
        self.assertEqual(s["direction"], "both")
        self.assertGreaterEqual(s["pushed_actions"], 2)
        offline = RemoteCache(self.remote_dir, offline=True)
        eng_off = self._eng("cas3", offline)
        s2 = eng_off.sync_remote(direction="push")
        self.assertEqual(s2["pushed_actions"], 0)
        self.assertTrue(s2["errors"])

    def test_sync_pull_tolerates_corrupt_entry(self):
        remote = RemoteCache(self.remote_dir)
        self._eng("cas1", remote).build(push_remote=True)
        keys = remote.list_action_keys()
        # Corrupt one action record.
        (remote.actions_dir / f"{keys[0]}.json").write_text("{bad", encoding="utf-8")
        eng2 = self._eng("cas2", remote)
        s = eng2.sync_remote(direction="pull")
        self.assertTrue(s["errors"])
        # Other entry still pulled.
        self.assertGreaterEqual(s["pulled_actions"], 1)

    def test_remote_get_blob_verifies(self):
        remote = RemoteCache(self.remote_dir)
        digest = sha256_bytes(b"data")
        remote.put_blob(digest, b"data")
        self.assertEqual(remote.get_blob(digest), b"data")
        (remote.blobs_dir / digest[:2] / digest).write_bytes(b"bad")
        with self.assertRaises(RemoteCacheError):
            remote.get_blob(digest)
