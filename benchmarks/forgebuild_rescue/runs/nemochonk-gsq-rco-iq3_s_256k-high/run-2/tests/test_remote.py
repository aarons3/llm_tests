"""Verified remote synchronization and graceful fallback tests."""

from __future__ import annotations

import shutil
import tempfile
import unittest
from pathlib import Path

from forgebuild import BuildEngine, RemoteCache, TargetStatus


class TestRemote(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = Path(tempfile.mkdtemp(prefix="fb_remote_test_"))
        (self.tmp / "in").write_text("remote-content", encoding="utf-8")
        self.manifest = {
            "targets": [{"name": "t", "action": "copy", "sources": ["in"], "outputs": ["o"]}]
        }
        self.remote = RemoteCache(self.tmp / "remote")

    def tearDown(self) -> None:
        shutil.rmtree(self.tmp, ignore_errors=True)

    def test_remote_hit_and_pull_sync_use_verified_records(self) -> None:
        first = BuildEngine(self.tmp, manifest=self.manifest, remote_cache=self.remote)
        self.assertTrue(first.build(push_remote=True).ok)
        remote_actions = list((self.tmp / "remote" / "actions").glob("*.json"))
        self.assertEqual(len(remote_actions), 1)
        record = first.cas.all_actions()[remote_actions[0].stem]
        digest = record["outputs"]["o"]
        self.assertTrue((self.tmp / "remote" / "blobs" / digest[:2] / digest).is_file())

        # A completely fresh local CAS forces the remote path.
        second = BuildEngine(
            self.tmp, manifest=self.manifest, cache_dir=self.tmp / "local2",
            build_dir=self.tmp / "out2", remote_cache=self.remote,
        )
        result = second.build()
        self.assertTrue(result.ok)
        self.assertEqual(result.status_of("t"), TargetStatus.REMOTE_HIT)
        self.assertEqual(second.output_path("t").read_text(encoding="utf-8"), "remote-content")
        self.assertEqual(second.stats()["remote_hits"], 1)

        third = BuildEngine(
            self.tmp, manifest=self.manifest, cache_dir=self.tmp / "local3",
            build_dir=self.tmp / "out3", remote_cache=self.remote,
        )
        summary = third.sync_remote(direction="pull")
        self.assertEqual(summary["pulled_actions"], 1)
        self.assertEqual(summary["pulled_blobs"], 1)
        self.assertEqual(summary["errors"], [])
        self.assertEqual(third.build().status_of("t"), TargetStatus.CACHE_HIT)
        both = third.sync_remote(direction="both")
        self.assertEqual(both["pushed_actions"], 1)
        self.assertEqual(both["pulled_actions"], 0)
        self.assertEqual(both["errors"], [])

    def test_offline_and_corrupt_remote_fall_back_to_execution(self) -> None:
        first = BuildEngine(self.tmp, manifest=self.manifest, remote_cache=self.remote)
        first.build(push_remote=True)
        record = next(iter(first.cas.all_actions().values()))
        digest = record["outputs"]["o"]

        self.remote.offline = True
        offline = BuildEngine(
            self.tmp, manifest=self.manifest, cache_dir=self.tmp / "offline-cas",
            build_dir=self.tmp / "offline-out", remote_cache=self.remote,
        )
        result = offline.build()
        self.assertTrue(result.ok)
        self.assertEqual(result.status_of("t"), TargetStatus.BUILT)
        self.assertTrue(result.warnings)
        self.assertEqual(offline.stats()["remote_errors"], 1)

        self.remote.offline = False
        (self.tmp / "remote" / "blobs" / digest[:2] / digest).write_bytes(b"bad")
        corrupt = BuildEngine(
            self.tmp, manifest=self.manifest, cache_dir=self.tmp / "corrupt-cas",
            build_dir=self.tmp / "corrupt-out", remote_cache=self.remote,
        )
        result = corrupt.build()
        self.assertTrue(result.ok)
        self.assertEqual(result.status_of("t"), TargetStatus.BUILT)
        self.assertTrue(result.warnings)
        self.assertEqual(corrupt.output_path("t").read_text(encoding="utf-8"), "remote-content")

    def test_sync_push_reports_offline_errors_without_raising(self) -> None:
        engine = BuildEngine(self.tmp, manifest=self.manifest, remote_cache=self.remote)
        engine.build()
        self.remote.offline = True
        summary = engine.sync_remote(direction="push")
        self.assertEqual(summary["pushed_actions"], 0)
        self.assertTrue(summary["errors"])
        self.assertEqual(engine.stats()["remote_errors"], 1)


if __name__ == "__main__":
    unittest.main()
