"""Ticket #5 — verified remote cache sync, offline & corruption resilience."""

from __future__ import annotations

import json
import unittest

from helpers import FbTestCase

from forgebuild import BuildEngine, RemoteCache, TargetStatus


def remote_manifest() -> dict:
    return {
        "targets": [
            {"name": "lib", "action": "upper", "sources": ["a.txt"], "outputs": ["a.out"]},
            {"name": "app", "action": "concat", "sources": ["b.txt"], "deps": ["lib"], "outputs": ["app.out"]},
        ]
    }


class TestRemoteCache(FbTestCase):
    def setup_ws(self) -> "Path":
        ws = self.ws()
        self.write_file(ws, "a.txt", "hello")
        self.write_file(ws, "b.txt", "world")
        return ws

    def test_local_miss_falls_back_to_remote_hit_with_verification(self) -> None:
        ws = self.setup_ws()
        remote_dir = self.sub("remote")
        e1 = self.engine(ws, remote_manifest(), cache_dir=self.sub("c1"), build_dir=self.sub("o1"),
                         remote_cache=RemoteCache(remote_dir))
        e1.build(push_remote=True)

        e2 = self.engine(ws, remote_manifest(), cache_dir=self.sub("c2"), build_dir=self.sub("o2"),
                         remote_cache=RemoteCache(remote_dir))
        r2 = e2.build()
        self.assertTrue(r2.ok)
        self.assertEqual(r2.status_of("lib"), TargetStatus.REMOTE_HIT)
        self.assertEqual(r2.status_of("app"), TargetStatus.REMOTE_HIT)
        self.assertEqual(e2.output_path("app").read_text(), "world\nHELLO")
        # fetched artifacts entered local CAS verified; next build is local hit
        r3 = e2.build()
        self.assertEqual(r3.status_of("app"), TargetStatus.CACHE_HIT)

    def test_corrupt_remote_blob_falls_back_to_local_execution(self) -> None:
        ws = self.setup_ws()
        remote_dir = self.sub("remote")
        e1 = self.engine(ws, remote_manifest(), cache_dir=self.sub("c1"), build_dir=self.sub("o1"),
                         remote_cache=RemoteCache(remote_dir))
        e1.build(push_remote=True)
        blobs = [p for p in (remote_dir / "blobs").rglob("*") if p.is_file()]
        blobs[0].write_bytes(b"corrupted-by-attacker")

        e2 = self.engine(ws, remote_manifest(), cache_dir=self.sub("c2"), build_dir=self.sub("o2"),
                         remote_cache=RemoteCache(remote_dir))
        r2 = e2.build()
        self.assertTrue(r2.ok, "corrupt remote blob must never fail the build")
        self.assertEqual(e2.output_path("app").read_text(), "world\nHELLO")
        self.assertGreaterEqual(e2.stats()["remote_errors"], 1)
        self.assertTrue(r2.warnings)

    def test_offline_remote_degrades_gracefully(self) -> None:
        ws = self.setup_ws()
        eng = self.engine(ws, remote_manifest(), cache_dir=self.sub("cas"), build_dir=self.sub("out"),
                          remote_cache=RemoteCache(self.sub("remote"), offline=True))
        r = eng.build()
        self.assertTrue(r.ok)
        self.assertEqual(r.status_of("app"), TargetStatus.BUILT)
        self.assertGreaterEqual(eng.stats()["remote_errors"], 1)
        self.assertTrue(r.warnings)

    def test_dangling_remote_action_record_never_poisons_build(self) -> None:
        ws = self.setup_ws()
        remote_dir = self.sub("remote")
        e1 = self.engine(ws, remote_manifest(), cache_dir=self.sub("c1"), build_dir=self.sub("o1"))
        e1.build()
        key, rec = next(iter(e1.cas.all_actions().items()))
        # a record with no blobs published -> dangling action on the remote
        (remote_dir / "actions").mkdir(parents=True, exist_ok=True)
        (remote_dir / "actions" / f"{key}.json").write_text(json.dumps(rec), encoding="utf-8")

        e2 = self.engine(ws, remote_manifest(), cache_dir=self.sub("c2"), build_dir=self.sub("o2"),
                         remote_cache=RemoteCache(remote_dir))
        r = e2.build()
        self.assertTrue(r.ok)
        self.assertEqual(r.status_of("lib"), TargetStatus.BUILT)
        self.assertTrue(r.warnings)

    def test_corrupt_remote_action_json_is_skipped(self) -> None:
        ws = self.setup_ws()
        remote_dir = self.sub("remote")
        e1 = self.engine(ws, remote_manifest(), cache_dir=self.sub("c1"), build_dir=self.sub("o1"))
        e1.build()
        key = next(iter(e1.cas.all_actions()))
        (remote_dir / "actions").mkdir(parents=True, exist_ok=True)
        (remote_dir / "actions" / f"{key}.json").write_text("{{{not json", encoding="utf-8")

        e2 = self.engine(ws, remote_manifest(), cache_dir=self.sub("c2"), build_dir=self.sub("o2"),
                         remote_cache=RemoteCache(remote_dir))
        r = e2.build()
        self.assertTrue(r.ok)
        self.assertEqual(r.status_of("lib"), TargetStatus.BUILT)

    def test_push_order_never_publishes_dangling_action_records(self) -> None:
        ws = self.setup_ws()
        remote_dir = self.sub("remote")
        e = self.engine(ws, remote_manifest(), cache_dir=self.sub("cas"), build_dir=self.sub("out"),
                        remote_cache=RemoteCache(remote_dir))
        e.build(push_remote=True)
        rc = RemoteCache(remote_dir)
        for key in rc.list_action_keys():
            rec = rc.get_action(key)
            for digest in rec["outputs"].values():
                blob = remote_dir / "blobs" / digest[:2] / digest
                self.assertTrue(blob.is_file(), f"dangling remote action {key[:12]} -> {digest[:12]}")

    def test_sync_remote_push_pull_counts(self) -> None:
        ws = self.setup_ws()
        remote_dir = self.sub("remote")
        e1 = self.engine(ws, remote_manifest(), cache_dir=self.sub("c1"), build_dir=self.sub("o1"),
                         remote_cache=RemoteCache(remote_dir))
        e1.build()
        summary = e1.sync_remote(direction="push")
        self.assertEqual(summary["pushed_actions"], 2)
        self.assertEqual(summary["pushed_blobs"], 2)
        self.assertEqual(summary["errors"], [])
        # idempotent second push
        again = e1.sync_remote(direction="push")
        self.assertEqual(again["pushed_actions"], 0)
        self.assertEqual(again["pushed_blobs"], 0)

        e2 = self.engine(ws, remote_manifest(), cache_dir=self.sub("c2"), build_dir=self.sub("o2"),
                         remote_cache=RemoteCache(remote_dir))
        pulled = e2.sync_remote(direction="pull")
        self.assertEqual(pulled["pulled_actions"], 2)
        self.assertEqual(pulled["pulled_blobs"], 2)
        r = e2.build()
        self.assertTrue(all(o.status == TargetStatus.CACHE_HIT for o in r.outcomes.values()))

    def test_sync_pull_skips_corrupt_remote_entries(self) -> None:
        ws = self.setup_ws()
        remote_dir = self.sub("remote")
        e1 = self.engine(ws, remote_manifest(), cache_dir=self.sub("c1"), build_dir=self.sub("o1"),
                         remote_cache=RemoteCache(remote_dir))
        e1.build()
        e1.sync_remote(direction="push")
        blobs = [p for p in (remote_dir / "blobs").rglob("*") if p.is_file()]
        blobs[0].write_bytes(b"bit-rot")

        e2 = self.engine(ws, remote_manifest(), cache_dir=self.sub("c2"), build_dir=self.sub("o2"),
                         remote_cache=RemoteCache(remote_dir))
        summary = e2.sync_remote(direction="pull")
        self.assertTrue(summary["errors"], "corrupt remote blob must be reported")
        self.assertLess(summary["pulled_actions"], 2)
        # build still succeeds (falls back to execution)
        r = e2.build()
        self.assertTrue(r.ok)

    def test_sync_offline_reports_errors_without_raising(self) -> None:
        ws = self.setup_ws()
        eng = self.engine(ws, remote_manifest(), cache_dir=self.sub("cas"), build_dir=self.sub("out"),
                          remote_cache=RemoteCache(self.sub("remote"), offline=True))
        eng.build()
        summary = eng.sync_remote(direction="both")
        self.assertTrue(summary["errors"])
        self.assertEqual(summary["pushed_actions"], 0)

    def test_sync_requires_remote(self) -> None:
        ws = self.setup_ws()
        eng = self.engine(ws, remote_manifest(), cache_dir=self.sub("cas"), build_dir=self.sub("out"))
        with self.assertRaises(Exception):
            eng.sync_remote()

    def test_explain_reports_remote_hit_for_fresh_engine(self) -> None:
        ws = self.setup_ws()
        remote_dir = self.sub("remote")
        e1 = self.engine(ws, remote_manifest(), cache_dir=self.sub("c1"), build_dir=self.sub("o1"),
                         remote_cache=RemoteCache(remote_dir))
        e1.build(push_remote=True)
        e2 = self.engine(ws, remote_manifest(), cache_dir=self.sub("c2"), build_dir=self.sub("o2"),
                         remote_cache=RemoteCache(remote_dir))
        rep = e2.explain("lib")
        self.assertEqual(rep["reason"], "remote_hit")
        self.assertFalse(rep["would_rebuild"])


if __name__ == "__main__":
    unittest.main()
