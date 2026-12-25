"""Ticket #5 — verified remote cache sync, automatic remote lookup/push,
and offline/corruption resilience."""

from __future__ import annotations

import json

from forgebuild import BuildEngine, RemoteCache, RemoteCacheError, TargetStatus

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


class TestRemoteCache(ForgeTestCase):
    def setUp(self) -> None:
        super().setUp()
        self.write_file("a.txt", "v1")
        self.write_file("b.txt", "world")
        self.remote_dir = self.temp_dir("fb_remote_")
        self.remote = RemoteCache(self.remote_dir)

    def _remote_blob_path(self, digest: str):
        return self.remote.blobs_dir / digest[:2] / digest

    def test_push_uploads_and_verifies_blobs_before_action_record(self) -> None:
        events: list[tuple[str, str]] = []
        real_put_blob = self.remote.put_blob
        real_put_action = self.remote.put_action

        def spy_put_blob(digest, data):
            events.append(("blob", digest))
            return real_put_blob(digest, data)

        def spy_put_action(key, record):
            events.append(("action", key))
            return real_put_action(key, record)

        self.remote.put_blob = spy_put_blob
        self.remote.put_action = spy_put_action

        eng = BuildEngine(
            self.tmp,
            manifest=_manifest(),
            cache_dir=self.temp_dir("fb_cas_"),
            remote_cache=self.remote,
        )
        r = eng.build(push_remote=True)
        self.assertTrue(r.ok)
        keys = self.remote.list_action_keys()
        self.assertEqual(len(keys), 2)

        remote_records = {
            k: json.loads((self.remote.actions_dir / f"{k}.json").read_text("utf-8")) for k in keys
        }
        # Every action record must be published only AFTER its own blobs were
        # uploaded (no dangling remote action records, ever).
        for key, rec in remote_records.items():
            idx = events.index(("action", key))
            for digest in rec.get("outputs", {}).values():
                self.assertIn(
                    ("blob", digest),
                    events[: idx + 1],
                    f"blob {digest} for action {key} was not uploaded before its record",
                )
                self.assertTrue(self.remote.has_blob(digest))

    def test_fresh_engine_gets_remote_hit_and_populates_local_cas(self) -> None:
        eng1 = BuildEngine(
            self.tmp, manifest=_manifest(), cache_dir=self.temp_dir("fb_cas_"), remote_cache=self.remote
        )
        self.assertTrue(eng1.build(push_remote=True).ok)

        eng2 = BuildEngine(
            self.tmp, manifest=_manifest(), cache_dir=self.temp_dir("fb_cas_"), remote_cache=self.remote
        )
        r = eng2.build()
        self.assertTrue(r.ok)
        self.assertEqual(r.status_of("lib_a"), TargetStatus.REMOTE_HIT)
        self.assertEqual(r.status_of("app"), TargetStatus.REMOTE_HIT)
        self.assertEqual(r.reasons["lib_a"], "remote_hit")
        self.assertEqual(eng2.output_path("app").read_text(encoding="utf-8"), "world\nV1")
        # Fetched blobs entered local CAS and verify against their digests.
        rec = [x for x in eng2.cas.all_actions().values() if x["target"] == "app"][0]
        for digest in rec["outputs"].values():
            self.assertTrue(eng2.cas.verify_blob(digest))
        # A second build now hits the *local* cache.
        r2 = eng2.build()
        for o in r2.outcomes.values():
            self.assertEqual(o.status, TargetStatus.CACHE_HIT)

    def test_offline_remote_degrades_gracefully(self) -> None:
        eng1 = BuildEngine(
            self.tmp, manifest=_manifest(), cache_dir=self.temp_dir("fb_cas_"), remote_cache=self.remote
        )
        self.assertTrue(eng1.build(push_remote=True).ok)

        self.remote.offline = True
        eng2 = BuildEngine(
            self.tmp, manifest=_manifest(), cache_dir=self.temp_dir("fb_cas_"), remote_cache=self.remote
        )
        r = eng2.build()
        self.assertTrue(r.ok)  # build still succeeds via local execution
        self.assertEqual(r.status_of("lib_a"), TargetStatus.BUILT)
        self.assertEqual(r.status_of("app"), TargetStatus.BUILT)
        self.assertGreaterEqual(eng2.stats()["remote_errors"], 1)
        self.assertTrue(any("remote" in w.lower() for w in r.warnings))
        self.remote.offline = False

    def test_corrupt_remote_blob_degrades_gracefully(self) -> None:
        eng1 = BuildEngine(
            self.tmp, manifest=_manifest(), cache_dir=self.temp_dir("fb_cas_"), remote_cache=self.remote
        )
        self.assertTrue(eng1.build(push_remote=True).ok)

        # Corrupt specifically lib_a's remote output blob.
        rec_a = [x for x in eng1.cas.all_actions().values() if x["target"] == "lib_a"][0]
        bad_path = self._remote_blob_path(rec_a["outputs"]["a.out"])
        bad_path.write_bytes(b"corrupted-bytes")

        eng2 = BuildEngine(
            self.tmp, manifest=_manifest(), cache_dir=self.temp_dir("fb_cas_"), remote_cache=self.remote
        )
        r = eng2.build()
        self.assertTrue(r.ok)
        self.assertEqual(r.status_of("lib_a"), TargetStatus.BUILT)  # fell back to local exec
        self.assertGreaterEqual(eng2.stats()["remote_errors"], 1)
        self.assertTrue(any("remote" in w.lower() for w in r.warnings))
        # Outputs are still correct (locally executed, verified).
        self.assertEqual(eng2.output_path("lib_a").read_text(encoding="utf-8"), "V1")
        self.assertEqual(eng2.output_path("app").read_text(encoding="utf-8"), "world\nV1")

    def test_corrupt_remote_action_record_raises_typed_error(self) -> None:
        key = "deadbeef"
        (self.remote.actions_dir / f"{key}.json").write_text("{not json", encoding="utf-8")
        with self.assertRaises(RemoteCacheError):
            self.remote.get_action(key)
        # The corrupt record was quarantined, not served.
        self.assertFalse((self.remote.actions_dir / f"{key}.json").exists())

    def test_sync_remote_pull_and_push_summaries(self) -> None:
        eng1 = BuildEngine(
            self.tmp, manifest=_manifest(), cache_dir=self.temp_dir("fb_cas_"), remote_cache=self.remote
        )
        self.assertTrue(eng1.build(push_remote=True).ok)

        # Pull into a fresh engine.
        eng2 = BuildEngine(
            self.tmp, manifest=_manifest(), cache_dir=self.temp_dir("fb_cas_"), remote_cache=self.remote
        )
        summary = eng2.sync_remote(direction="pull")
        self.assertEqual(summary["pulled_actions"], 2)
        self.assertGreaterEqual(summary["pulled_blobs"], 1)
        self.assertEqual(summary["errors"], [])
        self.assertEqual(summary["pushed_actions"], 0)

        # Everything pulled -> warm build is all local cache hits.
        r = eng2.build()
        self.assertTrue(r.ok)
        for o in r.outcomes.values():
            self.assertEqual(o.status, TargetStatus.CACHE_HIT)

        # Remove one blob from the remote so the later push must re-upload it.
        rec_a = [x for x in eng1.cas.all_actions().values() if x["target"] == "lib_a"][0]
        self._remote_blob_path(rec_a["outputs"]["a.out"]).unlink()

        eng3 = BuildEngine(
            self.tmp, manifest=_manifest(), cache_dir=self.temp_dir("fb_cas_"), remote_cache=self.remote
        )
        r3 = eng3.build()  # lib_a falls back to local exec (blob missing remotely)
        self.assertTrue(r3.ok)
        summary = eng3.sync_remote(direction="push")
        self.assertEqual(summary["pushed_actions"], 2)
        self.assertGreaterEqual(summary["pushed_blobs"], 1)
        self.assertEqual(summary["errors"], [])

    def test_sync_remote_offline_reports_errors_without_raising(self) -> None:
        eng = BuildEngine(
            self.tmp, manifest=_manifest(), cache_dir=self.temp_dir("fb_cas_"), remote_cache=self.remote
        )
        self.assertTrue(eng.build().ok)
        self.remote.offline = True
        summary = eng.sync_remote(direction="both")
        self.assertEqual(summary["pushed_actions"], 0)
        self.assertEqual(summary["pulled_actions"], 0)
        self.assertGreaterEqual(len(summary["errors"]), 1)

    def test_sync_remote_tolerates_corrupt_remote_entries(self) -> None:
        eng1 = BuildEngine(
            self.tmp, manifest=_manifest(), cache_dir=self.temp_dir("fb_cas_"), remote_cache=self.remote
        )
        self.assertTrue(eng1.build(push_remote=True).ok)
        # Corrupt one remote action record.
        bad = next(p for p in self.remote.actions_dir.glob("*.json"))
        bad.write_text("{{{corrupt", encoding="utf-8")

        eng2 = BuildEngine(
            self.tmp, manifest=_manifest(), cache_dir=self.temp_dir("fb_cas_"), remote_cache=self.remote
        )
        summary = eng2.sync_remote(direction="pull")
        self.assertEqual(len(summary["errors"]), 1)
        # The healthy record was still pulled; the corrupt one reported.
        self.assertEqual(summary["pulled_actions"], 1)
        self.assertEqual(summary["pulled_actions"] + len(summary["errors"]), 2)


if __name__ == "__main__":
    import unittest as _u

    _u.main()
