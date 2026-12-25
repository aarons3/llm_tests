"""Ticket #6 — build explainability, atomic lockfile verification with drift
reporting, and read-only accurate stats."""

from __future__ import annotations

import json

from forgebuild import BuildEngine, TargetStatus
from forgebuild.errors import LockfileError

from support import ForgeTestCase


class TestExplain(ForgeTestCase):
    def setUp(self) -> None:
        super().setUp()
        self.write_file("a.txt", "v1")
        self.write_file("b.txt", "world")
        self.manifest = {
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

    def test_explain_cache_hit_and_no_cache_entry(self) -> None:
        eng = BuildEngine(self.tmp, manifest=self.manifest)
        ex = eng.explain("lib_a")
        self.assertTrue(ex["would_rebuild"])
        self.assertEqual(ex["reason"], "no_cache_entry")

        eng.build()
        ex = eng.explain("lib_a")
        self.assertFalse(ex["would_rebuild"])
        self.assertEqual(ex["reason"], "cache_hit")
        self.assertIn("outputs", ex["details"])

        ex_app = eng.explain("app")
        self.assertEqual(ex_app["reason"], "cache_hit")

    def test_explain_source_changed(self) -> None:
        eng = BuildEngine(self.tmp, manifest=self.manifest)
        eng.build()
        self.write_file("a.txt", "v2")  # same length
        ex = eng.explain("lib_a")
        self.assertTrue(ex["would_rebuild"])
        self.assertEqual(ex["reason"], "source_changed")
        changed = ex["details"]["sources"]["changed"]
        self.assertEqual(len(changed), 1)
        self.assertEqual(changed[0]["path"], "a.txt")
        self.assertNotEqual(changed[0]["old"], changed[0]["new"])

    def test_explain_dep_changed(self) -> None:
        eng = BuildEngine(self.tmp, manifest=self.manifest)
        eng.build()
        self.write_file("a.txt", "v2")
        ex = eng.explain("app")
        self.assertTrue(ex["would_rebuild"])
        self.assertEqual(ex["reason"], "dep_changed")
        self.assertIn("lib_a", ex["details"]["deps"])

    def test_explain_env_toolchain_action_params_changed(self) -> None:
        eng = BuildEngine(self.tmp, manifest=self.manifest)
        eng.build()

        man = json.loads(json.dumps(self.manifest))
        man["targets"][0]["env"] = {"X": "1"}
        eng.load_manifest(man)
        self.assertEqual(eng.explain("lib_a")["reason"], "env_changed")

        man["targets"][0].pop("env")
        man["targets"][0]["toolchain"] = "clang99"
        eng.load_manifest(man)
        self.assertEqual(eng.explain("lib_a")["reason"], "toolchain_changed")

        man["targets"][0]["toolchain"] = "default"
        man["targets"][0]["action"] = "copy"
        eng.load_manifest(man)
        self.assertEqual(eng.explain("lib_a")["reason"], "action_changed")

        man["targets"][0]["action"] = "upper"
        man["targets"][0]["params"] = {"note": "changed"}
        eng.load_manifest(man)
        self.assertEqual(eng.explain("lib_a")["reason"], "params_changed")

    def test_explain_missing_output_and_corrupt_cache(self) -> None:
        eng = BuildEngine(self.tmp, manifest=self.manifest)
        eng.build()
        rec = [r for r in eng.cas.all_actions().values() if r["target"] == "lib_a"][0]
        digest = rec["outputs"]["a.out"]

        # Missing blob -> missing_output
        eng.cas.blob_path(digest).unlink()
        ex = eng.explain("lib_a")
        self.assertTrue(ex["would_rebuild"])
        self.assertEqual(ex["reason"], "missing_output")

        # Corrupt blob -> corrupt_cache
        eng.build()  # self-heal first
        eng.cas.blob_path(digest).write_bytes(b"corrupt")
        ex = eng.explain("lib_a")
        self.assertTrue(ex["would_rebuild"])
        self.assertEqual(ex["reason"], "corrupt_cache")

    def test_explain_unknown_target_raises(self) -> None:
        eng = BuildEngine(self.tmp, manifest=self.manifest)
        from forgebuild import ForgeError

        with self.assertRaises(ForgeError):
            eng.explain("ghost")

    def test_build_result_reasons_populated(self) -> None:
        eng = BuildEngine(self.tmp, manifest=self.manifest)
        r1 = eng.build()
        self.assertEqual(r1.reasons, {"lib_a": "no_cache_entry", "app": "no_cache_entry"})
        self.write_file("a.txt", "v2")
        r2 = eng.build()
        self.assertEqual(r2.reasons["lib_a"], "source_changed")
        self.assertEqual(r2.reasons["app"], "dep_changed")
        r3 = eng.build()
        self.assertEqual(r3.reasons, {"lib_a": "cache_hit", "app": "cache_hit"})


class TestLockfile(ForgeTestCase):
    def setUp(self) -> None:
        super().setUp()
        self.write_file("a.txt", "v1")
        self.manifest = {
            "targets": [
                {"name": "t1", "action": "upper", "sources": ["a.txt"], "outputs": ["t1.out"]},
                {"name": "t2", "action": "copy", "sources": ["a.txt"], "outputs": ["t2.out"], "deps": ["t1"]},
            ]
        }

    def test_write_verify_roundtrip_and_atomicity(self) -> None:
        eng = BuildEngine(self.tmp, manifest=self.manifest)
        eng.build()
        p = eng.write_lockfile()
        self.assertTrue(p.is_file())
        data = json.loads(p.read_text(encoding="utf-8"))
        self.assertEqual(data["version"], 2)
        for name, entry in data["targets"].items():
            self.assertIn("action_key", entry)
            self.assertIn("outputs", entry)
            self.assertIn("toolchain", entry)
        # No temp files leaked next to the lockfile.
        leftovers = [q.name for q in self.tmp.iterdir() if ".tmp-" in q.name]
        self.assertEqual(leftovers, [])

        rep = eng.verify_lockfile()
        self.assertTrue(rep["ok"])
        self.assertEqual(rep["added"], [])
        self.assertEqual(rep["removed"], [])
        self.assertEqual(rep["changed"], [])
        self.assertEqual(rep["missing_blobs"], [])

    def test_drift_detection(self) -> None:
        eng = BuildEngine(self.tmp, manifest=self.manifest)
        eng.build()
        eng.write_lockfile()

        # Source change -> changed target, action key drift.
        self.write_file("a.txt", "v2")
        rep = eng.verify_lockfile()
        self.assertFalse(rep["ok"])
        self.assertIn("t1", rep["changed"])
        self.assertIn("t2", rep["changed"])
        self.assertIn("action_key", rep["changed_details"]["t1"])

        # Re-lock, then add a target -> added.
        eng.write_lockfile()
        man = json.loads(json.dumps(self.manifest))
        man["targets"].append(
            {"name": "t3", "action": "copy", "sources": ["a.txt"], "outputs": ["t3.out"]}
        )
        eng.load_manifest(man)
        rep = eng.verify_lockfile()
        self.assertFalse(rep["ok"])
        self.assertEqual(rep["added"], ["t3"])

        # Remove a target -> removed.
        eng.write_lockfile()
        man["targets"] = [t for t in man["targets"] if t["name"] != "t2"]
        eng.load_manifest(man)
        rep = eng.verify_lockfile()
        self.assertFalse(rep["ok"])
        self.assertEqual(rep["removed"], ["t2"])

    def test_missing_blobs_reported(self) -> None:
        eng = BuildEngine(self.tmp, manifest=self.manifest)
        eng.build()
        eng.write_lockfile()
        rec = [r for r in eng.cas.all_actions().values() if r["target"] == "t1"][0]
        eng.cas.blob_path(rec["outputs"]["t1.out"]).unlink()
        rep = eng.verify_lockfile()
        self.assertFalse(rep["ok"])
        self.assertEqual(len(rep["missing_blobs"]), 1)
        self.assertEqual(rep["missing_blobs"][0]["target"], "t1")
        self.assertEqual(rep["missing_blobs"][0]["output"], "t1.out")

    def test_missing_lockfile_raises(self) -> None:
        eng = BuildEngine(self.tmp, manifest=self.manifest)
        with self.assertRaises(LockfileError):
            eng.verify_lockfile()

    def test_pinned_digests_cover_all_outputs(self) -> None:
        eng = BuildEngine(self.tmp, manifest=self.manifest)
        eng.build()
        eng.write_lockfile()
        pinned = eng.lockfile.pinned_digests()
        for rec in eng.cas.all_actions().values():
            for digest in rec["outputs"].values():
                self.assertIn(digest, pinned)


class TestStats(ForgeTestCase):
    def test_stats_read_only_and_accurate(self) -> None:
        self.write_file("a.txt", "v1")
        self.write_file("b.txt", "world")
        manifest = {
            "targets": [
                {"name": "lib_a", "action": "upper", "sources": ["a.txt"], "outputs": ["a.out"]},
                {
                    "name": "app",
                    "action": "concat",
                    "sources": ["b.txt"],
                    "deps": ["lib_a"],
                    "outputs": ["app.out"],
                },
                {"name": "boom", "action": "fail", "sources": ["a.txt"], "outputs": ["b.out"]},
            ]
        }
        eng = BuildEngine(self.tmp, manifest=manifest)

        s0 = eng.stats()
        self.assertEqual(s0["builds"], 0)
        self.assertEqual(s0["cache_hits"], 0)

        r = eng.build(targets=["lib_a", "app"], keep_going=True)
        self.assertTrue(r.ok)
        s1 = eng.stats()
        self.assertEqual(s1["builds"], 1)
        self.assertEqual(s1["cache_misses"], 2)
        self.assertEqual(s1["targets_built"], 2)
        self.assertEqual(s1["cache_hits"], 0)

        # stats() must not mutate engine state.
        self.assertEqual(eng.stats(), s1)

        r2 = eng.build(targets=["lib_a", "app"])
        s2 = eng.stats()
        self.assertEqual(s2["builds"], 2)
        self.assertEqual(s2["cache_hits"], 2)
        self.assertEqual(s2["cache_misses"], 2)

        # Failure accounting.
        r3 = eng.build(targets=["boom"])
        self.assertFalse(r3.ok)
        s3 = eng.stats()
        self.assertEqual(s3["targets_failed"], 1)
        self.assertEqual(s3["builds"], 3)

        # CAS block reflects real store contents.
        self.assertIn("cas", s3)
        self.assertGreaterEqual(s3["cas"]["actions"], 2)
        self.assertGreaterEqual(s3["cas"]["blobs"], 2)
        self.assertEqual(s3["targets_loaded"], 3)

    def test_stats_skipped_counted(self) -> None:
        self.write_file("a.txt", "v1")
        manifest = {
            "targets": [
                {"name": "boom", "action": "fail", "sources": ["a.txt"], "outputs": ["f.out"]},
                {"name": "child", "action": "concat", "sources": [], "outputs": ["c.out"], "deps": ["boom"]},
            ]
        }
        eng = BuildEngine(self.tmp, manifest=manifest)
        r = eng.build(keep_going=True)
        self.assertFalse(r.ok)
        self.assertEqual(r.status_of("child"), TargetStatus.SKIPPED)
        self.assertEqual(eng.stats()["targets_skipped"], 1)


if __name__ == "__main__":
    import unittest as _u

    _u.main()
