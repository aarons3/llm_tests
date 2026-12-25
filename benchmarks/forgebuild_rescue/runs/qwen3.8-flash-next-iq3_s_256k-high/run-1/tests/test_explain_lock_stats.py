"""Ticket #6 — explainability, lockfile verification & read-only stats."""

from __future__ import annotations

import unittest

from helpers import FbTestCase

from forgebuild import BuildEngine, TargetStatus
from forgebuild.errors import ForgeError, LockfileError


class TestExplain(FbTestCase):
    def build_engine(self) -> BuildEngine:
        ws = self.ws()
        self.write_file(ws, "a.txt", "one")
        self.write_file(ws, "b.txt", "two")
        manifest = {
            "targets": [
                {"name": "lib", "action": "upper", "sources": ["a.txt"], "outputs": ["a.out"]},
                {"name": "app", "action": "concat", "sources": ["b.txt"], "deps": ["lib"], "outputs": ["app.out"]},
            ]
        }
        eng = self.engine(ws, manifest, cache_dir=self.sub("cas"), build_dir=self.sub("out"))
        return eng

    def test_explain_reasons_matrix(self) -> None:
        eng = self.build_engine()
        self.assertEqual(eng.explain("lib")["reason"], "no_cache_entry")
        eng.build()
        self.assertEqual(eng.explain("lib")["reason"], "cache_hit")
        self.assertFalse(eng.explain("lib")["would_rebuild"])

        ws = eng.workspace_dir
        self.write_file(ws, "a.txt", "ONEX")  # different content
        rep = eng.explain("lib")
        self.assertEqual(rep["reason"], "source_changed")
        self.assertTrue(rep["would_rebuild"])
        self.assertIn("a.txt", rep["details"]["changed_files"])
        self.assertEqual(eng.explain("app")["reason"], "dep_changed")

        # restore content, then change env
        self.write_file(ws, "a.txt", "one")
        eng.build()
        lib = {"name": "lib", "action": "upper", "sources": ["a.txt"], "outputs": ["a.out"], "env": {"CFLAGS": "-O2"}}
        eng.load_manifest({"targets": [lib, dict(eng_manifest_app())]})
        self.assertEqual(eng.explain("lib")["reason"], "env_changed")

    def test_explain_toolchain_action_params(self) -> None:
        ws = self.ws()
        self.write_file(ws, "s.txt", "x")
        base = {"name": "t", "action": "template", "sources": ["s.txt"], "outputs": ["o.out"],
                "params": {"template": "{toolchain}|{P}", "P": "1"}, "env": {}}
        eng = self.engine(ws, {"targets": [base]}, cache_dir=self.sub("cas"), build_dir=self.sub("out"))
        eng.build()
        eng.load_manifest({"targets": [{**base, "toolchain": "gcc14"}]})
        self.assertEqual(eng.explain("t")["reason"], "toolchain_changed")
        eng.load_manifest({"targets": [{**base, "toolchain": "gcc14", "params": {"template": "{toolchain}|{P}", "P": "7"}}]})
        self.assertEqual(eng.explain("t")["reason"], "params_changed")
        eng.load_manifest({"targets": [{**base, "action": "upper", "params": {}}]})
        self.assertEqual(eng.explain("t")["reason"], "action_changed")

    def test_explain_unknown_target_raises(self) -> None:
        eng = self.build_engine()
        with self.assertRaises(ForgeError):
            eng.explain("nope")

    def test_explain_reflects_build_result_reasons(self) -> None:
        eng = self.build_engine()
        r1 = eng.build()
        self.assertEqual(r1.reasons, {"lib": "no_cache_entry", "app": "no_cache_entry"})
        self.write_file(eng.workspace_dir, "a.txt", "changed")
        r2 = eng.build()
        self.assertEqual(r2.reasons["lib"], "source_changed")
        self.assertEqual(r2.reasons["app"], "dep_changed")
        r3 = eng.build()
        self.assertTrue(all(v == "cache_hit" for v in r3.reasons.values()))


def eng_manifest_app() -> dict:
    return {"name": "app", "action": "concat", "sources": ["b.txt"], "deps": ["lib"], "outputs": ["app.out"]}


class TestLockfile(FbTestCase):
    def engine_with_build(self) -> BuildEngine:
        ws = self.ws()
        self.write_file(ws, "a.txt", "one")
        manifest = {"targets": [
            {"name": "lib", "action": "upper", "sources": ["a.txt"], "outputs": ["a.out"]},
            {"name": "app", "action": "concat", "sources": [], "deps": ["lib"], "outputs": ["app.out"]},
        ]}
        eng = self.engine(ws, manifest, cache_dir=self.sub("cas"), build_dir=self.sub("out"))
        eng.build()
        return eng

    def test_write_and_verify_ok(self) -> None:
        eng = self.engine_with_build()
        path = eng.write_lockfile()
        self.assertTrue(path.is_file())
        rep = eng.verify_lockfile()
        self.assertTrue(rep["ok"], rep)
        self.assertEqual(rep["added"], [])
        self.assertEqual(rep["removed"], [])
        self.assertEqual(rep["changed"], [])

    def test_lockfile_contains_action_keys_and_output_digests(self) -> None:
        import json
        eng = self.engine_with_build()
        eng.write_lockfile()
        data = json.loads(eng.lock_path.read_text(encoding="utf-8"))
        self.assertEqual(data["version"], 2)
        entry = data["targets"]["lib"]
        self.assertIn("action_key", entry)
        self.assertEqual(set(entry["outputs"]), {"a.out"})
        acts = eng.cas.all_actions()
        self.assertIn(entry["action_key"], acts)

    def test_drift_added_removed_changed(self) -> None:
        eng = self.engine_with_build()
        eng.write_lockfile()
        # added target
        ws = eng.workspace_dir
        self.write_file(ws, "z.txt", "z")
        eng.load_manifest({"targets": [
            {"name": "lib", "action": "upper", "sources": ["a.txt"], "outputs": ["a.out"]},
            {"name": "app", "action": "concat", "sources": [], "deps": ["lib"], "outputs": ["app.out"]},
            {"name": "zz", "action": "upper", "sources": ["z.txt"], "outputs": ["z.out"]},
        ]})
        rep = eng.verify_lockfile()
        self.assertFalse(rep["ok"])
        self.assertEqual(rep["added"], ["zz"])
        # removed back + env change on lib
        eng.load_manifest({"targets": [
            {"name": "lib", "action": "upper", "sources": ["a.txt"], "outputs": ["a.out"], "env": {"V": "2"}},
            {"name": "app", "action": "concat", "sources": [], "deps": ["lib"], "outputs": ["app.out"]},
        ]})
        rep = eng.verify_lockfile()
        self.assertEqual(rep["added"], [])
        self.assertIn("lib", rep["changed"])
        self.assertIn("env", rep["changes"]["lib"])
        self.assertIn("action_key", rep["changes"]["lib"])

    def test_removed_target_reported(self) -> None:
        eng = self.engine_with_build()
        eng.write_lockfile()
        eng.load_manifest({"targets": [
            {"name": "lib", "action": "upper", "sources": ["a.txt"], "outputs": ["a.out"]},
        ]})
        rep = eng.verify_lockfile()
        self.assertFalse(rep["ok"])
        self.assertEqual(rep["removed"], ["app"])

    def test_missing_blobs_reported(self) -> None:
        eng = self.engine_with_build()
        eng.write_lockfile()
        key = next(iter(eng.cas.all_actions()))
        for digest in eng.cas.all_actions()[key]["outputs"].values():
            eng.cas.blob_path(digest).unlink()
        rep = eng.verify_lockfile()
        self.assertFalse(rep["ok"])
        self.assertTrue(rep["missing_blobs"])

    def test_corrupt_lockfile_raises(self) -> None:
        eng = self.engine_with_build()
        eng.write_lockfile()
        eng.lock_path.write_text("{{{", encoding="utf-8")
        with self.assertRaises(LockfileError):
            eng.verify_lockfile()

    def test_missing_lockfile_raises(self) -> None:
        eng = self.engine_with_build()
        with self.assertRaises(LockfileError):
            eng.verify_lockfile()

    def test_lockfile_written_atomically(self) -> None:
        eng = self.engine_with_build()
        p = eng.write_lockfile()
        # no temp leftovers next to the lockfile
        leftovers = [q.name for q in p.parent.iterdir() if q.name.startswith(".tmp-")]
        self.assertEqual(leftovers, [])


class TestStats(FbTestCase):
    def test_stats_accuracy_and_read_only(self) -> None:
        ws = self.ws()
        self.write_file(ws, "a.txt", "one")
        eng = self.engine(
            ws,
            {"targets": [
                {"name": "lib", "action": "upper", "sources": ["a.txt"], "outputs": ["a.out"]},
                {"name": "app", "action": "concat", "sources": [], "deps": ["lib"], "outputs": ["app.out"]},
            ]},
            cache_dir=self.sub("cas"), build_dir=self.sub("out"),
        )
        eng.build()
        s1 = eng.stats()
        self.assertEqual(s1["builds"], 1)
        self.assertEqual(s1["targets_built"], 2)
        self.assertEqual(s1["cache_hits"], 0)
        self.assertEqual(s1["cache_misses"], 2)
        self.assertEqual(s1["cas"]["actions"], 2)
        # both targets' outputs happen to have identical bytes -> single CAS blob
        self.assertEqual(s1["cas"]["blobs"], 1)
        self.assertGreater(s1["cas"]["bytes"], 0)

        s2a, s2b = eng.stats(), eng.stats()
        self.assertEqual(s2a, s2b, "stats() must be read-only/idempotent")

        eng.build()
        s3 = eng.stats()
        self.assertEqual(s3["builds"], 2)
        self.assertEqual(s3["cache_hits"], 2)
        self.assertEqual(s3["targets_built"], 2)
        self.assertEqual(s3["remote_errors"], 0)

    def test_stats_track_remote_hits_and_errors(self) -> None:
        from forgebuild import RemoteCache
        ws = self.ws()
        self.write_file(ws, "a.txt", "one")
        manifest = {"targets": [{"name": "lib", "action": "upper", "sources": ["a.txt"], "outputs": ["a.out"]}]}
        rd = self.sub("remote")
        e1 = self.engine(ws, manifest, cache_dir=self.sub("c1"), build_dir=self.sub("o1"), remote_cache=RemoteCache(rd))
        e1.build(push_remote=True)
        e2 = self.engine(ws, manifest, cache_dir=self.sub("c2"), build_dir=self.sub("o2"),
                         remote_cache=RemoteCache(self.sub("r2"), offline=True))
        e2.build()
        self.assertGreaterEqual(e2.stats()["remote_errors"], 1)
        e3 = self.engine(ws, manifest, cache_dir=self.sub("c3"), build_dir=self.sub("o3"), remote_cache=RemoteCache(rd))
        e3.build()
        self.assertEqual(e3.stats()["remote_hits"], 1)
        self.assertEqual(e3.stats()["cache_hits"], 0)


if __name__ == "__main__":
    unittest.main()
