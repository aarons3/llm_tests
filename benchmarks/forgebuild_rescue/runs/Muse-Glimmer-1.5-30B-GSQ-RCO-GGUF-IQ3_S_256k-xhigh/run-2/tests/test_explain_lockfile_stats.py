from __future__ import annotations

from forgebuild import BuildEngine, TargetStatus
from helpers import TempWorkspace


class TestExplainLockfileStats(TempWorkspace):
    def _eng(self, **kw):
        self.write("a.txt", "hello")
        self.write("b.txt", "world")
        return BuildEngine(self.tmp, manifest={"targets": [
            {"name": "lib", "action": "upper", "sources": ["a.txt"], "outputs": ["lib.out"], **kw},
            {"name": "app", "action": "concat", "sources": ["b.txt"], "deps": ["lib"], "outputs": ["app.out"]},
        ]})

    def test_explain_cache_hit_then_source_changed(self):
        eng = self._eng()
        eng.build()
        info = eng.explain("lib")
        self.assertEqual(info["reason"], "cache_hit")
        self.assertFalse(info["would_rebuild"])
        self.write("a.txt", "changed")
        info = eng.explain("lib")
        self.assertEqual(info["reason"], "source_changed")
        self.assertTrue(info["would_rebuild"])
        self.assertIn("sources_changed", info["details"])

    def test_explain_no_cache_entry_fresh(self):
        eng = self._eng()
        info = eng.explain("lib")
        self.assertEqual(info["reason"], "no_cache_entry")
        self.assertTrue(info["would_rebuild"])

    def test_explain_env_and_dep_changes(self):
        eng = self._eng()
        eng.build()
        eng2 = BuildEngine(self.tmp, manifest={"targets": [
            {"name": "lib", "action": "upper", "sources": ["a.txt"], "outputs": ["lib.out"], "env": {"X": "1"}},
            {"name": "app", "action": "concat", "sources": ["b.txt"], "deps": ["lib"], "outputs": ["app.out"]},
        ]})
        self.assertEqual(eng2.explain("lib")["reason"], "env_changed")
        # Dep change: lib source changed -> app explain should rebuild.
        self.write("a.txt", "newlib")
        info = eng.explain("app")
        self.assertTrue(info["would_rebuild"])
        self.assertIn(info["reason"], ("dep_changed", "source_changed", "no_cache_entry"))

    def test_build_result_reasons_populated(self):
        eng = self._eng()
        r1 = eng.build()
        self.assertEqual(r1.reasons["lib"], "no_cache_entry")
        self.assertEqual(r1.reasons["app"], "no_cache_entry")
        r2 = eng.build()
        self.assertEqual(r2.reasons["lib"], "cache_hit")
        self.write("a.txt", "v2")
        r3 = eng.build()
        self.assertEqual(r3.reasons["lib"], "source_changed")
        self.assertEqual(r3.reasons["app"], "dep_changed")

    def test_explain_missing_output(self):
        eng = self._eng()
        eng.build()
        eng.output_path("lib").unlink()
        info = eng.explain("lib")
        self.assertEqual(info["reason"], "missing_output")
        self.assertTrue(info["would_rebuild"])

    def test_lockfile_drift_added_removed_changed(self):
        eng = self._eng()
        eng.build()
        eng.write_lockfile()
        self.assertTrue(eng.verify_lockfile()["ok"])
        # Change source -> changed
        self.write("a.txt", "drifted")
        rep = eng.verify_lockfile()
        self.assertFalse(rep["ok"])
        self.assertIn("lib", rep["changed"])
        # Rebuild and re-lock, then add a target.
        eng.build()
        eng.write_lockfile()
        eng2 = BuildEngine(self.tmp, manifest={"targets": [
            {"name": "lib", "action": "upper", "sources": ["a.txt"], "outputs": ["lib.out"]},
            {"name": "app", "action": "concat", "sources": ["b.txt"], "deps": ["lib"], "outputs": ["app.out"]},
            {"name": "extra", "action": "upper", "sources": ["b.txt"], "outputs": ["extra.out"]},
        ]})
        rep = eng2.verify_lockfile()
        self.assertFalse(rep["ok"])
        self.assertEqual(rep["added"], ["extra"])

    def test_lockfile_missing_blob(self):
        eng = self._eng()
        eng.build()
        eng.write_lockfile()
        key = list(eng.cas.all_actions())[0]
        digest = eng.cas.all_actions()[key]["outputs"].popitem()[1] if False else list(eng.cas.all_actions()[key]["outputs"].values())[0]
        eng.cas.blob_path(digest).unlink()
        rep = eng.verify_lockfile()
        self.assertFalse(rep["ok"])
        self.assertIn(digest, rep["missing_blobs"])

    def test_lockfile_has_action_keys_and_toolchain(self):
        eng = self._eng()
        eng.build()
        p = eng.write_lockfile()
        import json
        data = json.loads(p.read_text(encoding="utf-8"))
        entry = data["targets"]["lib"]
        self.assertIn("action_key", entry)
        self.assertEqual(entry["toolchain"], "default")
        self.assertIn("lib.out", entry["outputs"])

    def test_stats_read_only_and_accurate(self):
        eng = self._eng()
        eng.build()
        before = eng.stats()
        idx_mtime = eng.cas.index_path.stat().st_mtime_ns if eng.cas.index_path.exists() else None
        after = eng.stats()
        self.assertEqual(before, after)
        self.assertEqual(after["builds"], 1)
        self.assertEqual(after["cache_hits"], 0)
        self.assertEqual(after["targets_built"], 2)
        self.assertEqual(after["cas"]["actions"], 2)
        if idx_mtime is not None:
            self.assertEqual(eng.cas.index_path.stat().st_mtime_ns, idx_mtime)
        eng.build()
        st = eng.stats()
        self.assertEqual(st["builds"], 2)
        self.assertEqual(st["cache_hits"], 2)
