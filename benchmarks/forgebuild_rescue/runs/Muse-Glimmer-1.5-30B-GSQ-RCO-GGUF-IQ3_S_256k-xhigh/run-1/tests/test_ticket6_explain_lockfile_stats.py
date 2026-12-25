import copy
import shutil
import tempfile
import unittest
from pathlib import Path

from forgebuild import BuildEngine, TargetStatus


class Ticket6(unittest.TestCase):
    def setUp(self):
        self.tmp = Path(tempfile.mkdtemp(prefix="fb_t6_"))
        (self.tmp / "a.txt").write_text("hello", encoding="utf-8")
        (self.tmp / "b.txt").write_text("world", encoding="utf-8")
        self.manifest = {"targets": [
            {"name": "lib", "action": "upper", "sources": ["a.txt"], "outputs": ["a.out"]},
            {"name": "app", "action": "concat", "sources": ["b.txt"], "deps": ["lib"], "outputs": ["app.out"]},
        ]}

    def tearDown(self):
        shutil.rmtree(self.tmp, ignore_errors=True)

    def test_explain_cache_hit_and_no_cache(self):
        eng = BuildEngine(self.tmp, manifest=self.manifest)
        ex = eng.explain("lib")
        self.assertTrue(ex["would_rebuild"])
        self.assertEqual(ex["reason"], "no_cache_entry")
        eng.build()
        ex = eng.explain("lib")
        self.assertFalse(ex["would_rebuild"])
        self.assertEqual(ex["reason"], "cache_hit")

    def test_explain_source_and_dep_changed(self):
        eng = BuildEngine(self.tmp, manifest=self.manifest)
        eng.build()
        (self.tmp / "a.txt").write_text("changed!", encoding="utf-8")
        self.assertEqual(eng.explain("lib")["reason"], "source_changed")
        self.assertEqual(eng.explain("app")["reason"], "dep_changed")
        r = eng.build()
        self.assertEqual(r.reasons["lib"], "source_changed")
        self.assertEqual(r.reasons["app"], "dep_changed")

    def test_explain_env_toolchain_action(self):
        eng = BuildEngine(self.tmp, manifest=self.manifest)
        eng.build()
        m = copy.deepcopy(self.manifest)
        m["targets"][0]["env"] = {"X": "1"}
        eng.load_manifest(m)
        self.assertEqual(eng.explain("lib")["reason"], "env_changed")
        m["targets"][0]["env"] = {}
        m["targets"][0]["toolchain"] = "tcX"
        eng.load_manifest(m)
        self.assertEqual(eng.explain("lib")["reason"], "toolchain_changed")
        m["targets"][0]["toolchain"] = "default"
        m["targets"][0]["action"] = "copy"
        eng.load_manifest(m)
        self.assertEqual(eng.explain("lib")["reason"], "action_changed")

    def test_explain_missing_and_corrupt(self):
        eng = BuildEngine(self.tmp, manifest=self.manifest)
        eng.build()
        blobs = [p for p in eng.cas.blobs_dir.rglob("*") if p.is_file()]
        # Corrupt one blob -> explain should report corrupt_cache for its owner
        # Find lib's blob via a fresh check: corrupt all, lib explain uses its key
        for p in blobs:
            p.write_bytes(b"corrupt!")
        self.assertEqual(eng.explain("lib")["reason"], "corrupt_cache")

    def test_lockfile_verify_ok_and_drift(self):
        eng = BuildEngine(self.tmp, manifest=self.manifest)
        eng.build()
        eng.write_lockfile()
        self.assertTrue(eng.verify_lockfile()["ok"])
        (self.tmp / "a.txt").write_text("drifted", encoding="utf-8")
        rep = eng.verify_lockfile()
        self.assertFalse(rep["ok"])
        self.assertIn("lib", rep["changed"])

    def test_lockfile_added_removed(self):
        eng = BuildEngine(self.tmp, manifest=self.manifest)
        eng.build()
        eng.write_lockfile()
        m = copy.deepcopy(self.manifest)
        m["targets"].append({"name": "extra", "action": "copy", "sources": ["b.txt"], "outputs": ["e.out"]})
        eng.load_manifest(m)
        rep = eng.verify_lockfile()
        self.assertFalse(rep["ok"])
        self.assertEqual(rep["added"], ["extra"])
        m2 = copy.deepcopy(self.manifest)
        eng.load_manifest(m2)
        self.assertTrue(eng.verify_lockfile()["ok"])

    def test_lockfile_missing_blobs(self):
        eng = BuildEngine(self.tmp, manifest=self.manifest)
        eng.build()
        eng.write_lockfile()
        for p in list(eng.cas.blobs_dir.rglob("*")):
            if p.is_file():
                p.unlink()
        rep = eng.verify_lockfile()
        self.assertFalse(rep["ok"])
        self.assertTrue(rep["missing_blobs"])

    def test_stats_read_only_and_accurate(self):
        eng = BuildEngine(self.tmp, manifest=self.manifest)
        eng.build()
        s1 = eng.stats()
        s2 = eng.stats()
        self.assertEqual(s1, s2)
        self.assertEqual(s1["builds"], 1)
        self.assertEqual(s1["targets_built"], 2)
        self.assertEqual(s1["cache_misses"], 2)
        self.assertEqual(s1["cas"]["actions"], 2)
        self.assertEqual(s1["cas"]["blobs"], 2)
        eng.build()  # warm hits
        s3 = eng.stats()
        self.assertEqual(s3["builds"], 2)
        self.assertEqual(s3["cache_hits"], 2)
        self.assertEqual(s3["targets_built"], 2)


if __name__ == "__main__":
    unittest.main()
