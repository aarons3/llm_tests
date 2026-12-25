import json
import shutil
import tempfile
import unittest
from pathlib import Path

from forgebuild import BuildEngine, ManifestError, TargetStatus


class Ticket8(unittest.TestCase):
    def setUp(self):
        self.tmp = Path(tempfile.mkdtemp(prefix="fb_t8_"))
        (self.tmp / "a.txt").write_text("hi", encoding="utf-8")
        self.manifest = {
            "profiles": {
                "debug": {"env": {"OPT": "0", "MODE": "dbg"}, "toolchain": "clang16"},
                "release": {"env": {"OPT": "3", "MODE": "rel"}, "toolchain": "clang17"},
            },
            "targets": [
                {"name": "t1", "action": "json_summary", "sources": ["a.txt"], "outputs": ["t1.out"]},
                {"name": "t2", "action": "json_summary", "sources": ["a.txt"], "outputs": ["t2.out"],
                 "env": {"OPT": "99"}, "toolchain": "custom"},
            ],
        }

    def tearDown(self):
        shutil.rmtree(self.tmp, ignore_errors=True)

    def test_profile_env_and_toolchain(self):
        eng = BuildEngine(self.tmp, manifest=self.manifest)
        eng.build(profile="debug")
        data = json.loads(eng.output_path("t1").read_text(encoding="utf-8"))
        self.assertEqual(data["env"], {"MODE": "dbg", "OPT": "0"})
        self.assertEqual(data["toolchain"], "clang16")
        # t2: explicit env overrides profile, explicit toolchain kept
        data2 = json.loads(eng.output_path("t2").read_text(encoding="utf-8"))
        self.assertEqual(data2["env"]["OPT"], "99")
        self.assertEqual(data2["env"]["MODE"], "dbg")
        self.assertEqual(data2["toolchain"], "custom")

    def test_profile_switch_no_stale_hit(self):
        eng = BuildEngine(self.tmp, manifest=self.manifest)
        eng.build(profile="debug")
        self.assertEqual(eng.build(profile="debug").status_of("t1"), TargetStatus.CACHE_HIT)
        r = eng.build(profile="release")
        self.assertEqual(r.status_of("t1"), TargetStatus.BUILT)
        data = json.loads(eng.output_path("t1").read_text(encoding="utf-8"))
        self.assertEqual(data["env"]["OPT"], "3")
        self.assertEqual(data["toolchain"], "clang17")
        # Switching back hits debug cache again
        self.assertEqual(eng.build(profile="debug").status_of("t1"), TargetStatus.CACHE_HIT)

    def test_unknown_profile_raises(self):
        eng = BuildEngine(self.tmp, manifest=self.manifest)
        with self.assertRaises(ManifestError):
            eng.build(profile="nope")
        with self.assertRaises(ManifestError):
            eng.explain("t1", profile="nope")
        with self.assertRaises(ManifestError):
            eng.write_lockfile(profile="nope")
        with self.assertRaises(ManifestError):
            eng.verify_lockfile(profile="nope")

    def test_profile_explain_and_lockfile(self):
        eng = BuildEngine(self.tmp, manifest=self.manifest)
        eng.build(profile="debug")
        self.assertFalse(eng.explain("t1", profile="debug")["would_rebuild"])
        self.assertTrue(eng.explain("t1", profile="release")["would_rebuild"])
        eng.write_lockfile(profile="debug")
        self.assertTrue(eng.verify_lockfile(profile="debug")["ok"])
        self.assertFalse(eng.verify_lockfile(profile="release")["ok"])

    def test_output_tamper_same_size_restored(self):
        eng = BuildEngine(self.tmp, manifest={"targets": [
            {"name": "t", "action": "copy", "sources": ["a.txt"], "outputs": ["out.txt"]}]})
        eng.build()
        out = eng.output_path("t")
        self.assertEqual(out.read_text(encoding="utf-8"), "hi")
        out.write_text("HI", encoding="utf-8")  # same size, different content
        r = eng.build()
        self.assertTrue(r.ok)
        self.assertEqual(out.read_text(encoding="utf-8"), "hi")

    def test_output_deleted_restored(self):
        eng = BuildEngine(self.tmp, manifest={"targets": [
            {"name": "t", "action": "copy", "sources": ["a.txt"], "outputs": ["out.txt"]}]})
        eng.build()
        eng.output_path("t").unlink()
        eng.build()
        self.assertEqual(eng.output_path("t").read_text(encoding="utf-8"), "hi")


if __name__ == "__main__":
    unittest.main()
