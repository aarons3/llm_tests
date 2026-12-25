import os, shutil, tempfile, unittest
from pathlib import Path
from forgebuild import BuildEngine, TargetStatus
from forgebuild.errors import ManifestError


class Base(unittest.TestCase):
    def setUp(self):
        self.tmp = Path(tempfile.mkdtemp(prefix="fb_prof_"))
    def tearDown(self):
        shutil.rmtree(self.tmp, ignore_errors=True)
    def write(self, n, t): (self.tmp / n).write_text(t, encoding="utf-8")


class TestProfiles(Base):
    def manifest(self):
        return {"profiles":{
            "debug":{"env":{"OPT":"0","MODE":"dbg"},"toolchain":"clang16"},
            "release":{"env":{"OPT":"3","MODE":"rel"},"toolchain":"clang17"}},
            "targets":[
                {"name":"t","action":"json_summary","sources":["a.txt"],"outputs":["t.json"]},
                {"name":"pinned","action":"json_summary","sources":["a.txt"],"outputs":["p.json"],"env":{"OPT":"9"},"toolchain":"gcc13"},
            ]}

    def test_profile_precedence_and_isolation(self):
        self.write("a.txt", "hi")
        eng = BuildEngine(self.tmp, manifest=self.manifest())
        eng.build(profile="debug")
        import json
        d = json.loads(eng.output_path("t").read_text(encoding="utf-8"))
        self.assertEqual(d["env"], {"MODE": "dbg", "OPT": "0"}); self.assertEqual(d["toolchain"], "clang16")
        self.assertEqual(eng.build(profile="debug").status_of("t"), TargetStatus.CACHE_HIT)
        # target-declared env/toolchain win over profile
        p = json.loads(eng.output_path("pinned").read_text(encoding="utf-8"))
        self.assertEqual(p["env"]["OPT"], "9"); self.assertEqual(p["toolchain"], "gcc13")
        # release must not hit debug cache
        r = eng.build(profile="release")
        self.assertEqual(r.status_of("t"), TargetStatus.BUILT)
        d2 = json.loads(eng.output_path("t").read_text(encoding="utf-8"))
        self.assertEqual(d2["toolchain"], "clang17"); self.assertEqual(d2["env"]["OPT"], "3")
        self.assertEqual(eng.build(profile="release").status_of("t"), TargetStatus.CACHE_HIT)
        # Latest record is release; debug explain correctly reports a rebuild need
        self.assertTrue(eng.explain("t", profile="debug")["would_rebuild"])
        eng.build(profile="debug")
        self.assertEqual(eng.explain("t", profile="debug")["reason"], "cache_hit")

    def test_unknown_profile(self):
        self.write("a.txt", "hi")
        eng = BuildEngine(self.tmp, manifest=self.manifest())
        with self.assertRaises(ManifestError): eng.build(profile="nope")
        with self.assertRaises(ManifestError): eng.explain("t", profile="nope")
        with self.assertRaises(ManifestError): eng.write_lockfile(profile="nope")


class TestTamper(Base):
    def test_output_tamper_same_size_mtime(self):
        self.write("a.txt", "hello")
        eng = BuildEngine(self.tmp, manifest={"targets":[{"name":"t","action":"upper","sources":["a.txt"],"outputs":["t.out"]}]})
        eng.build()
        out = eng.output_path("t")
        orig_mtime = out.stat().st_mtime
        out.write_text("HELLO", encoding="utf-8")  # same length as HELLO? original HELLO len5
        # Actually tamper with different content same length
        out.write_text("XXXXX", encoding="utf-8")
        os.utime(out, (orig_mtime, orig_mtime))
        r = eng.build()
        self.assertEqual(r.status_of("t"), TargetStatus.CACHE_HIT)
        self.assertEqual(out.read_text(encoding="utf-8"), "HELLO")

    def test_deleted_output_restored(self):
        self.write("a.txt", "hello")
        eng = BuildEngine(self.tmp, manifest={"targets":[{"name":"t","action":"upper","sources":["a.txt"],"outputs":["t.out"]}]})
        eng.build(); eng.output_path("t").unlink()
        r = eng.build()
        self.assertEqual(r.status_of("t"), TargetStatus.CACHE_HIT)
        self.assertEqual(eng.output_path("t").read_text(encoding="utf-8"), "HELLO")


if __name__ == "__main__":
    unittest.main()
