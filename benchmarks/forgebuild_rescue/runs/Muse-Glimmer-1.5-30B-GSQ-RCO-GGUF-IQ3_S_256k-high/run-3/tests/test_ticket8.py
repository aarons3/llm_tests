import os, shutil, tempfile, unittest
from pathlib import Path
from forgebuild import BuildEngine, ManifestError, TargetStatus

class Base(unittest.TestCase):
    def setUp(self):
        self.tmp=Path(tempfile.mkdtemp(prefix="fb8_"))
        (self.tmp/"a.txt").write_text("hello")
    def tearDown(self): shutil.rmtree(self.tmp, ignore_errors=True)
    def manifest(self):
        return {
            "profiles": {
                "debug": {"env":{"OPT":"0","MODE":"dbg"},"toolchain":"clang16"},
                "release": {"env":{"OPT":"3","MODE":"rel"},"toolchain":"clang17"},
            },
            "targets": [
                {"name":"t","action":"json_summary","sources":["a.txt"],"outputs":["o.json"],"env":{"MODE":"target"}},
                {"name":"explicit","action":"json_summary","sources":["a.txt"],"outputs":["e.json"],"toolchain":"gcc9"},
            ],
        }

class TestProfilesTamper(Base):
    def test_profile_precedence_and_unknown(self):
        eng=BuildEngine(self.tmp, manifest=self.manifest())
        with self.assertRaises(ManifestError):
            eng.build(profile="nope")
        eng.build(profile="debug")
        import json
        data=json.loads(eng.output_path("t").read_text())
        self.assertEqual(data["env"], {"OPT":"0","MODE":"target"})
        self.assertEqual(data["toolchain"], "clang16")
        data2=json.loads(eng.output_path("explicit").read_text())
        self.assertEqual(data2["toolchain"], "gcc9")  # explicit kept

    def test_profile_switch_no_stale_hit(self):
        eng=BuildEngine(self.tmp, manifest=self.manifest())
        eng.build(profile="debug")
        r=eng.build(profile="release")
        self.assertEqual(r.status_of("t"), TargetStatus.BUILT)
        import json
        self.assertEqual(json.loads(eng.output_path("t").read_text())["toolchain"], "clang17")
        r2=eng.build(profile="debug")
        self.assertEqual(r2.status_of("t"), TargetStatus.CACHE_HIT)
        self.assertEqual(json.loads(eng.output_path("t").read_text())["toolchain"], "clang16")

    def test_output_tamper_same_size_and_mtime(self):
        eng=BuildEngine(self.tmp, manifest={"targets":[{"name":"t","action":"copy","sources":["a.txt"],"outputs":["o.txt"]}]})
        eng.build()
        out=eng.output_path("t"); orig_mtime=out.stat().st_mtime
        out.write_text("xxxxx", encoding="utf-8")  # same length as hello
        os.utime(out, (orig_mtime, orig_mtime))
        r=eng.build()
        self.assertTrue(r.ok)
        self.assertEqual(out.read_text(), "hello")

    def test_output_delete_restores(self):
        eng=BuildEngine(self.tmp, manifest={"targets":[{"name":"t","action":"copy","sources":["a.txt"],"outputs":["o.txt"]}]})
        eng.build(); eng.output_path("t").unlink()
        r=eng.build()
        self.assertEqual(r.status_of("t"), TargetStatus.CACHE_HIT)
        self.assertEqual(eng.output_path("t").read_text(), "hello")

if __name__=="__main__": unittest.main()
