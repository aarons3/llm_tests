import json, shutil, tempfile, unittest
from pathlib import Path
from forgebuild import BuildEngine, TargetStatus
from forgebuild.errors import GraphError, ManifestError


class Base(unittest.TestCase):
    def setUp(self):
        self.tmp = Path(tempfile.mkdtemp(prefix="fb_expl_"))
    def tearDown(self):
        shutil.rmtree(self.tmp, ignore_errors=True)
    def write(self, n, t): (self.tmp / n).write_text(t, encoding="utf-8")


class TestExplain(Base):
    def test_reasons(self):
        self.write("a.txt", "hello")
        man = {"targets":[{"name":"t","action":"upper","sources":["a.txt"],"outputs":["t.out"],"env":{"X":"1"}}]}
        eng = BuildEngine(self.tmp, manifest=man)
        self.assertEqual(eng.explain("t")["reason"], "no_cache_entry")
        eng.build()
        ex = eng.explain("t"); self.assertFalse(ex["would_rebuild"]); self.assertEqual(ex["reason"], "cache_hit")
        self.write("a.txt", "world")
        self.assertEqual(eng.explain("t")["reason"], "source_changed")
        eng.build()
        man2 = {"targets":[{"name":"t","action":"upper","sources":["a.txt"],"outputs":["t.out"],"env":{"X":"2"}}]}
        eng.load_manifest(man2)
        self.assertEqual(eng.explain("t")["reason"], "env_changed")
        man3 = {"targets":[{"name":"t","action":"upper","sources":["a.txt"],"outputs":["t.out"],"env":{"X":"2"},"toolchain":"tc9"}]}
        eng.load_manifest(man3)
        self.assertEqual(eng.explain("t")["reason"], "toolchain_changed")
        man4 = {"targets":[{"name":"t","action":"concat","sources":["a.txt"],"outputs":["t.out"],"env":{"X":"2"},"toolchain":"tc9"}]}
        eng.load_manifest(man4)
        self.assertEqual(eng.explain("t")["reason"], "action_changed")
        # BuildResult.reasons populated
        r = eng.build(); self.assertIn("t", r.reasons)

    def test_dep_changed_explain(self):
        self.write("a.txt", "hello"); self.write("b.txt", "world")
        man = {"targets":[{"name":"lib","action":"upper","sources":["a.txt"],"outputs":["a.out"]},
                          {"name":"app","action":"concat","sources":["b.txt"],"deps":["lib"],"outputs":["app.out"]}]}
        eng = BuildEngine(self.tmp, manifest=man); eng.build()
        self.write("a.txt", "changed")
        eng.build(targets=["lib"])  # upstream rebuilt, downstream stale
        self.assertEqual(eng.explain("app")["reason"], "dep_changed")

    def test_missing_output_explain_and_build(self):
        self.write("a.txt", "hello")
        man = {"targets":[{"name":"t","action":"upper","sources":["a.txt"],"outputs":["t.out"]}]}
        eng = BuildEngine(self.tmp, manifest=man); eng.build()
        eng.output_path("t").unlink()
        self.assertEqual(eng.explain("t")["reason"], "missing_output")
        r = eng.build()
        self.assertEqual(r.status_of("t"), TargetStatus.CACHE_HIT)
        self.assertTrue(eng.output_path("t").exists())


class TestLockfileStats(Base):
    def test_lockfile_drift(self):
        self.write("a.txt", "hello")
        man = {"targets":[{"name":"t","action":"upper","sources":["a.txt"],"outputs":["t.out"]}]}
        eng = BuildEngine(self.tmp, manifest=man); eng.build(); eng.write_lockfile()
        self.assertTrue(eng.verify_lockfile()["ok"])
        data = json.loads(eng.lock_path.read_text(encoding="utf-8"))
        self.assertIn("action_key", data["targets"]["t"])
        self.assertIn("outputs", data["targets"]["t"])
        self.assertEqual(data["targets"]["t"]["toolchain"], "default")
        # added
        man2 = {"targets":[{"name":"t","action":"upper","sources":["a.txt"],"outputs":["t.out"]},
                           {"name":"u","action":"upper","sources":["a.txt"],"outputs":["u.out"]}]}
        eng.load_manifest(man2)
        rep = eng.verify_lockfile(); self.assertEqual(rep["added"], ["u"]); self.assertFalse(rep["ok"])
        # removed
        eng.load_manifest(man)
        man3 = {"targets":[{"name":"u","action":"upper","sources":["a.txt"],"outputs":["u.out"]}]}
        eng.load_manifest(man3)
        rep = eng.verify_lockfile(); self.assertEqual(rep["removed"], ["t"])
        eng.load_manifest(man)
        # missing blob
        for rec in list(eng.cas.all_actions().values()):
            for d in rec["outputs"].values():
                eng.cas.blob_path(d).unlink()
        rep = eng.verify_lockfile()
        self.assertTrue(rep["missing_blobs"]); self.assertFalse(rep["ok"])

    def test_stats_read_only(self):
        self.write("a.txt", "hello")
        man = {"targets":[{"name":"t","action":"upper","sources":["a.txt"],"outputs":["t.out"]}]}
        eng = BuildEngine(self.tmp, manifest=man); eng.build()
        before = eng.stats()
        mtime = eng.cas.index_path.stat().st_mtime_ns if eng.cas.index_path.exists() else None
        s1 = eng.stats(); s2 = eng.stats()
        self.assertEqual(s1, s2)
        self.assertEqual(s1["builds"], before["builds"])
        if mtime is not None:
            self.assertEqual(eng.cas.index_path.stat().st_mtime_ns, mtime)
        self.assertEqual(s1["cas"]["actions"], 1)

    def test_cycle_and_unknown(self):
        self.write("a.txt", "x")
        with self.assertRaises(GraphError):
            BuildEngine(self.tmp, manifest={"targets":[
                {"name":"a","action":"upper","sources":[],"deps":["b"],"outputs":["x"]},
                {"name":"b","action":"upper","sources":[],"deps":["a"],"outputs":["y"]}]})
        with self.assertRaises(ManifestError):
            BuildEngine(self.tmp, manifest={"targets":[]})


if __name__ == "__main__":
    unittest.main()
