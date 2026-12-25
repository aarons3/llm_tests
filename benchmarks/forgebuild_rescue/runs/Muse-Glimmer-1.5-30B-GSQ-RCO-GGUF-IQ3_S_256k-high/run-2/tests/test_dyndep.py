import os, shutil, tempfile, unittest
from pathlib import Path
from forgebuild import BuildEngine, RemoteCache, TargetStatus


class Base(unittest.TestCase):
    def setUp(self):
        self.tmp = Path(tempfile.mkdtemp(prefix="fb_dyn_"))
    def tearDown(self):
        shutil.rmtree(self.tmp, ignore_errors=True)
    def write(self, n, t): (self.tmp / n).write_text(t, encoding="utf-8")

    def dyn_handler(self, ctx):
        main = ctx.input_files[0].read_text(encoding="utf-8")
        out = main
        if "use_hdr" in main:
            ctx.record_dep("hdr.h")
            hp = ctx.workspace_dir / "hdr.h"
            out += ":" + (hp.read_text(encoding="utf-8") if hp.exists() else "<missing>")
        (ctx.output_dir / "out.txt").write_text(out, encoding="utf-8")


class TestDyndep(Base):
    def make_engine(self, remote=None, cache_dir=None):
        self.write("main.txt", "use_hdr"); self.write("hdr.h", "h1")
        man = {"targets":[{"name":"t","action":"dyn","sources":["main.txt"],"outputs":["out.txt"]}]}
        eng = BuildEngine(self.tmp, manifest=man, remote_cache=remote, cache_dir=cache_dir)
        eng.register_action("dyn", self.dyn_handler)
        return eng

    def test_dyndep_change_same_second(self):
        eng = self.make_engine()
        self.assertEqual(eng.build().status_of("t"), TargetStatus.BUILT)
        self.assertEqual(eng.build().status_of("t"), TargetStatus.CACHE_HIT)
        p = self.tmp / "hdr.h"; p.write_text("h2", encoding="utf-8"); os.utime(p, (0, 0))
        self.assertEqual(eng.build().status_of("t"), TargetStatus.BUILT)
        self.assertEqual(eng.output_path("t").read_text(encoding="utf-8"), "use_hdr:h2")
        self.assertEqual(eng.explain("t")["reason"], "cache_hit")
        p.write_text("h3", encoding="utf-8"); os.utime(p, (0, 0))
        self.assertEqual(eng.explain("t")["reason"], "source_changed")

    def test_dyndep_deleted(self):
        eng = self.make_engine(); eng.build()
        (self.tmp / "hdr.h").unlink()
        r = eng.build()
        self.assertNotEqual(r.status_of("t"), TargetStatus.CACHE_HIT)
        self.assertTrue(r.ok)
        self.assertIn("<missing>", eng.output_path("t").read_text(encoding="utf-8"))
        self.write("hdr.h", "h1")
        eng.build()
        self.assertEqual(eng.build().status_of("t"), TargetStatus.CACHE_HIT)

    def test_dyndep_persists_across_restart_and_remote(self):
        remote = RemoteCache(self.tmp / "remote")
        eng = self.make_engine(remote=remote)
        eng.build(push_remote=True)
        # New engine, fresh local cache, remote hit should restore dyndeps
        eng2 = self.make_engine(remote=remote, cache_dir=self.tmp / "cas2")
        self.assertEqual(eng2.build().status_of("t"), TargetStatus.REMOTE_HIT)
        self.write("hdr.h", "changed")
        self.assertEqual(eng2.build().status_of("t"), TargetStatus.BUILT)
        self.assertIn("changed", eng2.output_path("t").read_text(encoding="utf-8"))

    def test_dyndep_dropped_no_spurious_rebuild(self):
        eng = self.make_engine(); eng.build()
        self.write("main.txt", "plain")
        self.assertEqual(eng.build().status_of("t"), TargetStatus.BUILT)
        # Now hdr no longer recorded
        self.assertEqual(eng.plan_affected(["hdr.h"]), [])
        self.write("hdr.h", "irrelevant")
        self.assertEqual(eng.build().status_of("t"), TargetStatus.CACHE_HIT)
        self.assertEqual(eng.plan_affected(["hdr.h"]), [])


if __name__ == "__main__":
    unittest.main()
