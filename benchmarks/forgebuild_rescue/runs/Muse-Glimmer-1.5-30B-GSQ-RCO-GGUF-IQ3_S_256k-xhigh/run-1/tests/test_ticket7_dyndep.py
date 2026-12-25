import shutil
import tempfile
import unittest
from pathlib import Path

from forgebuild import BuildEngine, RemoteCache, TargetStatus


def _dyn_action(ctx):
    hdr_path = ctx.workspace_dir / "hdr.txt"
    main = ctx.input_files[0].read_text(encoding="utf-8")
    if hdr_path.is_file():
        ctx.record_dep("hdr.txt")
        (ctx.output_dir / "out.txt").write_text(main + "|" + hdr_path.read_text(encoding="utf-8"), encoding="utf-8")
    else:
        (ctx.output_dir / "out.txt").write_text(main + "|missing", encoding="utf-8")


class Ticket7(unittest.TestCase):
    def setUp(self):
        self.tmp = Path(tempfile.mkdtemp(prefix="fb_t7_"))
        (self.tmp / "main.txt").write_text("main", encoding="utf-8")
        (self.tmp / "hdr.txt").write_text("h1", encoding="utf-8")
        (self.tmp / "unused.txt").write_text("u1", encoding="utf-8")
        self.manifest = {"targets": [
            {"name": "t", "action": "dyn", "sources": ["main.txt"], "outputs": ["out.txt"]}]}

    def tearDown(self):
        shutil.rmtree(self.tmp, ignore_errors=True)

    def _engine(self, **kw):
        eng = BuildEngine(self.tmp, manifest=self.manifest, **kw)
        eng.register_action("dyn", _dyn_action)
        return eng

    def test_dyndep_change_same_length_rebuilds(self):
        eng = self._engine()
        eng.build()
        self.assertEqual(eng.build().status_of("t"), TargetStatus.CACHE_HIT)
        (self.tmp / "hdr.txt").write_text("h2", encoding="utf-8")
        self.assertEqual(eng.build().status_of("t"), TargetStatus.BUILT)
        self.assertEqual(eng.output_path("t").read_text(encoding="utf-8"), "main|h2")

    def test_dyndep_persists_across_restart(self):
        self._engine().build()
        eng2 = self._engine()  # new engine, same cache_dir
        self.assertEqual(eng2.build().status_of("t"), TargetStatus.CACHE_HIT)
        (self.tmp / "hdr.txt").write_text("h9", encoding="utf-8")
        self.assertEqual(eng2.build().status_of("t"), TargetStatus.BUILT)

    def test_dyndep_explain(self):
        eng = self._engine()
        eng.build()
        (self.tmp / "hdr.txt").write_text("h2", encoding="utf-8")
        ex = eng.explain("t")
        self.assertTrue(ex["would_rebuild"])
        self.assertIn(ex["reason"], ("dynamic_dep_changed", "source_changed"))

    def test_dyndep_deleted_rebuilds(self):
        eng = self._engine()
        eng.build()
        (self.tmp / "hdr.txt").unlink()
        r = eng.build()
        self.assertEqual(r.status_of("t"), TargetStatus.BUILT)
        self.assertEqual(eng.output_path("t").read_text(encoding="utf-8"), "main|missing")

    def test_unused_file_does_not_trigger(self):
        eng = self._engine()
        eng.build()
        (self.tmp / "unused.txt").write_text("u2", encoding="utf-8")
        self.assertEqual(eng.build().status_of("t"), TargetStatus.CACHE_HIT)

    def test_dropped_dyndep_no_spurious_rebuild(self):
        # Action records hdr only when main contains 'use'
        def conditional(ctx):
            if "use" in ctx.input_files[0].read_text(encoding="utf-8"):
                ctx.record_dep("hdr.txt")
                (ctx.output_dir / "out.txt").write_text("with:" + (ctx.workspace_dir / "hdr.txt").read_text(encoding="utf-8"), encoding="utf-8")
            else:
                (ctx.output_dir / "out.txt").write_text("without", encoding="utf-8")

        (self.tmp / "main.txt").write_text("use", encoding="utf-8")
        eng = BuildEngine(self.tmp, manifest=self.manifest)
        eng.register_action("dyn", conditional)
        eng.build()
        (self.tmp / "main.txt").write_text("nope", encoding="utf-8")
        self.assertEqual(eng.build().status_of("t"), TargetStatus.BUILT)
        (self.tmp / "hdr.txt").write_text("h2", encoding="utf-8")
        self.assertEqual(eng.build().status_of("t"), TargetStatus.CACHE_HIT)
        self.assertEqual(eng.plan_affected(["hdr.txt"]), [])

    def test_dyndep_survives_remote_hit(self):
        remote = RemoteCache(self.tmp / "remote")
        eng = self._engine(remote_cache=remote)
        eng.build(push_remote=True)
        # Fresh workspace with same inputs, remote hit
        ws2 = self.tmp / "ws2"
        ws2.mkdir()
        (ws2 / "main.txt").write_text("main", encoding="utf-8")
        (ws2 / "hdr.txt").write_text("h1", encoding="utf-8")
        eng2 = BuildEngine(ws2, manifest=self.manifest, remote_cache=remote)
        eng2.register_action("dyn", _dyn_action)
        self.assertEqual(eng2.build().status_of("t"), TargetStatus.REMOTE_HIT)
        (ws2 / "hdr.txt").write_text("h2", encoding="utf-8")
        # Must not serve stale remote/local hit after dyndep change
        self.assertEqual(eng2.build().status_of("t"), TargetStatus.BUILT)
        self.assertEqual(eng2.output_path("t").read_text(encoding="utf-8"), "main|h2")


if __name__ == "__main__":
    unittest.main()
