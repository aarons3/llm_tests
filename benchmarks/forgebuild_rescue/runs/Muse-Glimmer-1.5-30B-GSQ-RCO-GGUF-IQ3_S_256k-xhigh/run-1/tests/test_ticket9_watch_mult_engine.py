import shutil
import tempfile
import threading
import unittest
from pathlib import Path

from forgebuild import BuildEngine, TargetStatus


class Ticket9(unittest.TestCase):
    def setUp(self):
        self.tmp = Path(tempfile.mkdtemp(prefix="fb_t9_"))
        (self.tmp / "src").mkdir()
        (self.tmp / "src" / "a.txt").write_text("a", encoding="utf-8")
        (self.tmp / "src" / "b.txt").write_text("b", encoding="utf-8")
        (self.tmp / "other.txt").write_text("o", encoding="utf-8")
        self.manifest = {"targets": [
            {"name": "lib", "action": "copy", "sources": ["src/*.txt"], "outputs": ["lib.out"]},
            {"name": "app", "action": "concat", "sources": ["other.txt"], "deps": ["lib"], "outputs": ["app.out"]},
            {"name": "unrelated", "action": "copy", "sources": ["other.txt"], "outputs": ["u.out"]},
        ]}

    def tearDown(self):
        shutil.rmtree(self.tmp, ignore_errors=True)

    def test_plan_affected_direct_glob_transitive(self):
        eng = BuildEngine(self.tmp, manifest=self.manifest)
        eng.build()
        self.assertEqual(eng.plan_affected(["src/a.txt"]), ["lib", "app"])
        self.assertEqual(eng.plan_affected(["other.txt"]), ["app", "unrelated"])
        self.assertEqual(eng.plan_affected(["nope.txt"]), [])
        self.assertEqual(eng.plan_affected([]), [])

    def test_build_affected_only_affected(self):
        eng = BuildEngine(self.tmp, manifest=self.manifest)
        eng.build()
        (self.tmp / "src" / "a.txt").write_text("a2", encoding="utf-8")
        r = eng.build_affected(["src/a.txt"])
        self.assertTrue(r.ok)
        self.assertEqual(set(r.outcomes), {"lib", "app"})
        self.assertEqual(r.status_of("lib"), TargetStatus.BUILT)
        # unrelated not built
        self.assertNotIn("unrelated", r.outcomes)

    def test_build_affected_empty_is_ok(self):
        eng = BuildEngine(self.tmp, manifest=self.manifest)
        eng.build()
        r = eng.build_affected(["nope.txt"])
        self.assertTrue(r.ok)
        self.assertEqual(r.outcomes, {})

    def test_plan_affected_dyndep(self):
        (self.tmp / "main.txt").write_text("main", encoding="utf-8")
        (self.tmp / "hdr.txt").write_text("h1", encoding="utf-8")

        def act(ctx):
            ctx.record_dep("hdr.txt")
            (ctx.output_dir / "out.txt").write_text("x", encoding="utf-8")

        eng = BuildEngine(self.tmp, manifest={"targets": [
            {"name": "t", "action": "dyn", "sources": ["main.txt"], "outputs": ["out.txt"]}]})
        eng.register_action("dyn", act)
        eng.build()
        self.assertEqual(eng.plan_affected(["hdr.txt"]), ["t"])
        self.assertEqual(eng.plan_affected(["main.txt"]), ["t"])

    def test_multi_engine_sequential_interleaved(self):
        (self.tmp / "a.txt").write_text("aaa", encoding="utf-8")
        (self.tmp / "b.txt").write_text("bbb", encoding="utf-8")
        cache = self.tmp / "shared"
        e1 = BuildEngine(self.tmp, manifest={"targets": [
            {"name": "t1", "action": "copy", "sources": ["a.txt"], "outputs": ["o1"]}]}, cache_dir=cache)
        e2 = BuildEngine(self.tmp, manifest={"targets": [
            {"name": "t2", "action": "copy", "sources": ["b.txt"], "outputs": ["o2"]}]}, cache_dir=cache)
        e1.build()
        e2.build()
        e1.build()
        e2.build()
        self.assertEqual(len(e1.cas.all_actions()), 2)
        self.assertEqual(len(e2.cas.all_actions()), 2)
        self.assertEqual(e1.build().status_of("t1"), TargetStatus.CACHE_HIT)
        self.assertEqual(e2.build().status_of("t2"), TargetStatus.CACHE_HIT)

    def test_multi_engine_concurrent_threads(self):
        ws = self.tmp
        for ch in "abcd":
            (ws / f"{ch}.txt").write_text(ch * 2, encoding="utf-8")
        cache = ws / "shared"
        results = {}
        errors = []

        def run(name, src):
            try:
                e = BuildEngine(ws, manifest={"targets": [
                    {"name": name, "action": "copy", "sources": [src], "outputs": [name + ".out"]}]}, cache_dir=cache)
                results[name] = e.build().status_of(name)
            except Exception as exc:  # pragma: no cover
                errors.append(exc)

        threads = [threading.Thread(target=run, args=(f"T{ch}", f"{ch}.txt")) for ch in "abcd"]
        for t in threads:
            t.start()
        for t in threads:
            t.join()
        self.assertEqual(errors, [])
        self.assertEqual(len(results), 4)
        # All entries preserved in a fresh engine view of the shared cache
        probe = BuildEngine(ws, manifest={"targets": [
            {"name": "probe", "action": "copy", "sources": ["a.txt"], "outputs": ["p.out"]}]}, cache_dir=cache)
        self.assertEqual(len(probe.cas.all_actions()), 4)


if __name__ == "__main__":
    unittest.main()
