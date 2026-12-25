from __future__ import annotations

from forgebuild import BuildEngine, RemoteCache, TargetStatus
from helpers import TempWorkspace


class TestExtraCoverage(TempWorkspace):
    def test_keep_going_transitive_skip_chain(self):
        for f in ("a.txt", "b.txt", "c.txt", "d.txt"):
            self.write(f, f)
        eng = BuildEngine(self.tmp, manifest={"targets": [
            {"name": "bad", "action": "fail", "sources": ["a.txt"], "outputs": ["bad.out"]},
            {"name": "child", "action": "concat", "sources": ["b.txt"], "deps": ["bad"], "outputs": ["child.out"]},
            {"name": "grand", "action": "concat", "sources": ["c.txt"], "deps": ["child"], "outputs": ["grand.out"]},
            {"name": "indep", "action": "upper", "sources": ["d.txt"], "outputs": ["indep.out"]},
        ]})
        r = eng.build(workers=4, keep_going=True)
        self.assertEqual(r.status_of("child"), TargetStatus.SKIPPED)
        self.assertEqual(r.status_of("grand"), TargetStatus.SKIPPED)
        self.assertEqual(r.status_of("indep"), TargetStatus.BUILT)

    def test_explain_corrupt_cache(self):
        self.write("a.txt", "hello")
        eng = BuildEngine(self.tmp, manifest={"targets": [
            {"name": "t", "action": "upper", "sources": ["a.txt"], "outputs": ["t.out"]},
        ]})
        eng.build()
        key = list(eng.cas.all_actions())[0]
        digest = list(eng.cas.all_actions()[key]["outputs"].values())[0]
        eng.cas.blob_path(digest).write_bytes(b"corrupt")
        info = eng.explain("t")
        self.assertEqual(info["reason"], "corrupt_cache")
        self.assertTrue(info["would_rebuild"])

    def test_plan_affected_absolute_path(self):
        self.write("a.txt", "hello")
        eng = BuildEngine(self.tmp, manifest={"targets": [
            {"name": "t", "action": "upper", "sources": ["a.txt"], "outputs": ["t.out"]},
        ]})
        self.assertEqual(eng.plan_affected([str(self.tmp / "a.txt")]), ["t"])

    def test_build_affected_with_profile(self):
        self.write("a.txt", "x")
        eng = BuildEngine(self.tmp, manifest={
            "profiles": {"debug": {"env": {"OPT": "0"}, "toolchain": "clang16"}},
            "targets": [{"name": "t", "action": "json_summary", "sources": ["a.txt"], "outputs": ["t.out"]}],
        })
        eng.build(profile="debug")
        r = eng.build_affected(["a.txt"], profile="debug")
        self.assertEqual(r.status_of("t"), TargetStatus.CACHE_HIT)

    def test_remote_hit_preserves_dynamic_deps(self):
        self.write("main.txt", "main")
        self.write("header.h", "h1")
        def handler(ctx):
            ctx.record_dep("header.h")
            (ctx.output_dir / "t.out").write_text(
                f"{ctx.input_files[0].read_text(encoding='utf-8')}|{(ctx.workspace_dir / 'header.h').read_text(encoding='utf-8')}",
                encoding="utf-8")
        manifest = {"targets": [
            {"name": "t", "action": "dyn", "sources": ["main.txt"], "outputs": ["t.out"]},
        ]}
        remote = RemoteCache(self.tmp / "remote")
        e1 = BuildEngine(self.tmp, manifest=manifest, cache_dir=self.tmp / "c1", remote_cache=remote)
        e1.register_action("dyn", handler)
        e1.build(push_remote=True)
        e2 = BuildEngine(self.tmp, manifest=manifest, cache_dir=self.tmp / "c2", remote_cache=remote)
        e2.register_action("dyn", handler)
        self.assertEqual(e2.build().status_of("t"), TargetStatus.REMOTE_HIT)
        # Dynamic dep must now be tracked locally by e2.
        self.write("header.h", "h2")
        self.assertEqual(e2.build().status_of("t"), TargetStatus.BUILT)
        self.assertIn("h2", e2.output_path("t").read_text(encoding="utf-8"))

    def test_output_tamper_extra_file(self):
        self.write("a.txt", "hello")
        eng = BuildEngine(self.tmp, manifest={"targets": [
            {"name": "t", "action": "upper", "sources": ["a.txt"], "outputs": ["t.out"]},
        ]})
        eng.build()
        (eng.sandbox.target_output_dir("t") / "extra.txt").write_text("evil", encoding="utf-8")
        eng.build()
        self.assertFalse((eng.sandbox.target_output_dir("t") / "extra.txt").exists())
        self.assertEqual(eng.output_path("t").read_text(encoding="utf-8"), "HELLO")
