from __future__ import annotations

import threading

from forgebuild import BuildEngine, TargetStatus
from helpers import TempWorkspace


class TestWatch(TempWorkspace):
    def _eng(self):
        self.write("lib.txt", "hello")
        self.write("app.txt", "world")
        self.write("other.txt", "zzz")
        return BuildEngine(self.tmp, manifest={"targets": [
            {"name": "lib", "action": "upper", "sources": ["lib.txt"], "outputs": ["lib.out"]},
            {"name": "app", "action": "concat", "sources": ["app.txt"], "deps": ["lib"], "outputs": ["app.out"]},
            {"name": "other", "action": "upper", "sources": ["other.txt"], "outputs": ["other.out"]},
        ]})

    def test_plan_affected_direct_and_transitive(self):
        eng = self._eng()
        eng.build()
        self.assertEqual(eng.plan_affected(["lib.txt"]), ["lib", "app"])
        self.assertEqual(eng.plan_affected(["app.txt"]), ["app"])
        self.assertEqual(eng.plan_affected(["other.txt"]), ["other"])
        self.assertEqual(eng.plan_affected(["nope.txt"]), [])
        self.assertEqual(eng.plan_affected([]), [])

    def test_plan_affected_glob(self):
        self.write("src/a.py", "a")
        self.write("src/b.py", "b")
        eng = BuildEngine(self.tmp, manifest={"targets": [
            {"name": "t", "action": "concat", "sources": ["src/*.py"], "outputs": ["t.out"]},
        ]})
        self.assertEqual(eng.plan_affected(["src/b.py"]), ["t"])

    def test_plan_affected_dynamic_dep(self):
        self.write("main.txt", "main")
        self.write("header.h", "h1")
        def handler(ctx):
            ctx.record_dep("header.h")
            (ctx.output_dir / "t.out").write_text("x", encoding="utf-8")
        eng = BuildEngine(self.tmp, manifest={"targets": [
            {"name": "t", "action": "dyn", "sources": ["main.txt"], "outputs": ["t.out"]},
        ]})
        eng.register_action("dyn", handler)
        eng.build()
        self.assertEqual(eng.plan_affected(["header.h"]), ["t"])
        self.assertEqual(eng.plan_affected(["unrelated"]), [])

    def test_build_affected_only_affected(self):
        eng = self._eng()
        eng.build()
        self.write("lib.txt", "changed")
        r = eng.build_affected(["lib.txt"])
        self.assertTrue(r.ok)
        self.assertEqual(sorted(r.outcomes), ["app", "lib"])
        self.assertEqual(r.status_of("lib"), TargetStatus.BUILT)
        self.assertEqual(r.status_of("app"), TargetStatus.BUILT)

    def test_build_affected_empty(self):
        eng = self._eng()
        eng.build()
        r = eng.build_affected(["nope.txt"])
        self.assertTrue(r.ok)
        self.assertEqual(r.outcomes, {})

    def test_build_affected_no_change_hit(self):
        eng = self._eng()
        eng.build()
        r = eng.build_affected(["app.txt"])
        self.assertEqual(list(r.outcomes), ["app"])
        self.assertEqual(r.status_of("app"), TargetStatus.CACHE_HIT)


class TestSharedCAS(TempWorkspace):
    def test_sequential_interleaved_engines_preserve_entries(self):
        self.write("a.txt", "hello")
        self.write("b.txt", "world")
        m1 = {"targets": [{"name": "one", "action": "upper", "sources": ["a.txt"], "outputs": ["one.out"]}]}
        m2 = {"targets": [{"name": "two", "action": "upper", "sources": ["b.txt"], "outputs": ["two.out"]}]}
        cache = self.tmp / "shared-cas"
        e1 = BuildEngine(self.tmp, manifest=m1, cache_dir=cache, build_dir=self.tmp / "out1")
        e2 = BuildEngine(self.tmp, manifest=m2, cache_dir=cache, build_dir=self.tmp / "out2")
        e1.build()
        e2.build()
        e1.build()
        e2.build()
        self.assertEqual(len(e1.cas.all_actions()), 2)
        self.assertEqual(e1.build().status_of("one"), TargetStatus.CACHE_HIT)
        self.assertEqual(e2.build().status_of("two"), TargetStatus.CACHE_HIT)

    def test_concurrent_engines_shared_cas(self):
        self.write("a.txt", "hello")
        self.write("b.txt", "world")
        m1 = {"targets": [{"name": "one", "action": "upper", "sources": ["a.txt"], "outputs": ["one.out"]}]}
        m2 = {"targets": [{"name": "two", "action": "upper", "sources": ["b.txt"], "outputs": ["two.out"]}]}
        cache = self.tmp / "shared-cas"
        e1 = BuildEngine(self.tmp, manifest=m1, cache_dir=cache, build_dir=self.tmp / "out1")
        e2 = BuildEngine(self.tmp, manifest=m2, cache_dir=cache, build_dir=self.tmp / "out2")
        results = {}
        def run(key, eng):
            results[key] = eng.build()
        t1 = threading.Thread(target=run, args=("one", e1))
        t2 = threading.Thread(target=run, args=("two", e2))
        t1.start(); t2.start(); t1.join(15); t2.join(15)
        self.assertTrue(results["one"].ok)
        self.assertTrue(results["two"].ok)
        self.assertEqual(len(e1.cas.all_actions()), 2)
        # Both still hit on rebuild.
        self.assertEqual(e1.build().status_of("one"), TargetStatus.CACHE_HIT)
        self.assertEqual(e2.build().status_of("two"), TargetStatus.CACHE_HIT)
