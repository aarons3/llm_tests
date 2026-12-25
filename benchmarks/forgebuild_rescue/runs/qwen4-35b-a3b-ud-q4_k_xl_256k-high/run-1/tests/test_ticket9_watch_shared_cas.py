"""Ticket #9 — watch-mode incremental planning (plan_affected/build_affected)
and multi-engine shared-CAS safety."""

from __future__ import annotations

import json
import threading

from forgebuild import BuildEngine, TargetStatus

from support import ForgeTestCase


def _watch_manifest():
    return {
        "targets": [
            {"name": "lib_a", "action": "upper", "sources": ["a.txt"], "outputs": ["a.out"]},
            {"name": "lib_g", "action": "upper", "sources": ["src/*.txt"], "outputs": ["g.out"]},
            {
                "name": "mid",
                "action": "concat",
                "sources": [],
                "outputs": ["m.out"],
                "deps": ["lib_a", "lib_g"],
            },
            {
                "name": "app",
                "action": "concat",
                "sources": ["z.txt"],
                "outputs": ["zapp.out"],
                "deps": ["mid"],
            },
        ]
    }


class TestPlanAffected(ForgeTestCase):
    def setUp(self) -> None:
        super().setUp()
        self.write_file("a.txt", "v1")
        self.write_file("z.txt", "z")
        self.write_file("src/one.txt", "1")
        self.write_file("src/two.txt", "2")

    def test_direct_source_change(self) -> None:
        eng = BuildEngine(self.tmp, manifest=_watch_manifest())
        affected = eng.plan_affected(["a.txt"])
        self.assertEqual(affected, ["lib_a", "mid", "app"])

    def test_glob_pattern_change(self) -> None:
        eng = BuildEngine(self.tmp, manifest=_watch_manifest())
        affected = eng.plan_affected(["src/two.txt"])
        self.assertEqual(affected, ["lib_g", "mid", "app"])

    def test_transitive_dependents_and_topological_order(self) -> None:
        eng = BuildEngine(self.tmp, manifest=_watch_manifest())
        affected = eng.plan_affected(["a.txt", "src/one.txt"])
        # Both lib_a and lib_g affected -> mid and app too, in topo order.
        self.assertEqual(affected, ["lib_a", "lib_g", "mid", "app"])
        pos = {n: i for i, n in enumerate(affected)}
        self.assertLess(pos["lib_a"], pos["mid"])
        self.assertLess(pos["mid"], pos["app"])

    def test_unrelated_file_affects_nothing(self) -> None:
        eng = BuildEngine(self.tmp, manifest=_watch_manifest())
        self.assertEqual(eng.plan_affected(["other.txt"]), [])
        self.assertEqual(eng.plan_affected([]), [])

    def test_dyndep_files_count_as_changed_inputs(self) -> None:
        def dyndep_action(ctx):
            p = ctx.workspace_dir / "gen.txt"
            if p.is_file():
                ctx.record_dep("gen.txt")
            (ctx.output_dir / "d.out").write_text("d", encoding="utf-8")

        manifest = {
            "targets": [
                {"name": "dd", "action": "dyndep", "sources": [], "outputs": ["d.out"]},
                {"name": "after", "action": "concat", "sources": [], "outputs": ["af.out"], "deps": ["dd"]},
            ]
        }
        self.write_file("gen.txt", "g")
        eng = BuildEngine(
            self.tmp,
            manifest=manifest,
            cache_dir=self.temp_dir("fb_cas_"),
            custom_actions={"dyndep": dyndep_action},
        )
        # Before discovery, gen.txt affects nothing statically.
        self.assertEqual(eng.plan_affected(["gen.txt"]), [])
        eng.build()
        # After the action discovered it, changes to gen.txt affect dd + dependents.
        self.assertEqual(eng.plan_affected(["gen.txt"]), ["dd", "after"])

    def test_path_normalization(self) -> None:
        eng = BuildEngine(self.tmp, manifest=_watch_manifest())
        self.assertEqual(eng.plan_affected(["./a.txt"]), ["lib_a", "mid", "app"])
        self.assertEqual(eng.plan_affected(["src\\one.txt"]), ["lib_g", "mid", "app"])


class TestBuildAffected(ForgeTestCase):
    def setUp(self) -> None:
        super().setUp()
        self.write_file("a.txt", "v1")
        self.write_file("z.txt", "z")
        self.write_file("src/one.txt", "1")

    def test_builds_only_affected_subgraph(self) -> None:
        eng = BuildEngine(self.tmp, manifest=_watch_manifest())
        eng.build()
        self.write_file("a.txt", "v2")
        r = eng.build_affected(["a.txt"])
        self.assertTrue(r.ok)
        # Affected closure rebuilt; unaffected lib_g served from cache.
        self.assertEqual(r.status_of("lib_a"), TargetStatus.BUILT)
        self.assertEqual(r.status_of("mid"), TargetStatus.BUILT)
        self.assertEqual(r.status_of("app"), TargetStatus.BUILT)
        self.assertEqual(r.status_of("lib_g"), TargetStatus.CACHE_HIT)
        self.assertIn("V2", eng.output_path("app").read_text(encoding="utf-8"))

    def test_no_affected_targets_returns_empty_ok_result(self) -> None:
        eng = BuildEngine(self.tmp, manifest=_watch_manifest())
        eng.build()
        r = eng.build_affected(["unrelated.txt"])
        self.assertTrue(r.ok)
        self.assertEqual(r.outcomes, {})
        self.assertEqual(r.reasons, {})

    def test_build_affected_passes_through_options(self) -> None:
        eng = BuildEngine(self.tmp, manifest=_watch_manifest())
        eng.build()
        self.write_file("a.txt", "v3")
        r = eng.build_affected(["a.txt"], workers=4, keep_going=True)
        self.assertTrue(r.ok)
        self.assertEqual(r.status_of("app"), TargetStatus.BUILT)


class TestSharedCAS(ForgeTestCase):
    def test_interleaved_engines_never_clobber_each_other(self) -> None:
        shared_cache = self.temp_dir("fb_shared_cas_")
        self.write_file("a.txt", "v1")
        man_a = {"targets": [{"name": "ta", "action": "upper", "sources": ["a.txt"], "outputs": ["a.out"]}]}
        man_b = {"targets": [{"name": "tb", "action": "copy", "sources": ["a.txt"], "outputs": ["b.out"]}]}

        eng_a = BuildEngine(self.tmp, manifest=man_a, cache_dir=shared_cache)
        eng_b = BuildEngine(self.tmp, manifest=man_b, cache_dir=shared_cache)

        self.assertTrue(eng_a.build().ok)
        self.assertTrue(eng_b.build().ok)

        # Both engines' action records must coexist in the shared index.
        index = json.loads((shared_cache / "action_cache.json").read_text(encoding="utf-8"))
        targets = {rec.get("target") for rec in index.values()}
        self.assertEqual(targets, {"ta", "tb"})

        # A third engine sees both as cache hits.
        eng_c = BuildEngine(
            self.tmp,
            manifest={"targets": man_a["targets"] + man_b["targets"]},
            cache_dir=shared_cache,
        )
        r = eng_c.build()
        self.assertTrue(r.ok)
        self.assertEqual(r.status_of("ta"), TargetStatus.CACHE_HIT)
        self.assertEqual(r.status_of("tb"), TargetStatus.CACHE_HIT)

    def test_concurrent_engines_shared_cache_no_lost_entries(self) -> None:
        shared_cache = self.temp_dir("fb_shared_cas_")
        self.write_file("a.txt", "v1")
        errors: list[str] = []

        def build_subset(names: list[str]) -> None:
            try:
                man = {
                    "targets": [
                        {"name": n, "action": "upper", "sources": ["a.txt"], "outputs": [f"{n}.out"]}
                        for n in names
                    ]
                }
                eng = BuildEngine(self.tmp, manifest=man, cache_dir=shared_cache)
                r = eng.build(workers=4)
                if not r.ok:
                    errors.append(f"build failed: {r.reasons}")
            except Exception as exc:  # pragma: no cover
                errors.append(str(exc))

        t1 = threading.Thread(target=build_subset, args=([f"cx{i}" for i in range(15)],))
        t2 = threading.Thread(target=build_subset, args=([f"cy{i}" for i in range(15)],))
        t1.start()
        t2.start()
        t1.join(timeout=60)
        t2.join(timeout=60)
        self.assertEqual(errors, [])
        self.assertFalse(t1.is_alive())
        self.assertFalse(t2.is_alive())

        index = json.loads((shared_cache / "action_cache.json").read_text(encoding="utf-8"))
        targets = {rec.get("target") for rec in index.values()}
        expected = {f"cx{i}" for i in range(15)} | {f"cy{i}" for i in range(15)}
        self.assertEqual(targets, expected)

        # And every entry is retrievable as a cache hit by a fresh engine.
        man = {
            "targets": [
                {"name": n, "action": "upper", "sources": ["a.txt"], "outputs": [f"{n}.out"]}
                for n in sorted(expected)
            ]
        }
        eng3 = BuildEngine(self.tmp, manifest=man, cache_dir=shared_cache)
        r3 = eng3.build(workers=4)
        self.assertTrue(r3.ok)
        for o in r3.outcomes.values():
            self.assertEqual(o.status, TargetStatus.CACHE_HIT)

    def test_sequential_interleaved_builds_keep_hits(self) -> None:
        shared_cache = self.temp_dir("fb_shared_cas_")
        self.write_file("a.txt", "v1")
        eng1 = BuildEngine(
            self.tmp,
            manifest={"targets": [{"name": "s1", "action": "upper", "sources": ["a.txt"], "outputs": ["s1.out"]}]},
            cache_dir=shared_cache,
        )
        eng2 = BuildEngine(
            self.tmp,
            manifest={"targets": [{"name": "s2", "action": "upper", "sources": ["a.txt"], "outputs": ["s2.out"]}]},
            cache_dir=shared_cache,
        )
        eng1.build()
        eng2.build()
        eng1.build()
        eng2.build()
        r1 = eng1.build()
        r2 = eng2.build()
        self.assertEqual(r1.status_of("s1"), TargetStatus.CACHE_HIT)
        self.assertEqual(r2.status_of("s2"), TargetStatus.CACHE_HIT)


if __name__ == "__main__":
    import unittest as _u

    _u.main()
