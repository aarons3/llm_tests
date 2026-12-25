"""Ticket #9 — watch-mode planning (`plan_affected` / `build_affected`).

(Multi-engine shared-CAS safety is covered in test_cas_recovery.py.)
"""

from __future__ import annotations

import unittest

from helpers import FbTestCase

from forgebuild import BuildEngine, TargetStatus


class TestWatchMode(FbTestCase):
    def setUp(self) -> None:
        super().setUp()
        ws = self.ws()
        self.write_file(ws, "docs/a1.txt", "A1")
        self.write_file(ws, "docs/a2.txt", "A2")
        self.write_file(ws, "src/pkg/mod.py", "print(1)")
        self.write_file(ws, "indep.txt", "I")
        self.write_file(ws, "seed.txt", "S")
        self.ws_root = ws
        manifest = {
            "targets": [
                {"name": "a", "action": "concat", "sources": ["docs/*.txt"], "outputs": ["a.out"]},
                {"name": "b", "action": "concat", "deps": ["a"], "outputs": ["b.out"]},
                {"name": "d", "action": "concat", "deps": ["b"], "outputs": ["d.out"]},
                {"name": "c", "action": "upper", "sources": ["indep.txt"], "outputs": ["c.out"]},
                {"name": "py", "action": "concat", "sources": ["src/**/*.py"], "outputs": ["py.out"]},
            ]
        }
        self.eng = self.engine(
            ws, manifest, cache_dir=self.sub("cas"), build_dir=self.sub("out")
        )
        self.eng.build()

    def test_direct_source_match(self) -> None:
        self.assertEqual(self.eng.plan_affected(["docs/a1.txt"]), ["a", "b", "d"])

    def test_glob_pattern_match(self) -> None:
        self.assertEqual(self.eng.plan_affected(["src/pkg/mod.py"]), ["py"])

    def test_unrelated_file_is_empty(self) -> None:
        self.assertEqual(self.eng.plan_affected(["nothing/else.dat"]), [])

    def test_transitive_dependents_and_topo_order(self) -> None:
        plan = self.eng.plan_affected(["docs/a1.txt", "indep.txt"])
        self.assertEqual(set(plan), {"a", "b", "d", "c"})
        # topological: dependencies before dependents
        self.assertLess(plan.index("a"), plan.index("b"))
        self.assertLess(plan.index("b"), plan.index("d"))

    def test_dynamic_dep_files_are_planned(self) -> None:
        ws = self.ws("dyn")
        self.write_file(ws, "main.txt", "M")
        self.write_file(ws, "header.h", "H1")

        def dynread(ctx):
            ctx.record_dep("header.h")
            parts = [p.read_bytes() for p in ctx.input_files]
            parts.append((ctx.workspace_dir / "header.h").read_bytes())
            (ctx.output_dir / ctx.target.outputs[0]).write_bytes(b"|".join(parts))

        eng = self.engine(
            ws,
            {"targets": [{"name": "m", "action": "dynread", "sources": ["main.txt"], "outputs": ["m.out"]}]},
            cache_dir=self.sub("dyn_cas"),
            build_dir=self.sub("dyn_out"),
        )
        eng.register_action("dynread", dynread)
        eng.build()
        self.assertEqual(eng.plan_affected(["header.h"]), ["m"])
        self.write_file(ws, "header.h", "H2")
        r = eng.build_affected(["header.h"])
        self.assertEqual(r.status_of("m"), TargetStatus.BUILT)

    def test_build_affected_only_builds_subgraph(self) -> None:
        self.write_file(self.ws_root, "docs/a1.txt", "A1-EDITED")
        r = self.eng.build_affected(["docs/a1.txt"])
        self.assertTrue(r.ok)
        self.assertEqual(set(r.outcomes), {"a", "b", "d"})
        self.assertNotIn("c", r.outcomes)
        self.assertEqual(r.status_of("a"), TargetStatus.BUILT)
        self.assertIn("A1-EDITED", self.eng.output_path("d").read_text())

    def test_build_affected_unrelated_returns_empty_ok(self) -> None:
        r = self.eng.build_affected(["random.xyz"])
        self.assertTrue(r.ok)
        self.assertEqual(r.outcomes, {})

    def test_build_affected_parallel_and_abs_change_paths(self) -> None:
        self.write_file(self.ws_root, "indep.txt", "I2")
        r = self.eng.build_affected([str(self.ws_root / "indep.txt")], workers=4)
        self.assertTrue(r.ok)
        self.assertEqual(set(r.outcomes), {"c"})
        self.assertEqual(self.eng.output_path("c").read_text(), "I2")


if __name__ == "__main__":
    unittest.main()
