"""Ticket #7 — dynamic action-discovered dependencies (ctx.record_dep)."""

from __future__ import annotations

import os
import time

from forgebuild import BuildEngine, RemoteCache, TargetStatus

from support import ForgeTestCase


def _dyndep_manifest():
    return {
        "targets": [
            {"name": "dd", "action": "dyndep", "sources": [], "outputs": ["d.out"]},
            {
                "name": "downstream",
                "action": "concat",
                "sources": [],
                "outputs": ["dn.out"],
                "deps": ["dd"],
            },
        ]
    }


def _make_dyndep_action():
    """Action that reads gen.txt (if present) and records it as a dyndep."""

    def handler(ctx):
        p = ctx.workspace_dir / "gen.txt"
        data = p.read_text(encoding="utf-8") if p.is_file() else ""
        if p.is_file():
            ctx.record_dep("gen.txt")
        (ctx.output_dir / "d.out").write_text("data:" + data, encoding="utf-8")

    return handler


class TestDynamicDeps(ForgeTestCase):
    def setUp(self) -> None:
        super().setUp()
        self.write_file("gen.txt", "x")

    def test_dyndep_persisted_across_engine_restart_and_warm_hit(self) -> None:
        cache = self.temp_dir("fb_cas_")
        eng1 = BuildEngine(
            self.tmp,
            manifest=_dyndep_manifest(),
            cache_dir=cache,
            custom_actions={"dyndep": _make_dyndep_action()},
        )
        r = eng1.build(targets=["dd"])
        self.assertTrue(r.ok)
        rec = [x for x in eng1.cas.all_actions().values() if x["target"] == "dd"][0]
        self.assertEqual(rec["dyndeps"], ["gen.txt"])

        # New engine instance (restart) sharing the cache: warm hit valid.
        eng2 = BuildEngine(
            self.tmp,
            manifest=_dyndep_manifest(),
            cache_dir=cache,
            custom_actions={"dyndep": _make_dyndep_action()},
        )
        r2 = eng2.build(targets=["dd"])
        self.assertEqual(r2.status_of("dd"), TargetStatus.CACHE_HIT)
        self.assertEqual(r2.reasons["dd"], "cache_hit")

    def test_dyndep_same_second_edit_forces_rebuild(self) -> None:
        eng = BuildEngine(
            self.tmp,
            manifest=_dyndep_manifest(),
            cache_dir=self.temp_dir("fb_cas_"),
            custom_actions={"dyndep": _make_dyndep_action()},
        )
        eng.build(targets=["dd"])
        eng.build(targets=["dd"])  # warm hit established

        p = self.tmp / "gen.txt"
        st = p.stat()
        p.write_text("y", encoding="utf-8")  # same length
        os.utime(p, ns=(st.st_atime_ns, st.st_mtime_ns))  # same mtime
        st2 = p.stat()
        self.assertEqual(st2.st_mtime_ns, st.st_mtime_ns)
        self.assertEqual(st2.st_size, st.st_size)

        r = eng.build(targets=["dd"])
        self.assertEqual(r.status_of("dd"), TargetStatus.BUILT)
        self.assertEqual(r.reasons["dd"], "dyndep_changed")
        self.assertEqual(eng.output_path("dd").read_text(encoding="utf-8"), "data:y")
        # Warm again after the rebuild.
        r2 = eng.build(targets=["dd"])
        self.assertEqual(r2.status_of("dd"), TargetStatus.CACHE_HIT)

    def test_dyndep_deletion_forces_rebuild(self) -> None:
        eng = BuildEngine(
            self.tmp,
            manifest=_dyndep_manifest(),
            cache_dir=self.temp_dir("fb_cas_"),
            custom_actions={"dyndep": _make_dyndep_action()},
        )
        eng.build(targets=["dd"])
        (self.tmp / "gen.txt").unlink()
        r = eng.build(targets=["dd"])
        self.assertEqual(r.status_of("dd"), TargetStatus.BUILT)
        self.assertEqual(eng.output_path("dd").read_text(encoding="utf-8"), "data:")

    def test_dropped_dyndep_no_longer_causes_spurious_rebuilds(self) -> None:
        """Once the action stops recording an old dyndep file, edits to it
        must NOT trigger rebuilds."""
        calls = {"n": 0}

        def once_then_static(ctx):
            calls["n"] += 1
            p = ctx.workspace_dir / "gen.txt"
            if calls["n"] == 1 and p.is_file():
                ctx.record_dep("gen.txt")
            (ctx.output_dir / "d.out").write_text("static", encoding="utf-8")

        eng = BuildEngine(
            self.tmp,
            manifest=_dyndep_manifest(),
            cache_dir=self.temp_dir("fb_cas_"),
            custom_actions={"dyndep": once_then_static},
        )
        r1 = eng.build(targets=["dd"])
        self.assertEqual(r1.status_of("dd"), TargetStatus.BUILT)
        rec = [x for x in eng.cas.all_actions().values() if x["target"] == "dd"][0]
        self.assertEqual(rec["dyndeps"], ["gen.txt"])

        # Switch to an action that no longer records any dyndep: the fresh
        # record replaces the old dependency set.
        eng.load_manifest(
            {
                "targets": [
                    {"name": "dd", "action": "dyndep2", "sources": [], "outputs": ["d.out"]}
                ]
            }
        )
        eng.register_action(
            "dyndep2",
            lambda ctx: (ctx.output_dir / "d.out").write_text("static2", encoding="utf-8"),
        )
        r3 = eng.build(targets=["dd"])
        self.assertEqual(r3.status_of("dd"), TargetStatus.BUILT)
        recs = [x for x in eng.cas.all_actions().values() if x["target"] == "dd"]
        rec = max(recs, key=lambda x: x.get("built_at", 0.0))
        self.assertEqual(rec["dyndeps"], [])

        # Editing the old dyndep file no longer matters.
        (self.tmp / "gen.txt").write_text("CHANGED-CONTENT", encoding="utf-8")
        r4 = eng.build(targets=["dd"])
        self.assertEqual(r4.status_of("dd"), TargetStatus.CACHE_HIT)
        self.assertEqual(r4.reasons["dd"], "cache_hit")

    def test_dyndep_survives_remote_push_and_hit(self) -> None:
        remote = RemoteCache(self.temp_dir("fb_remote_"))
        eng1 = BuildEngine(
            self.tmp,
            manifest=_dyndep_manifest(),
            cache_dir=self.temp_dir("fb_cas_"),
            remote_cache=remote,
            custom_actions={"dyndep": _make_dyndep_action()},
        )
        r = eng1.build(targets=["dd"], push_remote=True)
        self.assertTrue(r.ok)

        eng2 = BuildEngine(
            self.tmp,
            manifest=_dyndep_manifest(),
            cache_dir=self.temp_dir("fb_cas_"),
            remote_cache=remote,
            custom_actions={"dyndep": _make_dyndep_action()},
        )
        r2 = eng2.build(targets=["dd"])
        self.assertEqual(r2.status_of("dd"), TargetStatus.REMOTE_HIT)
        rec = [x for x in eng2.cas.all_actions().values() if x["target"] == "dd"][0]
        self.assertEqual(rec["dyndeps"], ["gen.txt"])

        # Remote record now carries stale dyndep state -> must fall back and
        # rebuild locally instead of serving a stale artifact.
        (self.tmp / "gen.txt").write_text("changed-content", encoding="utf-8")
        eng3 = BuildEngine(
            self.tmp,
            manifest=_dyndep_manifest(),
            cache_dir=self.temp_dir("fb_cas_"),
            remote_cache=remote,
            custom_actions={"dyndep": _make_dyndep_action()},
        )
        r3 = eng3.build(targets=["dd"])
        self.assertEqual(r3.status_of("dd"), TargetStatus.BUILT)
        self.assertEqual(eng3.output_path("dd").read_text(encoding="utf-8"), "data:changed-content")

    def test_explain_reports_dyndep_change(self) -> None:
        eng = BuildEngine(
            self.tmp,
            manifest=_dyndep_manifest(),
            cache_dir=self.temp_dir("fb_cas_"),
            custom_actions={"dyndep": _make_dyndep_action()},
        )
        eng.build(targets=["dd"])
        self.assertEqual(eng.explain("dd")["reason"], "cache_hit")
        self.write_file("gen.txt", "yy")
        ex = eng.explain("dd")
        self.assertTrue(ex["would_rebuild"])
        self.assertEqual(ex["reason"], "dyndep_changed")
        self.assertIn("gen.txt", ex["details"]["dyndeps"])


if __name__ == "__main__":
    import unittest as _u

    _u.main()
