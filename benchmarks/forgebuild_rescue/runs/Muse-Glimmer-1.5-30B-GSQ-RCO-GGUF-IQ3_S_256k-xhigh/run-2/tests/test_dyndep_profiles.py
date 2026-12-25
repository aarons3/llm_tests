from __future__ import annotations

import os

from forgebuild import BuildEngine, ManifestError, TargetStatus
from helpers import TempWorkspace


def _dyn_handler(ctx):
    # Always record the header; if present, fold its content into output.
    ctx.record_dep("header.h")
    header = ctx.workspace_dir / "header.h"
    content = header.read_text(encoding="utf-8") if header.is_file() else "MISSING"
    (ctx.output_dir / ctx.target.outputs[0]).write_text(
        f"{ctx.input_files[0].read_text(encoding='utf-8')}|{content}", encoding="utf-8")


class TestDynDep(TempWorkspace):
    def _eng(self):
        self.write("main.txt", "main")
        self.write("header.h", "v1")
        eng = BuildEngine(self.tmp, manifest={"targets": [
            {"name": "t", "action": "dyn", "sources": ["main.txt"], "outputs": ["t.out"]},
        ]})
        eng.register_action("dyn", _dyn_handler)
        return eng

    def test_dynamic_dep_change_invalidates_same_length(self):
        eng = self._eng()
        eng.build()
        st = (self.tmp / "header.h").stat()
        self.write("header.h", "v2")
        os.utime(self.tmp / "header.h", ns=(st.st_atime_ns, st.st_mtime_ns))
        r = eng.build()
        self.assertEqual(r.status_of("t"), TargetStatus.BUILT)
        self.assertIn("v2", eng.output_path("t").read_text(encoding="utf-8"))

    def test_dynamic_dep_persists_across_restart(self):
        eng = self._eng()
        eng.build()
        eng2 = BuildEngine(self.tmp, manifest={"targets": [
            {"name": "t", "action": "dyn", "sources": ["main.txt"], "outputs": ["t.out"]},
        ]})
        eng2.register_action("dyn", _dyn_handler)
        self.assertEqual(eng2.build().status_of("t"), TargetStatus.CACHE_HIT)
        self.write("header.h", "changed")
        self.assertEqual(eng2.build().status_of("t"), TargetStatus.BUILT)

    def test_dynamic_dep_deleted_rebuilds(self):
        eng = self._eng()
        eng.build()
        (self.tmp / "header.h").unlink()
        self.assertEqual(eng.build().status_of("t"), TargetStatus.BUILT)
        self.assertIn("MISSING", eng.output_path("t").read_text(encoding="utf-8"))

    def test_dynamic_dep_drop_no_spurious_rebuild(self):
        # Action records header only when control file says "use".
        self.write("main.txt", "main")
        self.write("control.txt", "use")
        self.write("header.h", "h1")
        def handler(ctx):
            if ctx.input_files[1].read_text(encoding="utf-8") == "use":
                ctx.record_dep("header.h")
                extra = (ctx.workspace_dir / "header.h").read_text(encoding="utf-8")
            else:
                extra = "none"
            (ctx.output_dir / "t.out").write_text(f"main|{extra}", encoding="utf-8")
        manifest = {"targets": [
            {"name": "t", "action": "cond", "sources": ["main.txt", "control.txt"], "outputs": ["t.out"]},
        ]}
        eng = BuildEngine(self.tmp, manifest=manifest)
        eng.register_action("cond", handler)
        eng.build()
        # Switch control off -> rebuild, dropping the dynamic dep.
        self.write("control.txt", "skip")
        self.assertEqual(eng.build().status_of("t"), TargetStatus.BUILT)
        # Now header edits must NOT rebuild.
        self.write("header.h", "h2")
        self.assertEqual(eng.build().status_of("t"), TargetStatus.CACHE_HIT)

    def test_explain_reports_dynamic_change(self):
        eng = self._eng()
        eng.build()
        self.write("header.h", "v9")
        info = eng.explain("t")
        self.assertTrue(info["would_rebuild"])
        self.assertEqual(info["reason"], "dynamic_dep_changed")


class TestProfiles(TempWorkspace):
    def _manifest(self):
        return {
            "profiles": {
                "debug": {"env": {"OPT": "0", "MODE": "dbg"}, "toolchain": "clang16"},
                "release": {"env": {"OPT": "3", "MODE": "rel"}, "toolchain": "clang17"},
            },
            "targets": [
                {"name": "t", "action": "json_summary", "sources": ["a.txt"], "outputs": ["t.out"],
                 "env": {"MODE": "target-wins"}},
                {"name": "pinned", "action": "json_summary", "sources": ["a.txt"], "outputs": ["p.out"],
                 "toolchain": "gcc13"},
            ],
        }

    def test_profile_switch_rebuilds_no_cross_hit(self):
        self.write("a.txt", "x")
        eng = BuildEngine(self.tmp, manifest=self._manifest())
        r_dbg = eng.build(profile="debug")
        self.assertEqual(r_dbg.status_of("t"), TargetStatus.BUILT)
        r_rel = eng.build(profile="release")
        self.assertEqual(r_rel.status_of("t"), TargetStatus.BUILT)
        self.assertEqual(r_rel.status_of("pinned"), TargetStatus.BUILT)
        # Warm release is a hit; switching back to debug hits the debug
        # entry (not the release one) and restores debug output.
        self.assertEqual(eng.build(profile="release").status_of("t"), TargetStatus.CACHE_HIT)
        self.assertEqual(eng.build(profile="debug").status_of("t"), TargetStatus.CACHE_HIT)
        import json as _json
        self.assertEqual(_json.loads(eng.output_path("t").read_text(encoding="utf-8"))["toolchain"], "clang16")

    def test_profile_precedence(self):
        self.write("a.txt", "x")
        eng = BuildEngine(self.tmp, manifest=self._manifest())
        eng.build(profile="debug")
        import json
        data = json.loads(eng.output_path("t").read_text(encoding="utf-8"))
        # Target env overrides profile MODE; profile OPT applies.
        self.assertEqual(data["env"]["MODE"], "target-wins")
        self.assertEqual(data["env"]["OPT"], "0")
        self.assertEqual(data["toolchain"], "clang16")
        # Explicit toolchain target keeps its own.
        data_p = json.loads(eng.output_path("pinned").read_text(encoding="utf-8"))
        self.assertEqual(data_p["toolchain"], "gcc13")

    def test_unknown_profile_raises(self):
        self.write("a.txt", "x")
        eng = BuildEngine(self.tmp, manifest=self._manifest())
        with self.assertRaises(ManifestError):
            eng.build(profile="nope")
        with self.assertRaises(ManifestError):
            eng.explain("t", profile="nope")
        with self.assertRaises(ManifestError):
            eng.write_lockfile(profile="nope")

    def test_profile_lockfile_roundtrip(self):
        self.write("a.txt", "x")
        eng = BuildEngine(self.tmp, manifest=self._manifest())
        eng.build(profile="release")
        eng.write_lockfile(profile="release")
        self.assertTrue(eng.verify_lockfile(profile="release")["ok"])
        self.assertFalse(eng.verify_lockfile(profile="debug")["ok"])

    def test_output_tamper_detection(self):
        self.write("a.txt", "hello")
        eng = BuildEngine(self.tmp, manifest={"targets": [
            {"name": "t", "action": "upper", "sources": ["a.txt"], "outputs": ["t.out"]},
        ]})
        eng.build()
        # Tamper preserving length and mtime.
        out = eng.output_path("t")
        st = out.stat()
        out.write_text("HELLO!", encoding="utf-8")  # same length as HELLO? 'HELLO' len 5, 'HELLO!' 6 - use same len below
        out.write_text("XELLO", encoding="utf-8")
        os.utime(out, ns=(st.st_atime_ns, st.st_mtime_ns))
        r = eng.build()
        self.assertEqual(r.status_of("t"), TargetStatus.CACHE_HIT)
        self.assertEqual(out.read_text(encoding="utf-8"), "HELLO")
        # Deletion also repaired.
        out.unlink()
        eng.build()
        self.assertEqual(out.read_text(encoding="utf-8"), "HELLO")
