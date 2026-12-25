"""Ticket #8 — build profiles & output-directory tamper detection."""

from __future__ import annotations

import os
import unittest

from helpers import FbTestCase

from forgebuild import BuildEngine, TargetStatus
from forgebuild.errors import ManifestError


def profile_manifest() -> dict:
    return {
        "profiles": {
            "debug": {"env": {"OPT": "0", "MODE": "dbg"}, "toolchain": "clang16"},
            "release": {"env": {"OPT": "3", "MODE": "rel"}, "toolchain": "clang17"},
        },
        "targets": [
            {
                "name": "t",
                "action": "template",
                "sources": ["s.txt"],
                "outputs": ["o.txt"],
                "params": {"template": "{OPT}|{MODE}|{toolchain}"},
            },
            {
                "name": "override_env",
                "action": "template",
                "sources": ["s.txt"],
                "outputs": ["o.txt"],
                "env": {"OPT": "target-wins"},
                "params": {"template": "{OPT}|{MODE}|{toolchain}"},
            },
            {
                "name": "fixed_toolchain",
                "action": "template",
                "sources": ["s.txt"],
                "outputs": ["o.txt"],
                "toolchain": "gcc-hardcoded",
                "params": {"template": "{OPT}|{MODE}|{toolchain}"},
            },
        ],
    }


class TestProfiles(FbTestCase):
    def prof_engine(self) -> BuildEngine:
        ws = self.ws()
        self.write_file(ws, "s.txt", "src")
        return self.engine(ws, profile_manifest(), cache_dir=self.sub("cas"), build_dir=self.sub("out"))

    def test_profile_env_and_toolchain_application(self) -> None:
        eng = self.prof_engine()
        r = eng.build(profile="debug")
        self.assertTrue(r.ok)
        self.assertEqual(eng.output_path("t").read_text(), "0|dbg|clang16")
        self.assertEqual(eng.output_path("override_env").read_text(), "target-wins|dbg|clang16")
        self.assertEqual(eng.output_path("fixed_toolchain").read_text(), "0|dbg|gcc-hardcoded")

    def test_no_cross_profile_cache_contamination(self) -> None:
        eng = self.prof_engine()
        self.assertEqual(eng.build(profile="debug").status_of("t"), TargetStatus.BUILT)
        r_rel = eng.build(profile="release")
        self.assertEqual(r_rel.status_of("t"), TargetStatus.BUILT, "profile switch must not reuse cache")
        self.assertEqual(eng.output_path("t").read_text(), "3|rel|clang17")
        # debug entry is still separately cached
        r_dbg = eng.build(profile="debug")
        self.assertEqual(r_dbg.status_of("t"), TargetStatus.CACHE_HIT)
        self.assertEqual(eng.output_path("t").read_text(), "0|dbg|clang16")
        t_records = [r for r in eng.cas.all_actions().values() if r["target"] == "t"]
        self.assertEqual(len(t_records), 2)  # two independent action entries, no clobbering

    def test_unknown_profile_raises_manifest_error(self) -> None:
        eng = self.prof_engine()
        for fn in (
            lambda: eng.build(profile="bogus"),
            lambda: eng.explain("t", profile="bogus"),
            lambda: eng.write_lockfile(profile="bogus"),
            lambda: eng.verify_lockfile(profile="bogus"),
        ):
            with self.assertRaises(ManifestError):
                fn()

    def test_explain_profile_aware(self) -> None:
        eng = self.prof_engine()
        eng.build(profile="debug")
        self.assertEqual(eng.explain("t", profile="debug")["reason"], "cache_hit")
        self.assertEqual(eng.explain("t", profile="release")["reason"], "env_changed")

    def test_lockfiles_are_profile_scoped(self) -> None:
        eng = self.prof_engine()
        eng.build(profile="debug")
        eng.write_lockfile(profile="debug")
        self.assertTrue(eng.verify_lockfile(profile="debug")["ok"])
        rep = eng.verify_lockfile(profile="release")
        self.assertFalse(rep["ok"])
        self.assertTrue(rep.get("profile_mismatch"))


class TestOutputTamper(FbTestCase):
    def tamper_engine(self) -> BuildEngine:
        ws = self.ws()
        self.write_file(ws, "s.txt", "hello")
        eng = self.engine(
            ws,
            {"targets": [{"name": "t", "action": "upper", "sources": ["s.txt"], "outputs": ["o.out"]}]},
            cache_dir=self.sub("cas"),
            build_dir=self.sub("out"),
        )
        eng.build()
        eng.build()  # establish a clean warm cache-hit state
        return eng

    def test_same_size_same_mtime_tamper_detected(self) -> None:
        eng = self.tamper_engine()
        out = eng.output_path("t")
        st = os.stat(out)
        self.assertEqual(out.read_text(), "HELLO")
        out.write_text("JELLO", encoding="utf-8")  # same size as HELLO
        os.utime(out, ns=(st.st_atime_ns, st.st_mtime_ns))  # fake original mtime

        r = eng.build()
        self.assertTrue(r.ok)
        self.assertEqual(r.status_of("t"), TargetStatus.CACHE_HIT)
        self.assertEqual(r.reasons["t"], "output_tampered")
        self.assertTrue(any("tamper" in w.lower() for w in r.warnings), r.warnings)
        self.assertEqual(eng.output_path("t").read_text(), "HELLO", "tampered output not re-materialized")

    def test_deleted_output_rematerializes_from_cas(self) -> None:
        eng = self.tamper_engine()
        eng.output_path("t").unlink()
        r = eng.build()
        self.assertTrue(r.ok)
        self.assertEqual(r.status_of("t"), TargetStatus.CACHE_HIT)
        self.assertEqual(eng.output_path("t").read_text(), "HELLO")

    def test_extra_file_in_output_dir_never_pollutes_build(self) -> None:
        eng = self.tamper_engine()
        stray = eng.sandbox.target_output_dir("t") / "injected.bin"
        stray.write_bytes(b"malicious")
        r = eng.build()
        self.assertTrue(r.ok)
        self.assertEqual(r.status_of("t"), TargetStatus.CACHE_HIT)
        # declared outputs verified; extra file is irrelevant to outputs/digests
        self.assertEqual(eng.output_path("t").read_text(), "HELLO")


if __name__ == "__main__":
    unittest.main()
