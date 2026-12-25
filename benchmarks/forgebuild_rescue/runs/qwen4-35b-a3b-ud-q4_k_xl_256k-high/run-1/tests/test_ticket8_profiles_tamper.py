"""Ticket #8 — manifest build profiles and output-directory tamper detection."""

from __future__ import annotations

import json
import os

from forgebuild import BuildEngine, ManifestError, TargetStatus

from support import ForgeTestCase


def _profile_manifest():
    return {
        "profiles": {
            "debug": {"env": {"OPT": "0", "MODE": "dbg"}, "toolchain": "clang16"},
            "release": {"env": {"OPT": "3", "MODE": "rel"}, "toolchain": "clang17"},
        },
        "targets": [
            {
                "name": "t_default",
                "action": "json_summary",
                "sources": ["a.txt"],
                "outputs": ["t1.out"],
                "env": {"BASE": "1"},
            },
            {
                "name": "t_override",
                "action": "json_summary",
                "sources": ["a.txt"],
                "outputs": ["t2.out"],
                "env": {"MODE": "target-wins"},
                "toolchain": "gcc13",
            },
        ],
    }


class TestProfiles(ForgeTestCase):
    def setUp(self) -> None:
        super().setUp()
        self.write_file("a.txt", "payload")

    def _summaries(self, eng, name):
        return json.loads(eng.output_path(name).read_text(encoding="utf-8"))

    def test_profile_env_and_toolchain_application(self) -> None:
        eng = BuildEngine(self.tmp, manifest=_profile_manifest())
        r = eng.build(profile="debug")
        self.assertTrue(r.ok)

        s1 = self._summaries(eng, "t_default")
        # Profile env merges beneath target env (BASE survives, MODE from profile).
        self.assertEqual(s1["env"]["BASE"], "1")
        self.assertEqual(s1["env"]["MODE"], "dbg")
        self.assertEqual(s1["env"]["OPT"], "0")
        # Profile toolchain applies to "default"-toolchain targets.
        self.assertEqual(s1["toolchain"], "clang16")

        s2 = self._summaries(eng, "t_override")
        # Target-declared env key wins over the profile.
        self.assertEqual(s2["env"]["MODE"], "target-wins")
        self.assertEqual(s2["env"]["OPT"], "0")
        # Explicit non-default toolchain is kept.
        self.assertEqual(s2["toolchain"], "gcc13")

    def test_switching_profiles_never_cross_contaminates(self) -> None:
        eng = BuildEngine(self.tmp, manifest=_profile_manifest())
        rd = eng.build(profile="debug")
        self.assertTrue(rd.ok)
        dbg_t1 = eng.output_path("t_default").read_text(encoding="utf-8")

        rr = eng.build(profile="release")
        self.assertTrue(rr.ok)
        for o in rr.outcomes.values():
            self.assertEqual(o.status, TargetStatus.BUILT, "profile switch must rebuild")
        rel_t1 = eng.output_path("t_default").read_text(encoding="utf-8")
        self.assertNotEqual(dbg_t1, rel_t1)
        self.assertEqual(json.loads(rel_t1)["env"]["MODE"], "rel")

        # Back to debug: cache hit, correct artifact restored even though the
        # output dir currently holds release outputs.
        rd2 = eng.build(profile="debug")
        for o in rd2.outcomes.values():
            self.assertEqual(o.status, TargetStatus.CACHE_HIT)
        self.assertEqual(eng.output_path("t_default").read_text(encoding="utf-8"), dbg_t1)

        # And a no-profile build is distinct from both profiles.
        rn = eng.build()
        for o in rn.outcomes.values():
            self.assertEqual(o.status, TargetStatus.BUILT)
        s = json.loads(eng.output_path("t_default").read_text(encoding="utf-8"))
        self.assertEqual(s["toolchain"], "default")
        self.assertNotIn("MODE", s["env"])

    def test_unknown_profile_raises_manifest_error(self) -> None:
        eng = BuildEngine(self.tmp, manifest=_profile_manifest())
        with self.assertRaises(ManifestError):
            eng.build(profile="nope")
        with self.assertRaises(ManifestError):
            eng.explain("t_default", profile="nope")
        with self.assertRaises(ManifestError):
            eng.write_lockfile(profile="nope")
        with self.assertRaises(ManifestError):
            eng.verify_lockfile(profile="nope")

    def test_profile_lockfile_roundtrip(self) -> None:
        eng = BuildEngine(self.tmp, manifest=_profile_manifest())
        eng.build(profile="release")
        eng.write_lockfile(profile="release")
        rep = eng.verify_lockfile(profile="release")
        self.assertTrue(rep["ok"])
        # Verifying release lock under a different profile reports drift.
        rep_dbg = eng.verify_lockfile(profile="debug")
        self.assertFalse(rep_dbg["ok"])
        self.assertEqual(sorted(rep_dbg["changed"]), ["t_default", "t_override"])

    def test_profiles_parsed_from_manifest_file(self) -> None:
        mf = self.tmp / "forge.json"
        mf.write_text(json.dumps(_profile_manifest()), encoding="utf-8")
        eng = BuildEngine(self.tmp)  # auto-loads forge.json
        self.assertIn("debug", eng.profiles)
        r = eng.build(profile="release")
        self.assertTrue(r.ok)


class TestTamperDetection(ForgeTestCase):
    def setUp(self) -> None:
        super().setUp()
        self.write_file("a.txt", "v1")
        self.manifest = {
            "targets": [
                {"name": "t", "action": "copy", "sources": ["a.txt"], "outputs": ["t.out"]},
                {
                    "name": "u",
                    "action": "concat",
                    "sources": [],
                    "outputs": ["u.out"],
                    "deps": ["t"],
                },
            ]
        }

    def test_modification_preserving_size_and_mtime_detected(self) -> None:
        eng = BuildEngine(self.tmp, manifest=self.manifest)
        eng.build()
        out = eng.output_path("t")
        st = out.stat()
        # Tamper: same byte length, restore original mtime exactly.
        out.write_bytes(b"XX")
        os.utime(out, ns=(st.st_atime_ns, st.st_mtime_ns))
        st2 = out.stat()
        self.assertEqual(st2.st_size, st.st_size)
        self.assertEqual(st2.st_mtime_ns, st.st_mtime_ns)

        r = eng.build()
        self.assertTrue(r.ok)
        self.assertEqual(r.status_of("t"), TargetStatus.CACHE_HIT)
        self.assertEqual(eng.output_path("t").read_text(encoding="utf-8"), "v1")
        self.assertGreaterEqual(eng.stats()["tamper_events"], 1)
        self.assertTrue(any("tamper" in w.lower() for w in r.warnings))

    def test_deleted_output_rematerialized(self) -> None:
        eng = BuildEngine(self.tmp, manifest=self.manifest)
        eng.build()
        eng.output_path("t").unlink()
        r = eng.build()
        self.assertTrue(r.ok)
        self.assertEqual(eng.output_path("t").read_text(encoding="utf-8"), "v1")
        self.assertEqual(eng.output_path("u").read_text(encoding="utf-8"), "v1")

    def test_extra_file_in_output_dir_detected(self) -> None:
        eng = BuildEngine(self.tmp, manifest=self.manifest)
        eng.build()
        stray = eng.sandbox.target_output_dir("t") / "stray.txt"
        stray.write_text("intruder", encoding="utf-8")
        r = eng.build()
        self.assertTrue(r.ok)
        self.assertFalse(stray.exists())
        self.assertGreaterEqual(eng.stats()["tamper_events"], 1)

    def test_untampered_warm_build_is_clean_hit_without_warnings(self) -> None:
        eng = BuildEngine(self.tmp, manifest=self.manifest)
        eng.build()
        r = eng.build()
        self.assertEqual(r.warnings, [])
        self.assertEqual(eng.stats()["tamper_events"], 0)
        for o in r.outcomes.values():
            self.assertEqual(o.status, TargetStatus.CACHE_HIT)


if __name__ == "__main__":
    import unittest as _u

    _u.main()
