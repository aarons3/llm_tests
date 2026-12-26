"""Regression and feature tests for the ForgeBuild rescue tickets."""

from __future__ import annotations

import json
import os
import random
import shutil
import tempfile
import threading
import time
import unittest
from pathlib import Path

from forgebuild import (
    BuildEngine,
    GraphError,
    ManifestError,
    RemoteCache,
    TargetStatus,
)


class ForgeBuildTest(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = Path(tempfile.mkdtemp(prefix="fb_tests_"))

    def tearDown(self) -> None:
        shutil.rmtree(self.tmp, ignore_errors=True)

    def engine(self, manifest: dict, name: str = "default", **kwargs) -> BuildEngine:
        return BuildEngine(
            self.tmp,
            manifest=manifest,
            cache_dir=self.tmp / f"{name}_cas",
            build_dir=self.tmp / f"{name}_out",
            **kwargs,
        )

    def test_same_second_edit_rename_and_glob_membership(self) -> None:
        source = self.tmp / "a.txt"
        source.write_text("v1", encoding="utf-8")
        manifest = {
            "targets": [
                {"name": "t", "action": "copy", "sources": ["a.txt"], "outputs": ["t.out"]}
            ]
        }
        eng = self.engine(manifest, "content")
        self.assertTrue(eng.build().ok)
        old_stat = source.stat()
        source.write_text("v2", encoding="utf-8")
        os.utime(source, ns=(old_stat.st_atime_ns, old_stat.st_mtime_ns))
        result = eng.build()
        self.assertEqual(result.status_of("t"), TargetStatus.BUILT)
        self.assertEqual(eng.output_path("t").read_text(encoding="utf-8"), "v2")

        # Renaming a file with identical bytes still changes the input identity.
        (self.tmp / "b.txt").write_text("v2", encoding="utf-8")
        renamed = {
            "targets": [
                {"name": "t", "action": "copy", "sources": ["b.txt"], "outputs": ["t.out"]}
            ]
        }
        restarted = self.engine(renamed, "content")
        self.assertEqual(restarted.build().status_of("t"), TargetStatus.BUILT)

        # Adding and removing a glob match must both invalidate.
        glob_manifest = {
            "targets": [
                {"name": "g", "action": "concat", "sources": ["*.txt"], "outputs": ["g.out"]}
            ]
        }
        glob_eng = self.engine(glob_manifest, "glob")
        glob_eng.build()
        (self.tmp / "c.txt").write_text("c", encoding="utf-8")
        self.assertEqual(glob_eng.build().status_of("g"), TargetStatus.BUILT)
        # Removing a different match produces a state not seen before, so it
        # must miss rather than reuse the just-written a+b+c artifact.
        (self.tmp / "b.txt").unlink()
        self.assertEqual(glob_eng.build().status_of("g"), TargetStatus.BUILT)
        self.assertEqual(glob_eng.output_path("g").read_text(encoding="utf-8"), "v2\nc")

    def test_config_fields_invalidate_and_transitive_dependencies(self) -> None:
        (self.tmp / "in.txt").write_text("hello", encoding="utf-8")
        base = {
            "targets": [
                {"name": "a", "action": "copy", "sources": ["in.txt"], "outputs": ["a.out"]},
                {"name": "b", "action": "concat", "deps": ["a"], "outputs": ["b.out"]},
                {"name": "c", "action": "concat", "deps": ["b"], "outputs": ["c.out"]},
            ]
        }
        eng = self.engine(base, "deps")
        eng.build()
        (self.tmp / "in.txt").write_text("HELLO", encoding="utf-8")
        result = eng.build()
        self.assertEqual(result.status_of("a"), TargetStatus.BUILT)
        self.assertEqual(result.status_of("b"), TargetStatus.BUILT)
        self.assertEqual(result.status_of("c"), TargetStatus.BUILT)
        self.assertEqual(result.reasons["a"], "source_changed")
        self.assertEqual(result.reasons["b"], "dep_changed")
        self.assertEqual(result.reasons["c"], "dep_changed")
        self.assertFalse(eng.explain("c")["would_rebuild"])
        (self.tmp / "in.txt").write_text("third", encoding="utf-8")
        explanation = eng.explain("c")
        self.assertTrue(explanation["would_rebuild"])
        self.assertEqual(explanation["reason"], "dep_changed")
        self.assertIn("dep_action_keys", explanation["details"]["changes"])

        # Each action-affecting field gets a fresh cache namespace and must miss.
        variants = []
        env_manifest = json.loads(json.dumps(base))
        env_manifest["targets"][0]["env"] = {"MODE": "new"}
        variants.append(env_manifest)
        toolchain_manifest = json.loads(json.dumps(base))
        toolchain_manifest["targets"][0]["toolchain"] = "clang-new"
        variants.append(toolchain_manifest)
        action_manifest = json.loads(json.dumps(base))
        action_manifest["targets"][0]["action"] = "upper"
        variants.append(action_manifest)
        params_manifest = json.loads(json.dumps(base))
        params_manifest["targets"][0]["params"] = {"header": "new"}
        variants.append(params_manifest)
        for index, variant in enumerate(variants):
            with self.subTest(variant=index):
                cache = self.tmp / f"variant_{index}_cas"
                output = self.tmp / f"variant_{index}_out"
                original = BuildEngine(self.tmp, manifest=base, cache_dir=cache, build_dir=output)
                self.assertTrue(original.build(targets=["a"]).ok)
                changed = BuildEngine(self.tmp, manifest=variant, cache_dir=cache, build_dir=output)
                self.assertEqual(changed.build(targets=["a"]).status_of("a"), TargetStatus.BUILT)

    def test_hermetic_environment_and_stale_output_cleanup(self) -> None:
        (self.tmp / "in.txt").write_text("hello", encoding="utf-8")
        os.environ["FORGEBUILD_TEST_HOST_SECRET"] = "must-not-leak"
        manifest = {
            "targets": [
                {
                    "name": "t",
                    "action": "json_summary",
                    "sources": ["in.txt"],
                    "outputs": ["t.out"],
                    "env": {"DECLARED": "yes"},
                }
            ]
        }
        eng = self.engine(manifest, "hermetic")
        self.assertTrue(eng.build().ok)
        summary = json.loads(eng.output_path("t").read_text(encoding="utf-8"))
        self.assertEqual(summary["env"], {"DECLARED": "yes"})
        stale = eng.output_path("t").parent / "stale.txt"
        stale.write_text("stale", encoding="utf-8")
        (self.tmp / "in.txt").write_text("changed", encoding="utf-8")
        self.assertTrue(eng.build().ok)
        self.assertFalse(stale.exists())
        del os.environ["FORGEBUILD_TEST_HOST_SECRET"]

    def test_parallel_diamond_executes_once_and_waits_for_deps(self) -> None:
        counts: dict[str, int] = {}
        lock = threading.Lock()

        def action(ctx) -> None:
            with lock:
                counts[ctx.target.name] = counts.get(ctx.target.name, 0) + 1
            time.sleep(0.005)
            data = b""
            for dep in sorted(ctx.dep_outputs):
                for rel in sorted(ctx.dep_outputs[dep]):
                    data += ctx.dep_outputs[dep][rel].read_bytes()
            (ctx.output_dir / ctx.target.outputs[0]).write_bytes(data or ctx.target.name.encode())

        manifest = {
            "targets": [
                {"name": "a", "action": "diamond", "outputs": ["a"]},
                {"name": "b", "action": "diamond", "deps": ["a"], "outputs": ["b"]},
                {"name": "c", "action": "diamond", "deps": ["a"], "outputs": ["c"]},
                {"name": "d", "action": "diamond", "deps": ["b", "c"], "outputs": ["d"]},
            ]
        }
        eng = self.engine(manifest, "diamond", custom_actions={"diamond": action})
        result = eng.build(workers=8)
        self.assertTrue(result.ok)
        self.assertEqual(counts, {"a": 1, "b": 1, "c": 1, "d": 1})
        self.assertEqual(list(result.outcomes), ["a", "b", "c", "d"])

    def test_fail_fast_and_keep_going(self) -> None:
        manifest = {
            "targets": [
                {"name": "bad", "action": "fail", "outputs": ["bad"]},
                {"name": "child", "action": "copy", "deps": ["bad"], "outputs": ["child"]},
                {"name": "grandchild", "action": "copy", "deps": ["child"], "outputs": ["grandchild"]},
                {"name": "healthy", "action": "sleep_write", "params": {"delay_sec": 0.01}, "outputs": ["healthy"]},
            ]
        }
        for workers in (1, 4):
            for keep_going in (False, True):
                with self.subTest(workers=workers, keep_going=keep_going):
                    eng = self.engine(manifest, f"failure_{workers}_{keep_going}")
                    result = eng.build(workers=workers, keep_going=keep_going)
                    self.assertFalse(result.ok)
                    self.assertEqual(len(result.outcomes), 4)
                    self.assertEqual(result.status_of("bad"), TargetStatus.FAILED)
                    self.assertEqual(result.status_of("child"), TargetStatus.SKIPPED)
                    self.assertEqual(result.status_of("grandchild"), TargetStatus.SKIPPED)
                    if keep_going:
                        self.assertEqual(result.status_of("healthy"), TargetStatus.BUILT)
                    else:
                        self.assertIn(result.status_of("healthy"), (TargetStatus.BUILT, TargetStatus.SKIPPED))

    def test_corrupt_blob_self_heals_and_malformed_index_is_quarantined(self) -> None:
        (self.tmp / "in.txt").write_text("good", encoding="utf-8")
        manifest = {
            "targets": [{"name": "t", "action": "copy", "sources": ["in.txt"], "outputs": ["t.out"]}]
        }
        eng = self.engine(manifest, "corrupt")
        first = eng.build()
        digest = first.outcomes["t"].output_digests["t.out"]
        blob = eng.cas.blob_path(digest)
        blob.write_bytes(b"bit-flipped")
        second = eng.build()
        self.assertEqual(second.status_of("t"), TargetStatus.BUILT)
        self.assertEqual(eng.output_path("t").read_text(encoding="utf-8"), "good")
        self.assertTrue(eng.cas.has_blob(digest))

        bad_cache = self.tmp / "bad_index_cas"
        bad_cache.mkdir()
        (bad_cache / "action_cache.json").write_text("{not json", encoding="utf-8")
        recovered = BuildEngine(
            self.tmp,
            manifest=manifest,
            cache_dir=bad_cache,
            build_dir=self.tmp / "bad_index_out",
        )
        self.assertTrue(recovered.build().ok)
        self.assertTrue(list(bad_cache.glob("action_cache.json.corrupt-*")))

    def test_gc_preserves_action_and_lockfile_pins(self) -> None:
        (self.tmp / "in.txt").write_text("pin", encoding="utf-8")
        manifest = {
            "targets": [{"name": "t", "action": "copy", "sources": ["in.txt"], "outputs": ["t.out"]}]
        }
        eng = self.engine(manifest, "gc")
        result = eng.build()
        key = result.outcomes["t"].action_key
        digest = result.outcomes["t"].output_digests["t.out"]
        eng.gc()
        self.assertTrue(eng.cas.has_blob(digest))
        eng.write_lockfile()
        # A new engine has no session pin; the active lockfile must still pin it.
        restarted = self.engine(manifest, "gc")
        restarted.cas.delete_action(key)
        restarted._last_session_digests = set()
        restarted.gc()
        self.assertTrue(restarted.cas.has_blob(digest))

    def test_deep_dag_and_cycle_error(self) -> None:
        (self.tmp / "root.txt").write_text("x", encoding="utf-8")
        targets = [{"name": "t0", "action": "copy", "sources": ["root.txt"], "outputs": ["o0"]}]
        for index in range(1, 1200):
            targets.append(
                {
                    "name": f"t{index}",
                    "action": "concat",
                    "deps": [f"t{index - 1}"],
                    "outputs": [f"o{index}"],
                }
            )
        eng = self.engine({"targets": targets}, "deep")
        result = eng.build(workers=4)
        self.assertTrue(result.ok)
        self.assertEqual(len(result.outcomes), 1200)

        diamond_targets = [
            {"name": "root", "action": "copy", "sources": ["root.txt"], "outputs": ["root.out"]}
        ]
        previous = ["root"]
        for level in range(20):
            left = f"left_{level}"
            right = f"right_{level}"
            for name in (left, right):
                diamond_targets.append(
                    {"name": name, "action": "copy", "deps": previous, "outputs": [name + ".out"]}
                )
            previous = [left, right]
        diamond_targets.append(
            {"name": "final", "action": "copy", "deps": previous, "outputs": ["final.out"]}
        )
        diamond_eng = self.engine({"targets": diamond_targets}, "chained_diamond")
        diamond_result = diamond_eng.build(workers=8)
        self.assertTrue(diamond_result.ok)
        self.assertEqual(len(diamond_result.outcomes), 42)

        cyclic = {
            "targets": [
                {"name": "a", "action": "copy", "deps": ["b"], "outputs": ["a"]},
                {"name": "b", "action": "copy", "deps": ["a"], "outputs": ["b"]},
            ]
        }
        cyclic_eng = self.engine(cyclic, "cycle")
        with self.assertRaises(GraphError) as caught:
            cyclic_eng.build()
        self.assertIn("cycle", str(caught.exception).lower())
        self.assertIn("a", str(caught.exception))

    def test_2000_target_warm_rebuild_is_not_quadratic(self) -> None:
        (self.tmp / "root.txt").write_text("x", encoding="utf-8")
        targets = [{"name": "t0", "action": "copy", "sources": ["root.txt"], "outputs": ["o0"]}]
        for index in range(1, 2000):
            targets.append(
                {
                    "name": f"t{index}",
                    "action": "concat",
                    "deps": [f"t{index - 1}"],
                    "outputs": [f"o{index}"],
                }
            )
        eng = self.engine({"targets": targets}, "scale")
        self.assertTrue(eng.build(workers=8).ok)
        started = time.perf_counter()
        warm = eng.build(workers=1)
        elapsed = time.perf_counter() - started
        self.assertTrue(warm.ok)
        self.assertTrue(all(o.status == TargetStatus.CACHE_HIT for o in warm.outcomes.values()))
        self.assertLess(elapsed, 20.0, f"warm rebuild took {elapsed:.2f}s")

    def test_remote_hit_offline_fallback_and_corruption_fallback(self) -> None:
        (self.tmp / "in.txt").write_text("remote", encoding="utf-8")
        manifest = {
            "targets": [{"name": "t", "action": "copy", "sources": ["in.txt"], "outputs": ["t.out"]}]
        }
        remote = RemoteCache(self.tmp / "remote")
        first = self.engine(manifest, "remote_first", remote_cache=remote)
        first_result = first.build(push_remote=True)
        self.assertTrue(first_result.ok)
        self.assertEqual(len(remote.list_action_keys()), 1)

        second = self.engine(
            manifest,
            "remote_second",
            remote_cache=RemoteCache(self.tmp / "remote"),
        )
        hit = second.build()
        self.assertEqual(hit.status_of("t"), TargetStatus.REMOTE_HIT)
        self.assertEqual(second.output_path("t").read_text(encoding="utf-8"), "remote")

        remote.offline = True
        offline = self.engine(
            manifest,
            "remote_offline",
            remote_cache=RemoteCache(self.tmp / "remote", offline=True),
        )
        fallback = offline.build()
        self.assertEqual(fallback.status_of("t"), TargetStatus.BUILT)
        self.assertTrue(fallback.warnings)
        self.assertGreater(offline.stats()["remote_errors"], 0)

        remote.offline = False
        digest = first_result.outcomes["t"].output_digests["t.out"]
        (self.tmp / "remote" / "blobs" / digest[:2] / digest).write_bytes(b"corrupt")
        corrupt = self.engine(
            manifest,
            "remote_corrupt",
            remote_cache=RemoteCache(self.tmp / "remote"),
        )
        fallback = corrupt.build()
        self.assertEqual(fallback.status_of("t"), TargetStatus.BUILT)
        self.assertEqual(corrupt.output_path("t").read_text(encoding="utf-8"), "remote")
        self.assertTrue(fallback.warnings)
        sync_report = corrupt.sync_remote("pull")
        self.assertTrue(sync_report["errors"])
        (self.tmp / "remote" / "actions" / "bad.json").write_text("not json", encoding="utf-8")
        self.assertTrue(corrupt.sync_remote("pull")["errors"])

    def test_remote_sync_push_pull_and_offline_errors(self) -> None:
        (self.tmp / "in.txt").write_text("sync", encoding="utf-8")
        manifest = {
            "targets": [{"name": "t", "action": "copy", "sources": ["in.txt"], "outputs": ["t.out"]}]
        }
        remote_dir = self.tmp / "sync_remote"
        first = self.engine(manifest, "sync_first", remote_cache=RemoteCache(remote_dir))
        first.build()
        pushed = first.sync_remote("push")
        self.assertEqual(pushed["pushed_actions"], 1)
        self.assertEqual(pushed["pushed_blobs"], 1)
        second = self.engine(manifest, "sync_second", remote_cache=RemoteCache(remote_dir))
        pulled = second.sync_remote("pull")
        self.assertEqual(pulled["pulled_actions"], 1)
        self.assertEqual(pulled["pulled_blobs"], 1)
        self.assertEqual(second.build().status_of("t"), TargetStatus.CACHE_HIT)
        offline = self.engine(
            manifest,
            "sync_offline",
            remote_cache=RemoteCache(remote_dir, offline=True),
        )
        report = offline.sync_remote("both")
        self.assertTrue(report["errors"])

    def test_lockfile_drift_missing_blobs_and_read_only_stats(self) -> None:
        (self.tmp / "in.txt").write_text("lock", encoding="utf-8")
        manifest = {
            "targets": [{"name": "t", "action": "copy", "sources": ["in.txt"], "outputs": ["t.out"]}]
        }
        unbuilt = self.engine(manifest, "unbuilt_lock")
        unbuilt.write_lockfile()
        self.assertTrue(unbuilt.verify_lockfile()["ok"])
        eng = self.engine(manifest, "lock")
        result = eng.build()
        eng.write_lockfile()
        locked = json.loads((self.tmp / "forge.lock").read_text(encoding="utf-8"))
        entry = locked["targets"]["t"]
        self.assertEqual(entry["action_key"], result.outcomes["t"].action_key)
        self.assertEqual(entry["outputs"]["t.out"], result.outcomes["t"].output_digests["t.out"])
        self.assertTrue(eng.verify_lockfile()["ok"])
        before = eng.stats()
        index_before = (self.tmp / "lock_cas" / "action_cache.json").read_bytes()
        eng.stats()
        eng.explain("t")
        self.assertEqual(eng.stats()["builds"], before["builds"])
        self.assertEqual((self.tmp / "lock_cas" / "action_cache.json").read_bytes(), index_before)
        (self.tmp / "in.txt").write_text("changed", encoding="utf-8")
        drift = eng.verify_lockfile()
        self.assertFalse(drift["ok"])
        self.assertIn("t", drift["changed"])
        digest = result.outcomes["t"].output_digests["t.out"]
        eng.cas.blob_path(digest).unlink()
        self.assertIn(digest, eng.verify_lockfile()["missing_blobs"])

    def test_dynamic_dependencies_survive_restart_and_old_dep_is_forgotten(self) -> None:
        (self.tmp / "mode.txt").write_text("use", encoding="utf-8")
        (self.tmp / "include.txt").write_text("one", encoding="utf-8")

        def dynamic(ctx) -> None:
            if (ctx.workspace_dir / "mode.txt").read_text(encoding="utf-8").strip() == "use":
                ctx.record_dep("include.txt")
                data = (ctx.workspace_dir / "include.txt").read_text(encoding="utf-8")
            else:
                data = "constant"
            (ctx.output_dir / "dyn.out").write_text(data, encoding="utf-8")

        manifest = {
            "targets": [
                {"name": "d", "action": "dynamic", "sources": ["mode.txt"], "outputs": ["dyn.out"]}
            ]
        }
        actions = {"dynamic": dynamic}
        eng = self.engine(manifest, "dynamic", custom_actions=actions)
        eng.build()
        restarted = self.engine(manifest, "dynamic", custom_actions=actions)
        self.assertEqual(restarted.build().status_of("d"), TargetStatus.CACHE_HIT)
        (self.tmp / "include.txt").write_text("two", encoding="utf-8")
        self.assertEqual(restarted.build().status_of("d"), TargetStatus.BUILT)
        (self.tmp / "mode.txt").write_text("skip", encoding="utf-8")
        self.assertEqual(restarted.build().status_of("d"), TargetStatus.BUILT)
        (self.tmp / "include.txt").write_text("six", encoding="utf-8")
        self.assertEqual(restarted.build().status_of("d"), TargetStatus.CACHE_HIT)
        self.assertEqual(restarted.plan_affected(["include.txt"]), [])

        # A remote hit retains the discovered dependency metadata too.
        remote = RemoteCache(self.tmp / "dynamic_remote")
        (self.tmp / "mode.txt").write_text("use", encoding="utf-8")
        (self.tmp / "include.txt").write_text("three", encoding="utf-8")
        remote_eng = self.engine(
            manifest,
            "dynamic_remote_first",
            custom_actions=actions,
            remote_cache=remote,
        )
        remote_eng.build(push_remote=True)
        remote_hit = self.engine(
            manifest,
            "dynamic_remote_second",
            custom_actions=actions,
            remote_cache=RemoteCache(self.tmp / "dynamic_remote"),
        )
        self.assertEqual(remote_hit.build().status_of("d"), TargetStatus.REMOTE_HIT)
        self.assertEqual(remote_hit.plan_affected(["include.txt"]), ["d"])
        (self.tmp / "include.txt").write_text("four", encoding="utf-8")
        self.assertEqual(remote_hit.build().status_of("d"), TargetStatus.BUILT)

    def test_profiles_and_output_tamper_detection(self) -> None:
        (self.tmp / "in.txt").write_text("profile", encoding="utf-8")
        manifest = {
            "profiles": {
                "debug": {"env": {"OPT": "0", "MODE": "dbg"}, "toolchain": "clang16"},
                "release": {"env": {"OPT": "3", "MODE": "rel"}, "toolchain": "clang17"},
            },
            "targets": [
                {"name": "p", "action": "json_summary", "sources": ["in.txt"], "outputs": ["p.out"]},
                {
                    "name": "q",
                    "action": "json_summary",
                    "sources": ["in.txt"],
                    "outputs": ["q.out"],
                    "toolchain": "explicit",
                    "env": {"OPT": "target"},
                },
            ],
        }
        eng = self.engine(manifest, "profiles")
        self.assertEqual(eng.build(profile="debug").status_of("p"), TargetStatus.BUILT)
        self.assertEqual(eng.build(profile="release").status_of("p"), TargetStatus.BUILT)
        self.assertEqual(eng.build(profile="debug").status_of("p"), TargetStatus.CACHE_HIT)
        self.assertEqual(json.loads(eng.output_path("p").read_text())["toolchain"], "clang16")
        self.assertEqual(json.loads(eng.output_path("q").read_text())["toolchain"], "explicit")
        self.assertEqual(json.loads(eng.output_path("q").read_text())["env"]["OPT"], "target")
        with self.assertRaises(ManifestError):
            eng.build(profile="unknown")
        with self.assertRaises(ManifestError):
            eng.explain("p", profile="unknown")
        eng.write_lockfile(profile="debug")
        self.assertTrue(eng.verify_lockfile(profile="debug")["ok"])
        with self.assertRaises(ManifestError):
            eng.verify_lockfile(profile="unknown")
        # Locking a non-current profile restores its verified CAS artifact.
        eng.build(profile="release")
        eng.write_lockfile(profile="debug")
        self.assertTrue(eng.verify_lockfile(profile="debug")["ok"])
        eng.build(profile="debug")

        output = eng.output_path("p")
        original = output.read_bytes()
        stat = output.stat()
        output.write_bytes(b"X" * len(original))
        os.utime(output, ns=(stat.st_atime_ns, stat.st_mtime_ns))
        repaired = eng.build(profile="debug")
        self.assertEqual(repaired.status_of("p"), TargetStatus.CACHE_HIT)
        self.assertEqual(repaired.reasons["p"], "output_tampered")
        self.assertEqual(output.read_bytes(), original)
        output.unlink()
        repaired = eng.build(profile="debug")
        self.assertEqual(repaired.reasons["p"], "missing_output")
        self.assertEqual(output.read_bytes(), original)
        extra = output.parent / "extra.txt"
        extra.write_text("extra", encoding="utf-8")
        repaired = eng.build(profile="debug")
        self.assertEqual(repaired.reasons["p"], "output_tampered")
        self.assertFalse(extra.exists())

    def test_watch_planning_and_exact_affected_build(self) -> None:
        (self.tmp / "a.txt").write_text("a", encoding="utf-8")
        (self.tmp / "b.txt").write_text("b", encoding="utf-8")
        manifest = {
            "targets": [
                {"name": "a", "action": "copy", "sources": ["a.txt"], "outputs": ["ao"]},
                {"name": "b", "action": "copy", "sources": ["b.txt"], "outputs": ["bo"]},
                {"name": "c", "action": "concat", "deps": ["a", "b"], "outputs": ["co"]},
                {"name": "d", "action": "concat", "deps": ["c"], "outputs": ["do"]},
            ]
        }
        eng = self.engine(manifest, "watch")
        eng.build()
        self.assertEqual(eng.plan_affected(["a.txt"]), ["a", "c", "d"])
        self.assertEqual(eng.plan_affected([]), [])
        (self.tmp / "a.txt").write_text("aa", encoding="utf-8")
        result = eng.build_affected(["a.txt"], workers=4)
        self.assertTrue(result.ok)
        self.assertEqual(list(result.outcomes), ["a", "c", "d"])
        self.assertNotIn("b", result.outcomes)
        self.assertEqual(eng.output_path("d").read_text(encoding="utf-8"), "aa\nb")
        empty = eng.build_affected(["unrelated.txt"])
        self.assertTrue(empty.ok)
        self.assertEqual(empty.outcomes, {})
        glob_manifest = {
            "targets": [
                {"name": "flat", "action": "copy", "sources": ["*.txt"], "outputs": ["flat"]},
                {"name": "deep", "action": "copy", "sources": ["**/*.txt"], "outputs": ["deep"]},
            ]
        }
        glob_eng = self.engine(glob_manifest, "watch_glob")
        self.assertEqual(glob_eng.plan_affected(["sub/nested.txt"]), ["deep"])

    def test_multi_engine_shared_cas_sequential_and_concurrent(self) -> None:
        (self.tmp / "a.txt").write_text("a", encoding="utf-8")
        (self.tmp / "b.txt").write_text("b", encoding="utf-8")
        ma = {"targets": [{"name": "a", "action": "copy", "sources": ["a.txt"], "outputs": ["ao"]}]}
        mb = {"targets": [{"name": "b", "action": "copy", "sources": ["b.txt"], "outputs": ["bo"]}]}
        first = self.engine(ma, "shared_a")
        second = BuildEngine(self.tmp, manifest=mb, cache_dir=self.tmp / "shared_a_cas", build_dir=self.tmp / "shared_b_out")
        first.build()
        second.build()
        self.assertEqual(first.build().status_of("a"), TargetStatus.CACHE_HIT)
        self.assertEqual(len(first.cas.all_actions()), 2)

        engines = []
        for index in range(8):
            path = self.tmp / f"s{index}.txt"
            path.write_text(str(index), encoding="utf-8")
            manifest = {
                "targets": [
                    {"name": f"s{index}", "action": "copy", "sources": [path.name], "outputs": [f"o{index}"]}
                ]
            }
            engines.append(
                BuildEngine(
                    self.tmp,
                    manifest=manifest,
                    cache_dir=self.tmp / "shared_concurrent_cas",
                    build_dir=self.tmp / f"shared_concurrent_out_{index}",
                )
            )
        results = []
        errors = []

        def run(eng: BuildEngine) -> None:
            try:
                results.append(eng.build())
            except Exception as exc:  # pragma: no cover - reported by assertion
                errors.append(exc)

        threads = [threading.Thread(target=run, args=(eng,)) for eng in engines]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join()
        self.assertEqual(errors, [])
        self.assertEqual(len(results), 8)
        self.assertEqual(len(engines[0].cas.all_actions()), 8)
        self.assertTrue(all(result.ok for result in results))

    def test_randomized_incremental_vs_clean_differential(self) -> None:
        rng = random.Random(90210)
        file_count = 6
        for index in range(file_count):
            (self.tmp / f"f{index}.txt").write_text(f"initial-{index}", encoding="utf-8")
        targets = [{"name": "t0", "action": "copy", "sources": ["f0.txt"], "outputs": ["o0"]}]
        for index in range(1, 24):
            deps = rng.sample([f"t{j}" for j in range(index)], k=min(2, index))
            targets.append(
                {
                    "name": f"t{index}",
                    "action": "concat",
                    "sources": [f"f{index % file_count}.txt"],
                    "deps": deps,
                    "outputs": [f"o{index}"],
                }
            )
        manifest = {"targets": targets}
        incremental = self.engine(manifest, "random_incremental")
        self.assertTrue(incremental.build(workers=4).ok)
        for iteration in range(16):
            if rng.random() < 0.75:
                index = rng.randrange(file_count)
                path = self.tmp / f"f{index}.txt"
                old = path.read_text(encoding="utf-8")
                # Often preserve length and mtime to exercise content hashing.
                replacement = ("X" * len(old)) if rng.random() < 0.5 else old + "-new"
                stat = path.stat()
                path.write_text(replacement, encoding="utf-8")
                if rng.random() < 0.5:
                    os.utime(path, ns=(stat.st_atime_ns, stat.st_mtime_ns))
            incremental_result = incremental.build(workers=1 + iteration % 4)
            clean = BuildEngine(
                self.tmp,
                manifest=manifest,
                cache_dir=self.tmp / f"random_clean_cas_{iteration}",
                build_dir=self.tmp / f"random_clean_out_{iteration}",
            )
            clean_result = clean.build(workers=1 + iteration % 4)
            self.assertTrue(incremental_result.ok)
            self.assertTrue(clean_result.ok)
            for target in targets:
                name = target["name"]
                self.assertEqual(
                    incremental.output_path(name).read_bytes(),
                    clean.output_path(name).read_bytes(),
                    f"output mismatch at iteration {iteration}, target {name}",
                )


if __name__ == "__main__":
    unittest.main()
