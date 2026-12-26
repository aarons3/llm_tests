"""Ticket-driven regression and feature tests for ForgeBuild (stdlib only)."""

from __future__ import annotations

import json
import os
import random
import shutil
import tempfile
import threading
import time
import unittest
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

from forgebuild import (
    BuildEngine,
    GraphError,
    ManifestError,
    RemoteCache,
    TargetStatus,
)
from forgebuild.hasher import sha256_file


class ForgeBuildTests(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = Path(tempfile.mkdtemp(prefix="fb_test_"))

    def tearDown(self) -> None:
        shutil.rmtree(self.tmp, ignore_errors=True)

    def workspace(self, name: str = "ws") -> Path:
        path = self.tmp / name
        path.mkdir(parents=True, exist_ok=True)
        return path

    def test_same_second_same_length_edit_and_transitive_invalidation(self) -> None:
        ws = self.workspace()
        source = ws / "a.txt"
        source.write_text("v1", encoding="utf-8")
        manifest = {"targets": [
            {"name": "a", "action": "copy", "sources": ["a.txt"], "outputs": ["a.out"]},
            {"name": "b", "action": "concat", "deps": ["a"], "outputs": ["b.out"]},
            {"name": "c", "action": "concat", "deps": ["b"], "outputs": ["c.out"]},
        ]}
        eng = BuildEngine(ws, manifest=manifest)
        self.assertTrue(eng.build().ok)
        old_stat = source.stat()
        source.write_text("v2", encoding="utf-8")
        os.utime(source, ns=(old_stat.st_atime_ns, old_stat.st_mtime_ns))
        result = eng.build()
        self.assertTrue(result.ok)
        self.assertEqual(result.status_of("a"), TargetStatus.BUILT)
        self.assertEqual(result.reasons["a"], "source_changed")
        self.assertEqual(result.status_of("b"), TargetStatus.BUILT)
        self.assertEqual(result.status_of("c"), TargetStatus.BUILT)
        self.assertIn("v2", eng.output_path("c").read_text(encoding="utf-8"))
        self.assertEqual(eng.explain("a")["reason"], "cache_hit")

    def test_action_configuration_and_source_set_invalidation(self) -> None:
        ws = self.workspace()
        (ws / "a.txt").write_text("abc", encoding="utf-8")
        base = {"name": "t", "action": "copy", "sources": ["a.txt"], "outputs": ["o"]}
        eng = BuildEngine(ws, manifest={"targets": [base]})
        eng.build()
        changed = dict(base, action="upper")
        eng.load_manifest({"targets": [changed]})
        result = eng.build()
        self.assertEqual(result.reasons["t"], "action_changed")
        self.assertEqual(eng.output_path("t").read_text(encoding="utf-8"), "ABC")

        templated = dict(base, action="template", params={"template": "{X}"}, env={"X": "zero"})
        eng.load_manifest({"targets": [templated]})
        self.assertTrue(eng.build().ok)
        eng.load_manifest({"targets": [dict(templated, env={"X": "one"})]})
        self.assertEqual(eng.build().reasons["t"], "env_changed")
        eng.load_manifest({"targets": [dict(templated, env={"X": "one"}, toolchain="clang")]})
        self.assertEqual(eng.build().reasons["t"], "toolchain_changed")
        current = dict(templated, env={"X": "one"}, toolchain="clang", params={"template": "{X}!"})
        eng.load_manifest({"targets": [current]})
        self.assertEqual(eng.build().reasons["t"], "params_changed")

        # A rename with identical bytes is still a different input path.
        (ws / "b.txt").write_text("abc", encoding="utf-8")
        eng.load_manifest({"targets": [dict(current, sources=["b.txt"])]})
        self.assertEqual(eng.build().reasons["t"], "source_changed")

        # Glob membership, not just file metadata, is part of the key.
        glob_target = dict(base, sources=["*.txt"])
        eng.load_manifest({"targets": [glob_target]})
        eng.build()
        (ws / "c.txt").write_text("new", encoding="utf-8")
        self.assertEqual(eng.build().reasons["t"], "source_changed")
        (ws / "c.txt").unlink()
        # Returning to the earlier input set may validly hit that older artifact.
        self.assertTrue(eng.build().ok)

    def test_hermetic_env_and_stale_output_cleanup(self) -> None:
        ws = self.workspace()
        (ws / "a").write_text("a", encoding="utf-8")
        seen: list[dict[str, str]] = []

        def env_action(ctx) -> None:
            seen.append(dict(ctx.env))
            (ctx.output_dir / "o").write_text("ok", encoding="utf-8")

        old = os.environ.get("FORGE_TEST_HOST_SECRET")
        os.environ["FORGE_TEST_HOST_SECRET"] = "must-not-leak"
        try:
            eng = BuildEngine(
                ws,
                manifest={"targets": [{"name": "t", "action": "env", "sources": ["a"], "outputs": ["o"], "env": {"DECLARED": "yes"}}]},
                custom_actions={"env": env_action},
            )
            self.assertTrue(eng.build().ok)
        finally:
            if old is None:
                os.environ.pop("FORGE_TEST_HOST_SECRET", None)
            else:
                os.environ["FORGE_TEST_HOST_SECRET"] = old
        self.assertEqual(seen, [{"DECLARED": "yes"}])
        stale = eng.output_path("t").parent / "stale.txt"
        stale.write_text("stale", encoding="utf-8")
        (ws / "a").write_text("b", encoding="utf-8")
        self.assertTrue(eng.build().ok)
        self.assertFalse(stale.exists())

    def test_parallel_diamond_runs_once_and_waits_for_dependencies(self) -> None:
        ws = self.workspace()
        (ws / "a").write_text("a", encoding="utf-8")
        counts: dict[str, int] = {name: 0 for name in "abcd"}
        finished: set[str] = set()
        lock = threading.Lock()

        def counted(ctx) -> None:
            name = ctx.target.name
            with lock:
                counts[name] += 1
            time.sleep(0.01)
            chunks = [p.read_bytes() for p in ctx.input_files]
            for dep in sorted(ctx.dep_outputs):
                for rel in sorted(ctx.dep_outputs[dep]):
                    chunks.append(ctx.dep_outputs[dep][rel].read_bytes())
            if name == "d":
                with lock:
                    self.assertTrue({"b", "c"}.issubset(finished))
            (ctx.output_dir / "o").write_bytes(b"|".join(chunks))
            with lock:
                finished.add(name)

        manifest = {"targets": [
            {"name": "a", "action": "counted", "sources": ["a"], "outputs": ["o"]},
            {"name": "b", "action": "counted", "deps": ["a"], "outputs": ["o"]},
            {"name": "c", "action": "counted", "deps": ["a"], "outputs": ["o"]},
            {"name": "d", "action": "counted", "deps": ["b", "c"], "outputs": ["o"]},
        ]}
        eng = BuildEngine(ws, manifest=manifest, custom_actions={"counted": counted})
        result = eng.build(workers=4)
        self.assertTrue(result.ok)
        self.assertEqual(counts, {name: 1 for name in "abcd"})

    def test_fail_fast_and_keep_going_account_for_all_targets(self) -> None:
        for keep_going in (False, True):
            ws = self.workspace(f"fail_{keep_going}")
            (ws / "a").write_text("a", encoding="utf-8")
            manifest = {"targets": [
                {"name": "bad", "action": "fail", "outputs": ["o"]},
                {"name": "child", "action": "copy", "deps": ["bad"], "outputs": ["o"]},
                {"name": "ind", "action": "copy", "sources": ["a"], "outputs": ["o"]},
            ]}
            eng = BuildEngine(ws, manifest=manifest)
            result = eng.build(workers=4 if keep_going else 1, keep_going=keep_going)
            self.assertFalse(result.ok)
            self.assertEqual(len(result.outcomes), 3)
            self.assertEqual(result.status_of("bad"), TargetStatus.FAILED)
            self.assertEqual(result.status_of("child"), TargetStatus.SKIPPED)
            if keep_going:
                self.assertEqual(result.status_of("ind"), TargetStatus.BUILT)
            else:
                self.assertEqual(result.status_of("ind"), TargetStatus.SKIPPED)

    def test_shared_cas_concurrent_engines_do_not_lose_actions(self) -> None:
        ws = self.workspace()
        for i in range(8):
            (ws / f"a{i}").write_text(str(i), encoding="utf-8")
            (ws / f"b{i}").write_text(str(i), encoding="utf-8")
        cache = ws / "shared_cache"
        manifest_a = {"targets": [{"name": f"a{i}", "action": "copy", "sources": [f"a{i}"], "outputs": ["o"]} for i in range(8)]}
        manifest_b = {"targets": [{"name": f"b{i}", "action": "copy", "sources": [f"b{i}"], "outputs": ["o"]} for i in range(8)]}
        eng_a = BuildEngine(ws, manifest=manifest_a, cache_dir=cache, build_dir=ws / "out_a")
        eng_b = BuildEngine(ws, manifest=manifest_b, cache_dir=cache, build_dir=ws / "out_b")
        with ThreadPoolExecutor(max_workers=2) as pool:
            results = list(pool.map(lambda eng: eng.build(workers=4), (eng_a, eng_b)))
        self.assertTrue(all(result.ok for result in results))
        actions = eng_a.cas.all_actions()
        self.assertEqual(len(actions), 16)
        self.assertEqual(len(eng_b.cas.all_actions()), 16)
        json.loads((cache / "action_cache.json").read_text(encoding="utf-8"))

    def test_corrupt_and_missing_blobs_self_heal_and_bad_index_recovers(self) -> None:
        ws = self.workspace()
        (ws / "a").write_text("good", encoding="utf-8")
        manifest = {"targets": [{"name": "t", "action": "copy", "sources": ["a"], "outputs": ["o"]}]}
        eng = BuildEngine(ws, manifest=manifest)
        eng.build()
        record = next(iter(eng.cas.all_actions().values()))
        digest = record["outputs"]["o"]
        blob = eng.cas.blob_path(digest)
        blob.write_bytes(b"bit-flipped")
        result = eng.build()
        self.assertTrue(result.ok)
        self.assertEqual(result.status_of("t"), TargetStatus.BUILT)
        self.assertEqual(eng.output_path("t").read_text(encoding="utf-8"), "good")
        self.assertTrue(eng.cas.has_blob(digest))
        blob.unlink()
        self.assertTrue(eng.build().ok)
        (eng.cache_dir / "action_cache.json").write_text("{not json", encoding="utf-8")
        restarted = BuildEngine(ws, manifest=manifest)
        self.assertTrue(restarted.build().ok)
        self.assertTrue((eng.cache_dir / "action_cache.json.corrupt").exists())

    def test_gc_preserves_action_and_lockfile_pins(self) -> None:
        ws = self.workspace()
        (ws / "a").write_text("a", encoding="utf-8")
        manifest = {"targets": [{"name": "t", "action": "copy", "sources": ["a"], "outputs": ["o"]}]}
        eng = BuildEngine(ws, manifest=manifest)
        eng.build()
        digest = next(iter(eng.cas.all_actions().values()))["outputs"]["o"]
        orphan = eng.cas.put_blob(b"orphan")
        eng.write_lockfile()
        eng.cas.delete_action(next(iter(eng.cas.all_actions())))
        eng.gc()
        self.assertTrue(eng.cas.has_blob(digest), "lockfile pin was collected")
        self.assertFalse(eng.cas.has_blob(orphan))

    def test_deep_chain_cycle_and_warm_scale(self) -> None:
        ws = self.workspace("deep")
        (ws / "a").write_text("x", encoding="utf-8")
        count = 1200
        targets = [{"name": "t0", "action": "copy", "sources": ["a"], "outputs": ["o"]}]
        targets.extend(
            {"name": f"t{i}", "action": "copy", "deps": [f"t{i-1}"], "outputs": ["o"]}
            for i in range(1, count)
        )
        eng = BuildEngine(ws, manifest={"targets": targets})
        self.assertTrue(eng.build().ok)
        cyclic = {"targets": [
            {"name": "a", "action": "copy", "deps": ["b"], "outputs": ["o"]},
            {"name": "b", "action": "copy", "deps": ["a"], "outputs": ["o"]},
        ]}
        with self.assertRaises(GraphError) as raised:
            BuildEngine(self.workspace("cycle"), manifest=cyclic)
        self.assertIn("cycle", str(raised.exception).lower())

        # A separate 2,000-target warm test keeps the deep-chain test readable.
        scale_ws = self.workspace("scale")
        (scale_ws / "a").write_text("x", encoding="utf-8")
        scale_targets = [
            {"name": f"t{i}", "action": "copy", "sources": ["a"], "outputs": ["o"]}
            for i in range(2000)
        ]
        scale = BuildEngine(scale_ws, manifest={"targets": scale_targets})
        self.assertTrue(scale.build(workers=8).ok)
        started = time.perf_counter()
        warm = scale.build(workers=8)
        elapsed = time.perf_counter() - started
        self.assertTrue(warm.ok)
        self.assertLess(elapsed, 20.0, f"warm rebuild took {elapsed:.3f}s")

    def test_remote_pull_offline_and_corruption_fallback(self) -> None:
        ws = self.workspace()
        (ws / "a").write_text("remote-data", encoding="utf-8")
        manifest = {"targets": [{"name": "t", "action": "copy", "sources": ["a"], "outputs": ["o"]}]}
        remote = RemoteCache(ws / "remote")
        first = BuildEngine(ws, manifest=manifest, cache_dir=ws / "local1", remote_cache=remote)
        self.assertTrue(first.build(push_remote=True).ok)
        second = BuildEngine(ws, manifest=manifest, cache_dir=ws / "local2", build_dir=ws / "out2", remote_cache=remote)
        result = second.build()
        self.assertEqual(result.status_of("t"), TargetStatus.REMOTE_HIT)
        self.assertEqual(second.stats()["remote_hits"], 1)
        self.assertEqual(second.output_path("t").read_text(encoding="utf-8"), "remote-data")

        remote.offline = True
        offline = BuildEngine(ws, manifest=manifest, cache_dir=ws / "local3", build_dir=ws / "out3", remote_cache=remote)
        result = offline.build()
        self.assertTrue(result.ok)
        self.assertEqual(result.status_of("t"), TargetStatus.BUILT)
        self.assertGreaterEqual(offline.stats()["remote_errors"], 1)
        self.assertTrue(result.warnings)
        remote.offline = False
        for path in (ws / "remote" / "blobs").rglob("*"):
            if path.is_file():
                path.write_bytes(b"corrupt")
        corrupt = BuildEngine(ws, manifest=manifest, cache_dir=ws / "local4", build_dir=ws / "out4", remote_cache=remote)
        result = corrupt.build()
        self.assertTrue(result.ok)
        self.assertEqual(result.status_of("t"), TargetStatus.BUILT)
        self.assertEqual(corrupt.output_path("t").read_text(encoding="utf-8"), "remote-data")

    def test_remote_sync_summary_and_corrupt_entry_tolerance(self) -> None:
        ws = self.workspace()
        (ws / "a").write_text("a", encoding="utf-8")
        manifest = {"targets": [{"name": "t", "action": "copy", "sources": ["a"], "outputs": ["o"]}]}
        remote = RemoteCache(ws / "remote")
        local = BuildEngine(ws, manifest=manifest, cache_dir=ws / "local", remote_cache=remote)
        local.build()
        pushed = local.sync_remote("push")
        self.assertEqual(pushed["pushed_actions"], 1)
        self.assertEqual(pushed["pushed_blobs"], 1)
        other = BuildEngine(ws, manifest=manifest, cache_dir=ws / "other", remote_cache=remote)
        pulled = other.sync_remote("pull")
        self.assertEqual(pulled["pulled_actions"], 1)
        self.assertEqual(pulled["pulled_blobs"], 1)
        self.assertTrue(other.build().ok)
        # Damage the remote blob; pull reports an error but does not raise or
        # publish a dangling action for that entry.
        for path in (ws / "remote" / "blobs").rglob("*"):
            if path.is_file():
                path.write_bytes(b"bad")
        damaged = BuildEngine(ws, manifest=manifest, cache_dir=ws / "damaged", remote_cache=remote)
        report = damaged.sync_remote("pull")
        self.assertTrue(report["errors"])
        remote.offline = True
        self.assertTrue(damaged.sync_remote("both")["errors"])

    def test_explain_lockfile_drift_and_read_only_stats(self) -> None:
        ws = self.workspace()
        (ws / "a").write_text("a", encoding="utf-8")
        manifest = {"targets": [{"name": "t", "action": "copy", "sources": ["a"], "outputs": ["o"]}]}
        eng = BuildEngine(ws, manifest=manifest)
        self.assertEqual(eng.explain("t")["reason"], "no_cache_entry")
        eng.build()
        self.assertEqual(eng.explain("t")["reason"], "cache_hit")
        eng.write_lockfile()
        self.assertTrue(eng.verify_lockfile()["ok"])
        before = eng.stats()
        index_before = (eng.cache_dir / "action_cache.json").read_bytes()
        self.assertEqual(eng.stats(), before)
        self.assertEqual((eng.cache_dir / "action_cache.json").read_bytes(), index_before)
        (ws / "a").write_text("b", encoding="utf-8")
        self.assertEqual(eng.explain("t")["reason"], "source_changed")
        drift = eng.verify_lockfile()
        self.assertFalse(drift["ok"])
        self.assertIn("t", drift["changed"])
        eng.build()
        eng.write_lockfile()
        self.assertTrue(eng.verify_lockfile()["ok"])
        digest = eng.lockfile.read()["targets"]["t"]["outputs"]["o"]
        eng.cas.blob_path(digest).unlink()
        self.assertIn(digest, eng.verify_lockfile()["missing_blobs"])

    def test_dynamic_deps_survive_restart_and_old_dep_is_forgotten(self) -> None:
        ws = self.workspace()
        (ws / "a").write_text("a", encoding="utf-8")
        (ws / "h").write_text("h1", encoding="utf-8")
        manifest = {"targets": [{"name": "t", "action": "dynamic", "sources": ["a"], "outputs": ["o"]}]}

        def with_header(ctx) -> None:
            ctx.record_dep("h")
            (ctx.output_dir / "o").write_text(ctx.input_files[0].read_text() + (ws / "h").read_text(), encoding="utf-8")

        def without_header(ctx) -> None:
            (ctx.output_dir / "o").write_text(ctx.input_files[0].read_text(), encoding="utf-8")

        first = BuildEngine(ws, manifest=manifest, custom_actions={"dynamic": with_header})
        self.assertTrue(first.build().ok)
        restarted = BuildEngine(ws, manifest=manifest, custom_actions={"dynamic": with_header})
        self.assertEqual(restarted.build().status_of("t"), TargetStatus.CACHE_HIT)
        old_stat = (ws / "h").stat()
        (ws / "h").write_text("h2", encoding="utf-8")
        os.utime(ws / "h", ns=(old_stat.st_atime_ns, old_stat.st_mtime_ns))
        result = restarted.build()
        self.assertEqual(result.status_of("t"), TargetStatus.BUILT)
        self.assertEqual(result.reasons["t"], "dynamic_dep_changed")

        # Force a rebuild with an action that no longer discovers h.  Subsequent
        # edits to h must not invalidate the new record.
        (ws / "a").write_text("a2", encoding="utf-8")
        second = BuildEngine(ws, manifest=manifest, custom_actions={"dynamic": without_header})
        self.assertTrue(second.build().ok)
        (ws / "h").write_text("unused", encoding="utf-8")
        self.assertEqual(second.build().status_of("t"), TargetStatus.CACHE_HIT)
        self.assertEqual(second.plan_affected(["h"]), [])

    def test_dynamic_deps_survive_remote_hit_and_restart(self) -> None:
        ws = self.workspace()
        (ws / "a").write_text("a", encoding="utf-8")
        (ws / "h").write_text("h1", encoding="utf-8")
        manifest = {"targets": [{"name": "t", "action": "dynamic", "sources": ["a"], "outputs": ["o"]}]}

        def action(ctx) -> None:
            ctx.record_dep("h")
            (ctx.output_dir / "o").write_text(
                ctx.input_files[0].read_text() + (ws / "h").read_text(), encoding="utf-8"
            )

        remote = RemoteCache(ws / "remote")
        first = BuildEngine(ws, manifest=manifest, cache_dir=ws / "local1", remote_cache=remote, custom_actions={"dynamic": action})
        self.assertTrue(first.build(push_remote=True).ok)
        second = BuildEngine(ws, manifest=manifest, cache_dir=ws / "local2", build_dir=ws / "out2", remote_cache=remote, custom_actions={"dynamic": action})
        remote_result = second.build()
        self.assertEqual(remote_result.status_of("t"), TargetStatus.REMOTE_HIT)
        record = second.cas.get_action(remote_result.outcomes["t"].action_key)
        self.assertEqual(record["dynamic_deps"], ["h"])
        # A new engine reading the pulled local index must still validate h.
        restarted = BuildEngine(ws, manifest=manifest, cache_dir=ws / "local2", build_dir=ws / "out2", custom_actions={"dynamic": action})
        self.assertEqual(restarted.build().status_of("t"), TargetStatus.CACHE_HIT)
        (ws / "h").write_text("h2", encoding="utf-8")
        self.assertEqual(restarted.build().reasons["t"], "dynamic_dep_changed")

    def test_profiles_precedence_isolation_and_unknown_profile(self) -> None:
        ws = self.workspace()
        (ws / "a").write_text("a", encoding="utf-8")
        manifest = {
            "profiles": {
                "debug": {"env": {"OPT": "0", "MODE": "dbg"}, "toolchain": "clang16"},
                "release": {"env": {"OPT": "3", "MODE": "rel"}, "toolchain": "clang17"},
            },
            "targets": [{
                "name": "t", "action": "template", "sources": ["a"], "outputs": ["o"],
                "env": {"MODE": "target"}, "params": {"template": "{OPT}/{MODE}/{toolchain}"},
            }],
        }
        eng = BuildEngine(ws, manifest=manifest)
        self.assertTrue(eng.build(profile="debug").ok)
        self.assertEqual(eng.output_path("t").read_text(encoding="utf-8"), "0/target/clang16")
        self.assertTrue(eng.build(profile="release").ok)
        self.assertEqual(eng.output_path("t").read_text(encoding="utf-8"), "3/target/clang17")
        self.assertEqual(eng.build(profile="debug").status_of("t"), TargetStatus.CACHE_HIT)
        self.assertEqual(eng.output_path("t").read_text(encoding="utf-8"), "0/target/clang16")
        eng.write_lockfile(profile="debug")
        self.assertTrue(eng.verify_lockfile(profile="debug")["ok"])
        self.assertFalse(eng.verify_lockfile(profile="release")["ok"])
        with self.assertRaises(ManifestError):
            eng.build(profile="unknown")
        with self.assertRaises(ManifestError):
            eng.explain("t", profile="unknown")

    def test_output_tamper_detection_even_with_same_size_and_mtime(self) -> None:
        ws = self.workspace()
        (ws / "a").write_text("abcd", encoding="utf-8")
        manifest = {"targets": [{"name": "t", "action": "copy", "sources": ["a"], "outputs": ["o"]}]}
        eng = BuildEngine(ws, manifest=manifest)
        eng.build()
        output = eng.output_path("t")
        stat = output.stat()
        output.write_text("wxyz", encoding="utf-8")
        os.utime(output, ns=(stat.st_atime_ns, stat.st_mtime_ns))
        result = eng.build()
        self.assertEqual(result.status_of("t"), TargetStatus.CACHE_HIT)
        self.assertEqual(output.read_text(encoding="utf-8"), "abcd")
        self.assertTrue(result.outcomes["t"].details["output"]["repaired"])
        output.unlink()
        self.assertEqual(eng.build().status_of("t"), TargetStatus.CACHE_HIT)
        self.assertTrue(output.is_file())

    def test_watch_plan_and_build_affected(self) -> None:
        ws = self.workspace()
        (ws / "src").mkdir()
        (ws / "src" / "a.txt").write_text("a", encoding="utf-8")
        (ws / "other").write_text("o", encoding="utf-8")
        manifest = {"targets": [
            {"name": "a", "action": "copy", "sources": ["src/*.txt"], "outputs": ["o"]},
            {"name": "b", "action": "concat", "deps": ["a"], "outputs": ["o"]},
            {"name": "c", "action": "concat", "deps": ["b"], "outputs": ["o"]},
            {"name": "d", "action": "copy", "sources": ["other"], "outputs": ["o"]},
        ]}
        eng = BuildEngine(ws, manifest=manifest)
        eng.build()
        self.assertEqual(eng.plan_affected(["src/a.txt"]), ["a", "b", "c"])
        self.assertEqual(eng.plan_affected(["other"]), ["d"])
        self.assertEqual(eng.plan_affected(["unknown"]), [])
        result = eng.build_affected(["src/a.txt"])
        self.assertTrue(result.ok)
        self.assertEqual(set(result.outcomes), {"a", "b", "c"})
        empty = eng.build_affected(["unknown"])
        self.assertTrue(empty.ok)
        self.assertEqual(empty.outcomes, {})

    def test_randomized_incremental_matches_clean_build(self) -> None:
        rng = random.Random(17)
        ws = self.workspace()
        (ws / "src").mkdir()
        for i in range(8):
            (ws / "src" / f"s{i}").write_text(f"value-{i}", encoding="utf-8")
        targets = [{"name": "t0", "action": "copy", "sources": ["src/s0"], "outputs": ["o"]}]
        for i in range(1, 35):
            deps = rng.sample([f"t{j}" for j in range(i)], k=min(i, rng.randint(1, 3)))
            sources = [f"src/s{rng.randrange(8)}"] if rng.random() < 0.35 else []
            targets.append({"name": f"t{i}", "action": "concat", "sources": sources, "deps": deps, "outputs": ["o"]})
        manifest = {"targets": targets}
        incremental = BuildEngine(ws, manifest=manifest, cache_dir=ws / "inc_cas", build_dir=ws / "inc_out")
        self.assertTrue(incremental.build(workers=4).ok)
        for _ in range(4):
            path = ws / "src" / f"s{rng.randrange(8)}"
            old = path.read_text(encoding="utf-8")
            path.write_text(old + "x", encoding="utf-8")
            self.assertTrue(incremental.build(workers=4).ok)
        clean = BuildEngine(ws, manifest=manifest, cache_dir=ws / "clean_cas", build_dir=ws / "clean_out")
        self.assertTrue(clean.build(workers=4).ok)
        for target in targets:
            self.assertEqual(
                incremental.output_path(target["name"]).read_bytes(),
                clean.output_path(target["name"]).read_bytes(),
                target["name"],
            )


if __name__ == "__main__":
    unittest.main()
