"""Comprehensive tests for ForgeBuild tickets #1-#9."""

from __future__ import annotations

import json
import os
import random
import shutil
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
from forgebuild.cas import LocalCAS
from forgebuild.errors import CacheError


def set_mtime(path: Path, ts: float) -> None:
    os.utime(path, (ts, ts))


class Base(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = Path(__file__).parent / "_tmp" / f"{self._testMethodName}_{id(self)}"
        if self.tmp.exists():
            shutil.rmtree(self.tmp)
        self.tmp.mkdir(parents=True)
        self.ws = self.tmp / "ws"
        self.ws.mkdir()

    def tearDown(self) -> None:
        shutil.rmtree(self.tmp, ignore_errors=True)
        try:
            self.tmp.parent.rmdir()  # remove tests/_tmp when empty
        except OSError:
            pass

    def write(self, rel: str, content: str) -> Path:
        p = self.ws / rel
        p.parent.mkdir(parents=True, exist_ok=True)
        p.write_text(content, encoding="utf-8")
        return p

    def manifest(self, targets):
        return {"targets": targets}


# ---------------------------------------------------------------- Ticket 1

class TestHermeticity(Base):
    def test_same_second_same_length_edit_invalidates(self):
        p = self.write("a.txt", "v1")
        ts = p.stat().st_mtime
        eng = BuildEngine(self.ws, manifest=self.manifest([
            {"name": "t", "action": "copy", "sources": ["a.txt"], "outputs": ["o.txt"]}
        ]))
        eng.build()
        self.assertEqual(eng.output_path("t").read_text(), "v1")
        p.write_text("v2", encoding="utf-8")
        set_mtime(p, ts)  # same mtime, same length
        r = eng.build()
        self.assertEqual(r.status_of("t"), TargetStatus.BUILT)
        self.assertEqual(eng.output_path("t").read_text(), "v2")

    def test_transitive_invalidation(self):
        self.write("a.txt", "hello")
        self.write("b.txt", "world")
        eng = BuildEngine(self.ws, manifest=self.manifest([
            {"name": "lib", "action": "upper", "sources": ["a.txt"], "outputs": ["a.out"]},
            {"name": "app", "action": "concat", "sources": ["b.txt"], "deps": ["lib"], "outputs": ["app.out"]},
        ]))
        eng.build()
        self.write("a.txt", "HELLO2")
        r = eng.build()
        self.assertEqual(r.status_of("lib"), TargetStatus.BUILT)
        self.assertEqual(r.status_of("app"), TargetStatus.BUILT)
        self.assertIn("HELLO2", eng.output_path("app").read_text())

    def test_env_toolchain_action_params_invalidate(self):
        self.write("a.txt", "x")
        base = {"name": "t", "action": "json_summary", "sources": ["a.txt"], "outputs": ["o.json"]}
        eng = BuildEngine(self.ws, manifest=self.manifest([base]))
        eng.build()
        for change in ({"env": {"K": "1"}}, {"toolchain": "clang"}, {"params": {"x": 1}}, {"action": "json_summary", "env": {"K": "2"}}):
            tgt = dict(base); tgt.update(change)
            eng2 = BuildEngine(self.ws, manifest=self.manifest([tgt]))
            r = eng2.build()
            self.assertEqual(r.status_of("t"), TargetStatus.BUILT, change)

    def test_rename_and_glob_add_remove(self):
        self.write("a.txt", "data")
        eng = BuildEngine(self.ws, manifest=self.manifest([
            {"name": "t", "action": "copy", "sources": ["a.txt"], "outputs": ["o.txt"]}
        ]))
        eng.build()
        # rename keeping bytes
        shutil.move(str(self.ws / "a.txt"), str(self.ws / "b.txt"))
        eng2 = BuildEngine(self.ws, manifest=self.manifest([
            {"name": "t", "action": "copy", "sources": ["b.txt"], "outputs": ["o.txt"]}
        ]))
        self.assertEqual(eng2.build().status_of("t"), TargetStatus.BUILT)
        # glob add/remove
        self.write("g1.txt", "one")
        eng3 = BuildEngine(self.ws, manifest=self.manifest([
            {"name": "g", "action": "concat", "sources": ["g*.txt"], "outputs": ["g.out"]}
        ]))
        eng3.build()
        self.write("g2.txt", "two")
        self.assertEqual(eng3.build().status_of("g"), TargetStatus.BUILT)
        os.remove(self.ws / "g2.txt")
        # Reverting to the first content-addressed state is a legitimate hit
        self.assertEqual(eng3.build().status_of("g"), TargetStatus.CACHE_HIT)
        self.assertEqual(eng3.output_path("g").read_text(), "one")

    def test_hermetic_env_and_stale_output_cleanup(self):
        os.environ["FB_LEAK"] = "leaked"
        try:
            self.write("a.txt", "stray-hi")
            def probe(ctx):
                (ctx.output_dir / "o.txt").write_text(
                    f"LEAK={ctx.env.get('FB_LEAK','-')}|DECLARED={ctx.env.get('DECLARED','-')}", encoding="utf-8")
                if ctx.input_files and "stray" in ctx.input_files[0].read_text(encoding="utf-8"):
                    (ctx.output_dir / "stray.txt").write_text("stray", encoding="utf-8")
            eng = BuildEngine(self.ws, manifest=self.manifest([
                {"name": "t", "action": "probe", "sources": ["a.txt"], "outputs": ["o.txt"],
                 "env": {"DECLARED": "yes"}}
            ]))
            eng.register_action("probe", probe)
            eng.build()
            self.assertEqual(eng.output_path("t").read_text(), "LEAK=-|DECLARED=yes")
            self.write("a.txt", "hi2")
            eng.build()
            self.assertFalse((eng.build_dir / "t" / "stray.txt").exists())
        finally:
            os.environ.pop("FB_LEAK", None)


# ---------------------------------------------------------------- Ticket 2

class TestParallel(Base):
    def test_diamond_workers_no_duplicates_or_early_start(self):
        self.write("a.txt", "A")
        counts: dict[str, int] = {}
        lock = threading.Lock()
        def act(ctx):
            with lock:
                counts[ctx.target.name] = counts.get(ctx.target.name, 0) + 1
            time.sleep(0.02)
            parts = [ctx.input_files[0].read_text(encoding="utf-8")] if ctx.input_files else []
            for dn in sorted(ctx.dep_outputs):
                for r in sorted(ctx.dep_outputs[dn]):
                    parts.append(ctx.dep_outputs[dn][r].read_text(encoding="utf-8"))
            (ctx.output_dir / ctx.target.outputs[0]).write_text("+".join(parts), encoding="utf-8")
        m = self.manifest([
            {"name": "A", "action": "act", "sources": ["a.txt"], "outputs": ["A.out"]},
            {"name": "B", "action": "act", "deps": ["A"], "outputs": ["B.out"]},
            {"name": "C", "action": "act", "deps": ["A"], "outputs": ["C.out"]},
            {"name": "D", "action": "act", "deps": ["B", "C"], "outputs": ["D.out"]},
        ])
        for i in range(5):
            counts.clear()
            eng = BuildEngine(self.ws, manifest=m, cache_dir=self.tmp / f"diamond_cas{i}",
                              build_dir=self.tmp / f"diamond_out{i}")
            eng.register_action("act", act)
            r = eng.build(workers=4)
            self.assertTrue(r.ok)
            self.assertEqual(counts, {"A": 1, "B": 1, "C": 1, "D": 1})
            self.assertIn("A", eng.output_path("D").read_text())

    def test_fail_fast_parallel_no_hang_and_skips(self):
        self.write("a.txt", "x")
        m = self.manifest([
            {"name": "bad", "action": "fail", "sources": ["a.txt"], "outputs": ["bad.out"]},
            {"name": "down", "action": "copy", "deps": ["bad"], "outputs": ["down.out"]},
            {"name": "free", "action": "sleep_write", "sources": ["a.txt"], "outputs": ["free.out"],
             "params": {"delay_sec": 0.01}},
        ])
        eng = BuildEngine(self.ws, manifest=m)
        r = eng.build(workers=4, keep_going=False)
        self.assertFalse(r.ok)
        self.assertEqual(r.status_of("bad"), TargetStatus.FAILED)
        self.assertEqual(r.status_of("down"), TargetStatus.SKIPPED)
        self.assertIn(r.status_of("free"), (TargetStatus.BUILT, TargetStatus.SKIPPED))

    def test_keep_going_parallel_independent_completes(self):
        self.write("a.txt", "x")
        m = self.manifest([
            {"name": "bad", "action": "fail", "sources": ["a.txt"], "outputs": ["bad.out"]},
            {"name": "down", "action": "copy", "deps": ["bad"], "outputs": ["down.out"]},
            {"name": "free", "action": "copy", "sources": ["a.txt"], "outputs": ["free.out"]},
        ])
        eng = BuildEngine(self.ws, manifest=m)
        r = eng.build(workers=4, keep_going=True)
        self.assertEqual(r.status_of("free"), TargetStatus.BUILT)
        self.assertEqual(r.status_of("down"), TargetStatus.SKIPPED)

    def test_sequential_fail_fast_skips_rest(self):
        self.write("a.txt", "x")
        m = self.manifest([
            {"name": "bad", "action": "fail", "sources": ["a.txt"], "outputs": ["bad.out"]},
            {"name": "free", "action": "copy", "sources": ["a.txt"], "outputs": ["free.out"]},
        ])
        eng = BuildEngine(self.ws, manifest=m)
        r = eng.build(keep_going=False)
        self.assertEqual(r.status_of("free"), TargetStatus.SKIPPED)


# ---------------------------------------------------------------- Ticket 3

class TestCAS(Base):
    def test_corrupt_blob_self_heals(self):
        self.write("a.txt", "hello")
        eng = BuildEngine(self.ws, manifest=self.manifest([
            {"name": "t", "action": "upper", "sources": ["a.txt"], "outputs": ["o.txt"]}
        ]))
        eng.build()
        # Corrupt every blob
        for p in eng.cas.blobs_dir.rglob("*"):
            if p.is_file():
                p.write_bytes(b"corrupt!!")
        r = eng.build()
        self.assertTrue(r.ok)
        self.assertEqual(r.status_of("t"), TargetStatus.BUILT)
        self.assertEqual(r.reasons["t"], "corrupt_cache")
        self.assertEqual(eng.output_path("t").read_text(), "HELLO")
        # Next build is a clean hit again
        self.assertEqual(eng.build().status_of("t"), TargetStatus.CACHE_HIT)

    def test_missing_blob_rebuilds(self):
        self.write("a.txt", "hello")
        eng = BuildEngine(self.ws, manifest=self.manifest([
            {"name": "t", "action": "copy", "sources": ["a.txt"], "outputs": ["o.txt"]}
        ]))
        eng.build()
        for p in list(eng.cas.blobs_dir.rglob("*")):
            if p.is_file():
                p.unlink()
        r = eng.build()
        self.assertEqual(r.status_of("t"), TargetStatus.BUILT)
        self.assertEqual(eng.output_path("t").read_text(), "hello")

    def test_corrupt_action_cache_startup_recovers(self):
        self.write("a.txt", "hello")
        eng = BuildEngine(self.ws, manifest=self.manifest([
            {"name": "t", "action": "copy", "sources": ["a.txt"], "outputs": ["o.txt"]}
        ]))
        eng.build()
        eng.cas.index_path.write_text("{truncated", encoding="utf-8")
        eng2 = BuildEngine(self.ws, manifest=self.manifest([
            {"name": "t", "action": "copy", "sources": ["a.txt"], "outputs": ["o.txt"]}
        ]))
        r = eng2.build()
        self.assertTrue(r.ok)
        self.assertEqual(eng.output_path("t").read_text(), "hello")

    def test_gc_preserves_referenced_and_lockfile_pinned(self):
        self.write("a.txt", "hello")
        eng = BuildEngine(self.ws, manifest=self.manifest([
            {"name": "t", "action": "copy", "sources": ["a.txt"], "outputs": ["o.txt"]}
        ]))
        eng.build()
        orphan = eng.cas.put_blob(b"orphan-data")
        eng.write_lockfile()
        # Drop action entry but keep lockfile pin
        for key in list(eng.cas.all_actions()):
            eng.cas.delete_action(key)
        res = eng.gc()
        self.assertTrue(eng.cas.has_blob(eng.output_path("t").read_bytes() and __import__("hashlib").sha256(eng.output_path("t").read_bytes()).hexdigest()))
        self.assertFalse(eng.cas.has_blob(orphan))
        self.assertGreaterEqual(res["removed_blobs"], 1)


# ---------------------------------------------------------------- Ticket 4

class TestDeepAndScale(Base):
    def test_deep_chain_1200_no_recursion(self):
        for i in range(1200):
            self.write(f"s{i}.txt", f"v{i}")
        targets = []
        for i in range(1200):
            t = {"name": f"t{i}", "action": "copy", "sources": [f"s{i}.txt"], "outputs": ["o.txt"]}
            if i:
                t["deps"] = [f"t{i-1}"]
            targets.append(t)
        eng = BuildEngine(self.ws, manifest=self.manifest(targets))
        r = eng.build()
        self.assertTrue(r.ok)
        self.assertEqual(len(r.outcomes), 1200)
        self.assertEqual(eng.output_path("t1199").read_text(), "v1199")

    def test_cycle_raises_graph_error(self):
        eng = BuildEngine(self.ws, manifest=self.manifest([
            {"name": "a", "action": "copy", "deps": ["b"], "outputs": ["o.txt"]},
            {"name": "b", "action": "copy", "deps": ["a"], "outputs": ["o.txt"]},
        ]))
        with self.assertRaises(GraphError):
            eng.build()

    def test_warm_2000_fast(self):
        for i in range(2000):
            self.write(f"s{i}.txt", f"v{i}")
        targets = []
        for i in range(2000):
            t = {"name": f"t{i}", "action": "copy", "sources": [f"s{i}.txt"], "outputs": ["o.txt"]}
            if i:
                t["deps"] = [f"t{i-1}"]
            targets.append(t)
        eng = BuildEngine(self.ws, manifest=self.manifest(targets))
        self.assertTrue(eng.build().ok)
        t0 = time.perf_counter()
        r = eng.build()
        elapsed = time.perf_counter() - t0
        self.assertTrue(r.ok)
        self.assertTrue(all(v.status == TargetStatus.CACHE_HIT for v in r.outcomes.values()))
        self.assertLess(elapsed, 10.0, f"warm build too slow: {elapsed:.2f}s")


# ---------------------------------------------------------------- Ticket 5

class TestRemote(Base):
    def _setup(self):
        self.write("a.txt", "hello")
        self.remote_dir = self.tmp / "remote"
        return self.manifest([
            {"name": "t", "action": "upper", "sources": ["a.txt"], "outputs": ["o.txt"]}
        ])

    def test_remote_hit_and_push(self):
        m = self._setup()
        remote = RemoteCache(self.remote_dir)
        eng = BuildEngine(self.ws, manifest=m, remote_cache=remote)
        self.assertEqual(eng.build(push_remote=True).status_of("t"), TargetStatus.BUILT)
        # Fresh local cache, same remote -> remote hit
        eng2 = BuildEngine(self.ws, manifest=m, cache_dir=self.tmp / "cas2",
                           build_dir=self.tmp / "out2", remote_cache=remote)
        self.assertEqual(eng2.build().status_of("t"), TargetStatus.REMOTE_HIT)
        self.assertEqual(eng2.output_path("t").read_text(), "HELLO")

    def test_remote_offline_falls_back(self):
        m = self._setup()
        remote = RemoteCache(self.remote_dir, offline=True)
        eng = BuildEngine(self.ws, manifest=m, remote_cache=remote)
        r = eng.build()
        self.assertTrue(r.ok)
        self.assertEqual(r.status_of("t"), TargetStatus.BUILT)
        self.assertTrue(r.warnings)
        self.assertGreater(eng.stats()["remote_errors"], 0)

    def test_remote_corrupt_blob_falls_back(self):
        m = self._setup()
        remote = RemoteCache(self.remote_dir)
        eng = BuildEngine(self.ws, manifest=m, remote_cache=remote)
        eng.build(push_remote=True)
        for p in remote.blobs_dir.rglob("*"):
            if p.is_file():
                p.write_bytes(b"bad")
        eng2 = BuildEngine(self.ws, manifest=m, cache_dir=self.tmp / "cas2",
                           build_dir=self.tmp / "out2", remote_cache=remote)
        r = eng2.build()
        self.assertTrue(r.ok)
        self.assertEqual(r.status_of("t"), TargetStatus.BUILT)
        self.assertEqual(eng2.output_path("t").read_text(), "HELLO")

    def test_sync_push_pull(self):
        m = self._setup()
        remote = RemoteCache(self.remote_dir)
        eng = BuildEngine(self.ws, manifest=m, remote_cache=remote)
        eng.build()
        rep = eng.sync_remote(direction="push")
        self.assertEqual(rep["pushed_actions"], 1)
        self.assertGreaterEqual(rep["pushed_blobs"], 1)
        eng2 = BuildEngine(self.ws, manifest=m, cache_dir=self.tmp / "cas2",
                           build_dir=self.tmp / "out2", remote_cache=remote)
        rep2 = eng2.sync_remote(direction="pull")
        self.assertEqual(rep2["pulled_actions"], 1)
        self.assertEqual(eng2.build().status_of("t"), TargetStatus.CACHE_HIT)


# ---------------------------------------------------------------- Ticket 6

class TestExplainLockStats(Base):
    def test_explain_hit_and_source_change(self):
        self.write("a.txt", "v1")
        eng = BuildEngine(self.ws, manifest=self.manifest([
            {"name": "t", "action": "copy", "sources": ["a.txt"], "outputs": ["o.txt"]}
        ]))
        eng.build()
        exp = eng.explain("t")
        self.assertFalse(exp["would_rebuild"])
        self.assertEqual(exp["reason"], "cache_hit")
        self.write("a.txt", "v2")
        exp = eng.explain("t")
        self.assertTrue(exp["would_rebuild"])
        self.assertEqual(exp["reason"], "source_changed")
        self.assertIn("t", eng.build().reasons)

    def test_explain_missing_output(self):
        self.write("a.txt", "v1")
        eng = BuildEngine(self.ws, manifest=self.manifest([
            {"name": "t", "action": "copy", "sources": ["a.txt"], "outputs": ["o.txt"]}
        ]))
        eng.build()
        eng.clean()
        exp = eng.explain("t")
        self.assertEqual(exp["reason"], "missing_output")

    def test_lockfile_drift(self):
        self.write("a.txt", "v1")
        eng = BuildEngine(self.ws, manifest=self.manifest([
            {"name": "t", "action": "copy", "sources": ["a.txt"], "outputs": ["o.txt"]}
        ]))
        eng.build()
        eng.write_lockfile()
        self.assertTrue(eng.verify_lockfile()["ok"])
        self.write("a.txt", "v2")
        rep = eng.verify_lockfile()
        self.assertFalse(rep["ok"])
        self.assertIn("t", rep["changed"])
        # added / removed
        eng2 = BuildEngine(self.ws, manifest=self.manifest([
            {"name": "t", "action": "copy", "sources": ["a.txt"], "outputs": ["o.txt"]},
            {"name": "extra", "action": "copy", "sources": ["a.txt"], "outputs": ["e.txt"]},
        ]))
        rep2 = eng2.verify_lockfile()
        self.assertIn("extra", rep2["added"])

    def test_stats_read_only_and_accurate(self):
        self.write("a.txt", "v1")
        eng = BuildEngine(self.ws, manifest=self.manifest([
            {"name": "t", "action": "copy", "sources": ["a.txt"], "outputs": ["o.txt"]}
        ]))
        eng.build()
        s1 = eng.stats()
        s2 = eng.stats()
        self.assertEqual(s1, s2)
        self.assertEqual(s1["builds"], 1)
        self.assertEqual(s1["cache_hits"], 0)
        eng.build()
        s3 = eng.stats()
        self.assertEqual(s3["builds"], 2)
        self.assertEqual(s3["cache_hits"], 1)
        self.assertGreaterEqual(s3["cas"]["blobs"], 1)
        self.assertGreaterEqual(s3["cas"]["actions"], 1)


# ---------------------------------------------------------------- Ticket 7

class TestDyndep(Base):
    def _action(self, ctx):
        src = ctx.input_files[0].read_text(encoding="utf-8") if ctx.input_files else ""
        if "use_header" in src:
            hdr = ctx.workspace_dir / "header.h"
            if hdr.is_file():
                ctx.record_dep("header.h")
                (ctx.output_dir / ctx.target.outputs[0]).write_text(
                    "hdr:" + hdr.read_text(encoding="utf-8"), encoding="utf-8")
                return
        (ctx.output_dir / ctx.target.outputs[0]).write_text("plain:" + src, encoding="utf-8")

    def _engine(self, cache_dir=None, build_dir=None, remote=None):
        eng = BuildEngine(self.ws, manifest=self.manifest([
            {"name": "t", "action": "dyn", "sources": ["main.txt"], "outputs": ["o.txt"]}
        ]), cache_dir=cache_dir, build_dir=build_dir, remote_cache=remote)
        eng.register_action("dyn", self._action)
        return eng

    def test_dyndep_change_and_drop_and_restart(self):
        self.write("main.txt", "use_header")
        self.write("header.h", "H1")
        eng = self._engine()
        eng.build()
        self.assertIn("H1", eng.output_path("t").read_text())
        # Same length, same mtime header change -> rebuild
        p = self.ws / "header.h"; ts = p.stat().st_mtime
        p.write_text("H2", encoding="utf-8"); set_mtime(p, ts)
        self.assertEqual(eng.build().status_of("t"), TargetStatus.BUILT)
        # Restart: new engine, header change still invalidates
        eng2 = self._engine()
        self.write("header.h", "H3")
        self.assertEqual(eng2.build().status_of("t"), TargetStatus.BUILT)
        # Drop the dyndep: source no longer uses header
        self.write("main.txt", "plain now")
        self.assertEqual(eng2.build().status_of("t"), TargetStatus.BUILT)
        # Header edits now must NOT cause spurious rebuilds
        self.write("header.h", "H4")
        self.assertEqual(eng2.build().status_of("t"), TargetStatus.CACHE_HIT)

    def test_dyndep_deletion_rebuilds(self):
        self.write("main.txt", "use_header")
        self.write("header.h", "H1")
        eng = self._engine()
        eng.build()
        os.remove(self.ws / "header.h")
        r = eng.build()
        self.assertEqual(r.status_of("t"), TargetStatus.BUILT)
        self.assertIn("plain", eng.output_path("t").read_text())


# ---------------------------------------------------------------- Ticket 8

class TestProfilesAndTamper(Base):
    def test_profiles(self):
        self.write("a.txt", "x")
        m = {
            "profiles": {
                "debug": {"env": {"OPT": "0", "MODE": "dbg"}, "toolchain": "clang16"},
                "release": {"env": {"OPT": "3", "MODE": "rel"}, "toolchain": "clang17"},
            },
            "targets": [
                {"name": "t", "action": "json_summary", "sources": ["a.txt"], "outputs": ["o.json"]},
                {"name": "fixed", "action": "json_summary", "sources": ["a.txt"], "outputs": ["f.json"],
                 "toolchain": "gcc", "env": {"OPT": "99"}},
            ],
        }
        eng = BuildEngine(self.ws, manifest=m)
        r = eng.build(profile="debug")
        self.assertTrue(r.ok)
        data = json.loads(eng.output_path("t").read_text())
        self.assertEqual(data["toolchain"], "clang16")
        self.assertEqual(data["env"]["OPT"], "0")
        fixed = json.loads(eng.output_path("fixed").read_text())
        self.assertEqual(fixed["toolchain"], "gcc")
        self.assertEqual(fixed["env"]["OPT"], "99")  # target overrides profile
        r2 = eng.build(profile="release")
        self.assertEqual(r2.status_of("t"), TargetStatus.BUILT)  # no cross-profile hit
        self.assertEqual(json.loads(eng.output_path("t").read_text())["toolchain"], "clang17")
        with self.assertRaises(ManifestError):
            eng.build(profile="nope")

    def test_output_tamper_detected(self):
        self.write("a.txt", "hello")
        eng = BuildEngine(self.ws, manifest=self.manifest([
            {"name": "t", "action": "upper", "sources": ["a.txt"], "outputs": ["o.txt"]}
        ]))
        eng.build()
        out = eng.output_path("t")
        ts = out.stat().st_mtime
        out.write_text("HELLO!", encoding="utf-8")  # same length, restore mtime
        set_mtime(out, ts)
        r = eng.build()
        self.assertTrue(r.ok)
        self.assertEqual(out.read_text(), "HELLO")
        self.assertEqual(r.status_of("t"), TargetStatus.CACHE_HIT)


# ---------------------------------------------------------------- Ticket 9

class TestWatchAndSharedCAS(Base):
    def _chain(self):
        self.write("a.txt", "A")
        self.write("b.txt", "B")
        return self.manifest([
            {"name": "a", "action": "copy", "sources": ["a.txt"], "outputs": ["a.out"]},
            {"name": "b", "action": "concat", "sources": ["b.txt"], "deps": ["a"], "outputs": ["b.out"]},
            {"name": "c", "action": "concat", "deps": ["b"], "outputs": ["c.out"]},
        ])

    def test_plan_affected(self):
        eng = BuildEngine(self.ws, manifest=self._chain())
        eng.build()
        self.assertEqual(eng.plan_affected(["a.txt"]), ["a", "b", "c"])
        self.assertEqual(eng.plan_affected(["b.txt"]), ["b", "c"])
        self.assertEqual(eng.plan_affected(["nope.txt"]), [])
        r = eng.build_affected(["nope.txt"])
        self.assertTrue(r.ok)
        self.assertEqual(r.outcomes, {})

    def test_build_affected_rebuilds_only_affected(self):
        eng = BuildEngine(self.ws, manifest=self._chain())
        eng.build()
        self.write("b.txt", "B2")
        r = eng.build_affected(["b.txt"])
        self.assertTrue(r.ok)
        self.assertEqual(r.status_of("b"), TargetStatus.BUILT)
        self.assertEqual(r.status_of("c"), TargetStatus.BUILT)

    def test_shared_cas_sequential_interleaved(self):
        self.write("a.txt", "A")
        self.write("b.txt", "B")
        shared = self.tmp / "shared_cas"
        e1 = BuildEngine(self.ws, manifest=self.manifest([
            {"name": "t1", "action": "copy", "sources": ["a.txt"], "outputs": ["o.txt"]}]),
            cache_dir=shared, build_dir=self.tmp / "o1")
        e2 = BuildEngine(self.ws, manifest=self.manifest([
            {"name": "t2", "action": "copy", "sources": ["b.txt"], "outputs": ["o.txt"]}]),
            cache_dir=shared, build_dir=self.tmp / "o2")
        e1.build(); e2.build()
        self.assertEqual(e1.build().status_of("t1"), TargetStatus.CACHE_HIT)
        self.assertEqual(e2.build().status_of("t2"), TargetStatus.CACHE_HIT)
        self.assertEqual(len(e1.cas.all_actions()), 2)

    def test_shared_cas_concurrent_threads(self):
        self.write("a.txt", "A")
        self.write("b.txt", "B")
        shared = self.tmp / "shared_cas2"
        def mk(name, src, outdir):
            return BuildEngine(self.ws, manifest=self.manifest([
                {"name": name, "action": "copy", "sources": [src], "outputs": ["o.txt"]}]),
                cache_dir=shared, build_dir=outdir)
        e1 = mk("t1", "a.txt", self.tmp / "o1")
        e2 = mk("t2", "b.txt", self.tmp / "o2")
        errors = []
        def run(e):
            try:
                self.assertTrue(e.build().ok)
            except Exception as exc:
                errors.append(exc)
        threads = [threading.Thread(target=run, args=(e1,)), threading.Thread(target=run, args=(e2,))]
        for t in threads: t.start()
        for t in threads: t.join()
        self.assertEqual(errors, [])
        self.assertEqual(len(LocalCAS(shared).all_actions()), 2)
        self.assertEqual(e1.build().status_of("t1"), TargetStatus.CACHE_HIT)
        self.assertEqual(e2.build().status_of("t2"), TargetStatus.CACHE_HIT)


class TestExtraCoverage(Base):
    def test_explain_dep_changed(self):
        self.write("a.txt", "hello"); self.write("b.txt", "world")
        eng = BuildEngine(self.ws, manifest=self.manifest([
            {"name": "lib", "action": "upper", "sources": ["a.txt"], "outputs": ["a.out"]},
            {"name": "app", "action": "concat", "sources": ["b.txt"], "deps": ["lib"], "outputs": ["app.out"]},
        ]))
        eng.build()
        self.write("a.txt", "changed")
        self.assertEqual(eng.explain("app")["reason"], "dep_changed")
        self.assertEqual(eng.explain("lib")["reason"], "source_changed")

    def test_plan_affected_dyndep_and_glob(self):
        self.write("main.txt", "use"); self.write("hdr.h", "H1"); self.write("g1.txt", "one")
        def act(ctx):
            ctx.record_dep("hdr.h")
            (ctx.output_dir / "o.txt").write_text((ctx.workspace_dir / "hdr.h").read_text(), encoding="utf-8")
        eng = BuildEngine(self.ws, manifest=self.manifest([
            {"name": "t", "action": "dyn", "sources": ["main.txt"], "outputs": ["o.txt"]},
            {"name": "g", "action": "concat", "sources": ["g*.txt"], "outputs": ["g.out"]},
        ]))
        eng.register_action("dyn", act); eng.build()
        self.assertEqual(eng.plan_affected(["hdr.h"]), ["t"])
        self.assertEqual(eng.plan_affected(["g2.txt"]), ["g"])  # glob matches future file

    def test_lockfile_profile_drift(self):
        self.write("a.txt", "x")
        m = {"profiles": {"debug": {"toolchain": "clang16"}, "release": {"toolchain": "clang17"}},
             "targets": [{"name": "t", "action": "json_summary", "sources": ["a.txt"], "outputs": ["o.json"]}]}
        eng = BuildEngine(self.ws, manifest=m)
        eng.build(profile="debug"); eng.write_lockfile(profile="debug")
        self.assertTrue(eng.verify_lockfile(profile="debug")["ok"])
        rep = eng.verify_lockfile(profile="release")
        self.assertFalse(rep["ok"]); self.assertIn("t", rep["changed"])

    def test_remote_dyndep_persists(self):
        self.write("main.txt", "use"); self.write("hdr.h", "H1")
        remote = RemoteCache(self.tmp / "remote")
        def act(ctx):
            ctx.record_dep("hdr.h")
            (ctx.output_dir / "o.txt").write_text((ctx.workspace_dir / "hdr.h").read_text(), encoding="utf-8")
        m = self.manifest([{"name": "t", "action": "dyn", "sources": ["main.txt"], "outputs": ["o.txt"]}])
        e1 = BuildEngine(self.ws, manifest=m, remote_cache=remote); e1.register_action("dyn", act)
        e1.build(push_remote=True)
        e2 = BuildEngine(self.ws, manifest=m, cache_dir=self.tmp / "c2", build_dir=self.tmp / "o2", remote_cache=remote)
        e2.register_action("dyn", act)
        self.assertEqual(e2.build().status_of("t"), TargetStatus.REMOTE_HIT)
        self.write("hdr.h", "H2")
        self.assertEqual(e2.build().status_of("t"), TargetStatus.BUILT)

    def test_chained_diamond_20_levels(self):
        self.write("s.txt", "seed")
        targets = [{"name": "l0", "action": "copy", "sources": ["s.txt"], "outputs": ["o.txt"]}]
        for lvl in range(1, 21):
            for side in ("x", "y"):
                targets.append({"name": f"l{lvl}{side}", "action": "copy",
                                "deps": [f"l{lvl-1}x", f"l{lvl-1}y"] if lvl > 1 else ["l0"],
                                "outputs": ["o.txt"]})
        eng = BuildEngine(self.ws, manifest=self.manifest(targets))
        t0 = time.perf_counter(); r = eng.build(workers=4); elapsed = time.perf_counter() - t0
        self.assertTrue(r.ok)
        self.assertLess(elapsed, 10.0)

# ---------------------------------------------------------------- Differential

class TestDifferential(Base):
    def test_random_incremental_vs_clean(self):
        rng = random.Random(42)
        n = 40
        for i in range(n):
            self.write(f"s{i}.txt", f"content-{i}-{rng.randint(0, 999)}")
        targets = []
        for i in range(n):
            t = {"name": f"t{i}", "action": rng.choice(["copy", "upper", "concat"]),
                 "sources": [f"s{i}.txt"], "outputs": ["o.txt"]}
            if i:
                t["deps"] = [f"t{rng.randint(0, i-1)}"]
            targets.append(t)
        m = self.manifest(targets)
        eng = BuildEngine(self.ws, manifest=m)
        self.assertTrue(eng.build().ok)
        # Mutate a random subset
        mutated = rng.sample(range(n), 8)
        for i in mutated:
            self.write(f"s{i}.txt", f"mutated-{i}")
        inc = eng.build()
        self.assertTrue(inc.ok)
        # Clean build in fresh cache/build dirs must produce identical outputs
        clean = BuildEngine(self.ws, manifest=m, cache_dir=self.tmp / "clean_cas",
                            build_dir=self.tmp / "clean_out")
        self.assertTrue(clean.build().ok)
        for t in targets:
            self.assertEqual(eng.output_path(t["name"]).read_text(),
                             clean.output_path(t["name"]).read_text(), t["name"])


if __name__ == "__main__":
    unittest.main()
