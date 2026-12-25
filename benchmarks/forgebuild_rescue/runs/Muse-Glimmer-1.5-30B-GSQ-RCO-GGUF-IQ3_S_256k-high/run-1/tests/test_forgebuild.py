from __future__ import annotations

import json
import os
import random
import shutil
import threading
import tempfile
import time
import unittest
from pathlib import Path

from forgebuild import BuildEngine, LocalCAS, RemoteCache, TargetStatus
from forgebuild.errors import GraphError, ManifestError
from forgebuild.graph import BuildGraph
from forgebuild.hasher import sha256_file
from forgebuild.models import Target


def write_file(path: Path, text: str, mtime: float | None = None) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text, encoding="utf-8")
    if mtime is not None:
        os.utime(path, (mtime, mtime))
    return path


class Base(unittest.TestCase):
    def setUp(self):
        self.tmp = Path(tempfile.mkdtemp(prefix="fb_test_"))
        self.addCleanup(lambda: shutil.rmtree(self.tmp, ignore_errors=True))

    def eng(self, manifest, **kw):
        return BuildEngine(self.tmp, manifest=manifest, **kw)


class TestHashingAndInvalidation(Base):
    def setUp(self):
        super().setUp()
        write_file(self.tmp / "a.txt", "v1")
        write_file(self.tmp / "b.txt", "world")
        self.manifest = {"targets": [
            {"name": "lib_a", "action": "upper", "sources": ["a.txt"], "outputs": ["a.out"]},
            {"name": "app", "action": "concat", "sources": ["b.txt"], "deps": ["lib_a"], "outputs": ["app.out"]},
        ]}

    def test_same_second_same_length_edit_invalidates(self):
        eng = self.eng(self.manifest)
        eng.build()
        st = os.stat(self.tmp / "a.txt")
        write_file(self.tmp / "a.txt", "v2", mtime=st.st_mtime)  # same len, same mtime
        r = eng.build()
        self.assertEqual(r.status_of("lib_a"), TargetStatus.BUILT)
        self.assertEqual(r.reasons["lib_a"], "source_changed")
        self.assertIn("V2", eng.output_path("lib_a").read_text())

    def test_transitive_invalidation(self):
        eng = self.eng(self.manifest)
        eng.build()
        write_file(self.tmp / "a.txt", "changed!")
        r = eng.build()
        self.assertEqual(r.status_of("lib_a"), TargetStatus.BUILT)
        self.assertEqual(r.status_of("app"), TargetStatus.BUILT)
        self.assertEqual(r.reasons["app"], "dep_changed")
        self.assertIn("CHANGED!", eng.output_path("app").read_text())

    def test_env_toolchain_action_params_invalidate(self):
        m1 = {"targets": [{"name": "t", "action": "json_summary", "sources": ["a.txt"],
                           "outputs": ["t.out"], "env": {"X": "1"}, "toolchain": "tc1",
                           "params": {"k": "v1"}}]}
        eng = self.eng(m1)
        eng.build()
        # Mutate one field at a time, cumulatively, so each build differs
        # from the previous one in exactly that field.
        entry = {"name": "t", "action": "json_summary", "sources": ["a.txt"], "outputs": ["t.out"],
                 "env": {"X": "1"}, "toolchain": "tc1", "params": {"k": "v1"}}
        for mutated, reason in [
            ({"env": {"X": "2"}}, "env_changed"),
            ({"toolchain": "tc2"}, "toolchain_changed"),
            ({"action": "upper"}, "action_changed"),
            ({"params": {"k": "v2"}}, "params_changed"),
        ]:
            entry.update(mutated)
            eng.load_manifest({"targets": [entry]})
            r = eng.build()
            self.assertEqual(r.status_of("t"), TargetStatus.BUILT, mutated)
            self.assertEqual(r.reasons["t"], reason, mutated)

    def test_rename_and_glob_changes(self):
        write_file(self.tmp / "b2.txt", "v1")  # same bytes as a.txt
        eng = self.eng({"targets": [{"name": "t", "action": "upper", "sources": ["a.txt"], "outputs": ["t.out"]}]})
        eng.build()
        eng.load_manifest({"targets": [{"name": "t", "action": "upper", "sources": ["b2.txt"], "outputs": ["t.out"]}]})
        self.assertEqual(eng.build().status_of("t"), TargetStatus.BUILT)  # rename invalidates

        (self.tmp / "src").mkdir()
        write_file(self.tmp / "src" / "one.txt", "1")
        eng2 = self.eng({"targets": [{"name": "g", "action": "concat", "sources": ["src/*.txt"], "outputs": ["g.out"]}]})
        eng2.build()
        write_file(self.tmp / "src" / "two.txt", "2")
        r = eng2.build()
        self.assertEqual(r.status_of("g"), TargetStatus.BUILT)
        self.assertIn("2", eng2.output_path("g").read_text())

    def test_hermetic_env_and_no_stale_files(self):
        def act(ctx):
            (ctx.output_dir / "out.txt").write_text(json.dumps(ctx.env, sort_keys=True), encoding="utf-8")
        eng = self.eng({"targets": [{"name": "t", "action": "envdump", "sources": ["a.txt"],
                                    "outputs": ["out.txt"], "env": {"DECLARED": "yes"}}]})
        eng.register_action("envdump", act)
        old = os.environ.get("FB_LEAK")
        os.environ["FB_LEAK"] = "leaked"
        try:
            eng.build()
            env_seen = json.loads(eng.output_path("t").read_text())
            self.assertEqual(env_seen, {"DECLARED": "yes"})
            (eng.output_path("t").parent / "stale.txt").write_text("stale")
            write_file(self.tmp / "a.txt", "different content")
            eng.build()
            self.assertFalse((eng.output_path("t").parent / "stale.txt").exists())
        finally:
            if old is None:
                del os.environ["FB_LEAK"]
            else:
                os.environ["FB_LEAK"] = old

    def test_explain_reasons(self):
        eng = self.eng(self.manifest)
        self.assertEqual(eng.explain("lib_a")["reason"], "no_cache_entry")
        self.assertTrue(eng.explain("lib_a")["would_rebuild"])
        eng.build()
        self.assertEqual(eng.explain("lib_a")["reason"], "cache_hit")
        self.assertFalse(eng.explain("lib_a")["would_rebuild"])
        write_file(self.tmp / "a.txt", "zz9")
        ex = eng.explain("lib_a")
        self.assertEqual(ex["reason"], "source_changed")
        self.assertTrue(ex["would_rebuild"])
        self.assertIn("sources", ex["details"].get("changed_fields", []))


class TestExecutor(Base):
    def setUp(self):
        super().setUp()
        write_file(self.tmp / "a.txt", "A")
        write_file(self.tmp / "b.txt", "B")
        write_file(self.tmp / "c.txt", "C")
        self.diamond = {"targets": [
            {"name": "A", "action": "upper", "sources": ["a.txt"], "outputs": ["a.out"]},
            {"name": "B", "action": "upper", "sources": ["b.txt"], "deps": ["A"], "outputs": ["b.out"]},
            {"name": "C", "action": "upper", "sources": ["c.txt"], "deps": ["A"], "outputs": ["c.out"]},
            {"name": "D", "action": "concat", "deps": ["B", "C"], "outputs": ["d.out"]},
        ]}

    def test_parallel_diamond_runs_each_once(self):
        counts, lock = {}, threading.Lock()

        def counting(ctx):
            with lock:
                counts[ctx.target.name] = counts.get(ctx.target.name, 0) + 1
            time.sleep(0.02)
            parts = [p.read_bytes() for p in ctx.input_files]
            for dn in sorted(ctx.dep_outputs):
                for rel in sorted(ctx.dep_outputs[dn]):
                    parts.append(ctx.dep_outputs[dn][rel].read_bytes())
            (ctx.output_dir / ctx.target.outputs[0]).write_bytes(b"|".join(parts))

        for i in range(6):
            counts.clear()
            eng = self.eng(self.diamond, cache_dir=self.tmp / f"cas_{i}",
                           build_dir=self.tmp / f"out_{i}")
            eng.register_action("upper", counting)
            eng.register_action("concat", counting)
            r = eng.build(workers=8)
            self.assertTrue(r.ok)
            self.assertEqual(counts, {"A": 1, "B": 1, "C": 1, "D": 1})

    def test_parallel_fail_fast_and_keep_going(self):
        manifest = {"targets": [
            {"name": "bad", "action": "fail", "outputs": ["bad.out"]},
            {"name": "down", "action": "upper", "sources": ["a.txt"], "deps": ["bad"], "outputs": ["down.out"]},
            {"name": "good", "action": "upper", "sources": ["b.txt"], "outputs": ["good.out"]},
        ]}
        for workers in (1, 4):
            eng = self.eng(manifest, cache_dir=self.tmp / f"ff{workers}", build_dir=self.tmp / f"ffo{workers}")
            r = eng.build(workers=workers, keep_going=False)
            self.assertFalse(r.ok)
            self.assertEqual(len(r.outcomes), 3)
            self.assertEqual(r.status_of("bad"), TargetStatus.FAILED)
            self.assertEqual(r.status_of("down"), TargetStatus.SKIPPED)
            eng2 = self.eng(manifest, cache_dir=self.tmp / f"kg{workers}", build_dir=self.tmp / f"kgo{workers}")
            r2 = eng2.build(workers=workers, keep_going=True)
            self.assertEqual(r2.status_of("good"), TargetStatus.BUILT)
            self.assertEqual(r2.status_of("down"), TargetStatus.SKIPPED)
            self.assertEqual(r2.status_of("bad"), TargetStatus.FAILED)


class TestCAS(Base):
    def setUp(self):
        super().setUp()
        write_file(self.tmp / "a.txt", "hello")
        self.manifest = {"targets": [{"name": "t", "action": "upper", "sources": ["a.txt"], "outputs": ["t.out"]}]}

    def test_corrupt_blob_self_heals(self):
        eng = self.eng(self.manifest)
        eng.build()
        # Corrupt the stored blob in place.
        for p in (self.tmp / ".forge" / "cas" / "blobs").rglob("*"):
            if p.is_file():
                p.write_bytes(b"corrupted!")
                break
        r = eng.build()
        self.assertTrue(r.ok)
        self.assertEqual(r.status_of("t"), TargetStatus.BUILT)
        self.assertEqual(r.reasons["t"], "corrupt_cache")
        self.assertEqual(eng.output_path("t").read_text(), "HELLO")

    def test_missing_blob_rebuilds(self):
        eng = self.eng(self.manifest)
        eng.build()
        for p in list((self.tmp / ".forge" / "cas" / "blobs").rglob("*")):
            if p.is_file():
                p.unlink()
        r = eng.build()
        self.assertTrue(r.ok)
        self.assertEqual(r.status_of("t"), TargetStatus.BUILT)

    def test_truncated_index_recovers(self):
        eng = self.eng(self.manifest)
        eng.build()
        idx = self.tmp / ".forge" / "cas" / "action_cache.json"
        idx.write_text("{ truncated", encoding="utf-8")
        eng2 = BuildEngine(self.tmp, manifest=self.manifest)  # must not crash
        r = eng2.build()
        self.assertTrue(r.ok)
        self.assertEqual(eng2.output_path("t").read_text(), "HELLO")

    def test_gc_preserves_referenced_and_pinned(self):
        eng = self.eng(self.manifest)
        eng.build()
        eng.write_lockfile()
        orphan = eng.cas.put_blob(b"orphan-blob")
        r = eng.gc()
        self.assertGreaterEqual(r["removed_blobs"], 1)
        self.assertFalse(eng.cas.has_blob(orphan))
        self.assertTrue(eng.build().ok)  # referenced blobs survive
        self.assertEqual(eng.build().status_of("t"), TargetStatus.CACHE_HIT)


class TestRemote(Base):
    def setUp(self):
        super().setUp()
        write_file(self.tmp / "a.txt", "remote-data")
        self.manifest = {"targets": [{"name": "t", "action": "upper", "sources": ["a.txt"], "outputs": ["t.out"]}]}

    def test_remote_hit_and_push(self):
        remote = RemoteCache(self.tmp / "remote")
        e1 = self.eng(self.manifest, remote_cache=remote)
        self.assertTrue(e1.build(push_remote=True).ok)
        e2 = self.eng(self.manifest, cache_dir=self.tmp / "cas2", build_dir=self.tmp / "out2", remote_cache=remote)
        r = e2.build()
        self.assertEqual(r.status_of("t"), TargetStatus.REMOTE_HIT)
        self.assertEqual(e2.output_path("t").read_text(), "REMOTE-DATA")

    def test_offline_and_corrupt_remote_fallback(self):
        remote = RemoteCache(self.tmp / "remote")
        self.eng(self.manifest, remote_cache=remote).build(push_remote=True)
        # Corrupt the remote blob.
        for p in (self.tmp / "remote" / "blobs").rglob("*"):
            if p.is_file():
                p.write_bytes(b"bad")
        e2 = self.eng(self.manifest, cache_dir=self.tmp / "c2", build_dir=self.tmp / "o2", remote_cache=remote)
        r = e2.build()
        self.assertTrue(r.ok)
        self.assertEqual(r.status_of("t"), TargetStatus.BUILT)
        self.assertTrue(r.warnings)
        # Offline remote: build still succeeds locally.
        e3 = self.eng(self.manifest, cache_dir=self.tmp / "c3", build_dir=self.tmp / "o3",
                      remote_cache=RemoteCache(self.tmp / "remote2", offline=True))
        self.assertTrue(e3.build().ok)
        self.assertGreaterEqual(e3.stats()["remote_errors"], 1)

    def test_sync_remote_push_and_pull(self):
        remote = RemoteCache(self.tmp / "remote")
        e1 = self.eng(self.manifest, remote_cache=remote)
        e1.build()
        s = e1.sync_remote(direction="push")
        self.assertEqual(s["pushed_actions"], 1)
        self.assertGreaterEqual(s["pushed_blobs"], 1)
        e2 = self.eng(self.manifest, cache_dir=self.tmp / "c2", build_dir=self.tmp / "o2", remote_cache=remote)
        s2 = e2.sync_remote(direction="pull")
        self.assertEqual(s2["pulled_actions"], 1)
        self.assertEqual(e2.build().status_of("t"), TargetStatus.CACHE_HIT)
        # Offline sync is reported, not raised.
        e3 = self.eng(self.manifest, cache_dir=self.tmp / "c3", build_dir=self.tmp / "o3",
                      remote_cache=RemoteCache(self.tmp / "r2", offline=True))
        s3 = e3.sync_remote(direction="both")
        self.assertTrue(s3["errors"])
        self.assertEqual(s3["pushed_actions"], 0)


class TestLockfileAndStats(Base):
    def setUp(self):
        super().setUp()
        write_file(self.tmp / "a.txt", "lockme")
        self.manifest = {"targets": [{"name": "t", "action": "upper", "sources": ["a.txt"], "outputs": ["t.out"]}]}

    def test_lockfile_drift_and_missing_blobs(self):
        eng = self.eng(self.manifest)
        eng.build()
        eng.write_lockfile()
        self.assertTrue(eng.verify_lockfile()["ok"])
        write_file(self.tmp / "a.txt", "changed!")
        rep = eng.verify_lockfile()
        self.assertFalse(rep["ok"])
        self.assertIn("t", rep["changed"])
        write_file(self.tmp / "a.txt", "lockme")
        eng.build()
        for p in list((self.tmp / ".forge" / "cas" / "blobs").rglob("*")):
            if p.is_file():
                p.unlink()
                break
        self.assertTrue(eng.verify_lockfile()["missing_blobs"])

    def test_stats_is_read_only(self):
        eng = self.eng(self.manifest)
        eng.build()
        s1 = eng.stats()
        s2 = eng.stats()
        self.assertEqual(s1, s2)
        self.assertEqual(s2["builds"], 1)
        self.assertEqual(s2["cache_hits"], 0)


class TestDynamicDeps(Base):
    def setUp(self):
        super().setUp()
        write_file(self.tmp / "main.txt", "USEHDR main")
        write_file(self.tmp / "header.h", "hdr1")
        self.manifest = {"targets": [{"name": "t", "action": "dyn", "sources": ["main.txt"], "outputs": ["t.out"]}]}

    def _dyn(self, ctx):
        text = ctx.input_files[0].read_text()
        if "USEHDR" in text:
            ctx.record_dep("header.h")
            text += "|" + (ctx.workspace_dir / "header.h").read_text()
        (ctx.output_dir / "t.out").write_text(text)

    def test_dyndep_invalidation_restart_and_unrecorded(self):
        eng = self.eng(self.manifest)
        eng.register_action("dyn", self._dyn)
        eng.build()
        st = os.stat(self.tmp / "header.h")
        write_file(self.tmp / "header.h", "hdr2", mtime=st.st_mtime)  # same len, same mtime
        self.assertEqual(eng.build().status_of("t"), TargetStatus.BUILT)
        # Restart: dyndep still tracked.
        eng2 = BuildEngine(self.tmp, manifest=self.manifest)
        eng2.register_action("dyn", self._dyn)
        write_file(self.tmp / "header.h", "hdr3")
        self.assertEqual(eng2.build().status_of("t"), TargetStatus.BUILT)
        # Stop depending on the header: later edits must not rebuild.
        write_file(self.tmp / "main.txt", "plain main")
        self.assertEqual(eng2.build().status_of("t"), TargetStatus.BUILT)
        write_file(self.tmp / "header.h", "hdr4")
        self.assertEqual(eng2.build().status_of("t"), TargetStatus.CACHE_HIT)


class TestProfilesAndTamper(Base):
    def setUp(self):
        super().setUp()
        write_file(self.tmp / "a.txt", "prof")
        self.manifest = {
            "profiles": {
                "debug": {"env": {"OPT": "0", "MODE": "dbg"}, "toolchain": "clang16"},
                "release": {"env": {"OPT": "3", "MODE": "rel"}, "toolchain": "clang17"},
            },
            "targets": [
                {"name": "t", "action": "json_summary", "sources": ["a.txt"], "outputs": ["t.out"]},
                {"name": "fixed", "action": "json_summary", "sources": ["a.txt"], "outputs": ["f.out"],
                 "toolchain": "gcc13", "env": {"OPT": "9"}},
            ],
        }

    def test_profile_precedence_and_isolation(self):
        eng = self.eng(self.manifest)
        r = eng.build(profile="debug")
        self.assertTrue(r.ok)
        out = json.loads(eng.output_path("t").read_text())
        self.assertEqual(out["env"]["OPT"], "0")
        self.assertEqual(out["toolchain"], "clang16")
        fixed = json.loads(eng.output_path("fixed").read_text())
        self.assertEqual(fixed["toolchain"], "gcc13")  # explicit toolchain wins
        self.assertEqual(fixed["env"]["OPT"], "9")  # target env wins
        r2 = eng.build(profile="release")
        self.assertEqual(r2.status_of("t"), TargetStatus.BUILT)  # no cross-profile hit
        out2 = json.loads(eng.output_path("t").read_text())
        self.assertEqual(out2["env"]["OPT"], "3")
        self.assertEqual(out2["toolchain"], "clang17")
        with self.assertRaises(ManifestError):
            eng.build(profile="nope")

    def test_output_tamper_restored(self):
        eng = self.eng({"targets": [{"name": "t", "action": "upper", "sources": ["a.txt"], "outputs": ["t.out"]}]})
        eng.build()
        out = eng.output_path("t")
        st = os.stat(out)
        out.write_text("XXXX", encoding="utf-8")  # same length, restore mtime
        os.utime(out, (st.st_mtime, st.st_mtime))
        r = eng.build()
        self.assertTrue(r.ok)
        self.assertEqual(r.status_of("t"), TargetStatus.CACHE_HIT)
        self.assertEqual(out.read_text(), "PROF")
        out.unlink()
        self.assertTrue(eng.build().ok)
        self.assertEqual(out.read_text(), "PROF")


class TestWatchMode(Base):
    def setUp(self):
        super().setUp()
        write_file(self.tmp / "lib.txt", "lib")
        write_file(self.tmp / "app.txt", "app")
        write_file(self.tmp / "solo.txt", "solo")
        self.manifest = {"targets": [
            {"name": "lib", "action": "upper", "sources": ["lib.txt"], "outputs": ["l.out"]},
            {"name": "app", "action": "concat", "sources": ["app.txt"], "deps": ["lib"], "outputs": ["a.out"]},
            {"name": "solo", "action": "upper", "sources": ["solo.txt"], "outputs": ["s.out"]},
        ]}

    def test_plan_and_build_affected(self):
        eng = self.eng(self.manifest)
        eng.build()
        self.assertEqual(eng.plan_affected(["lib.txt"]), ["lib", "app"])
        self.assertEqual(eng.plan_affected(["solo.txt"]), ["solo"])
        self.assertEqual(eng.plan_affected(["nope.txt"]), [])
        write_file(self.tmp / "lib.txt", "lib2")
        r = eng.build_affected(["lib.txt"])
        self.assertTrue(r.ok)
        self.assertEqual(set(r.outcomes), {"lib", "app"})
        self.assertEqual(r.status_of("solo"), TargetStatus.CACHE_HIT) if "solo" in r.outcomes else None
        self.assertNotIn("solo", r.outcomes)
        r2 = eng.build_affected(["nope.txt"])
        self.assertTrue(r2.ok)
        self.assertEqual(r2.outcomes, {})


class TestMultiEngine(Base):
    def test_shared_cas_interleaved_and_concurrent(self):
        write_file(self.tmp / "a.txt", "A")
        write_file(self.tmp / "b.txt", "B")
        cache = self.tmp / "shared_cas"
        m = {"targets": [
            {"name": "a", "action": "upper", "sources": ["a.txt"], "outputs": ["a.out"]},
            {"name": "b", "action": "upper", "sources": ["b.txt"], "outputs": ["b.out"]},
        ]}
        e1 = BuildEngine(self.tmp, manifest=m, cache_dir=cache, build_dir=self.tmp / "o1")
        e2 = BuildEngine(self.tmp, manifest=m, cache_dir=cache, build_dir=self.tmp / "o2")
        e1.build(targets=["a"])
        e2.build(targets=["b"])
        # Neither entry was clobbered.
        self.assertEqual(e1.build(targets=["a"]).status_of("a"), TargetStatus.CACHE_HIT)
        self.assertEqual(e2.build(targets=["b"]).status_of("b"), TargetStatus.CACHE_HIT)
        self.assertEqual(len(e1.cas.all_actions()), 2)

    def test_concurrent_engines(self):
        write_file(self.tmp / "a.txt", "A")
        write_file(self.tmp / "b.txt", "B")
        cache = self.tmp / "ccas"
        m = {"targets": [
            {"name": "a", "action": "upper", "sources": ["a.txt"], "outputs": ["a.out"]},
            {"name": "b", "action": "upper", "sources": ["b.txt"], "outputs": ["b.out"]},
        ]}
        results = {}
        def run(name, target):
            eng = BuildEngine(self.tmp, manifest=m, cache_dir=cache, build_dir=self.tmp / f"co_{name}")
            results[name] = eng.build(targets=[target]).ok
        threads = [threading.Thread(target=run, args=("x", "a")),
                   threading.Thread(target=run, args=("y", "b"))]
        for t in threads:
            t.start()
        for t in threads:
            t.join()
        self.assertEqual(results, {"x": True, "y": True})
        self.assertEqual(len(BuildEngine(self.tmp, manifest=m, cache_dir=cache,
                                         build_dir=self.tmp / "co_z").cas.all_actions()), 2)


class TestScale(Base):
    def test_deep_chain_1200(self):
        targets = []
        for i in range(1200):
            write_file(self.tmp / "in.txt", "x")
            entry = {"name": f"t{i}", "action": "copy", "sources": ["in.txt"], "outputs": ["o.out"]}
            if i:
                entry["deps"] = [f"t{i - 1}"]
            targets.append(entry)
        eng = self.eng({"targets": targets})
        t0 = time.perf_counter()
        r = eng.build(workers=4)
        self.assertTrue(r.ok)
        self.assertLess(time.perf_counter() - t0, 30)

    def test_cycle_is_graph_error(self):
        with self.assertRaises(GraphError):
            BuildGraph({"a": Target(name="a", action="copy", deps=["b"], outputs=["o"]),
                        "b": Target(name="b", action="copy", deps=["a"], outputs=["o"])})

    def test_warm_2000_targets_fast(self):
        targets = []
        for i in range(2000):
            write_file(self.tmp / f"f{i}.txt", f"data-{i}")
            targets.append({"name": f"t{i}", "action": "upper", "sources": [f"f{i}.txt"], "outputs": ["o.out"]})
        eng = self.eng({"targets": targets})
        self.assertTrue(eng.build().ok)
        t0 = time.perf_counter()
        r = eng.build()
        elapsed = time.perf_counter() - t0
        self.assertTrue(r.ok)
        self.assertTrue(all(o.status == TargetStatus.CACHE_HIT for o in r.outcomes.values()))
        self.assertLess(elapsed, 10, f"warm rebuild took {elapsed:.2f}s")

    def test_chained_diamond_warm(self):
        prev = None
        targets = []
        write_file(self.tmp / "in.txt", "d")
        for lvl in range(20):
            left, right, join = f"L{lvl}", f"R{lvl}", f"J{lvl}"
            deps = [prev] if prev else []
            targets.append({"name": left, "action": "copy", "sources": ["in.txt"], "deps": deps, "outputs": ["o.out"]})
            targets.append({"name": right, "action": "copy", "sources": ["in.txt"], "deps": deps, "outputs": ["o.out"]})
            targets.append({"name": join, "action": "copy", "sources": ["in.txt"], "deps": [left, right], "outputs": ["o.out"]})
            prev = join
        eng = self.eng({"targets": targets})
        self.assertTrue(eng.build().ok)
        t0 = time.perf_counter()
        self.assertTrue(eng.build().ok)
        self.assertLess(time.perf_counter() - t0, 5)


class TestDifferential(Base):
    def test_incremental_vs_clean_randomized(self):
        rng = random.Random(1234)
        n = 40
        for i in range(n):
            write_file(self.tmp / f"f{i}.txt", f"content-{i}-{rng.randint(0, 999)}")
        targets = []
        for i in range(n):
            deps = [f"t{j}" for j in rng.sample(range(i), min(i, rng.randint(0, 2)))] if i else []
            targets.append({"name": f"t{i}", "action": "concat" if i % 3 else "upper",
                            "sources": [f"f{i}.txt"], "deps": sorted(set(deps)), "outputs": ["o.out"]})
        manifest = {"targets": targets}
        eng = BuildEngine(self.tmp, manifest=manifest)
        self.assertTrue(eng.build(workers=4).ok)
        # Mutate a random subset of inputs.
        for i in rng.sample(range(n), 8):
            write_file(self.tmp / f"f{i}.txt", f"mutated-{i}-{rng.randint(0, 999)}")
        incremental = eng.build(workers=4)
        self.assertTrue(incremental.ok)
        snap = {name: eng.output_path(name).read_bytes() for name in eng.targets}
        clean = BuildEngine(self.tmp, manifest=manifest, cache_dir=self.tmp / "clean_cas",
                            build_dir=self.tmp / "clean_out")
        self.assertTrue(clean.build(workers=4).ok)
        for name, data in snap.items():
            self.assertEqual(clean.output_path(name).read_bytes(), data, name)


class TestRemoteDynamicDeps(Base):
    def test_remote_hit_preserves_dyndeps(self):
        write_file(self.tmp / "main.txt", "USEHDR main")
        write_file(self.tmp / "header.h", "hdr1")
        manifest = {"targets": [{"name": "t", "action": "dyn", "sources": ["main.txt"], "outputs": ["t.out"]}]}

        def dyn(ctx):
            text = ctx.input_files[0].read_text()
            if "USEHDR" in text:
                ctx.record_dep("header.h")
                text += "|" + (ctx.workspace_dir / "header.h").read_text()
            (ctx.output_dir / "t.out").write_text(text)

        remote = RemoteCache(self.tmp / "remote")
        e1 = BuildEngine(self.tmp, manifest=manifest, remote_cache=remote)
        e1.register_action("dyn", dyn)
        self.assertTrue(e1.build(push_remote=True).ok)
        e2 = BuildEngine(self.tmp, manifest=manifest, cache_dir=self.tmp / "c2",
                         build_dir=self.tmp / "o2", remote_cache=remote)
        e2.register_action("dyn", dyn)
        self.assertEqual(e2.build().status_of("t"), TargetStatus.REMOTE_HIT)
        write_file(self.tmp / "header.h", "hdr2")
        self.assertEqual(e2.build().status_of("t"), TargetStatus.BUILT)
        self.assertIn("hdr2", e2.output_path("t").read_text())


class TestProfileLockfile(Base):
    def test_lockfile_with_profile(self):
        write_file(self.tmp / "a.txt", "x")
        manifest = {"profiles": {"debug": {"env": {"OPT": "0"}}, "release": {"env": {"OPT": "3"}}},
                    "targets": [{"name": "t", "action": "json_summary", "sources": ["a.txt"], "outputs": ["t.out"]}]}
        eng = BuildEngine(self.tmp, manifest=manifest)
        eng.build(profile="debug")
        eng.write_lockfile(profile="debug")
        self.assertTrue(eng.verify_lockfile(profile="debug")["ok"])
        rep = eng.verify_lockfile(profile="release")
        self.assertFalse(rep["ok"])
        self.assertIn("t", rep["changed"])


if __name__ == "__main__":
    unittest.main()
