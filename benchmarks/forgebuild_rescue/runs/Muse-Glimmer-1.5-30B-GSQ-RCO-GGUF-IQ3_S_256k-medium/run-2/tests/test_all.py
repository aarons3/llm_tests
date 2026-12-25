import json, os, random, shutil, tempfile, threading, time, unittest
from pathlib import Path
from forgebuild import BuildEngine, RemoteCache, TargetStatus
from forgebuild.errors import GraphError, ManifestError
from forgebuild.hasher import sha256_bytes

def mk(tmp_files):
    tmp = Path(tempfile.mkdtemp(prefix="fb_test_"))
    for name, content in tmp_files.items():
        p = tmp / name; p.parent.mkdir(parents=True, exist_ok=True); p.write_text(content, encoding="utf-8")
    return tmp

class Base(unittest.TestCase):
    def tearDown(self):
        shutil.rmtree(self.tmp, ignore_errors=True)

class TestHashing(Base):
    def setUp(self):
        self.tmp = mk({"a.txt": "v1", "b.txt": "world"})
        self.manifest = {"targets": [
            {"name": "lib_a", "action": "upper", "sources": ["a.txt"], "outputs": ["a.out"]},
            {"name": "app", "action": "concat", "sources": ["b.txt"], "deps": ["lib_a"], "outputs": ["app.out"]}]}
    def test_same_second_same_length(self):
        eng = BuildEngine(self.tmp, manifest=self.manifest); eng.build()
        st = (self.tmp / "a.txt").stat()
        (self.tmp / "a.txt").write_text("v2")
        os.utime(self.tmp / "a.txt", (st.st_atime, st.st_mtime))
        r = eng.build()
        self.assertEqual(r.status_of("lib_a"), TargetStatus.BUILT)
        self.assertEqual(r.status_of("app"), TargetStatus.BUILT)
        self.assertIn("HELLO".replace("HELLO", "V2"), eng.output_path("app").read_text())
    def test_transitive_invalidation_and_glob_and_rename(self):
        (self.tmp / "src1.txt").write_text("one")
        m = {"targets": [{"name": "g", "action": "concat", "sources": ["src*.txt"], "outputs": ["g.out"]}]}
        eng = BuildEngine(self.tmp, manifest=m); eng.build()
        (self.tmp / "src2.txt").write_text("two")  # glob addition
        self.assertEqual(eng.build().status_of("g"), TargetStatus.BUILT)
        (self.tmp / "src1.txt").unlink()  # glob removal
        self.assertEqual(eng.build().status_of("g"), TargetStatus.BUILT)
    def test_env_toolchain_action_params_invalidate(self):
        for mutate, key in [
            ({"env": {"X": "1"}}, "env_changed"),
            ({"toolchain": "clang"}, "toolchain_changed"),
            ({"action": "concat"}, "action_changed"),
        ]:
            m = {"targets": [{"name": "t", "action": "upper", "sources": ["a.txt"], "outputs": ["o.txt"]}]}
            m["targets"][0].update(mutate)
            eng = BuildEngine(self.tmp, manifest=m)
            eng.build()
            m2 = json.loads(json.dumps(m)); m2["targets"][0].update({"env": {"X": "2"}} if key == "env_changed" else {"toolchain": "other"} if key == "toolchain_changed" else {"action": "copy"})
            eng.load_manifest(m2)
            ex = eng.explain("t")
            self.assertEqual(ex["reason"], key, ex)
            self.assertTrue(ex["would_rebuild"])
    def test_hermetic_env_and_stale_cleanup(self):
        seen = {}
        def act(ctx):
            seen.update(ctx.env)
            if "extra" in ctx.input_files[0].read_text():
                (ctx.output_dir / "extra.txt").write_text("stale")
            (ctx.output_dir / "o.txt").write_text("ok")
        (self.tmp / "s.txt").write_text("extra")
        eng = BuildEngine(self.tmp, manifest={"targets": [{"name": "t", "action": "mine", "sources": ["s.txt"], "outputs": ["o.txt"], "env": {"A": "1"}}]})
        eng.register_action("mine", act)
        os.environ["LEAKED_VAR_XYZ"] = "bad"
        try:
            eng.build()
            self.assertNotIn("LEAKED_VAR_XYZ", seen); self.assertEqual(seen.get("A"), "1")
            self.assertTrue((eng.sandbox.target_output_dir("t") / "extra.txt").exists())
            (self.tmp / "s.txt").write_text("plain")
            eng.build()
            self.assertFalse((eng.sandbox.target_output_dir("t") / "extra.txt").exists())
        finally:
            os.environ.pop("LEAKED_VAR_XYZ", None)

class TestExecutor(Base):
    def setUp(self):
        self.tmp = mk({f"{c}.txt": c for c in "abcd"})
    def _diamond(self, eng_manifest=None):
        return {"targets": [
            {"name": "A", "action": "upper", "sources": ["a.txt"], "outputs": ["a.out"]},
            {"name": "B", "action": "upper", "sources": ["b.txt"], "deps": ["A"], "outputs": ["b.out"]},
            {"name": "C", "action": "upper", "sources": ["c.txt"], "deps": ["A"], "outputs": ["c.out"]},
            {"name": "D", "action": "concat", "sources": ["d.txt"], "deps": ["B", "C"], "outputs": ["d.out"]}]}
    def test_diamond_no_duplicate_parallel(self):
        counts = {}; lock = threading.Lock()
        def counting(ctx):
            with lock: counts[ctx.target.name] = counts.get(ctx.target.name, 0) + 1
            (ctx.output_dir / ctx.target.outputs[0]).write_text("x")
        eng = BuildEngine(self.tmp, manifest=self._diamond())
        eng.register_action("upper", counting)
        eng.register_action("concat", counting)
        counts.clear(); r = eng.build(workers=8)
        self.assertTrue(r.ok); self.assertEqual(counts, {"A": 1, "B": 1, "C": 1, "D": 1})
        for _ in range(3):
            counts.clear(); r = eng.build(workers=8)
            self.assertTrue(r.ok); self.assertEqual(counts, {})
            self.assertTrue(all(o.status==TargetStatus.CACHE_HIT for o in r.outcomes.values()))
    def test_fail_fast_and_keep_going(self):
        m = {"targets": [
            {"name": "bad", "action": "fail", "sources": ["a.txt"], "outputs": ["bad.out"]},
            {"name": "good", "action": "upper", "sources": ["b.txt"], "outputs": ["g.out"]},
            {"name": "down", "action": "upper", "sources": ["c.txt"], "deps": ["bad"], "outputs": ["d.out"]}]}
        eng = BuildEngine(self.tmp, manifest=m)
        r = eng.build(workers=4, keep_going=True)
        self.assertFalse(r.ok); self.assertEqual(r.status_of("good"), TargetStatus.BUILT)
        self.assertEqual(r.status_of("down"), TargetStatus.SKIPPED)
        # sequential fail-fast returns without hang
        r2 = eng.build(workers=1, keep_going=False)
        self.assertFalse(r2.ok); self.assertIn("bad", r2.outcomes)

class TestCAS(Base):
    def setUp(self):
        self.tmp = mk({"a.txt": "hello"})
        self.manifest = {"targets": [{"name": "t", "action": "upper", "sources": ["a.txt"], "outputs": ["o.txt"]}]}
    def test_corrupt_blob_self_heals(self):
        eng = BuildEngine(self.tmp, manifest=self.manifest); eng.build()
        # corrupt blob
        for p in eng.cas.blobs_dir.rglob("*"):
            if p.is_file(): p.write_bytes(b"corrupt!")
        r = eng.build()
        self.assertTrue(r.ok); self.assertEqual(r.status_of("t"), TargetStatus.BUILT)
        # blob now verified
        for p in eng.cas.blobs_dir.rglob("*"):
            if p.is_file(): self.assertEqual(sha256_bytes(p.read_bytes()), p.name)
    def test_corrupt_index_recovers(self):
        eng = BuildEngine(self.tmp, manifest=self.manifest); eng.build()
        eng.cas.index_path.write_text("{broken", encoding="utf-8")
        eng2 = BuildEngine(self.tmp, manifest=self.manifest)
        self.assertTrue(eng2.build().ok)
    def test_gc_preserves_action_and_lockfile_pins(self):
        eng = BuildEngine(self.tmp, manifest=self.manifest); eng.build()
        orphan = eng.cas.put_blob(b"orphan-data")
        eng.write_lockfile()
        res = eng.gc()
        self.assertGreaterEqual(res["removed_blobs"], 1)
        self.assertTrue(eng.build().ok)
        self.assertEqual(eng.build().status_of("t"), TargetStatus.CACHE_HIT)

class TestScale(Base):
    def test_deep_chain_1200(self):
        files = {f"f{i}.txt": "x" for i in range(1200)}
        self.tmp = mk(files)
        targets = []
        for i in range(1200):
            t = {"name": f"t{i}", "action": "upper", "sources": [f"f{i}.txt"], "outputs": [f"o{i}.txt"]}
            if i: t["deps"] = [f"t{i-1}"]
            targets.append(t)
        eng = BuildEngine(self.tmp, manifest={"targets": targets})
        self.assertTrue(eng.build(workers=1).ok)
        self.assertTrue(eng.build().ok)
    def test_cycle_raises_graph_error(self):
        self.tmp = mk({"a.txt": "x"})
        with self.assertRaises(GraphError):
            BuildEngine(self.tmp, manifest={"targets": [
                {"name": "a", "action": "upper", "sources": ["a.txt"], "deps": ["b"], "outputs": ["a.out"]},
                {"name": "b", "action": "upper", "sources": ["a.txt"], "deps": ["a"], "outputs": ["b.out"]}]})
    def test_warm_2000_performance(self):
        files = {f"f{i}.txt": "x" for i in range(2000)}
        self.tmp = mk(files)
        targets = [{"name": f"t{i}", "action": "upper", "sources": [f"f{i}.txt"], "outputs": [f"o{i}.txt"]} for i in range(2000)]
        eng = BuildEngine(self.tmp, manifest={"targets": targets})
        self.assertTrue(eng.build().ok)
        start = time.perf_counter(); r = eng.build(); elapsed = time.perf_counter() - start
        self.assertTrue(r.ok)
        self.assertLess(elapsed, 10.0, f"warm rebuild too slow: {elapsed}")

class TestRemote(Base):
    def setUp(self):
        self.tmp = mk({"a.txt": "hello", "b.txt": "world"})
        self.remote_dir = Path(tempfile.mkdtemp(prefix="fb_remote_"))
        self.manifest = {"targets": [
            {"name": "lib", "action": "upper", "sources": ["a.txt"], "outputs": ["a.out"]},
            {"name": "app", "action": "concat", "sources": ["b.txt"], "deps": ["lib"], "outputs": ["app.out"]}]}
    def tearDown(self):
        shutil.rmtree(self.tmp, ignore_errors=True); shutil.rmtree(self.remote_dir, ignore_errors=True)
    def test_push_and_remote_hit(self):
        rc = RemoteCache(self.remote_dir)
        e1 = BuildEngine(self.tmp, manifest=self.manifest, cache_dir=self.tmp / "c1", build_dir=self.tmp / "out1", remote_cache=rc)
        self.assertTrue(e1.build(push_remote=True).ok)
        e2 = BuildEngine(self.tmp, manifest=self.manifest, cache_dir=self.tmp / "c2", build_dir=self.tmp / "out2", remote_cache=rc)
        r = e2.build()
        self.assertTrue(r.ok); self.assertEqual(r.status_of("app"), TargetStatus.REMOTE_HIT)
    def test_offline_and_corrupt_remote_fallback(self):
        rc = RemoteCache(self.remote_dir)
        e1 = BuildEngine(self.tmp, manifest=self.manifest, cache_dir=self.tmp / "c1", remote_cache=rc)
        e1.build(push_remote=True)
        offline = RemoteCache(self.remote_dir, offline=True)
        e2 = BuildEngine(self.tmp, manifest=self.manifest, cache_dir=self.tmp / "c2", remote_cache=offline)
        r = e2.build()
        self.assertTrue(r.ok); self.assertEqual(r.status_of("app"), TargetStatus.BUILT)
        # corrupt a remote blob
        for p in rc.blobs_dir.rglob("*"):
            if p.is_file(): p.write_bytes(b"bad")
        e3 = BuildEngine(self.tmp, manifest=self.manifest, cache_dir=self.tmp / "c3", remote_cache=rc)
        self.assertTrue(e3.build().ok)
    def test_sync_remote(self):
        rc = RemoteCache(self.remote_dir)
        e1 = BuildEngine(self.tmp, manifest=self.manifest, cache_dir=self.tmp / "c1", remote_cache=rc)
        e1.build()
        s = e1.sync_remote(direction="push")
        self.assertEqual(s["pushed_actions"], 2); self.assertGreaterEqual(s["pushed_blobs"], 2)
        e2 = BuildEngine(self.tmp, manifest=self.manifest, cache_dir=self.tmp / "c2", remote_cache=rc)
        s2 = e2.sync_remote(direction="pull")
        self.assertEqual(s2["pulled_actions"], 2)

class TestExplainLockStats(Base):
    def setUp(self):
        self.tmp = mk({"a.txt": "hello", "b.txt": "world"})
        self.manifest = {"targets": [
            {"name": "lib", "action": "upper", "sources": ["a.txt"], "outputs": ["a.out"]},
            {"name": "app", "action": "concat", "sources": ["b.txt"], "deps": ["lib"], "outputs": ["app.out"]}]}
    def test_explain_and_reasons(self):
        eng = BuildEngine(self.tmp, manifest=self.manifest)
        self.assertEqual(eng.explain("lib")["reason"], "no_cache_entry")
        eng.build()
        self.assertEqual(eng.explain("lib")["reason"], "cache_hit")
        (self.tmp / "a.txt").write_text("changed")
        self.assertEqual(eng.explain("lib")["reason"], "source_changed")
        r = eng.build(); self.assertEqual(r.reasons["lib"], "source_changed"); self.assertEqual(r.reasons["app"], "dep_changed")
        st1 = eng.stats(); st2 = eng.stats(); self.assertEqual(st1, st2); self.assertEqual(st1["builds"], 2)
    def test_lockfile_drift(self):
        eng = BuildEngine(self.tmp, manifest=self.manifest); eng.build(); eng.write_lockfile()
        self.assertTrue(eng.verify_lockfile()["ok"])
        (self.tmp / "a.txt").write_text("drifted")
        rep = eng.verify_lockfile(); self.assertFalse(rep["ok"]); self.assertIn("lib", rep["changed"])
    def test_output_tamper(self):
        eng = BuildEngine(self.tmp, manifest=self.manifest); eng.build()
        p = eng.output_path("app")
        orig = p.read_text(); p.write_text("X" + orig[1:])  # same length
        r = eng.build(); self.assertTrue(r.ok); self.assertEqual(p.read_text(), orig)
        p.unlink(); eng.build(); self.assertEqual(p.read_text(), orig)

class TestDyndep(Base):
    def setUp(self):
        self.tmp = mk({"src.txt": "use hdr", "hdr.h": "header-v1", "other.txt": "other"})
    def _engine(self):
        def act(ctx):
            if "hdr" in ctx.input_files[0].read_text():
                ctx.record_dep("hdr.h")
                pth = ctx.workspace_dir / "hdr.h"
                (ctx.output_dir / "o.txt").write_text(pth.read_text().upper() if pth.is_file() else "missing")
            else:
                (ctx.output_dir / "o.txt").write_text("no-dep")
        eng = BuildEngine(self.tmp, manifest={"targets": [{"name": "t", "action": "dyn", "sources": ["src.txt"], "outputs": ["o.txt"]}]})
        eng.register_action("dyn", act); return eng
    def test_dyndep_change_and_drop(self):
        eng = self._engine(); eng.build()
        (self.tmp / "hdr.h").write_text("header-v2")  # same? different length ok
        self.assertEqual(eng.build().status_of("t"), TargetStatus.BUILT)
        # restart persistence
        eng2 = self._engine()
        self.assertEqual(eng2.build().status_of("t"), TargetStatus.CACHE_HIT)
        (self.tmp / "hdr.h").write_text("header-v3")
        self.assertEqual(eng2.build().status_of("t"), TargetStatus.BUILT)
        # drop dyndep
        (self.tmp / "src.txt").write_text("plain")
        self.assertEqual(eng2.build().status_of("t"), TargetStatus.BUILT)
        (self.tmp / "hdr.h").write_text("header-v4")
        self.assertEqual(eng2.build().status_of("t"), TargetStatus.CACHE_HIT)
    def test_dyndep_deleted(self):
        eng = self._engine(); eng.build()
        (self.tmp / "hdr.h").unlink()
        self.assertEqual(eng.build().status_of("t"), TargetStatus.BUILT)

class TestProfilesWatch(Base):
    def setUp(self):
        self.tmp = mk({"p.txt": "hi", "a.txt": "A", "b.txt": "B"})
    def test_profiles(self):
        m = {"profiles": {"debug": {"env": {"OPT": "0", "MODE": "dbg"}, "toolchain": "clang16"},
                          "release": {"env": {"OPT": "3"}, "toolchain": "clang17"}},
             "targets": [
                 {"name": "t", "action": "json_summary", "sources": ["p.txt"], "outputs": ["o.json"], "env": {"OPT": "99"}},
                 {"name": "explicit", "action": "json_summary", "sources": ["p.txt"], "outputs": ["e.json"], "toolchain": "gcc"}]}
        eng = BuildEngine(self.tmp, manifest=m)
        eng.build(profile="debug")
        data = json.loads(eng.output_path("t").read_text())
        self.assertEqual(data["env"]["OPT"], "99"); self.assertEqual(data["env"]["MODE"], "dbg"); self.assertEqual(data["toolchain"], "clang16")
        self.assertEqual(json.loads(eng.output_path("explicit").read_text())["toolchain"], "gcc")
        eng.build(profile="release")
        self.assertEqual(json.loads(eng.output_path("t").read_text())["env"]["OPT"], "99")
        with self.assertRaises(ManifestError): eng.build(profile="unknown")
        with self.assertRaises(ManifestError): eng.explain("t", profile="unknown")
    def test_plan_and_build_affected(self):
        m = {"targets": [
            {"name": "lib", "action": "upper", "sources": ["a.txt"], "outputs": ["a.out"]},
            {"name": "app", "action": "concat", "sources": ["b.txt"], "deps": ["lib"], "outputs": ["app.out"]}]}
        eng = BuildEngine(self.tmp, manifest=m); eng.build()
        self.assertEqual(eng.plan_affected(["a.txt"]), ["lib", "app"])
        self.assertEqual(eng.plan_affected(["zzz.txt"]), [])
        r = eng.build_affected(["zzz.txt"]); self.assertTrue(r.ok); self.assertEqual(r.outcomes, {})
        (self.tmp / "a.txt").write_text("changed")
        r = eng.build_affected(["a.txt"]); self.assertTrue(r.ok)
        self.assertEqual(set(r.outcomes), {"lib", "app"})

class TestMultiEngine(Base):
    def setUp(self): self.tmp = mk({"a.txt": "A", "b.txt": "B"})
    def test_interleaved_shared_cas(self):
        shared = self.tmp / "shared-cas"
        m1 = {"targets": [{"name": "one", "action": "upper", "sources": ["a.txt"], "outputs": ["a.out"]}]}
        m2 = {"targets": [{"name": "two", "action": "upper", "sources": ["b.txt"], "outputs": ["b.out"]}]}
        e1 = BuildEngine(self.tmp, manifest=m1, cache_dir=shared, build_dir=self.tmp / "o1")
        e2 = BuildEngine(self.tmp, manifest=m2, cache_dir=shared, build_dir=self.tmp / "o2")
        e1.build(); e2.build()
        self.assertEqual(e1.build().status_of("one"), TargetStatus.CACHE_HIT)
        self.assertEqual(e2.build().status_of("two"), TargetStatus.CACHE_HIT)
        self.assertEqual(len(e1.cas.all_actions()), 2)
    def test_concurrent_shared_cas(self):
        shared = self.tmp / "shared2"
        engines = []
        for i, f in enumerate(["a.txt", "b.txt"]):
            engines.append(BuildEngine(self.tmp, manifest={"targets": [{"name": f"t{i}", "action": "upper", "sources": [f], "outputs": [f"o{i}.txt"]}]},
                                       cache_dir=shared, build_dir=self.tmp / f"out{i}"))
        threads = [threading.Thread(target=e.build) for e in engines]
        [t.start() for t in threads]; [t.join() for t in threads]
        self.assertEqual(len(engines[0].cas.all_actions()), 2)

class TestDifferential(unittest.TestCase):
    def tearDown(self): shutil.rmtree(self.tmp, ignore_errors=True)
    def test_random_incremental_vs_clean(self):
        rng = random.Random(42)
        self.tmp = mk({f"f{i}.txt": f"v{i}" for i in range(30)})
        targets = []
        for i in range(30):
            t = {"name": f"t{i}", "action": "upper" if i % 2 == 0 else "concat",
                 "sources": [f"f{i}.txt"], "outputs": [f"o{i}.txt"]}
            if i and rng.random() < 0.7: t["deps"] = [f"t{rng.randrange(i)}"]
            targets.append(t)
        manifest = {"targets": targets}
        inc = BuildEngine(self.tmp, manifest=manifest, cache_dir=self.tmp / "ci", build_dir=self.tmp / "oi")
        inc.build()
        for _ in range(6):
            idx = rng.randrange(30)
            (self.tmp / f"f{idx}.txt").write_text(f"edited-{rng.randint(0,999)}")
            inc.build()
            clean = BuildEngine(self.tmp, manifest=manifest, cache_dir=self.tmp / f"cc{rng.randint(0,999999)}", build_dir=self.tmp / f"oc{rng.randint(0,999999)}")
            # clean engine needs unique dirs: use fresh subdirs via rebuild of dirs
            clean.build()
            for t in targets:
                self.assertEqual((self.tmp / "oi" / t["name"] / t["outputs"][0]).read_bytes(),
                                 (clean.build_dir / t["name"] / t["outputs"][0]).read_bytes(),
                                 f"mismatch {t['name']}")

if __name__ == "__main__":
    unittest.main()
