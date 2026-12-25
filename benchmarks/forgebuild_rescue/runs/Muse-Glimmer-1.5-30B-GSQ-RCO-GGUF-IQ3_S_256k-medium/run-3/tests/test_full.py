import os, random, shutil, tempfile, threading, time, unittest
from pathlib import Path
from forgebuild import BuildEngine, TargetStatus
from forgebuild.errors import GraphError, ManifestError
from forgebuild.remote_cache import RemoteCache
from forgebuild.hasher import sha256_bytes

class Base(unittest.TestCase):
    def setUp(self):
        self.tmp=Path(tempfile.mkdtemp(prefix="fb_test_"))
    def tearDown(self): shutil.rmtree(self.tmp, ignore_errors=True)
    def write(self, name, text): p=self.tmp/name; p.parent.mkdir(parents=True, exist_ok=True); p.write_text(text, encoding="utf-8"); return p
    def manifest(self, targets): return {"targets": targets}

class TestHashing(Base):
    def test_same_second_same_length(self):
        self.write("a.txt","v1"); eng=BuildEngine(self.tmp, manifest=self.manifest([{"name":"t","action":"copy","sources":["a.txt"],"outputs":["o.txt"]}]))
        eng.build(); self.write("a.txt","v2"); r=eng.build(); self.assertEqual(r.status_of("t"), TargetStatus.BUILT); self.assertEqual(eng.output_path("t").read_text(),"v2")
    def test_transitive(self):
        self.write("a.txt","A1"); self.write("b.txt","B")
        m=self.manifest([{"name":"up","action":"upper","sources":["a.txt"],"outputs":["u.out"]},{"name":"down","action":"concat","sources":["b.txt"],"deps":["up"],"outputs":["d.out"]}])
        eng=BuildEngine(self.tmp, manifest=m); eng.build(); self.write("a.txt","A2"); r=eng.build()
        self.assertEqual(r.status_of("up"), TargetStatus.BUILT); self.assertEqual(r.status_of("down"), TargetStatus.BUILT)
    def test_env_toolchain_action_params(self):
        self.write("a.txt","x")
        def build_with(**kw):
            t={"name":"t","action":"json_summary","sources":["a.txt"],"outputs":["o.json"]}; t.update(kw); return BuildEngine(self.tmp, manifest=self.manifest([t]))
        e=build_with(); e.build()
        self.assertEqual(build_with(env={"K":"1"}).build().status_of("t"), TargetStatus.BUILT)
        self.assertEqual(build_with(toolchain="clang").build().status_of("t"), TargetStatus.BUILT)
        self.assertEqual(build_with(params={"x":1}).build().status_of("t"), TargetStatus.BUILT)
        self.assertEqual(build_with(action="upper").build().status_of("t"), TargetStatus.BUILT)
    def test_glob_add_remove_and_rename(self):
        self.write("src/a.txt","a"); self.write("src/b.txt","b")
        eng=BuildEngine(self.tmp, manifest=self.manifest([{"name":"t","action":"concat","sources":["src/*.txt"],"outputs":["o.txt"]}]))
        eng.build(); self.write("src/c.txt","c"); self.assertEqual(eng.build().status_of("t"), TargetStatus.BUILT)
        (self.tmp/"src/c.txt").unlink(); self.assertEqual(eng.build().status_of("t"), TargetStatus.CACHE_HIT)  # back to original content state
    def test_sandbox_env_leak_and_stale(self):
        os.environ["LEAKED_VAR"]="secret"; self.write("a.txt","hi")
        seen={}
        def act(ctx):
            seen["env"]=dict(ctx.env); (ctx.output_dir/"o.txt").write_text(ctx.input_files[0].read_text(),encoding="utf-8")
            (ctx.output_dir/"stale.txt").write_text("stale",encoding="utf-8")
        eng=BuildEngine(self.tmp, manifest=self.manifest([{"name":"t","action":"mine","sources":["a.txt"],"outputs":["o.txt"],"env":{"OK":"1"}}]))
        eng.register_action("mine", act); eng.build(); self.assertNotIn("LEAKED_VAR", seen["env"]); self.assertEqual(seen["env"], {"OK":"1"})
        # stale file removal on rebuild after source change
        (self.tmp/"a.txt").write_text("hi2",encoding="utf-8"); eng.build()
        self.assertTrue((eng.build_dir/"t"/"stale.txt").exists())  # action recreates it
        # now manually add stale and force rebuild via env change engine
        (eng.build_dir/"t"/"extra.txt").write_text("x",encoding="utf-8")
        eng2=BuildEngine(self.tmp, manifest=self.manifest([{"name":"t","action":"mine","sources":["a.txt"],"outputs":["o.txt"],"env":{"OK":"2"}}])); eng2.register_action("mine", act); eng2.build()
        self.assertFalse((eng2.build_dir/"t"/"extra.txt").exists())
        del os.environ["LEAKED_VAR"]

class TestExecutor(Base):
    def test_diamond_parallel_exactly_once(self):
        for name in "abcd": self.write(f"{name}.txt", name)
        counts={}; lock=threading.Lock()
        def act(ctx):
            with lock: counts[ctx.target.name]=counts.get(ctx.target.name,0)+1
            time.sleep(0.02); (ctx.output_dir/ctx.target.outputs[0]).write_text(ctx.target.name,encoding="utf-8")
        m=self.manifest([
            {"name":"A","action":"mine","sources":["a.txt"],"outputs":["A.out"]},
            {"name":"B","action":"mine","sources":["b.txt"],"deps":["A"],"outputs":["B.out"]},
            {"name":"C","action":"mine","sources":["c.txt"],"deps":["A"],"outputs":["C.out"]},
            {"name":"D","action":"mine","sources":["d.txt"],"deps":["B","C"],"outputs":["D.out"]}])
        eng=BuildEngine(self.tmp, manifest=m); eng.register_action("mine", act)
        r=eng.build(workers=8); self.assertTrue(r.ok); self.assertEqual(counts, {"A":1,"B":1,"C":1,"D":1})
    def test_fail_fast_parallel_no_hang(self):
        self.write("a.txt","a"); self.write("b.txt","b")
        m=self.manifest([{"name":"bad","action":"fail","sources":["a.txt"],"outputs":["x.out"]},
                         {"name":"good","action":"copy","sources":["b.txt"],"outputs":["y.out"]}])
        eng=BuildEngine(self.tmp, manifest=m)
        r=eng.build(workers=4, keep_going=False); self.assertFalse(r.ok); self.assertIn("bad", r.outcomes)
        # keep_going True: independent builds
        r2=eng.build(workers=4, keep_going=True); self.assertIn(r2.status_of("good"), (TargetStatus.BUILT, TargetStatus.CACHE_HIT)); self.assertEqual(r2.status_of("bad"), TargetStatus.FAILED)
    def test_keep_going_skips_dependents_only(self):
        self.write("a.txt","a"); self.write("b.txt","b")
        m=self.manifest([{"name":"bad","action":"fail","sources":["a.txt"],"outputs":["x.out"]},
                         {"name":"child","action":"copy","sources":["b.txt"],"deps":["bad"],"outputs":["c.out"]},
                         {"name":"good","action":"copy","sources":["b.txt"],"outputs":["y.out"]}])
        eng=BuildEngine(self.tmp, manifest=m); r=eng.build(workers=4, keep_going=True)
        self.assertEqual(r.status_of("child"), TargetStatus.SKIPPED); self.assertEqual(r.status_of("good"), TargetStatus.BUILT)

class TestCAS(Base):
    def test_corrupt_blob_self_heals(self):
        self.write("a.txt","hello"); eng=BuildEngine(self.tmp, manifest=self.manifest([{"name":"t","action":"copy","sources":["a.txt"],"outputs":["o.txt"]}]))
        eng.build()
        # corrupt the only blob
        for p in eng.cas.blobs_dir.rglob("*"):
            if p.is_file(): p.write_bytes(b"corrupted!")
        r=eng.build(); self.assertTrue(r.ok); self.assertEqual(r.status_of("t"), TargetStatus.BUILT); self.assertEqual(eng.output_path("t").read_text(),"hello")
    def test_missing_blob_rebuilds(self):
        self.write("a.txt","hello"); eng=BuildEngine(self.tmp, manifest=self.manifest([{"name":"t","action":"copy","sources":["a.txt"],"outputs":["o.txt"]}]))
        eng.build()
        for p in list(eng.cas.blobs_dir.rglob("*")):
            if p.is_file(): p.unlink()
        r=eng.build(); self.assertEqual(r.status_of("t"), TargetStatus.BUILT)
    def test_truncated_index_recovers(self):
        self.write("a.txt","hi"); eng=BuildEngine(self.tmp, manifest=self.manifest([{"name":"t","action":"copy","sources":["a.txt"],"outputs":["o.txt"]}]))
        eng.build(); (eng.cas.index_path).write_text("{ truncated", encoding="utf-8")
        eng2=BuildEngine(self.tmp, manifest=self.manifest([{"name":"t","action":"copy","sources":["a.txt"],"outputs":["o.txt"]}]))
        self.assertTrue(eng2.build().ok)
    def test_gc_preserves_referenced_and_pinned(self):
        self.write("a.txt","hi"); eng=BuildEngine(self.tmp, manifest=self.manifest([{"name":"t","action":"copy","sources":["a.txt"],"outputs":["o.txt"]}]))
        eng.build(); eng.write_lockfile()
        orphan=eng.cas.put_blob(b"orphan-data")
        res=eng.gc(); self.assertGreaterEqual(res["removed_blobs"],1)
        self.assertEqual(eng.build().status_of("t"), TargetStatus.CACHE_HIT)

class TestDeepAndScale(Base):
    def test_deep_chain_1200(self):
        n=1200
        for i in range(n): self.write(f"f{i}.txt", f"v{i}")
        targets=[{"name":f"t{i}","action":"copy","sources":[f"f{i}.txt"],"outputs":[f"o{i}.txt"], **({"deps":[f"t{i-1}"]} if i else {})} for i in range(n)]
        eng=BuildEngine(self.tmp, manifest=self.manifest(targets)); self.assertTrue(eng.build().ok); self.assertTrue(eng.build().ok)
    def test_cycle_raises_graph_error(self):
        self.write("a.txt","a")
        with self.assertRaises(GraphError):
            BuildEngine(self.tmp, manifest=self.manifest([{"name":"a","action":"copy","sources":["a.txt"],"deps":["b"],"outputs":["o.txt"]},{"name":"b","action":"copy","sources":["a.txt"],"deps":["a"],"outputs":["o2.txt"]}]))
    def test_2000_warm_fast(self):
        n=2000
        for i in range(n): self.write(f"f{i}.txt", f"v{i}")
        targets=[{"name":f"t{i}","action":"copy","sources":[f"f{i}.txt"],"outputs":[f"o{i}.txt"], **({"deps":[f"t{i-1}"]} if i else {})} for i in range(n)]
        eng=BuildEngine(self.tmp, manifest=self.manifest(targets)); eng.build()
        t0=time.perf_counter(); r=eng.build(); dt=time.perf_counter()-t0
        self.assertTrue(r.ok); self.assertTrue(all(o.status==TargetStatus.CACHE_HIT for o in r.outcomes.values()))
        self.assertLess(dt, 20)

class TestRemote(Base):
    def _setup(self):
        self.write("a.txt","hello"); self.remote_dir=self.tmp/"remote"; return self.manifest([{"name":"t","action":"copy","sources":["a.txt"],"outputs":["o.txt"]}])
    def test_remote_hit(self):
        m=self._setup(); rc=RemoteCache(self.remote_dir)
        eng=BuildEngine(self.tmp, manifest=m, remote_cache=rc); eng.build(push_remote=True)
        eng2=BuildEngine(self.tmp, manifest=m, cache_dir=self.tmp/"cas2", build_dir=self.tmp/"out2", remote_cache=rc)
        r=eng2.build(); self.assertEqual(r.status_of("t"), TargetStatus.REMOTE_HIT)
    def test_remote_offline_fallback(self):
        m=self._setup(); rc=RemoteCache(self.remote_dir, offline=True)
        eng=BuildEngine(self.tmp, manifest=m, remote_cache=rc); r=eng.build(); self.assertTrue(r.ok); self.assertEqual(r.status_of("t"), TargetStatus.BUILT)
        self.assertGreaterEqual(eng.stats()["remote_errors"],0)
    def test_remote_corrupt_blob_fallback(self):
        m=self._setup(); rc=RemoteCache(self.remote_dir)
        eng=BuildEngine(self.tmp, manifest=m, remote_cache=rc); eng.build(push_remote=True)
        for p in rc.blobs_dir.rglob("*"):
            if p.is_file(): p.write_bytes(b"bad!")
        eng2=BuildEngine(self.tmp, manifest=m, cache_dir=self.tmp/"cas2", build_dir=self.tmp/"out2", remote_cache=rc)
        r=eng2.build(); self.assertTrue(r.ok); self.assertEqual(r.status_of("t"), TargetStatus.BUILT)
    def test_sync_pull_push(self):
        m=self._setup(); rc=RemoteCache(self.remote_dir)
        eng=BuildEngine(self.tmp, manifest=m, remote_cache=rc); eng.build()
        s=eng.sync_remote(direction="push"); self.assertGreaterEqual(s["pushed_actions"],1)
        eng2=BuildEngine(self.tmp, manifest=m, cache_dir=self.tmp/"cas2", build_dir=self.tmp/"out2", remote_cache=rc)
        s2=eng2.sync_remote(direction="pull"); self.assertGreaterEqual(s2["pulled_actions"],1)
        self.assertEqual(eng2.build().status_of("t"), TargetStatus.CACHE_HIT)

class TestExplainLockStats(Base):
    def test_explain_reasons(self):
        self.write("a.txt","v1"); m=self.manifest([{"name":"t","action":"copy","sources":["a.txt"],"outputs":["o.txt"]}])
        eng=BuildEngine(self.tmp, manifest=m)
        self.assertEqual(eng.explain("t")["reason"], "no_cache_entry")
        eng.build(); self.assertEqual(eng.explain("t")["reason"], "cache_hit")
        self.write("a.txt","v2"); e=eng.explain("t"); self.assertEqual(e["reason"], "source_changed"); self.assertTrue(e["would_rebuild"])
    def test_env_changed_explain(self):
        self.write("a.txt","x"); eng=BuildEngine(self.tmp, manifest=self.manifest([{"name":"t","action":"json_summary","sources":["a.txt"],"outputs":["o.json"]}]))
        eng.build(); eng2=BuildEngine(self.tmp, manifest=self.manifest([{"name":"t","action":"json_summary","sources":["a.txt"],"outputs":["o.json"],"env":{"K":"1"}}]))
        self.assertEqual(eng2.explain("t")["reason"], "env_changed")
    def test_lockfile_drift(self):
        self.write("a.txt","x"); m=self.manifest([{"name":"t","action":"copy","sources":["a.txt"],"outputs":["o.txt"]}])
        eng=BuildEngine(self.tmp, manifest=m); eng.build(); eng.write_lockfile()
        self.assertTrue(eng.verify_lockfile()["ok"])
        eng2=BuildEngine(self.tmp, manifest=self.manifest([{"name":"t","action":"copy","sources":["a.txt"],"outputs":["o.txt"],"env":{"K":"1"}}]))
        rep=eng2.verify_lockfile(); self.assertFalse(rep["ok"]); self.assertIn("t", rep["changed"])
    def test_stats_read_only(self):
        self.write("a.txt","x"); eng=BuildEngine(self.tmp, manifest=self.manifest([{"name":"t","action":"copy","sources":["a.txt"],"outputs":["o.txt"]}]))
        eng.build(); s1=eng.stats(); s2=eng.stats(); self.assertEqual(s1, s2)

class TestDyndep(Base):
    def _eng(self, use_header=True):
        def act(ctx):
            txt=""
            if use_header and (ctx.workspace_dir/"header.txt").is_file():
                ctx.record_dep("header.txt"); txt=(ctx.workspace_dir/"header.txt").read_text(encoding="utf-8")
            (ctx.output_dir/"o.txt").write_text(txt+"|"+ctx.input_files[0].read_text(encoding="utf-8"), encoding="utf-8")
        eng=BuildEngine(self.tmp, manifest=self.manifest([{"name":"t","action":"dyn","sources":["a.txt"],"outputs":["o.txt"]}]))
        eng.register_action("dyn", act); return eng
    def test_dyndep_change_and_drop(self):
        self.write("a.txt","base"); self.write("header.txt","h1")
        eng=self._eng(); eng.build()
        self.assertEqual(eng.build().status_of("t"), TargetStatus.CACHE_HIT)
        self.write("header.txt","h2"); self.assertEqual(eng.build().status_of("t"), TargetStatus.BUILT)
        # restart persistence
        eng2=self._eng(); self.assertEqual(eng2.build().status_of("t"), TargetStatus.CACHE_HIT)
        # rebuild without recording header: simulate by deleting header then rebuilding with use_header False engine sharing cache
        (self.tmp/"header.txt").unlink()
        eng3=self._eng(use_header=False); self.assertEqual(eng3.build().status_of("t"), TargetStatus.BUILT)
        # now header recreated should not trigger (no longer dyndep)
        self.write("header.txt","h9"); self.assertEqual(eng3.build().status_of("t"), TargetStatus.CACHE_HIT)
    def test_dyndep_deleted(self):
        self.write("a.txt","base"); self.write("header.txt","h1"); eng=self._eng(); eng.build()
        (self.tmp/"header.txt").unlink(); self.assertEqual(eng.build().status_of("t"), TargetStatus.BUILT)

class TestProfilesTamperWatch(Base):
    def test_profiles(self):
        self.write("a.txt","x")
        m={"profiles":{"debug":{"env":{"OPT":"0","MODE":"dbg"},"toolchain":"clang16"},"release":{"env":{"OPT":"3"},"toolchain":"clang17"}},
           "targets":[{"name":"t","action":"json_summary","sources":["a.txt"],"outputs":["o.json"],"env":{"MODE":"custom"}}]}
        eng=BuildEngine(self.tmp, manifest=m)
        with self.assertRaises(ManifestError): eng.build(profile="nope")
        r=eng.build(profile="debug"); self.assertTrue(r.ok)
        out1=eng.output_path("t").read_text()
        r2=eng.build(profile="release"); self.assertEqual(r2.status_of("t"), TargetStatus.BUILT)
        out2=eng.output_path("t").read_text()
        self.assertNotEqual(out1, out2); self.assertIn("custom", out2)  # target env overrides profile
        # toolchain default replaced: debug uses clang16 (visible in json_summary)
        self.assertIn("clang16", out1)
        # explicit toolchain preserved
        m2={"profiles":{"debug":{"toolchain":"clang16"}},"targets":[{"name":"t","action":"json_summary","sources":["a.txt"],"outputs":["o.json"],"toolchain":"gcc"}]}
        eng2=BuildEngine(self.tmp, manifest=m2); eng2.build(profile="debug"); self.assertIn("gcc", eng2.output_path("t").read_text())
    def test_output_tamper(self):
        self.write("a.txt","hello"); eng=BuildEngine(self.tmp, manifest=self.manifest([{"name":"t","action":"copy","sources":["a.txt"],"outputs":["o.txt"]}]))
        eng.build(); p=eng.output_path("t"); p.write_text("HELLO", encoding="utf-8")  # same length, diff content
        r=eng.build(); self.assertTrue(r.ok); self.assertEqual(p.read_text(),"hello")
        p.unlink(); r=eng.build(); self.assertEqual(p.read_text(),"hello")
    def test_plan_and_build_affected(self):
        self.write("a.txt","A"); self.write("b.txt","B"); self.write("c.txt","C")
        m=self.manifest([{"name":"up","action":"upper","sources":["a.txt"],"outputs":["u.out"]},
                         {"name":"down","action":"concat","sources":["b.txt"],"deps":["up"],"outputs":["d.out"]},
                         {"name":"solo","action":"copy","sources":["c.txt"],"outputs":["s.out"]}])
        eng=BuildEngine(self.tmp, manifest=m); eng.build()
        self.assertEqual(eng.plan_affected(["a.txt"]), ["up","down"])
        self.assertEqual(eng.plan_affected(["c.txt"]), ["solo"])
        self.assertEqual(eng.plan_affected(["nope.txt"]), [])
        r=eng.build_affected(["nope.txt"]); self.assertTrue(r.ok); self.assertEqual(r.outcomes, {})
        self.write("a.txt","A2"); r=eng.build_affected(["a.txt"]); self.assertEqual(r.status_of("down"), TargetStatus.BUILT); self.assertNotIn("solo", r.outcomes)

class TestMultiEngine(Base):
    def test_shared_cas_sequential(self):
        self.write("a.txt","A"); self.write("b.txt","B")
        m1=self.manifest([{"name":"t1","action":"copy","sources":["a.txt"],"outputs":["o1.txt"]}])
        m2=self.manifest([{"name":"t2","action":"copy","sources":["b.txt"],"outputs":["o2.txt"]}])
        shared=self.tmp/"shared_cas"
        e1=BuildEngine(self.tmp, manifest=m1, cache_dir=shared); e1.build()
        e2=BuildEngine(self.tmp, manifest=m2, cache_dir=shared, build_dir=self.tmp/"out2"); e2.build()
        self.assertEqual(e1.build().status_of("t1"), TargetStatus.CACHE_HIT)
        self.assertEqual(e2.build().status_of("t2"), TargetStatus.CACHE_HIT)
    def test_shared_cas_concurrent_threads(self):
        self.write("a.txt","A"); self.write("b.txt","B")
        shared=self.tmp/"shared_cas"
        def run(m, bd):
            eng=BuildEngine(self.tmp, manifest=m, cache_dir=shared, build_dir=bd); eng.build()
        threads=[threading.Thread(target=run, args=(self.manifest([{"name":"t1","action":"copy","sources":["a.txt"],"outputs":["o1.txt"]}]), self.tmp/"o1")),
                 threading.Thread(target=run, args=(self.manifest([{"name":"t2","action":"copy","sources":["b.txt"],"outputs":["o2.txt"]}]), self.tmp/"o2"))]
        for t in threads: t.start()
        for t in threads: t.join()
        # both should be cache hits afterwards
        e1=BuildEngine(self.tmp, manifest=self.manifest([{"name":"t1","action":"copy","sources":["a.txt"],"outputs":["o1.txt"]}]), cache_dir=shared, build_dir=self.tmp/"o1")
        e2=BuildEngine(self.tmp, manifest=self.manifest([{"name":"t2","action":"copy","sources":["b.txt"],"outputs":["o2.txt"]}]), cache_dir=shared, build_dir=self.tmp/"o2")
        self.assertEqual(e1.build().status_of("t1"), TargetStatus.CACHE_HIT)
        self.assertEqual(e2.build().status_of("t2"), TargetStatus.CACHE_HIT)

class TestDifferential(unittest.TestCase):
    def test_random_incremental_vs_clean(self):
        rng=random.Random(42); tmp=Path(tempfile.mkdtemp(prefix="fb_diff_"))
        try:
            n=30
            for i in range(n): (tmp/f"f{i}.txt").write_text(f"v{i}-0", encoding="utf-8")
            targets=[]
            for i in range(n):
                t={"name":f"t{i}","action":"upper","sources":[f"f{i}.txt"],"outputs":[f"o{i}.txt"]}
                if i: t["deps"]=[f"t{rng.randrange(i)}"]
                targets.append(t)
            m={"targets":targets}
            inc=BuildEngine(tmp, manifest=m); inc.build()
            for step in range(8):
                idx=rng.randrange(n); (tmp/f"f{idx}.txt").write_text(f"v{idx}-{step+1}", encoding="utf-8")
                inc.build()
                clean=BuildEngine(tmp, manifest=m, cache_dir=tmp/f"clean_cas_{step}", build_dir=tmp/f"clean_out_{step}")
                clean.build()
                for t in targets:
                    self.assertEqual((inc.build_dir/t["name"]/t["outputs"][0]).read_text(),
                                     (clean.build_dir/t["name"]/t["outputs"][0]).read_text())
        finally: shutil.rmtree(tmp, ignore_errors=True)

if __name__=="__main__": unittest.main()
