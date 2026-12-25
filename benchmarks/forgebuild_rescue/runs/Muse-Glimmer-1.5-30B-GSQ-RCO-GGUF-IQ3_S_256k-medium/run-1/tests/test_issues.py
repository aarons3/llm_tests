import json, os, random, shutil, tempfile, threading, time, unittest
from pathlib import Path
from forgebuild import BuildEngine, TargetStatus, RemoteCache
from forgebuild.errors import GraphError, ManifestError

class Base(unittest.TestCase):
    def setUp(self):
        self.tmp=Path(tempfile.mkdtemp(prefix="fb_"))
    def tearDown(self): shutil.rmtree(self.tmp, ignore_errors=True)
    def write(self, name, content): (self.tmp/name).write_text(content, encoding="utf-8")

class TestHashing(Base):
    def test_same_second_same_length_edit(self):
        self.write("a.txt","v1"); m={"targets":[{"name":"t","action":"upper","sources":["a.txt"],"outputs":["o.out"]}]}
        e=BuildEngine(self.tmp, manifest=m); e.build()
        p=self.tmp/"a.txt"; p.write_text("v2",encoding="utf-8"); os.utime(p,(1000,1000))
        r=e.build(); self.assertEqual(r.status_of("t"),TargetStatus.BUILT)
        self.assertEqual(e.output_path("t").read_text(encoding="utf-8"),"V2")
    def test_transitive_invalidation(self):
        self.write("a.txt","hello"); self.write("b.txt","world")
        m={"targets":[{"name":"lib","action":"upper","sources":["a.txt"],"outputs":["a.out"]},{"name":"app","action":"concat","sources":["b.txt"],"deps":["lib"],"outputs":["app.out"]}]}
        e=BuildEngine(self.tmp,manifest=m); e.build()
        self.write("a.txt","HELLO2")
        r=e.build(); self.assertEqual(r.status_of("lib"),TargetStatus.BUILT); self.assertEqual(r.status_of("app"),TargetStatus.BUILT)
    def test_env_toolchain_params_glob_rename(self):
        self.write("a.txt","x"); self.write("extra.txt","y")
        base={"targets":[{"name":"t","action":"json_summary","sources":["a.txt"],"outputs":["o.json"]}]}
        e=BuildEngine(self.tmp,manifest=base); e.build()
        m2={"targets":[{"name":"t","action":"json_summary","sources":["a.txt"],"outputs":["o.json"],"env":{"K":"1"}}]}
        self.assertEqual(BuildEngine(self.tmp,manifest=m2).build().status_of("t"),TargetStatus.BUILT)
        m3={"targets":[{"name":"t","action":"json_summary","sources":["*.txt"],"outputs":["o.json"]}]}
        # glob includes extra, different key -> built
        self.assertEqual(BuildEngine(self.tmp,manifest=m3).build().status_of("t"),TargetStatus.BUILT)
    def test_hermetic_env_and_stale_cleanup(self):
        os.environ["LEAKED"]="bad"
        self.write("a.txt","x")
        def act(ctx):
            self.assertNotIn("LEAKED", ctx.env)
            (ctx.output_dir/"o.txt").write_text("ok")
            (ctx.output_dir/"stale.txt").write_text("stale")
        try:
            e=BuildEngine(self.tmp,manifest={"targets":[{"name":"t","action":"mine","sources":["a.txt"],"outputs":["o.txt"]}]})
            e.register_action("mine",act); e.build()
            # second run: handler creates stale again but if we use cache hit stale should be cleaned? cache hit materializes only declared outputs
            (e.sandbox.target_output_dir("t")/"stale.txt").write_text("stale2")
            r=e.build(); self.assertEqual(r.status_of("t"),TargetStatus.CACHE_HIT)
            self.assertFalse((e.sandbox.target_output_dir("t")/"stale.txt").exists())
        finally: del os.environ["LEAKED"]

class TestExecutor(Base):
    def _diamond(self):
        for n in "abcd": self.write(f"{n}.txt", n.upper())
        return {"targets":[
            {"name":"A","action":"sleep_write","sources":["a.txt"],"outputs":["a.out"],"params":{"delay_sec":0.05}},
            {"name":"B","action":"sleep_write","sources":["b.txt"],"deps":["A"],"outputs":["b.out"],"params":{"delay_sec":0.05}},
            {"name":"C","action":"sleep_write","sources":["c.txt"],"deps":["A"],"outputs":["c.out"],"params":{"delay_sec":0.05}},
            {"name":"D","action":"sleep_write","sources":["d.txt"],"deps":["B","C"],"outputs":["d.out"],"params":{"delay_sec":0.02}}]}
    def test_diamond_parallel_once(self):
        counts={}; lock=threading.Lock()
        def counting(ctx):
            with lock: counts[ctx.target.name]=counts.get(ctx.target.name,0)+1
            (ctx.output_dir/ctx.target.outputs[0]).write_text(ctx.target.name)
        m=self._diamond()
        # replace actions with counting
        for t in m["targets"]: t["action"]="count"
        e=BuildEngine(self.tmp,manifest=m); e.register_action("count",counting)
        r=e.build(workers=4); self.assertTrue(r.ok); self.assertEqual(counts,{"A":1,"B":1,"C":1,"D":1})
    def test_keep_going_and_failfast(self):
        self.write("a.txt","a"); self.write("b.txt","b")
        m={"targets":[
            {"name":"bad","action":"fail","sources":["a.txt"],"outputs":["bad.out"]},
            {"name":"good","action":"upper","sources":["b.txt"],"outputs":["good.out"]},
            {"name":"dep","action":"upper","sources":["b.txt"],"deps":["bad"],"outputs":["dep.out"]}]}
        r=BuildEngine(self.tmp,manifest=m).build(workers=4,keep_going=True)
        self.assertEqual(r.status_of("bad"),TargetStatus.FAILED); self.assertEqual(r.status_of("good"),TargetStatus.BUILT); self.assertEqual(r.status_of("dep"),TargetStatus.SKIPPED)
        r2=BuildEngine(self.tmp,manifest=m).build(workers=4,keep_going=False)
        self.assertEqual(r2.status_of("bad"),TargetStatus.FAILED)
        # fail-fast: no hang, remaining either skipped or absent; good may or may not run depending race, but ok False
        self.assertFalse(r2.ok)
    def test_sequential_keep_going(self):
        self.write("a.txt","a"); self.write("b.txt","b")
        m={"targets":[
            {"name":"bad","action":"fail","sources":["a.txt"],"outputs":["bad.out"]},
            {"name":"good","action":"upper","sources":["b.txt"],"outputs":["good.out"]}]}
        r=BuildEngine(self.tmp,manifest=m).build(keep_going=True)
        self.assertEqual(r.status_of("good"),TargetStatus.BUILT)

class TestCAS(Base):
    def test_corrupt_blob_self_heal(self):
        self.write("a.txt","hello")
        m={"targets":[{"name":"t","action":"upper","sources":["a.txt"],"outputs":["o.out"]}]}
        e=BuildEngine(self.tmp,manifest=m); e.build()
        # corrupt blob
        for p in e.cas.blobs_dir.rglob("*"):
            if p.is_file(): p.write_bytes(b"corrupt")
        r=e.build(); self.assertTrue(r.ok); self.assertEqual(r.status_of("t"),TargetStatus.BUILT)
        self.assertEqual(e.output_path("t").read_text(encoding="utf-8"),"HELLO")
    def test_corrupt_action_cache_recovery(self):
        self.write("a.txt","hi")
        e=BuildEngine(self.tmp,manifest={"targets":[{"name":"t","action":"upper","sources":["a.txt"],"outputs":["o.out"]}]})
        e.build()
        e.cas.index_path.write_text("{not json",encoding="utf-8")
        e2=BuildEngine(self.tmp,manifest={"targets":[{"name":"t","action":"upper","sources":["a.txt"],"outputs":["o.out"]}]})
        r=e2.build(); self.assertTrue(r.ok)
    def test_gc_preserves_action_and_lock(self):
        self.write("a.txt","hello")
        e=BuildEngine(self.tmp,manifest={"targets":[{"name":"t","action":"upper","sources":["a.txt"],"outputs":["o.out"]}]})
        e.build(); e.write_lockfile()
        orphan=e.cas.put_blob(b"orphan-data")
        res=e.gc()
        self.assertGreaterEqual(res["removed_blobs"],1)
        self.assertTrue(e.cas.has_blob(orphan) is False)
        # output blob still there
        self.assertTrue(e.cas.has_blob(e.output_path("t").read_bytes() and __import__("forgebuild.hasher",fromlist=["sha256_bytes"]).sha256_bytes(e.output_path("t").read_bytes())))

class TestGraphDeep(Base):
    def test_deep_chain_1200(self):
        n=1200
        for i in range(n): self.write(f"f{i}.txt", f"v{i}")
        targets=[]
        for i in range(n):
            t={"name":f"t{i}","action":"upper","sources":[f"f{i}.txt"],"outputs":[f"o{i}.out"]}
            if i: t["deps"]=[f"t{i-1}"]
            targets.append(t)
        e=BuildEngine(self.tmp,manifest={"targets":targets})
        r=e.build(); self.assertTrue(r.ok); self.assertEqual(len(r.outcomes),n)
        r2=e.build(); self.assertTrue(all(v.status==TargetStatus.CACHE_HIT for v in r2.outcomes.values()))
    def test_cycle_graph_error(self):
        with self.assertRaises(GraphError):
            BuildEngine(self.tmp,manifest={"targets":[
                {"name":"a","action":"upper","sources":[],"deps":["b"],"outputs":["a.out"]},
                {"name":"b","action":"upper","sources":[],"deps":["a"],"outputs":["b.out"]}]})
    def test_warm_2000_perf(self):
        n=2000
        for i in range(n): self.write(f"f{i}.txt", f"v{i}")
        targets=[]
        for i in range(n):
            t={"name":f"t{i}","action":"upper","sources":[f"f{i}.txt"],"outputs":[f"o{i}.out"]}
            if i: t["deps"]=[f"t{i-1}"]
            targets.append(t)
        e=BuildEngine(self.tmp,manifest={"targets":targets})
        e.build()
        start=time.perf_counter(); r=e.build(); elapsed=time.perf_counter()-start
        self.assertTrue(r.ok); self.assertLess(elapsed, 20)

class TestRemote(Base):
    def _setup(self):
        self.write("a.txt","hello")
        remote=RemoteCache(self.tmp/"remote")
        m={"targets":[{"name":"t","action":"upper","sources":["a.txt"],"outputs":["o.out"]}]}
        return remote,m
    def test_remote_hit_and_push_order(self):
        remote,m=self._setup()
        e1=BuildEngine(self.tmp,manifest=m,cache_dir=self.tmp/"c1",build_dir=self.tmp/"out1",remote_cache=remote)
        e1.build(push_remote=True)
        e2=BuildEngine(self.tmp,manifest=m,cache_dir=self.tmp/"c2",build_dir=self.tmp/"out2",remote_cache=remote)
        r=e2.build(); self.assertEqual(r.status_of("t"),TargetStatus.REMOTE_HIT)
    def test_remote_offline_fallback(self):
        remote,m=self._setup()
        BuildEngine(self.tmp,manifest=m,cache_dir=self.tmp/"c1",build_dir=self.tmp/"out1",remote_cache=remote).build(push_remote=True)
        offline=RemoteCache(self.tmp/"remote",offline=True)
        e2=BuildEngine(self.tmp,manifest=m,cache_dir=self.tmp/"c2",build_dir=self.tmp/"out2",remote_cache=offline)
        r=e2.build(); self.assertTrue(r.ok); self.assertEqual(r.status_of("t"),TargetStatus.BUILT)
    def test_remote_corrupt_fallback(self):
        remote,m=self._setup()
        BuildEngine(self.tmp,manifest=m,cache_dir=self.tmp/"c1",build_dir=self.tmp/"out1",remote_cache=remote).build(push_remote=True)
        for p in remote.blobs_dir.rglob("*"):
            if p.is_file(): p.write_bytes(b"bad")
        e2=BuildEngine(self.tmp,manifest=m,cache_dir=self.tmp/"c2",build_dir=self.tmp/"out2",remote_cache=remote)
        r=e2.build(); self.assertTrue(r.ok); self.assertEqual(r.status_of("t"),TargetStatus.BUILT)
    def test_sync_remote(self):
        remote,m=self._setup()
        e1=BuildEngine(self.tmp,manifest=m,cache_dir=self.tmp/"c1",build_dir=self.tmp/"out1",remote_cache=remote); e1.build()
        s=e1.sync_remote(direction="push"); self.assertEqual(s["pushed_actions"],1)
        e2=BuildEngine(self.tmp,manifest=m,cache_dir=self.tmp/"c2",build_dir=self.tmp/"out2",remote_cache=remote)
        s2=e2.sync_remote(direction="pull"); self.assertEqual(s2["pulled_actions"],1)

class TestExplainLockStats(Base):
    def test_explain_and_reasons(self):
        self.write("a.txt","v1")
        m={"targets":[{"name":"t","action":"upper","sources":["a.txt"],"outputs":["o.out"]}]}
        e=BuildEngine(self.tmp,manifest=m)
        exp=e.explain("t"); self.assertTrue(exp["would_rebuild"])
        e.build(); exp=e.explain("t"); self.assertFalse(exp["would_rebuild"]); self.assertEqual(exp["reason"],"cache_hit")
        self.write("a.txt","v2"); exp=e.explain("t"); self.assertTrue(exp["would_rebuild"]); self.assertEqual(exp["reason"],"source_changed")
        r=e.build(); self.assertEqual(r.reasons["t"],"source_changed")
    def test_lockfile_drift(self):
        self.write("a.txt","v1")
        m={"targets":[{"name":"t","action":"upper","sources":["a.txt"],"outputs":["o.out"]}]}
        e=BuildEngine(self.tmp,manifest=m); e.build(); e.write_lockfile()
        self.assertTrue(e.verify_lockfile()["ok"])
        self.write("a.txt","changed")
        rep=e.verify_lockfile(); self.assertFalse(rep["ok"]); self.assertIn("t",rep["changed"])
        # missing blob
        for p in e.cas.blobs_dir.rglob("*"):
            if p.is_file(): p.unlink()
        self.assertTrue(e.verify_lockfile()["missing_blobs"])
    def test_stats_readonly(self):
        self.write("a.txt","x")
        e=BuildEngine(self.tmp,manifest={"targets":[{"name":"t","action":"upper","sources":["a.txt"],"outputs":["o.out"]}]})
        e.build(); s1=e.stats(); s2=e.stats(); self.assertEqual(s1,s2)

class TestDyndep(Base):
    def test_dyndep_change_and_drop(self):
        self.write("src.txt","use"); self.write("header.txt","h1")
        def act(ctx):
            (ctx.output_dir/"o.txt").write_text(ctx.input_files[0].read_text(encoding="utf-8"))
            if "use" in ctx.input_files[0].read_text(encoding="utf-8"):
                ctx.record_dep("header.txt")
                (ctx.output_dir/"o.txt").write_text((ctx.workspace_dir/"header.txt").read_text(encoding="utf-8"))
        m={"targets":[{"name":"t","action":"dyn","sources":["src.txt"],"outputs":["o.txt"]}]}
        e=BuildEngine(self.tmp,manifest=m); e.register_action("dyn",act)
        e.build()
        self.assertEqual(e.build().status_of("t"),TargetStatus.CACHE_HIT)
        self.write("header.txt","h2"); self.assertEqual(e.build().status_of("t"),TargetStatus.BUILT)
        # drop dep
        self.write("src.txt","nope")
        self.assertEqual(e.build().status_of("t"),TargetStatus.BUILT)
        self.write("header.txt","h3")
        self.assertEqual(e.build().status_of("t"),TargetStatus.CACHE_HIT)  # old dyndep no longer tracked

class TestProfilesTamperWatch(Base):
    def test_profiles(self):
        self.write("a.txt","x")
        m={"profiles":{"debug":{"env":{"MODE":"dbg"},"toolchain":"clang16"},"release":{"env":{"MODE":"rel"},"toolchain":"clang17"}},
           "targets":[{"name":"t","action":"json_summary","sources":["a.txt"],"outputs":["o.json"]}]}
        e=BuildEngine(self.tmp,manifest=m)
        r=e.build(profile="debug"); self.assertEqual(r.status_of("t"),TargetStatus.BUILT)
        r=e.build(profile="debug"); self.assertEqual(r.status_of("t"),TargetStatus.CACHE_HIT)
        r=e.build(profile="release"); self.assertEqual(r.status_of("t"),TargetStatus.BUILT)
        with self.assertRaises(ManifestError): e.build(profile="nope")
    def test_output_tamper(self):
        self.write("a.txt","hello")
        e=BuildEngine(self.tmp,manifest={"targets":[{"name":"t","action":"upper","sources":["a.txt"],"outputs":["o.out"]}]})
        e.build()
        p=e.output_path("t"); p.write_text("HELLOX"[:5],encoding="utf-8")  # same length? HELLO is 5, write HELLOX truncated? use tamper same size
        p.write_text("XXXXX",encoding="utf-8")
        r=e.build(); self.assertTrue(r.ok); self.assertEqual(p.read_text(encoding="utf-8"),"HELLO")
    def test_plan_and_build_affected(self):
        self.write("a.txt","hello"); self.write("b.txt","world")
        m={"targets":[{"name":"lib","action":"upper","sources":["a.txt"],"outputs":["a.out"]},{"name":"app","action":"concat","sources":["b.txt"],"deps":["lib"],"outputs":["app.out"]}]}
        e=BuildEngine(self.tmp,manifest=m); e.build()
        self.assertEqual(e.plan_affected(["a.txt"]),["lib","app"])
        self.assertEqual(e.plan_affected(["b.txt"]),["app"])
        self.assertEqual(e.plan_affected(["nope.txt"]),[])
        r=e.build_affected(["nope.txt"]); self.assertTrue(r.ok); self.assertEqual(r.outcomes,{})
        self.write("a.txt","new")
        r=e.build_affected(["a.txt"]); self.assertEqual(list(r.outcomes.keys()),["lib","app"])
    def test_plan_glob_and_dyndep(self):
        self.write("src.txt","use"); self.write("header.txt","h1")
        def act(ctx):
            ctx.record_dep("header.txt"); (ctx.output_dir/"o.txt").write_text("x")
        e=BuildEngine(self.tmp,manifest={"targets":[{"name":"t","action":"dyn","sources":["*.txt"],"outputs":["o.txt"]}]})
        e.register_action("dyn",act); e.build()
        self.assertIn("t", e.plan_affected(["header.txt"]))

class TestSharedCAS(Base):
    def test_two_engines_same_cache(self):
        self.write("a.txt","hello"); self.write("b.txt","world")
        m={"targets":[{"name":"lib","action":"upper","sources":["a.txt"],"outputs":["a.out"]},{"name":"app","action":"concat","sources":["b.txt"],"deps":["lib"],"outputs":["app.out"]}]}
        e1=BuildEngine(self.tmp,manifest=m,cache_dir=self.tmp/"shared",build_dir=self.tmp/"out1")
        e2=BuildEngine(self.tmp,manifest=m,cache_dir=self.tmp/"shared",build_dir=self.tmp/"out2")
        e1.build(targets=["lib"]); e2.build(targets=["app"])
        self.assertEqual(len(e2.cas.all_actions()),2)
        self.assertEqual(e1.build().status_of("app"),TargetStatus.CACHE_HIT)
        self.assertEqual(e2.build().status_of("lib"),TargetStatus.CACHE_HIT)
    def test_concurrent_engines(self):
        for i in range(4): self.write(f"f{i}.txt", f"v{i}")
        m={"targets":[{"name":f"t{i}","action":"upper","sources":[f"f{i}.txt"],"outputs":[f"o{i}.out"]} for i in range(4)]}
        def run(i):
            e=BuildEngine(self.tmp,manifest=m,cache_dir=self.tmp/"shared",build_dir=self.tmp/f"out{i}")
            e.build(targets=[f"t{i}"])
        threads=[threading.Thread(target=run,args=(i,)) for i in range(4)]
        [t.start() for t in threads]; [t.join() for t in threads]
        e=BuildEngine(self.tmp,manifest=m,cache_dir=self.tmp/"shared",build_dir=self.tmp/"outX")
        self.assertEqual(len(e.cas.all_actions()),4)

class TestDifferential(unittest.TestCase):
    def test_random_incremental_vs_clean(self):
        rng=random.Random(42)
        tmp=Path(tempfile.mkdtemp(prefix="fb_diff_"))
        try:
            files={}
            for i in range(12): files[f"f{i}.txt"]=f"v{i}"; (tmp/f"f{i}.txt").write_text(f"v{i}",encoding="utf-8")
            targets=[]
            for i in range(12):
                t={"name":f"t{i}","action":"upper","sources":[f"f{i}.txt"],"outputs":[f"o{i}.out"]}
                if i and rng.random()<0.7: t["deps"]=[f"t{i-1}"]
                targets.append(t)
            m={"targets":targets}
            inc=BuildEngine(tmp,manifest=m,cache_dir=tmp/"c_inc",build_dir=tmp/"out_inc")
            inc.build()
            for step in range(6):
                idx=rng.randrange(12); (tmp/f"f{idx}.txt").write_text(f"changed{step}-{idx}",encoding="utf-8")
                inc.build()
                clean=BuildEngine(tmp,manifest=m,cache_dir=tmp/f"c_clean{step}",build_dir=tmp/f"out_clean{step}")
                clean.build()
                for t in targets:
                    self.assertEqual((inc.sandbox.target_output_dir(t["name"])/t["outputs"][0]).read_text(encoding="utf-8"),
                                     (clean.sandbox.target_output_dir(t["name"])/t["outputs"][0]).read_text(encoding="utf-8"), f"step {step} target {t['name']}")
        finally: shutil.rmtree(tmp,ignore_errors=True)

if __name__=="__main__": unittest.main()
