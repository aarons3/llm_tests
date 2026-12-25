"""Top-level BuildEngine."""
from __future__ import annotations
import shutil, threading, time, copy
from pathlib import Path
from typing import Any
from .cas import LocalCAS
from .errors import CacheError, ExecutionError, ForgeError, ManifestError, RemoteCacheError
from .executor import DAGExecutor
from .graph import BuildGraph
from .hasher import compute_action_key, resolve_sources, current_dyndep_digests, sha256_file
from .lockfile import LockfileManager
from .manifest import load_manifest_data, parse_manifest, extract_profiles
from .models import BuildResult, Target, TargetOutcome, TargetStatus
from .remote_cache import RemoteCache
from .sandbox import ActionHandler, SandboxRunner

class BuildEngine:
    def __init__(self, workspace_dir, manifest=None, cache_dir=None, build_dir=None, remote_cache=None, custom_actions=None):
        self.workspace_dir=Path(workspace_dir).resolve()
        self.cache_dir=Path(cache_dir).resolve() if cache_dir else (self.workspace_dir/".forge"/"cas")
        self.build_dir=Path(build_dir).resolve() if build_dir else (self.workspace_dir/".forge"/"out")
        self.lock_path=self.workspace_dir/"forge.lock"
        self.cas=LocalCAS(self.cache_dir)
        self.remote_cache=remote_cache
        self.sandbox=SandboxRunner(self.workspace_dir, self.build_dir, custom_actions=custom_actions)
        self.executor=DAGExecutor()
        self.lockfile=LockfileManager(self.lock_path)
        self.targets: dict[str,Target]={}
        self.profiles: dict[str,Any]={}
        self.graph: BuildGraph|None=None
        if manifest is not None: self.load_manifest(manifest)
        elif (self.workspace_dir/"forge.json").is_file(): self.load_manifest(self.workspace_dir/"forge.json")
        self._stats_lock=threading.Lock()
        self._stats={"builds":0,"cache_hits":0,"remote_hits":0,"cache_misses":0,"remote_errors":0,"targets_built":0,"targets_failed":0}
        self._last_session_digests:set[str]=set()
    def _inc(self,k,n=1):
        with self._stats_lock: self._stats[k]=self._stats.get(k,0)+n
    def load_manifest(self, manifest):
        if isinstance(manifest, dict):
            self.profiles=extract_profiles(manifest); self.targets=parse_manifest(manifest)
        else:
            data=load_manifest_data(Path(manifest)); self.profiles=extract_profiles(data); self.targets=parse_manifest(data)
        self.graph=BuildGraph(self.targets)
    def register_action(self, name, handler): self.sandbox.register_action(name, handler)
    def output_path(self, target_name, rel_output=None):
        t=self.targets[target_name]; rel=rel_output if rel_output is not None else t.outputs[0]
        return self.sandbox.target_output_dir(target_name)/rel
    def _profile(self, profile):
        if profile is None: return None
        if profile not in self.profiles: raise ManifestError(f"Unknown profile: {profile}")
        return self.profiles[profile]
    def _effective(self, target: Target, profile=None) -> Target:
        prof=self._profile(profile)
        if not prof: return target
        env=dict(prof.get("env") or {}); env.update(target.env)  # target overrides
        tc=target.toolchain if target.toolchain!="default" else (prof.get("toolchain") or target.toolchain)
        return Target(name=target.name, action=target.action, sources=list(target.sources), deps=list(target.deps),
                      outputs=list(target.outputs), env=env, params=dict(target.params), toolchain=tc)
    def _dep_digests_for(self, name, profile, order, computed):
        """Iterative: compute keys for subgraph order, using cached dep digests when available."""
        # computed: dict name->(key,details,dep_digests_used)
        for n in order:
            t=self._effective(self.targets[n], profile)
            dep_d={d: computed[d][2] if d in computed else {} for d in t.deps}
            # prefer cached record output digests for deps not computed? computed covers deps in order
            dyn=self.cas.get_dyndeps(n)
            cur_dyn=current_dyndep_digests(self.workspace_dir, dyn)
            key, details=compute_action_key(t, self.workspace_dir, dep_output_digests=dep_d, dyndeps=cur_dyn)
            computed[n]=(key, details, dep_d)
        return computed
    def _find_record_for(self, name):
        """Latest record for target: prefer any; scan all_actions."""
        best=None
        for rec in self.cas.all_actions().values():
            if rec.get("target")==name: best=rec
        return best
    def _outputs_intact(self, target, out_map) -> bool:
        for rel, dig in out_map.items():
            p=self.sandbox.target_output_dir(target.name)/rel
            if not p.is_file(): return False
            try:
                if sha256_file(p)!=dig: return False
            except OSError: return False
        return True
    def _reason_for_miss(self, target, key, details, dyn_cur, dep_digests, corrupt=False, missing=False):
        if corrupt: return "corrupt_cache"
        if missing: return "missing_output"
        prev=self._find_record_for(target.name)
        if prev is None: return "no_cache_entry"
        fp=prev.get("fingerprint") or {}
        if fp.get("dep_digests") != details.get("dep_digests"):
            # only if prev had dep digests and differs
            if fp.get("dep_digests"): return "dep_changed"
        if fp.get("sources") != details.get("sources"): return "source_changed"
        if fp.get("env") != details.get("env"): return "env_changed"
        if fp.get("toolchain") != details.get("toolchain"): return "toolchain_changed"
        if fp.get("action") != details.get("action"): return "action_changed"
        if fp.get("params") != details.get("params"): return "params_changed"
        if fp.get("dyndeps") != details.get("dyndeps"): return "dyndep_changed"
        if fp.get("outputs") != details.get("outputs"): return "action_changed"
        return "no_cache_entry"
    def _record(self, target, key, details, out_digests, dyndeps):
        return {"target":target.name,"action_key":key,"toolchain":target.toolchain,"outputs":dict(out_digests),
                "env":dict(target.env),"action":target.action,"params":dict(target.params),
                "fingerprint":details,"dyndeps":dict(dyndeps or {})}

    def build(self, targets=None, workers=1, keep_going=False, push_remote=False, profile=None) -> BuildResult:
        if self.graph is None: raise ForgeError("No manifest loaded")
        self._profile(profile)  # validate
        t0=time.perf_counter(); order=self.graph.subgraph(targets)
        self._inc("builds"); self._last_session_digests=set()
        dep_output_paths={}; dep_output_digests={}; warnings=[]; warn_lock=threading.Lock()
        def warn(msg):
            with warn_lock: warnings.append(msg)
        def run_one(name):
            st=time.perf_counter()
            target=self._effective(self.targets[name], profile)
            d_digests={d: dep_output_digests.get(d,{}) for d in target.deps}
            d_paths={d: dep_output_paths.get(d,{}) for d in target.deps}
            prev_dyn=self.cas.get_dyndeps(name)
            dyn_cur=current_dyndep_digests(self.workspace_dir, prev_dyn)
            action_key, details=compute_action_key(target, self.workspace_dir, dep_output_digests=d_digests, dyndeps=dyn_cur)
            corrupt=False; missing=False
            cached=self.cas.get_action(action_key)
            if cached is not None:
                out_map=cached.get("outputs",{})
                if all(r in out_map for r in target.outputs):
                    try:
                        blobs={r:self.cas.get_blob(out_map[r]) for r in target.outputs}
                    except CacheError:
                        corrupt=True; self.cas.delete_action(action_key)
                    else:
                        if not self._outputs_intact(target, out_map):
                            # tampered/missing: rematerialize from verified CAS
                            missing=True
                        produced=self.sandbox.materialize_from_bytes(target, blobs)
                        dep_output_paths[name]=produced; dep_output_digests[name]=dict(out_map)
                        self._last_session_digests.update(out_map.values())
                        if cached.get("dyndeps") is not None:
                            # ensure dyndep index reflects record (remote-sourced)
                            if self.cas.get_dyndeps(name)!=cached["dyndeps"]:
                                self.cas.put_dyndeps(name, dict(cached["dyndeps"]))
                        self._inc("cache_hits")
                        reason="missing_output" if missing else "cache_hit"
                        return TargetOutcome(name=name,status=TargetStatus.CACHE_HIT,action_key=action_key,
                            output_digests=dict(out_map),duration_ms=(time.perf_counter()-st)*1000.0,reason=reason)
                # else fall through
            # remote
            if self.remote_cache is not None:
                try:
                    remote_rec=self.remote_cache.get_action(action_key)
                except (RemoteCacheError, OSError) as e:
                    self._inc("remote_errors"); warn(f"Remote cache unavailable for {name}: {e}"); remote_rec=None
                if remote_rec is not None:
                    out_map=remote_rec.get("outputs",{})
                    try:
                        if not all(r in out_map for r in target.outputs): raise RemoteCacheError("remote record missing outputs")
                        blobs={r:self.remote_cache.get_blob(out_map[r]) for r in target.outputs}
                        # verify already done by get_blob; double-check
                        for r,b in blobs.items():
                            from .hasher import sha256_bytes
                            if sha256_bytes(b)!=out_map[r]: raise RemoteCacheError(f"Remote blob hash mismatch {r}")
                    except (RemoteCacheError, OSError, CacheError) as e:
                        self._inc("remote_errors"); warn(f"Remote cache corrupt/unavailable for {name}: {e}")
                    else:
                        for b in blobs.values(): self.cas.put_blob(b)
                        self.cas.put_action(action_key, remote_rec)
                        if remote_rec.get("dyndeps") is not None:
                            self.cas.put_dyndeps(name, dict(remote_rec["dyndeps"]))
                        produced=self.sandbox.materialize_from_bytes(target, blobs)
                        dep_output_paths[name]=produced; dep_output_digests[name]=dict(out_map)
                        self._last_session_digests.update(out_map.values())
                        self._inc("remote_hits")
                        return TargetOutcome(name=name,status=TargetStatus.REMOTE_HIT,action_key=action_key,
                            output_digests=dict(out_map),duration_ms=(time.perf_counter()-st)*1000.0,reason="remote_hit")
            self._inc("cache_misses")
            reason=self._reason_for_miss(target, action_key, details, dyn_cur, d_digests, corrupt=corrupt, missing=False)
            src_files=resolve_sources(self.workspace_dir, target.sources)
            try: produced=self.sandbox.run(target, src_files, d_paths)
            except ExecutionError as exc:
                self._inc("targets_failed")
                return TargetOutcome(name=name,status=TargetStatus.FAILED,action_key=action_key,
                    duration_ms=(time.perf_counter()-st)*1000.0,error=str(exc),reason="execution_failed")
            out_digests={rel:self.cas.put_file(p) for rel,p in produced.items()}
            # capture discovered dyndeps from sandbox run? sandbox.run returns only produced; need ctx.
            # SandboxRunner stores last ctx per target
            dyndeps={}
            ctx=getattr(self.sandbox, "_last_ctx", {}).get(name)
            if ctx is not None:
                if not ctx.discovered_deps:
                    self.cas.put_dyndeps(name, {})
                dyndeps=current_dyndep_digests(self.workspace_dir, {d:"" for d in ctx.discovered_deps})
                self.cas.put_dyndeps(name, dyndeps)
                action_key, details=compute_action_key(target, self.workspace_dir, dep_output_digests=d_digests, dyndeps=dyndeps)
            record=self._record(target, action_key, details, out_digests, dyndeps)
            self.cas.put_action(action_key, record)
            if push_remote and self.remote_cache is not None:
                try:
                    for rel, dig in out_digests.items():
                        self.remote_cache.put_blob(dig, produced[rel].read_bytes())
                    self.remote_cache.put_action(action_key, record)
                except (RemoteCacheError, OSError) as e:
                    self._inc("remote_errors"); warn(f"Failed to push {name} to remote: {e}")
            dep_output_paths[name]=produced; dep_output_digests[name]=out_digests
            self._last_session_digests.update(out_digests.values())
            self._inc("targets_built")
            return TargetOutcome(name=name,status=TargetStatus.BUILT,action_key=action_key,output_digests=out_digests,
                duration_ms=(time.perf_counter()-st)*1000.0,reason=reason)
        outcomes=self.executor.execute(self.graph, order, run_one, workers=workers, keep_going=keep_going)
        try: self.cas.flush()
        except Exception: pass
        ok=all(o.status in (TargetStatus.BUILT, TargetStatus.CACHE_HIT, TargetStatus.REMOTE_HIT) for o in outcomes.values()) and len(outcomes)==len(order)
        return BuildResult(ok=ok, outcomes=outcomes, reasons={k:v.reason for k,v in outcomes.items()},
                           warnings=warnings, duration_ms=(time.perf_counter()-t0)*1000.0)
    def explain(self, target_name, profile=None):
        if self.graph is None or target_name not in self.targets: raise ForgeError(f"Unknown target: {target_name}")
        self._profile(profile)
        order=self.graph.subgraph([target_name])
        computed={}
        # dep digests: use cached record output digests for deps as approximation, iterative topo
        for n in order:
            t=self._effective(self.targets[n], profile)
            dep_d={}
            for d in t.deps:
                rec=self.cas.get_action(computed[d][0]) if d in computed else None
                if rec and rec.get("outputs"): dep_d[d]=rec["outputs"]
                elif d in computed: dep_d[d]=computed[d][2]
                else:
                    r=self._find_record_for(d)
                    if r: dep_d[d]=r.get("outputs",{})
            dyn=self.cas.get_dyndeps(n); dyn_cur=current_dyndep_digests(self.workspace_dir, dyn)
            key, details=compute_action_key(t, self.workspace_dir, dep_output_digests=dep_d, dyndeps=dyn_cur)
            computed[n]=(key, details, dep_d)
        key, details, dep_d=computed[target_name]
        target=self._effective(self.targets[target_name], profile)
        details_out={}
        cached=self.cas.get_action(key)
        if cached is not None:
            out_map=cached.get("outputs",{})
            if all(r in out_map for r in target.outputs):
                try: blobs={r:self.cas.get_blob(out_map[r]) for r in target.outputs}
                except CacheError:
                    return {"target":target_name,"would_rebuild":True,"reason":"corrupt_cache","details":{"action_key":key,"changed":["outputs"]},"action_key":key}
                if not self._outputs_intact(target, out_map):
                    return {"target":target_name,"would_rebuild":True,"reason":"missing_output","details":{"action_key":key},"action_key":key}
                return {"target":target_name,"would_rebuild":False,"reason":"cache_hit","details":{"action_key":key},"action_key":key}
        # remote check (best effort)
        if self.remote_cache is not None:
            try:
                rr=self.remote_cache.get_action(key)
                if rr and all(r in rr.get("outputs",{}) for r in target.outputs):
                    return {"target":target_name,"would_rebuild":False,"reason":"remote_hit","details":{"action_key":key},"action_key":key}
            except Exception: pass
        reason=self._reason_for_miss(target, key, details, computed[target_name][2], dep_d)
        # build detail diffs
        prev=self._find_record_for(target_name); changed=[]
        if prev and prev.get("fingerprint"):
            fp=prev["fingerprint"]
            if fp.get("sources")!=details.get("sources"): changed.append("sources")
            if fp.get("env")!=details.get("env"): changed.append("env")
            if fp.get("toolchain")!=details.get("toolchain"): changed.append("toolchain")
            if fp.get("action")!=details.get("action"): changed.append("action")
            if fp.get("params")!=details.get("params"): changed.append("params")
            if fp.get("dep_digests")!=details.get("dep_digests"): changed.append("deps")
            if fp.get("dyndeps")!=details.get("dyndeps"): changed.append("dyndeps")
        return {"target":target_name,"would_rebuild":True,"reason":reason,"details":{"action_key":key,"changed":changed,"fingerprint":details},"action_key":key}
    def plan_affected(self, changed_files):
        if self.graph is None: raise ForgeError("No manifest loaded")
        changed=set()
        for f in changed_files: changed.add(str(f).replace("\\","/").lstrip("./"))
        affected:set[str]=set()
        # direct: sources (glob match) or dyndeps
        for name, t in self.targets.items():
            hit=False
            for pat in t.sources:
                # use glob matching semantics: pattern matches file, or file matches pattern
                import fnmatch
                for c in changed:
                    if fnmatch.fnmatch(c, pat) or c==pat or (pat.endswith("/*") and c.startswith(pat[:-1])) or c.startswith(pat.rstrip("*")):
                        # fnmatch already covers; also handle glob with ** via fnmatch
                        if fnmatch.fnmatch(c, pat): hit=True
                    if c==pat: hit=True
            # more robust: expand patterns via resolve? check if changed file would be in resolve_sources
            if not hit:
                # check dyndeps
                if any(c in self.cas.get_dyndeps(name) for c in changed): hit=True
            if hit: affected.add(name)
        # transitive dependents
        result=set(affected)
        for a in list(affected):
            result|=self.graph.transitive_dependents(a)
        # topo order via subgraph preserving order (subgraph takes roots, order deps first)
        return self.graph.subgraph(sorted(result, key=lambda n: list(self.targets.keys()).index(n))) if result else []
    def build_affected(self, changed_files, workers=1, keep_going=False, push_remote=False, profile=None):
        affected=self.plan_affected(changed_files)
        if not affected: return BuildResult(ok=True)
        return self.build(targets=affected, workers=workers, keep_going=keep_going, push_remote=push_remote, profile=profile)
    def sync_remote(self, direction="both"):
        if self.remote_cache is None: raise ForgeError("No remote cache configured")
        if direction not in ("push","pull","both"): raise ForgeError(f"Invalid sync direction: {direction}")
        summary={"direction":direction,"pushed_actions":0,"pushed_blobs":0,"pulled_actions":0,"pulled_blobs":0,"errors":[]}
        if direction in ("push","both"):
            try: actions=self.cas.all_actions()
            except Exception as e: actions={}; summary["errors"].append(str(e))
            for key, rec in actions.items():
                try:
                    for dig in (rec.get("outputs") or {}).values():
                        try:
                            data=self.cas.get_blob(dig); self.remote_cache.put_blob(dig, data); summary["pushed_blobs"]+=1
                        except Exception as e: summary["errors"].append(f"push blob {dig}: {e}"); raise
                    self.remote_cache.put_action(key, rec); summary["pushed_actions"]+=1
                except Exception as e:
                    # ensure no dangling action published if blob failed: action not pushed above
                    if "push blob" not in str(e): summary["errors"].append(f"push action {key}: {e}")
        if direction in ("pull","both"):
            try: keys=self.remote_cache.list_action_keys()
            except Exception as e: summary["errors"].append(f"list remote: {e}"); keys=[]
            for key in keys:
                try:
                    rec=self.remote_cache.get_action(key)
                    if rec is None: continue
                    blobs={}
                    for dig in (rec.get("outputs") or {}).values():
                        data=self.remote_cache.get_blob(dig); self.cas.put_blob(data); blobs[dig]=data; summary["pulled_blobs"]+=1
                    self.cas.put_action(key, rec); summary["pulled_actions"]+=1
                    if rec.get("target") and rec.get("dyndeps") is not None:
                        self.cas.put_dyndeps(rec["target"], dict(rec["dyndeps"]))
                except Exception as e: summary["errors"].append(f"pull {key}: {e}")
        try: self.cas.flush()
        except Exception: pass
        return summary
    def _lockfile_entries(self, order, profile):
        computed={}
        entries={}
        for n in order:
            t=self._effective(self.targets[n], profile)
            dep_d={}
            for d in t.deps:
                if d in computed: dep_d[d]=computed[d][2]
                else:
                    r=self._find_record_for(d)
                    if r: dep_d[d]=r.get("outputs",{})
            dyn=self.cas.get_dyndeps(n); dyn_cur=current_dyndep_digests(self.workspace_dir, dyn)
            key, details=compute_action_key(t, self.workspace_dir, dep_output_digests=dep_d, dyndeps=dyn_cur)
            rec=self.cas.get_action(key)
            out_digests=rec.get("outputs",{}) if rec else {}
            if not out_digests:
                r=self._find_record_for(n)
                if r: out_digests=r.get("outputs",{})
            entries[n]={"name":n,"action":t.action,"toolchain":t.toolchain,"deps":list(t.deps),
                        "env":dict(t.env),"params":dict(t.params),"outputs":list(t.outputs),
                        "action_key":key,"output_digests":dict(out_digests),"fingerprint":details,"dyndeps":dict(dyn_cur)}
            computed[n]=(key, details, dep_d)
        return entries
    def write_lockfile(self, targets=None, profile=None):
        if self.graph is None: raise ForgeError("No manifest loaded")
        self._profile(profile); order=self.graph.subgraph(targets)
        self.lockfile.write(self._lockfile_entries(order, profile))
        return self.lock_path
    def verify_lockfile(self, targets=None, profile=None):
        if self.graph is None: raise ForgeError("No manifest loaded")
        self._profile(profile); order=self.graph.subgraph(targets)
        return self.lockfile.verify(self._lockfile_entries(order, profile), has_blob=self.cas.has_blob)
    def gc(self):
        keep=set(self._last_session_digests)
        try: keep|=self.lockfile.pinned_digests()
        except Exception: pass
        return self.cas.gc(keep_digests=keep)
    def clean(self):
        if self.build_dir.exists(): shutil.rmtree(self.build_dir)
    def stats(self):
        out=dict(self._stats); out["cas"]=self.cas.stats(); out["targets_loaded"]=len(self.targets); return out
