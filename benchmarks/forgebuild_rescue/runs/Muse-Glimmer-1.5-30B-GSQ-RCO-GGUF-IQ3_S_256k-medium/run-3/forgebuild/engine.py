"""Top-level BuildEngine facade."""
from __future__ import annotations
import fnmatch, shutil, threading, time
from pathlib import Path
from typing import Any
from .cas import LocalCAS
from .errors import CacheError, ExecutionError, ForgeError, ManifestError, RemoteCacheError
from .executor import DAGExecutor
from .graph import BuildGraph
from .hasher import compute_action_key, resolve_sources, sha256_bytes, sha256_file
from .lockfile import LockfileManager
from .manifest import load_manifest_file_full, parse_manifest_full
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
        self.executor=DAGExecutor(); self.lockfile=LockfileManager(self.lock_path)
        self.targets={}; self.profiles={}; self.graph=None
        if manifest is not None: self.load_manifest(manifest)
        elif (self.workspace_dir/"forge.json").is_file(): self.load_manifest(self.workspace_dir/"forge.json")
        self._stats={"builds":0,"cache_hits":0,"remote_hits":0,"cache_misses":0,"remote_errors":0,"targets_built":0,"targets_failed":0}
        self._stats_lock=threading.Lock(); self._last_session_digests=set()

    def _inc(self, k, n=1):
        with self._stats_lock: self._stats[k]=self._stats.get(k,0)+n

    def load_manifest(self, manifest):
        if isinstance(manifest, dict): self.targets, self.profiles = parse_manifest_full(manifest)
        else: self.targets, self.profiles = load_manifest_file_full(Path(manifest))
        self.graph=BuildGraph(self.targets)

    def register_action(self, name, handler): self.sandbox.register_action(name, handler)
    def output_path(self, target_name, rel_output=None):
        t=self.targets[target_name]; rel=rel_output if rel_output is not None else t.outputs[0]
        return self.sandbox.target_output_dir(target_name)/rel

    def _profile(self, profile):
        if profile is None: return None
        if profile not in self.profiles: raise ManifestError(f"Unknown profile: {profile}")
        return self.profiles[profile]

    def _effective(self, target, profile):
        p=self._profile(profile)
        if not p: return target
        env=dict(p.get("env") or {}); env.update(target.env)
        toolchain=target.toolchain
        if target.toolchain=="default" and p.get("toolchain"): toolchain=p["toolchain"]
        return Target(name=target.name, action=target.action, sources=list(target.sources), deps=list(target.deps),
                      outputs=list(target.outputs), env=env, params=dict(target.params), toolchain=toolchain)

    def _prior_by_target(self):
        # snapshot once per build
        m={}
        for rec in self.cas.all_actions().values():
            if isinstance(rec, dict) and "target" in rec: m[rec["target"]]=rec
        return m

    def _dyndep_digests(self, prior, eff):
        digs={}; missing=[]
        if prior:
            for rel in sorted((prior.get("dyndeps") or {}).keys()):
                p=self.workspace_dir/rel
                if p.is_file():
                    try: digs[rel]=sha256_file(p)
                    except OSError: missing.append(rel)
                else: missing.append(rel)
        return digs, missing

    def _dep_digests_for(self, eff, dep_output_digests, prior_by_target):
        out={}
        for d in eff.deps:
            if d in dep_output_digests and dep_output_digests[d]: out[d]=dict(dep_output_digests[d])
            elif d in prior_by_target and prior_by_target[d].get("outputs"): out[d]=dict(prior_by_target[d]["outputs"])
            else: out[d]={}
        return out

    def _diff_reason(self, eff, details, prior, corrupt=False):
        if corrupt: return "corrupt_cache"
        if not prior: return "no_cache_entry"
        fp=prior.get("fingerprint") or {}
        if not fp: return "no_cache_entry"
        # dyndeps
        if details.get("dyndeps")!=fp.get("dyndeps"): return "dyndep_changed"
        if details.get("dep_digests")!=fp.get("dep_digests"): return "dep_changed"
        if details.get("sources")!=fp.get("sources"): return "source_changed"
        if details.get("env")!=fp.get("env"): return "env_changed"
        if details.get("toolchain")!=fp.get("toolchain"): return "toolchain_changed"
        if details.get("action")!=fp.get("action"): return "action_changed"
        if details.get("params")!=fp.get("params"): return "params_changed"
        if details.get("outputs")!=fp.get("outputs"): return "output_changed"
        return "no_cache_entry"

    def _check_outputs(self, eff, out_map):
        for rel, dig in out_map.items():
            p=self.sandbox.target_output_dir(eff.name)/rel
            if not p.is_file(): return False
            try:
                if sha256_file(p)!=dig: return False
            except OSError: return False
        return True

    def build(self, targets=None, workers=1, keep_going=False, push_remote=False, profile=None, _restricted=None):
        if self.graph is None: raise ForgeError("No manifest loaded")
        self._profile(profile)
        t0=time.perf_counter()
        order=self.graph.topo_subset(_restricted) if _restricted is not None else self.graph.subgraph(targets)
        self._inc("builds"); self._last_session_digests=set()
        warnings=[]; prior_by_target=self._prior_by_target()
        dep_output_paths={}; dep_output_digests={}
        # seed dep digests from cache for restricted builds
        if _restricted is not None:
            for n in list(self.targets):
                if n in prior_by_target and prior_by_target[n].get("outputs"):
                    dep_output_digests[n]=dict(prior_by_target[n]["outputs"])
        def run_one(name):
            st=time.perf_counter(); eff=self._effective(self.targets[name], profile)
            prior=prior_by_target.get(name)
            dyn_digs, dyn_missing=self._dyndep_digests(prior, eff)
            d_digests=self._dep_digests_for(eff, dep_output_digests, prior_by_target)
            action_key, details=compute_action_key(eff, self.workspace_dir, dep_output_digests=d_digests, dyndep_digests=dyn_digs, dyndep_missing=dyn_missing)
            cached=self.cas.get_action(action_key)
            corrupt=False
            if cached is not None:
                out_map=cached.get("outputs",{})
                if all(r in out_map for r in eff.outputs):
                    try:
                        blobs={r:self.cas.get_blob(out_map[r]) for r in eff.outputs}
                    except CacheError:
                        corrupt=True; self.cas.delete_action(action_key)
                    else:
                        produced=self.sandbox.materialize_from_bytes(eff, blobs)
                        dep_output_paths[name]=produced; dep_output_digests[name]=dict(out_map)
                        with self._stats_lock: self._last_session_digests.update(out_map.values())
                        self._inc("cache_hits")
                        return TargetOutcome(name=name, status=TargetStatus.CACHE_HIT, action_key=action_key, output_digests=dict(out_map), duration_ms=(time.perf_counter()-st)*1000, reason="cache_hit")
                # else fall through
            # remote
            if self.remote_cache is not None:
                try:
                    rrec=self.remote_cache.get_action(action_key)
                except (RemoteCacheError, OSError) as exc:
                    self._inc("remote_errors"); warnings.append(f"remote lookup failed for {name}: {exc}"); rrec=None
                if rrec is not None:
                    out_map=rrec.get("outputs",{})
                    if all(r in out_map for r in eff.outputs):
                        try:
                            blobs={}
                            for r in eff.outputs:
                                b=self.remote_cache.get_blob(out_map[r])
                                if sha256_bytes(b)!=out_map[r]: raise RemoteCacheError(f"Corrupt remote blob {out_map[r]}")
                                blobs[r]=b
                        except (RemoteCacheError, OSError) as exc:
                            self._inc("remote_errors"); warnings.append(f"remote fetch failed for {name}: {exc}")
                        else:
                            for b in blobs.values(): self.cas.put_blob(b)
                            self.cas.put_action(action_key, rrec)
                            produced=self.sandbox.materialize_from_bytes(eff, blobs)
                            dep_output_paths[name]=produced; dep_output_digests[name]=dict(out_map)
                            with self._stats_lock: self._last_session_digests.update(out_map.values())
                            self._inc("remote_hits")
                            return TargetOutcome(name=name, status=TargetStatus.REMOTE_HIT, action_key=action_key, output_digests=dict(out_map), duration_ms=(time.perf_counter()-st)*1000, reason="remote_hit")
            self._inc("cache_misses")
            # For execution, dep paths: materialize from cache if needed (restricted or dep not built in this order)
            d_paths={}
            for d in eff.deps:
                if d in dep_output_paths: d_paths[d]=dep_output_paths[d]
                elif d in dep_output_digests and dep_output_digests[d]:
                    # materialize dep from cache blobs
                    try:
                        blobs={r:self.cas.get_blob(dig) for r,dig in dep_output_digests[d].items()}
                        dep_t=self._effective(self.targets[d], profile)
                        d_paths[d]=self.sandbox.materialize_from_bytes(dep_t, blobs)
                    except CacheError: d_paths[d]={}
                else: d_paths[d]={}
            src_files=resolve_sources(self.workspace_dir, eff.sources)
            try:
                produced, discovered=self.sandbox.run_detailed(eff, src_files, d_paths)
            except ExecutionError as exc:
                self._inc("targets_failed")
                return TargetOutcome(name=name, status=TargetStatus.FAILED, action_key=action_key, duration_ms=(time.perf_counter()-st)*1000, error=str(exc), reason="execution_failed")
            out_digests={rel:self.cas.put_file(p) for rel,p in produced.items()}
            # compute dyndep digests discovered
            dyn_digs2={}; 
            for rel in discovered:
                p=self.workspace_dir/rel
                if p.is_file():
                    try: dyn_digs2[rel]=sha256_file(p)
                    except OSError: pass
            # final key including discovered dyndeps
            final_key, final_details=compute_action_key(eff, self.workspace_dir, dep_output_digests=d_digests, dyndep_digests=dyn_digs2)
            record={"target":name, "action_key":final_key, "toolchain":eff.toolchain, "outputs":out_digests, "dyndeps":dyn_digs2, "fingerprint":final_details}
            self.cas.put_action(final_key, record)
            if push_remote and self.remote_cache is not None:
                try:
                    for rel,dig in out_digests.items(): self.remote_cache.put_blob(dig, produced[rel].read_bytes())
                    self.remote_cache.put_action(final_key, record)
                except (RemoteCacheError, OSError) as exc:
                    self._inc("remote_errors"); warnings.append(f"remote push failed for {name}: {exc}")
            dep_output_paths[name]=produced; dep_output_digests[name]=out_digests
            with self._stats_lock: self._last_session_digests.update(out_digests.values())
            self._inc("targets_built")
            reason=self._diff_reason(eff, details, prior, corrupt=corrupt)
            # if key was recomputed due to new dyndeps, reason may be no_cache_entry; keep diff based on original
            return TargetOutcome(name=name, status=TargetStatus.BUILT, action_key=final_key, output_digests=out_digests, duration_ms=(time.perf_counter()-st)*1000, reason=reason)
        try:
            outcomes=self.executor.execute(self.graph, order, run_one, workers=workers, keep_going=keep_going)
        finally:
            self.cas.flush()
        ok=all(o.status in (TargetStatus.BUILT, TargetStatus.CACHE_HIT, TargetStatus.REMOTE_HIT) for o in outcomes.values()) and len(outcomes)==len(order)
        return BuildResult(ok=ok, outcomes=outcomes, reasons={k:v.reason for k,v in outcomes.items()}, warnings=warnings, duration_ms=(time.perf_counter()-t0)*1000)

    def explain(self, target_name, profile=None):
        if self.graph is None or target_name not in self.targets: raise ForgeError(f"Unknown target: {target_name}")
        self._profile(profile)
        eff=self._effective(self.targets[target_name], profile)
        prior_by_target=self._prior_by_target(); prior=prior_by_target.get(target_name)
        dyn_digs, dyn_missing=self._dyndep_digests(prior, eff)
        d_digests=self._dep_digests_for(eff, {}, prior_by_target)
        action_key, details=compute_action_key(eff, self.workspace_dir, dep_output_digests=d_digests, dyndep_digests=dyn_digs, dyndep_missing=dyn_missing)
        cached=self.cas.get_action(action_key)
        details_out={"action_key":action_key, "sources":details["sources"], "dyndeps":details["dyndeps"], "dep_digests":details["dep_digests"], "env":details["env"], "toolchain":details["toolchain"], "action":details["action"], "params":details["params"]}
        if prior and prior.get("fingerprint"):
            fp=prior["fingerprint"]
            for k in ("sources","dyndeps","dep_digests","env","toolchain","action","params"):
                if details.get(k)!=fp.get(k): details_out[f"changed_{k}"]={"current":details.get(k), "cached":fp.get(k)}
        if cached is not None and all(r in cached.get("outputs",{}) for r in eff.outputs):
            try:
                for r in eff.outputs: self.cas.get_blob(cached["outputs"][r])
            except CacheError:
                return {"target":target_name, "would_rebuild":True, "reason":"corrupt_cache", "details":details_out}
            if not self._check_outputs(eff, cached["outputs"]):
                return {"target":target_name, "would_rebuild":True, "reason":"missing_output", "details":details_out}
            return {"target":target_name, "would_rebuild":False, "reason":"cache_hit", "details":details_out}
        reason=self._diff_reason(eff, details, prior)
        return {"target":target_name, "would_rebuild":True, "reason":reason, "details":details_out}

    def plan_affected(self, changed_files):
        if self.graph is None: raise ForgeError("No manifest loaded")
        changed=[str(c).replace("\\","/") for c in changed_files]
        seeds=set()
        prior_by_target=self._prior_by_target()
        dyn_map={}
        for name, rec in prior_by_target.items(): dyn_map[name]=set((rec.get("dyndeps") or {}).keys())
        for name, t in self.targets.items():
            hit=False
            for rel in changed:
                if rel in dyn_map.get(name,set()): hit=True; break
                for pat in t.sources:
                    if fnmatch.fnmatch(rel, pat) or fnmatch.fnmatch(rel, pat.replace("\\","/")):
                        hit=True; break
                    # literal prefix pattern like "src/*.txt" handled by fnmatch; also exact
                    if pat==rel: hit=True; break
                if hit: break
            if hit: seeds.add(name)
        affected=set(seeds)
        for s in seeds: affected|=self.graph.transitive_dependents(s)
        return self.graph.topo_subset(sorted(affected, key=lambda n: list(self.targets).index(n))) if affected else []

    def build_affected(self, changed_files, workers=1, keep_going=False, push_remote=False, profile=None):
        affected=self.plan_affected(changed_files)
        if not affected: return BuildResult(ok=True)
        self._profile(profile)
        prior=self._prior_by_target()
        # if any affected dep lacks cached outputs, fall back to full subgraph build
        need_full=False
        for n in affected:
            for d in self.targets[n].deps:
                if d not in affected and not (d in prior and prior[d].get("outputs")): need_full=True
        if need_full:
            return self.build(targets=affected, workers=workers, keep_going=keep_going, push_remote=push_remote, profile=profile)
        return self.build(_restricted=affected, workers=workers, keep_going=keep_going, push_remote=push_remote, profile=profile)

    def sync_remote(self, direction="both"):
        if self.remote_cache is None: raise ForgeError("No remote cache configured")
        if direction not in ("push","pull","both"): raise ForgeError(f"Invalid direction: {direction}")
        result={"direction":direction, "pushed_actions":0, "pushed_blobs":0, "pulled_actions":0, "pulled_blobs":0, "errors":[]}
        self.cas.flush()
        if direction in ("push","both"):
            for key, rec in list(self.cas.all_actions().items()):
                try:
                    for dig in rec.get("outputs",{}).values():
                        try: data=self.cas.get_blob(dig)
                        except CacheError as exc: result["errors"].append(f"push {key}: {exc}"); continue
                        self.remote_cache.put_blob(dig, data); result["pushed_blobs"]+=1
                    self.remote_cache.put_action(key, rec); result["pushed_actions"]+=1
                except (RemoteCacheError, OSError) as exc: result["errors"].append(f"push {key}: {exc}"); self._inc("remote_errors")
        if direction in ("pull","both"):
            try: keys=self.remote_cache.list_action_keys()
            except (RemoteCacheError, OSError) as exc: result["errors"].append(f"pull list: {exc}"); self._inc("remote_errors"); keys=[]
            for key in keys:
                try:
                    rec=self.remote_cache.get_action(key)
                    if not rec: continue
                    for dig in rec.get("outputs",{}).values():
                        try:
                            data=self.remote_cache.get_blob(dig)
                            if sha256_bytes(data)!=dig: raise RemoteCacheError(f"Corrupt blob {dig}")
                        except (RemoteCacheError, OSError) as exc: result["errors"].append(f"pull {key}: {exc}"); raise
                        self.cas.put_blob(data); result["pulled_blobs"]+=1
                    self.cas.put_action(key, rec); result["pulled_actions"]+=1
                except (RemoteCacheError, OSError) as exc:
                    result["errors"].append(f"pull {key}: {exc}"); self._inc("remote_errors")
        self.cas.flush(); return result

    def _lock_entries(self, order, profile):
        prior=self._prior_by_target(); entries={}
        for name in order:
            eff=self._effective(self.targets[name], profile)
            dyn_digs, dyn_missing=self._dyndep_digests(prior.get(name), eff)
            d_digests=self._dep_digests_for(eff, {}, prior)
            key, details=compute_action_key(eff, self.workspace_dir, dep_output_digests=d_digests, dyndep_digests=dyn_digs, dyndep_missing=dyn_missing)
            out={}
            rec=self.cas.get_action(key)
            if rec and rec.get("outputs"): out=dict(rec["outputs"])
            elif prior.get(name) and prior[name].get("action_key")==key: out=dict(prior[name].get("outputs",{}))
            entries[name]={"action":eff.action, "action_key":key, "toolchain":eff.toolchain, "env":dict(eff.env), "params":eff.params, "deps":list(eff.deps), "outputs":out, "dyndeps":dict(dyn_digs)}
        return entries

    def write_lockfile(self, targets=None, profile=None):
        if self.graph is None: raise ForgeError("No manifest loaded")
        self._profile(profile); self.cas.flush()
        entries=self._lock_entries(self.graph.subgraph(targets), profile)
        self.lockfile.write(entries); return self.lock_path

    def verify_lockfile(self, targets=None, profile=None):
        if self.graph is None: raise ForgeError("No manifest loaded")
        self._profile(profile); self.cas.flush()
        return self.lockfile.verify(self._lock_entries(self.graph.subgraph(targets), profile), has_blob=self.cas.has_blob)

    def gc(self):
        keep=set(self._last_session_digests) | self.lockfile.pinned_digests()
        return self.cas.gc(keep_digests=keep)
    def clean(self):
        if self.build_dir.exists(): shutil.rmtree(self.build_dir)
    def stats(self):
        out=dict(self._stats); out["cas"]=self.cas.stats(); out["targets_loaded"]=len(self.targets); return out
