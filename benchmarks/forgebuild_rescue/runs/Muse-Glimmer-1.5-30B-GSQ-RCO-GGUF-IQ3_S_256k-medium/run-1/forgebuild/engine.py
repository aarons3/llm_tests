"""Top-level BuildEngine facade."""
from __future__ import annotations
import fnmatch, shutil, threading, time
from copy import copy
from pathlib import Path
from typing import Any
from .cas import LocalCAS
from .errors import CacheError, ExecutionError, ForgeError, ManifestError, RemoteCacheError
from .executor import DAGExecutor
from .graph import BuildGraph
from .hasher import compute_action_key, resolve_sources, sha256_file, sha256_bytes
from .lockfile import LockfileManager
from .manifest import load_manifest_file_full, parse_manifest_full
from .models import BuildResult, Target, TargetOutcome, TargetStatus
from .remote_cache import RemoteCache
from .sandbox import ActionHandler, SandboxRunner

class BuildEngine:
    def __init__(self, workspace_dir, manifest=None, cache_dir=None, build_dir=None, remote_cache=None, custom_actions=None):
        self.workspace_dir = Path(workspace_dir).resolve()
        self.cache_dir = Path(cache_dir).resolve() if cache_dir else (self.workspace_dir / ".forge" / "cas")
        self.build_dir = Path(build_dir).resolve() if build_dir else (self.workspace_dir / ".forge" / "out")
        self.lock_path = self.workspace_dir / "forge.lock"
        self.cas = LocalCAS(self.cache_dir)
        self.remote_cache = remote_cache
        self.sandbox = SandboxRunner(self.workspace_dir, self.build_dir, custom_actions=custom_actions)
        self.executor = DAGExecutor()
        self.lockfile = LockfileManager(self.lock_path)
        self.targets: dict[str, Target] = {}
        self.profiles: dict[str, Any] = {}
        self.graph: BuildGraph | None = None
        if manifest is not None: self.load_manifest(manifest)
        elif (self.workspace_dir / "forge.json").is_file(): self.load_manifest(self.workspace_dir / "forge.json")
        self._stats = {"builds":0,"cache_hits":0,"remote_hits":0,"cache_misses":0,"remote_errors":0,"targets_built":0,"targets_failed":0}
        self._stats_lock = threading.Lock()
        self._last_session_digests: set[str] = set()

    def _inc(self, k, n=1):
        with self._stats_lock: self._stats[k] = self._stats.get(k,0)+n

    def load_manifest(self, manifest):
        if isinstance(manifest, dict):
            self.targets, self.profiles = parse_manifest_full(manifest)
        else:
            self.targets, self.profiles = load_manifest_file_full(Path(manifest))
        self.graph = BuildGraph(self.targets)

    def _profile_spec(self, profile):
        if profile is None: return {}
        if profile not in self.profiles: raise ManifestError(f"Unknown profile: {profile}")
        return self.profiles[profile]

    def effective_target(self, name, profile=None) -> Target:
        spec = self._profile_spec(profile)
        t = self.targets[name]
        env = dict(spec.get("env", {})); env.update(t.env)
        toolchain = t.toolchain
        if toolchain == "default" and spec.get("toolchain"): toolchain = spec["toolchain"]
        return Target(name=t.name, action=t.action, sources=list(t.sources), deps=list(t.deps), outputs=list(t.outputs), env=env, params=dict(t.params), toolchain=toolchain)

    def register_action(self, name, handler): self.sandbox.register_action(name, handler)
    def output_path(self, target_name, rel_output=None):
        t = self.targets[target_name]; rel = rel_output if rel_output is not None else t.outputs[0]
        return self.sandbox.target_output_dir(target_name) / rel

    # helpers for dyndeps / prior records
    def _prior_record(self, name):
        best=None
        for rec in self.cas.all_actions().values():
            if rec.get("target")==name: best=rec
        return best
    def _dyndep_check(self, rec):
        """Return (ok, changed_list) comparing stored dyndep digests to current files."""
        dyn = rec.get("dyndeps") or {}
        changed=[]
        for rel, dig in dyn.items():
            p = self.workspace_dir / rel
            if not p.is_file():
                if dig is not None: changed.append(rel)
            else:
                if dig is None or sha256_file(p)!=dig: changed.append(rel)
        return (not changed), changed
    def _dyndep_digests(self, deps):
        out={}
        for rel in deps:
            p=self.workspace_dir/rel
            out[rel]= sha256_file(p) if p.is_file() else None
        return out
    def _outputs_on_disk_ok(self, target, out_map):
        for rel, dig in out_map.items():
            p=self.sandbox.target_output_dir(target.name)/rel
            if not p.is_file(): return False
            try:
                if sha256_file(p)!=dig: return False
            except OSError: return False
        return True
    def _reason_from_prior(self, target, details, prior, dep_digests):
        if not prior: return "no_cache_entry"
        fp = prior.get("fingerprint") or {}
        if fp.get("action") != target.action: return "action_changed"
        if fp.get("toolchain") != target.toolchain: return "toolchain_changed"
        if fp.get("env") != target.env: return "env_changed"
        if fp.get("params") != target.params: return "params_changed"
        if fp.get("outputs") != list(target.outputs): return "action_changed"
        # dep digests
        if fp.get("dep_digests") is not None and fp.get("dep_digests") != {d: dep_digests.get(d,{}) for d in target.deps}: return "dep_changed"
        if fp.get("sources") != details.get("sources"): return "source_changed"
        return "no_cache_entry"
    def _dep_digests_from_cache(self, name, profile=None, seen=None):
        """Best-effort dep digests from cached records for explain/lockfile."""
        seen=set() if seen is None else seen
        t=self.effective_target(name, profile)
        result={}
        for d in t.deps:
            rec=self._prior_record(d)
            if rec and rec.get("outputs"): result[d]=dict(rec["outputs"])
            else:
                # try compute subkey? leave empty
                result[d]={}
        return result

    def build(self, targets=None, workers=1, keep_going=False, push_remote=False, profile=None):
        if self.graph is None: raise ForgeError("No manifest loaded")
        self._profile_spec(profile)
        order=self.graph.subgraph(targets)
        return self._build(order, workers=workers, keep_going=keep_going, push_remote=push_remote, profile=profile)

    def _build(self, order, workers=1, keep_going=False, push_remote=False, profile=None):
        t0=time.perf_counter(); self._inc("builds"); self._last_session_digests=set()
        warnings: list[str]=[]
        dep_output_paths: dict[str, dict[str, Path]]={}
        dep_output_digests: dict[str, dict[str, str]]={}
        order_set=set(order)
        # Prefetch dep outputs for deps not in order (build_affected)
        for name in order:
            for d in self.targets[name].deps:
                if d not in order_set and d not in dep_output_digests:
                    rec=self._prior_record(d)
                    if rec and rec.get("outputs"):
                        try:
                            blobs={r: self.cas.get_blob(dig) for r,dic in rec["outputs"].items() for dig in [dic] for r in [r]} if False else {r: self.cas.get_blob(dig) for r, dig in rec["outputs"].items()}
                            et=self.effective_target(d, profile)
                            produced=self.sandbox.materialize_from_bytes(et, blobs)
                            dep_output_paths[d]=produced; dep_output_digests[d]=dict(rec["outputs"])
                        except Exception: pass
        self.cas.begin_batch()
        try:
            def run_one(name: str) -> TargetOutcome:
                st=time.perf_counter()
                target=self.effective_target(name, profile)
                d_digests={d: dep_output_digests.get(d,{}) for d in target.deps}
                d_paths={d: dep_output_paths.get(d,{}) for d in target.deps}
                action_key, details = compute_action_key(target, self.workspace_dir, dep_output_digests=d_digests, all_targets=self.targets)
                # local cache
                cached=self.cas.get_action(action_key)
                if cached is not None:
                    out_map=cached.get("outputs",{})
                    dyn_ok=True; dyn_changed=[]
                    if cached.get("dyndeps"): dyn_ok, dyn_changed = self._dyndep_check(cached)
                    if dyn_ok and all(r in out_map for r in target.outputs):
                        try:
                            blobs={r: self.cas.get_blob(out_map[r]) for r in target.outputs}
                        except CacheError:
                            self.cas.delete_action(action_key); warnings.append(f"Corrupt/missing local blob for {name}; re-executing")
                            blobs=None
                        if blobs is not None:
                            # tamper / missing / stale-file check
                            out_dir=self.sandbox.target_output_dir(target.name)
                            extra = out_dir.exists() and any(p.is_file() and str(p.relative_to(out_dir)) not in target.outputs for p in out_dir.rglob("*"))
                            if self._outputs_on_disk_ok(target, out_map) and not extra:
                                pass
                            else:
                                self.sandbox.materialize_from_bytes(target, blobs)
                            dep_output_paths[name]=self.sandbox.target_output_dir(name) and {r: self.sandbox.target_output_dir(name)/r for r in target.outputs}
                            dep_output_digests[name]=dict(out_map); self._last_session_digests.update(out_map.values()); self._inc("cache_hits")
                            return TargetOutcome(name=name,status=TargetStatus.CACHE_HIT,action_key=action_key,output_digests=dict(out_map),duration_ms=(time.perf_counter()-st)*1000,reason="cache_hit")
                    # fall through if dyndep changed / corrupt
                    if cached is not None and not dyn_ok:
                        # reason stored for miss path below
                        pass
                # remote
                if self.remote_cache is not None:
                    try:
                        remote_rec=self.remote_cache.get_action(action_key)
                        if remote_rec is not None:
                            out_map=remote_rec.get("outputs",{})
                            if all(r in out_map for r in target.outputs):
                                try:
                                    blobs={r: self.remote_cache.get_blob(out_map[r]) for r in target.outputs}
                                    for b in blobs.values(): self.cas.put_blob(b)
                                    # preserve dyndeps etc
                                    self.cas.put_action(action_key, dict(remote_rec))
                                    self.sandbox.materialize_from_bytes(target, blobs)
                                    dep_output_paths[name]={r: self.sandbox.target_output_dir(name)/r for r in target.outputs}
                                    dep_output_digests[name]=dict(out_map); self._last_session_digests.update(out_map.values()); self._inc("remote_hits")
                                    return TargetOutcome(name=name,status=TargetStatus.REMOTE_HIT,action_key=action_key,output_digests=dict(out_map),duration_ms=(time.perf_counter()-st)*1000,reason="remote_hit")
                                except Exception as exc:
                                    self._inc("remote_errors"); warnings.append(f"Remote fetch failed for {name}: {exc}; falling back to local execution")
                            else:
                                self._inc("remote_errors"); warnings.append(f"Remote record incomplete for {name}")
                    except Exception as exc:
                        self._inc("remote_errors"); warnings.append(f"Remote cache unavailable for {name}: {exc}; falling back to local execution")
                # miss reason determination
                prior=None
                if cached is not None and cached.get("dyndeps") and not self._dyndep_check(cached)[0]:
                    reason="dyndep_changed"
                elif cached is not None and not all(r in cached.get("outputs",{}) for r in target.outputs):
                    reason="missing_output"
                elif cached is not None:
                    reason="corrupt_cache"
                else:
                    prior=self._prior_record(name)
                    reason=self._reason_from_prior(target, details, prior, d_digests)
                self._inc("cache_misses")
                src_files=resolve_sources(self.workspace_dir, target.sources)
                try:
                    produced, discovered = self.sandbox.run_with_deps(target, src_files, d_paths)
                except ExecutionError as exc:
                    self._inc("targets_failed")
                    return TargetOutcome(name=name,status=TargetStatus.FAILED,action_key=action_key,duration_ms=(time.perf_counter()-st)*1000,error=str(exc),reason="execution_failed")
                out_digests={rel: self.cas.put_file(p) for rel,p in produced.items()}
                record={"target":name,"action_key":action_key,"toolchain":target.toolchain,"outputs":out_digests,
                        "fingerprint":{"action":target.action,"toolchain":target.toolchain,"env":dict(target.env),"params":dict(target.params),"outputs":list(target.outputs),"sources":details.get("sources",{}),"dep_digests":{d:d_digests.get(d,{}) for d in target.deps}},
                        "dyndeps": self._dyndep_digests(discovered)}
                self.cas.put_action(action_key, record)
                if push_remote and self.remote_cache is not None:
                    try:
                        for rel, dig in out_digests.items():
                            self.remote_cache.put_blob(dig, produced[rel].read_bytes())
                        self.remote_cache.put_action(action_key, record)
                    except Exception as exc:
                        self._inc("remote_errors"); warnings.append(f"Remote push failed for {name}: {exc}")
                dep_output_paths[name]=produced; dep_output_digests[name]=out_digests; self._last_session_digests.update(out_digests.values()); self._inc("targets_built")
                return TargetOutcome(name=name,status=TargetStatus.BUILT,action_key=action_key,output_digests=out_digests,duration_ms=(time.perf_counter()-st)*1000,reason=reason)
            outcomes=self.executor.execute(self.graph, order, run_one, workers=workers, keep_going=keep_going)
        finally:
            self.cas.end_batch()
        ok=all(o.status in (TargetStatus.BUILT, TargetStatus.CACHE_HIT, TargetStatus.REMOTE_HIT) for o in outcomes.values()) and len(outcomes)==len(order)
        return BuildResult(ok=ok, outcomes=outcomes, reasons={k:v.reason for k,v in outcomes.items()}, warnings=warnings, duration_ms=(time.perf_counter()-t0)*1000)

    def explain(self, target_name: str, profile: str | None = None) -> dict[str, Any]:
        if self.graph is None or target_name not in self.targets: raise ForgeError(f"Unknown target: {target_name}")
        self._profile_spec(profile)
        target=self.effective_target(target_name, profile)
        dep_digests=self._dep_digests_from_cache(target_name, profile)
        action_key, details = compute_action_key(target, self.workspace_dir, dep_output_digests=dep_digests)
        cached=self.cas.get_action(action_key)
        if cached is None:
            prior=self._prior_record(target_name)
            reason=self._reason_from_prior(target, details, prior, dep_digests) if prior else "no_cache_entry"
            return {"target":target_name,"would_rebuild":True,"reason":reason,"details":{"action_key":action_key,"fingerprint":details,"prior_found":bool(prior),"dep_digests":dep_digests}}
        # check blobs/dyndeps/outputs
        out_map=cached.get("outputs",{})
        if not all(r in out_map for r in target.outputs):
            return {"target":target_name,"would_rebuild":True,"reason":"missing_output","details":{"action_key":action_key,"missing_outputs":[r for r in target.outputs if r not in out_map]}}
        try:
            for r in target.outputs: self.cas.get_blob(out_map[r])
        except CacheError as exc:
            return {"target":target_name,"would_rebuild":True,"reason":"corrupt_cache","details":{"action_key":action_key,"error":str(exc)}}
        if cached.get("dyndeps"):
            ok, changed=self._dyndep_check(cached)
            if not ok: return {"target":target_name,"would_rebuild":True,"reason":"dyndep_changed","details":{"action_key":action_key,"changed_dyndeps":changed,"dyndeps":cached.get("dyndeps")}}
        if not self._outputs_on_disk_ok(target, out_map):
            # distinguish missing vs tampered
            missing=[r for r in target.outputs if not (self.sandbox.target_output_dir(target_name)/r).is_file()]
            if missing: return {"target":target_name,"would_rebuild":True,"reason":"missing_output","details":{"action_key":action_key,"missing_outputs":missing}}
            return {"target":target_name,"would_rebuild":True,"reason":"output_tampered","details":{"action_key":action_key,"outputs":out_map}}
        # fingerprint compare (should match if key matches, but check for reporting)
        return {"target":target_name,"would_rebuild":False,"reason":"cache_hit","details":{"action_key":action_key,"outputs":out_map,"fingerprint":details,"dyndeps":cached.get("dyndeps",{})}}

    def plan_affected(self, changed_files: list[str]) -> list[str]:
        if self.graph is None: raise ForgeError("No manifest loaded")
        changed={str(c).replace("\\","/") for c in changed_files}
        affected=set()
        # precompute dyndeps per target from cached records
        dyn_by_target={}
        for rec in self.cas.all_actions().values():
            if rec.get("dyndeps") and rec.get("target"): dyn_by_target[rec["target"]]=set(rec["dyndeps"].keys())
        for name, t in self.targets.items():
            hit=False
            # resolved sources
            try:
                rels={str(p.relative_to(self.workspace_dir)).replace("\\","/") for p in resolve_sources(self.workspace_dir, t.sources)}
            except Exception: rels=set()
            if changed & rels: hit=True
            if not hit:
                for pat in t.sources:
                    if any(fnmatch.fnmatch(c, pat) for c in changed): hit=True; break
            if not hit and (changed & dyn_by_target.get(name,set())): hit=True
            if hit:
                affected.add(name); affected.update(self.graph.transitive_dependents(name))
        order=self.graph.subgraph(list(self.targets.keys()))
        return [n for n in order if n in affected]

    def build_affected(self, changed_files, workers=1, keep_going=False, push_remote=False, profile=None):
        affected=self.plan_affected(changed_files)
        if not affected: return BuildResult(ok=True)
        return self._build(affected, workers=workers, keep_going=keep_going, push_remote=push_remote, profile=profile)

    def sync_remote(self, direction: str = "both") -> dict[str, Any]:
        if self.remote_cache is None: raise ForgeError("No remote cache configured")
        if direction not in ("push","pull","both"): raise ForgeError(f"Invalid sync direction: {direction}")
        result={"direction":direction,"pushed_actions":0,"pushed_blobs":0,"pulled_actions":0,"pulled_blobs":0,"errors":[]}
        if direction in ("push","both"):
            try:
                for key, rec in self.cas.all_actions().items():
                    try:
                        for dig in (rec.get("outputs") or {}).values():
                            try: data=self.cas.get_blob(dig)
                            except Exception as e: result["errors"].append(str(e)); continue
                            self.remote_cache.put_blob(dig, data); result["pushed_blobs"]+=1
                        self.remote_cache.put_action(key, rec); result["pushed_actions"]+=1
                    except Exception as e: result["errors"].append(str(e))
            except Exception as e: result["errors"].append(str(e))
        if direction in ("pull","both"):
            try:
                for key in self.remote_cache.list_action_keys():
                    try:
                        rec=self.remote_cache.get_action(key)
                        if not rec: continue
                        for dig in (rec.get("outputs") or {}).values():
                            data=self.remote_cache.get_blob(dig); self.cas.put_blob(data); result["pulled_blobs"]+=1
                        self.cas.put_action(key, rec); result["pulled_actions"]+=1
                    except Exception as e: result["errors"].append(str(e))
                self.cas.flush()
            except Exception as e: result["errors"].append(str(e))
        return result

    def _lock_entry(self, name, profile=None):
        target=self.effective_target(name, profile)
        dep_digests=self._dep_digests_from_cache(name, profile)
        action_key, details=compute_action_key(target, self.workspace_dir, dep_output_digests=dep_digests)
        rec=self._prior_record(name)
        outputs=dict(rec["outputs"]) if rec and rec.get("outputs") else {}
        # if rec action_key matches computed, use it; else computed
        return {"action":target.action,"toolchain":target.toolchain,"action_key":action_key,"outputs":outputs,"output_digests":outputs,"env":dict(target.env),"deps":list(target.deps),"params":dict(target.params),"sources":details.get("sources",{})}
    def write_lockfile(self, targets=None, profile=None) -> Path:
        if self.graph is None: raise ForgeError("No manifest loaded")
        self._profile_spec(profile); order=self.graph.subgraph(targets)
        entries={name:self._lock_entry(name, profile) for name in order}
        self.lockfile.write(entries); return self.lock_path
    def verify_lockfile(self, targets=None, profile=None) -> dict[str, Any]:
        if self.graph is None: raise ForgeError("No manifest loaded")
        self._profile_spec(profile); order=self.graph.subgraph(targets)
        current={name:self._lock_entry(name, profile) for name in order}
        return self.lockfile.verify(current, has_blob=self.cas.has_blob)
    def gc(self) -> dict[str, int]:
        keep=set(self._last_session_digests)
        try: keep.update(self.lockfile.pinned_digests())
        except Exception: pass
        return self.cas.gc(keep_digests=keep)
    def clean(self):
        if self.build_dir.exists(): shutil.rmtree(self.build_dir)
    def stats(self) -> dict[str, Any]:
        with self._stats_lock: out=dict(self._stats)
        out["cas"]=self.cas.stats(); out["targets_loaded"]=len(self.targets); return out
