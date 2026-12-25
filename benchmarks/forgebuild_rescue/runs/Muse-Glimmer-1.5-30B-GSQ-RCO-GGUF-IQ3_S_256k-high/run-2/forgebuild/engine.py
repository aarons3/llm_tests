"""Top-level BuildEngine facade."""
from __future__ import annotations

import fnmatch
import shutil
import threading
import time
from pathlib import Path
from typing import Any

from .cas import LocalCAS
from .errors import CacheError, ExecutionError, ForgeError, ManifestError, RemoteCacheError
from .executor import DAGExecutor
from .graph import BuildGraph
from .hasher import compute_action_key, resolve_sources, sha256_file
from .lockfile import LockfileManager
from .manifest import load_manifest_data, parse_manifest, validate_profiles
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
        self.profiles: dict[str, dict[str, Any]] = {}
        self.graph: BuildGraph | None = None
        self._stats_lock = threading.Lock()
        self._warn_lock = threading.Lock()
        if manifest is not None:
            self.load_manifest(manifest)
        elif (self.workspace_dir / "forge.json").is_file():
            self.load_manifest(self.workspace_dir / "forge.json")
        self._stats: dict[str, int] = {
            "builds": 0, "cache_hits": 0, "remote_hits": 0, "cache_misses": 0,
            "remote_errors": 0, "targets_built": 0, "targets_failed": 0,
        }
        self._last_session_digests: set[str] = set()

    # ---- manifest / profiles ----
    def load_manifest(self, manifest) -> None:
        if isinstance(manifest, dict):
            self.profiles = validate_profiles(manifest.get("profiles"))
            self.targets = parse_manifest(manifest)
        else:
            data = load_manifest_data(Path(manifest))
            self.profiles = validate_profiles(data.get("profiles"))
            self.targets = parse_manifest(data)
        self.graph = BuildGraph(self.targets)

    def register_action(self, name: str, handler: ActionHandler) -> None:
        self.sandbox.register_action(name, handler)

    def output_path(self, target_name: str, rel_output: str | None = None) -> Path:
        t = self.targets[target_name]
        rel = rel_output if rel_output is not None else t.outputs[0]
        return self.sandbox.target_output_dir(target_name) / rel

    def _resolve_profile(self, profile: str | None) -> dict[str, Any] | None:
        if profile is None:
            return None
        if profile not in self.profiles:
            raise ManifestError(f"Unknown profile: {profile}")
        return self.profiles[profile]

    def _effective_target(self, name: str, profile_spec: dict[str, Any] | None) -> Target:
        base = self.targets[name]
        if not profile_spec:
            return base
        env = dict(profile_spec.get("env") or {})
        env.update(base.env)  # target overrides profile
        toolchain = base.toolchain
        if base.toolchain == "default" and profile_spec.get("toolchain"):
            toolchain = str(profile_spec["toolchain"])
        return Target(name=base.name, action=base.action, sources=list(base.sources),
                      deps=list(base.deps), outputs=list(base.outputs), env=env,
                      params=dict(base.params), toolchain=toolchain)

    def _effective_targets(self, profile_spec) -> dict[str, Target]:
        return {n: self._effective_target(n, profile_spec) for n in self.targets}

    # ---- helpers ----
    def _inc(self, key: str, n: int = 1) -> None:
        with self._stats_lock:
            self._stats[key] = self._stats.get(key, 0) + n

    def _dyn_hashes(self, deps: list[str]) -> dict[str, Any]:
        out: dict[str, Any] = {}
        for rel in sorted(set(deps)):
            p = self.workspace_dir / rel
            out[rel] = sha256_file(p) if p.is_file() else None
        return out

    def _dyndeps_valid(self, effective: Target, record: dict[str, Any] | None) -> tuple[bool, list[str]]:
        """Validate previously recorded dyndeps against current files."""
        # Prefer sidecar, fall back to record.
        side = self.cas.get_dyndeps(effective.name)
        deps: list[str] = []
        hashes: dict[str, Any] = {}
        if side:
            deps = list(side.get("deps") or [])
            hashes = dict(side.get("hashes") or {})
        elif record:
            deps = list(record.get("dyndeps") or [])
            hashes = dict(record.get("dyndep_hashes") or {})
        if not deps:
            return True, []
        bad: list[str] = []
        current = self._dyn_hashes(deps)
        for rel in deps:
            if rel not in hashes or hashes.get(rel) != current.get(rel):
                bad.append(rel)
        return (not bad), bad

    def _output_tampered(self, effective: Target, out_map: dict[str, str]) -> bool:
        for rel, digest in out_map.items():
            p = self.sandbox.target_output_dir(effective.name) / rel
            if not p.is_file():
                return True
            try:
                if sha256_file(p) != digest:
                    return True
            except OSError:
                return True
        return False

    def _classify(self, effective: Target, details: dict[str, Any], prev: dict[str, Any] | None) -> str:
        if prev is None:
            return "no_cache_entry"
        fp = prev.get("fingerprint") or {}
        if not fp:
            # Legacy record: fall back to field comparison.
            if prev.get("action") != effective.action:
                return "action_changed"
            if prev.get("toolchain") != effective.toolchain:
                return "toolchain_changed"
            return "no_cache_entry"
        if fp.get("action") != effective.action:
            return "action_changed"
        if fp.get("toolchain") != effective.toolchain:
            return "toolchain_changed"
        if fp.get("env") != dict(sorted(effective.env.items())):
            return "env_changed"
        if fp.get("params") != dict(effective.params):
            return "params_changed"
        if fp.get("sources") != details.get("sources"):
            return "source_changed"
        if fp.get("dep_digests") != details.get("dep_digests"):
            return "dep_changed"
        if fp.get("outputs") != list(effective.outputs):
            return "action_changed"
        # Dyndeps are checked separately; if fingerprint matches but dyndeps
        # changed, caller sets source_changed.
        return "no_cache_entry"

    def _make_record(self, effective: Target, action_key: str, details: dict[str, Any], out_digests: dict[str, str], dyndeps: list[str], dyn_hashes: dict[str, Any]) -> dict[str, Any]:
        return {
            "target": effective.name, "action_key": action_key, "toolchain": effective.toolchain,
            "action": effective.action, "env": dict(sorted(effective.env.items())),
            "params": dict(effective.params), "outputs": out_digests,
            "dyndeps": sorted(dyndeps), "dyndep_hashes": dict(dyn_hashes),
            "fingerprint": {
                "sources": details.get("sources", {}), "dep_digests": details.get("dep_digests", {}),
                "env": dict(sorted(effective.env.items())), "toolchain": effective.toolchain,
                "action": effective.action, "params": dict(effective.params), "outputs": list(effective.outputs),
            },
            "seq": time.time_ns(),
        }

    def _dep_digests_from_records(self, effective: Target) -> dict[str, dict[str, str]]:
        out: dict[str, dict[str, str]] = {}
        for d in effective.deps:
            rec = self.cas.latest_record_for_target(d)
            if rec and isinstance(rec.get("outputs"), dict):
                out[d] = dict(rec["outputs"])
        return out

    # ---- build ----
    def build(self, targets=None, workers: int = 1, keep_going: bool = False, push_remote: bool = False, profile: str | None = None) -> BuildResult:
        if self.graph is None:
            raise ForgeError("No manifest loaded")
        profile_spec = self._resolve_profile(profile)
        order = self.graph.subgraph(targets)
        return self._build(order, workers, keep_going, push_remote, profile_spec, restricted=False)

    def _build(self, order, workers, keep_going, push_remote, profile_spec, restricted: bool) -> BuildResult:
        t0 = time.perf_counter()
        self._inc("builds")
        self._last_session_digests = set()
        eff = self._effective_targets(profile_spec)
        order_set = set(order)
        dep_output_paths: dict[str, dict[str, Path]] = {}
        dep_output_digests: dict[str, dict[str, str]] = {}
        warnings: list[str] = []

        def add_warning(msg: str) -> None:
            with self._warn_lock:
                warnings.append(msg)

        # Pre-resolve external deps in restricted mode.
        if restricted:
            for name in order:
                for d in eff[name].deps:
                    if d in order_set or d in dep_output_digests:
                        continue
                    rec = self.cas.latest_record_for_target(d)
                    if rec and isinstance(rec.get("outputs"), dict):
                        try:
                            blobs = {r: self.cas.get_blob(dig) for r, dig in rec["outputs"].items() if r in eff[d].outputs}
                            if len(blobs) == len(eff[d].outputs):
                                dep_output_paths[d] = self.sandbox.materialize_from_bytes(eff[d], blobs)
                                dep_output_digests[d] = dict(rec["outputs"])
                        except CacheError:
                            pass

        def run_one(name: str) -> TargetOutcome:
            st = time.perf_counter()
            target = eff[name]
            d_digests = {d: dep_output_digests.get(d, {}) for d in target.deps}
            d_paths = {d: dep_output_paths.get(d, {}) for d in target.deps}
            action_key, details = compute_action_key(target, self.workspace_dir, dep_output_digests=d_digests, all_targets=self.targets)
            missing_static = bool(details.get("missing_sources"))
            prev_record = self.cas.latest_record_for_target(name)

            # --- local cache ---
            corrupt_flag = False
            dyn_invalid = False
            if not missing_static:
                cached = self.cas.get_action(action_key)
                if cached is not None:
                    out_map = cached.get("outputs", {}) if isinstance(cached, dict) else {}
                    ok_outputs = isinstance(out_map, dict) and all(r in out_map for r in target.outputs)
                    if ok_outputs:
                        valid, bad_dyn = self._dyndeps_valid(target, cached)
                        if not valid:
                            dyn_invalid = True  # fall through to execution (dyndep changed)
                        else:
                            try:
                                blobs = {r: self.cas.get_blob(out_map[r]) for r in target.outputs}
                            except CacheError as exc:
                                corrupt_flag = True
                                add_warning(f"Corrupt/missing local cache blob for {name}: {exc}")
                                try: self.cas.delete_action(action_key)
                                except Exception: pass
                                blobs = None  # fall through
                            if blobs is not None:
                                tampered = self._output_tampered(target, out_map)
                                produced = self.sandbox.materialize_from_bytes(target, blobs)
                                dep_output_paths[name] = produced
                                dep_output_digests[name] = dict(out_map)
                                self._last_session_digests.update(out_map.values())
                                self._inc("cache_hits")
                                # Preserve dyndeps from cached record.
                                if cached.get("dyndeps") or cached.get("dyndep_hashes"):
                                    self.cas.put_dyndeps(name, list(cached.get("dyndeps") or []), dict(cached.get("dyndep_hashes") or {}))
                                return TargetOutcome(name=name, status=TargetStatus.CACHE_HIT, action_key=action_key,
                                    output_digests=dict(out_map), duration_ms=(time.perf_counter() - st) * 1000.0,
                                    reason="missing_output" if tampered else "cache_hit")
                    # else fall through (bad record shape)
            # --- remote cache ---
            if self.remote_cache is not None and not missing_static and not dyn_invalid:
                try:
                    remote_rec = self.remote_cache.get_action(action_key)
                except (RemoteCacheError, OSError) as exc:
                    self._inc("remote_errors"); add_warning(f"Remote cache unavailable for {name}: {exc}")
                    remote_rec = None
                if remote_rec is not None:
                    # Remote record may carry stale dyndeps for this key.
                    rvalid, _rbad = self._dyndeps_valid(target, remote_rec)
                    if not rvalid:
                        remote_rec = None
                    out_map = remote_rec.get("outputs", {}) if isinstance(remote_rec, dict) else {} if remote_rec else {}
                    if remote_rec is None:
                        out_map = {}
                    if isinstance(out_map, dict) and all(r in out_map for r in target.outputs):
                        try:
                            blobs = {r: self.remote_cache.get_blob(out_map[r]) for r in target.outputs}
                        except (RemoteCacheError, OSError, CacheError) as exc:
                            self._inc("remote_errors"); add_warning(f"Remote blob failed for {name}: {exc}")
                            blobs = None
                        if blobs is not None:
                            try:
                                for b in blobs.values(): self.cas.put_blob(b)
                                self.cas.put_action(action_key, remote_rec)
                            except CacheError as exc:
                                self._inc("remote_errors"); add_warning(f"Local CAS store failed for {name}: {exc}")
                                blobs = None
                            if blobs is not None:
                                produced = self.sandbox.materialize_from_bytes(target, blobs)
                                dep_output_paths[name] = produced
                                dep_output_digests[name] = dict(out_map)
                                self._last_session_digests.update(out_map.values())
                                self._inc("remote_hits")
                                if remote_rec.get("dyndeps") or remote_rec.get("dyndep_hashes"):
                                    self.cas.put_dyndeps(name, list(remote_rec.get("dyndeps") or []), dict(remote_rec.get("dyndep_hashes") or {}))
                                return TargetOutcome(name=name, status=TargetStatus.REMOTE_HIT, action_key=action_key,
                                    output_digests=dict(out_map), duration_ms=(time.perf_counter() - st) * 1000.0, reason="remote_hit")
            # --- execute ---
            self._inc("cache_misses")
            src_files = resolve_sources(self.workspace_dir, target.sources)
            try:
                produced = self.sandbox.run(target, src_files, d_paths)
            except ExecutionError as exc:
                self._inc("targets_failed")
                return TargetOutcome(name=name, status=TargetStatus.FAILED, action_key=action_key,
                    duration_ms=(time.perf_counter() - st) * 1000.0, error=str(exc), reason="execution_failed")
            dyn_valid_before, _bad_before = self._dyndeps_valid(target, prev_record) if prev_record else (True, [])
            discovered = self.sandbox.last_discovered_deps()
            dyn_hashes = self._dyn_hashes(discovered)
            out_digests = {rel: self.cas.put_file(p) for rel, p in produced.items()}
            record = self._make_record(target, action_key, details, out_digests, discovered, dyn_hashes)
            self.cas.put_action(action_key, record)
            self.cas.put_dyndeps(name, discovered, dyn_hashes)
            if push_remote and self.remote_cache is not None:
                try:
                    # Blobs first, verified, then action.
                    for rel, dig in out_digests.items():
                        data = produced[rel].read_bytes()
                        self.remote_cache.put_blob(dig, data)
                        self.remote_cache.get_blob(dig)  # verify round-trip
                    self.remote_cache.put_action(action_key, record)
                except (RemoteCacheError, OSError, CacheError) as exc:
                    self._inc("remote_errors"); add_warning(f"Remote push failed for {name}: {exc}")
            dep_output_paths[name] = produced
            dep_output_digests[name] = out_digests
            self._last_session_digests.update(out_digests.values())
            self._inc("targets_built")
            if corrupt_flag:
                reason = "corrupt_cache"
            elif dyn_invalid or (prev_record is not None and not dyn_valid_before):
                reason = "source_changed"
            else:
                reason = self._classify(target, details, prev_record)
            return TargetOutcome(name=name, status=TargetStatus.BUILT, action_key=action_key,
                output_digests=out_digests, duration_ms=(time.perf_counter() - st) * 1000.0, reason=reason)

        try:
            outcomes = self.executor.execute(self.graph, order, run_one, workers=workers, keep_going=keep_going)
        finally:
            try: self.cas.flush()
            except Exception: pass
        ok = all(o.status in (TargetStatus.BUILT, TargetStatus.CACHE_HIT, TargetStatus.REMOTE_HIT) for o in outcomes.values()) and len(outcomes) == len(order)
        return BuildResult(ok=ok, outcomes=outcomes, reasons={k: v.reason for k, v in outcomes.items()},
                           warnings=warnings, duration_ms=(time.perf_counter() - t0) * 1000.0)

    # ---- explain ----
    def explain(self, target_name: str, profile: str | None = None) -> dict[str, Any]:
        if self.graph is None or target_name not in self.targets:
            raise ForgeError(f"Unknown target: {target_name}")
        profile_spec = self._resolve_profile(profile)
        eff = self._effective_target(target_name, profile_spec)
        dep_digests = self._dep_digests_from_records(eff)
        action_key, details = compute_action_key(eff, self.workspace_dir, dep_output_digests=dep_digests, all_targets=self.targets)
        details_out: dict[str, Any] = {"action_key": action_key, "sources": details.get("sources", {}), "deps": list(eff.deps), "env": dict(eff.env), "toolchain": eff.toolchain}
        # Exact-key record first (correct when multiple profiles/records exist).
        by_key = self.cas.get_action(action_key)
        if by_key is not None and isinstance(by_key.get("outputs"), dict) and all(r in by_key["outputs"] for r in eff.outputs):
            out_map = by_key["outputs"]
            tampered = self._output_tampered(eff, out_map)
            if tampered:
                missing = [r for r in eff.outputs if not (self.sandbox.target_output_dir(target_name) / r).is_file()]
                reason = "missing_output" if missing else "corrupt_cache"
                return {"target": target_name, "would_rebuild": True, "reason": reason, "details": {**details_out, "missing_outputs": missing}, "action_key": action_key}
            try:
                for r in eff.outputs: self.cas.get_blob(out_map[r])
            except CacheError:
                return {"target": target_name, "would_rebuild": True, "reason": "corrupt_cache", "details": details_out, "action_key": action_key}
            valid_dyn, bad_dyn = self._dyndeps_valid(eff, by_key)
            if not valid_dyn:
                return {"target": target_name, "would_rebuild": True, "reason": "source_changed", "details": {**details_out, "changed_dyndeps": bad_dyn}, "action_key": action_key}
            return {"target": target_name, "would_rebuild": False, "reason": "cache_hit", "details": details_out, "action_key": action_key}
        prev = self.cas.latest_record_for_target(target_name)
        if prev is None:
            return {"target": target_name, "would_rebuild": True, "reason": "no_cache_entry", "details": details_out, "action_key": action_key}
        reason = self._classify(eff, details, prev)
        if reason == "no_cache_entry" and prev.get("action_key") == action_key:
            return {"target": target_name, "would_rebuild": False, "reason": "cache_hit", "details": details_out, "action_key": action_key}
        if reason == "no_cache_entry":
            # Key differs but fingerprint fields matched (e.g. dep digests unknown)
            return {"target": target_name, "would_rebuild": True, "reason": "dep_changed", "details": details_out, "action_key": action_key}
        # Build structured diff details.
        fp = prev.get("fingerprint") or {}
        changed: dict[str, Any] = {}
        if fp.get("sources") != details.get("sources"):
            changed["sources"] = {"before": fp.get("sources", {}), "after": details.get("sources", {})}
        if fp.get("env") != dict(sorted(eff.env.items())):
            changed["env"] = {"before": fp.get("env", {}), "after": dict(sorted(eff.env.items()))}
        if fp.get("toolchain") != eff.toolchain:
            changed["toolchain"] = {"before": fp.get("toolchain"), "after": eff.toolchain}
        if fp.get("action") != eff.action:
            changed["action"] = {"before": fp.get("action"), "after": eff.action}
        if fp.get("dep_digests") != details.get("dep_digests"):
            changed["deps"] = {"before": fp.get("dep_digests", {}), "after": details.get("dep_digests", {})}
        return {"target": target_name, "would_rebuild": True, "reason": reason,
                "details": {**details_out, "changed": changed}, "action_key": action_key}

    # ---- plan / affected ----
    def _pattern_matches(self, pattern: str, changed: str) -> bool:
        if pattern == changed:
            return True
        if "*" in pattern or "?" in pattern or "[" in pattern:
            if fnmatch.fnmatchcase(changed, pattern):
                return True
            # Also support ** glob via fnmatch (fnmatch treats ** like *)
            return False
        return False

    def plan_affected(self, changed_files: list[str]) -> list[str]:
        if self.graph is None:
            raise ForgeError("No manifest loaded")
        changed = [str(c).replace("\\", "/").lstrip("./") for c in changed_files]
        direct: set[str] = set()
        for name, t in self.targets.items():
            hit = False
            for pat in t.sources:
                norm_pat = pat.replace("\\", "/")
                if any(self._pattern_matches(norm_pat, c) for c in changed):
                    hit = True; break
            if not hit:
                side = self.cas.get_dyndeps(name)
                dyn: list[str] = list(side.get("deps") or []) if side else []
                if not dyn:
                    rec = self.cas.latest_record_for_target(name)
                    if rec:
                        dyn = list(rec.get("dyndeps") or [])
                if any(d.replace("\\", "/") in changed for d in dyn):
                    hit = True
            if hit:
                direct.add(name)
        affected: set[str] = set(direct)
        for d in direct:
            affected.update(self.graph.transitive_dependents(d))
        return self.graph.topo_subset(affected)

    def build_affected(self, changed_files, workers: int = 1, keep_going: bool = False, push_remote: bool = False, profile: str | None = None) -> BuildResult:
        affected = self.plan_affected(changed_files)
        if not affected:
            return BuildResult(ok=True)
        profile_spec = self._resolve_profile(profile)
        # If any external dep lacks a cached record, fall back to full subgraph.
        order_set = set(affected)
        need_full = False
        for name in affected:
            for d in self.targets[name].deps:
                if d not in order_set and self.cas.latest_record_for_target(d) is None:
                    need_full = True
        if need_full:
            return self.build(targets=affected, workers=workers, keep_going=keep_going, push_remote=push_remote, profile=profile)
        return self._build(affected, workers, keep_going, push_remote, profile_spec, restricted=True)

    # ---- remote sync ----
    def sync_remote(self, direction: str = "both") -> dict[str, Any]:
        if self.remote_cache is None:
            raise ForgeError("No remote cache configured")
        if direction not in ("push", "pull", "both"):
            raise ForgeError(f"Invalid sync direction: {direction}")
        result: dict[str, Any] = {"direction": direction, "pushed_actions": 0, "pushed_blobs": 0, "pulled_actions": 0, "pulled_blobs": 0, "errors": []}
        if direction in ("push", "both"):
            try:
                for key, rec in list(self.cas.all_actions().items()):
                    outs = rec.get("outputs", {}) if isinstance(rec, dict) else {}
                    if not isinstance(outs, dict):
                        result["errors"].append(f"Invalid local record {key}"); continue
                    ok = True
                    for dig in outs.values():
                        try:
                            data = self.cas.get_blob(dig)
                            self.remote_cache.put_blob(dig, data)
                            self.remote_cache.get_blob(dig)  # verify
                            result["pushed_blobs"] += 1
                        except Exception as exc:
                            ok = False; result["errors"].append(f"Push blob {dig} ({key}): {exc}")
                    if ok:
                        try:
                            self.remote_cache.put_action(key, rec)
                            result["pushed_actions"] += 1
                        except Exception as exc:
                            result["errors"].append(f"Push action {key}: {exc}")
            except Exception as exc:
                result["errors"].append(f"Push failed: {exc}")
        if direction in ("pull", "both"):
            try:
                keys = self.remote_cache.list_action_keys()
            except Exception as exc:
                result["errors"].append(f"Pull list failed: {exc}"); keys = []
            for key in keys:
                try:
                    rec = self.remote_cache.get_action(key)
                    if rec is None: continue
                    outs = rec.get("outputs", {}) if isinstance(rec, dict) else {}
                    if not isinstance(outs, dict): raise RemoteCacheError(f"Invalid remote record {key}")
                    blobs: dict[str, bytes] = {}
                    for r, dig in outs.items():
                        blobs[r] = self.remote_cache.get_blob(dig)  # verified
                    for b in blobs.values(): self.cas.put_blob(b)
                    self.cas.put_action(key, rec)
                    result["pulled_actions"] += 1; result["pulled_blobs"] += len(blobs)
                    if rec.get("dyndeps") or rec.get("dyndep_hashes"):
                        tname = rec.get("target")
                        if tname:
                            self.cas.put_dyndeps(tname, list(rec.get("dyndeps") or []), dict(rec.get("dyndep_hashes") or {}))
                except Exception as exc:
                    result["errors"].append(f"Pull {key}: {exc}")
        try: self.cas.flush()
        except Exception: pass
        return result

    # ---- lockfile ----
    def _lock_entry(self, name: str, eff: Target) -> dict[str, Any]:
        dep_digests = self._dep_digests_from_records(eff)
        action_key, _details = compute_action_key(eff, self.workspace_dir, dep_output_digests=dep_digests, all_targets=self.targets)
        rec = self.cas.get_action(action_key)
        if not (rec and isinstance(rec.get("outputs"), dict)):
            rec = self.cas.latest_record_for_target(name)
        outputs = dict(rec["outputs"]) if rec and isinstance(rec.get("outputs"), dict) else {}
        return {"action": eff.action, "toolchain": eff.toolchain, "deps": list(eff.deps),
                "env": dict(sorted(eff.env.items())), "params": dict(eff.params),
                "action_key": action_key, "outputs": outputs}

    def write_lockfile(self, targets=None, profile: str | None = None) -> Path:
        if self.graph is None:
            raise ForgeError("No manifest loaded")
        profile_spec = self._resolve_profile(profile)
        order = self.graph.subgraph(targets)
        eff = self._effective_targets(profile_spec)
        entries = {name: self._lock_entry(name, eff[name]) for name in order}
        self.lockfile.write(entries, profile=profile)
        return self.lock_path

    def verify_lockfile(self, targets=None, profile: str | None = None) -> dict[str, Any]:
        if self.graph is None:
            raise ForgeError("No manifest loaded")
        profile_spec = self._resolve_profile(profile)
        order = self.graph.subgraph(targets)
        eff = self._effective_targets(profile_spec)
        current = {name: self._lock_entry(name, eff[name]) for name in order}
        return self.lockfile.verify(current, has_blob=self.cas.has_blob)

    def gc(self) -> dict[str, int]:
        keep = set(self._last_session_digests)
        keep.update(self.lockfile.pinned_digests())
        return self.cas.gc(keep_digests=keep)

    def clean(self) -> None:
        if self.build_dir.exists():
            shutil.rmtree(self.build_dir)

    def stats(self) -> dict[str, Any]:
        # Read-only: never mutate counters or files.
        out = dict(self._stats)
        out["cas"] = self.cas.stats()
        out["targets_loaded"] = len(self.targets)
        return out
