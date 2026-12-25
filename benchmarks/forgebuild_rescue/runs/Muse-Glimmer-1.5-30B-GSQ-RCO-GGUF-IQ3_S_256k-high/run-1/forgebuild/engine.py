"""Top-level BuildEngine facade."""

from __future__ import annotations

import fnmatch
import shutil
import threading
import time
from dataclasses import replace
from pathlib import Path
from typing import Any

from .cas import LocalCAS
from .errors import CacheError, ExecutionError, ForgeError, ManifestError, RemoteCacheError
from .executor import DAGExecutor
from .graph import BuildGraph
from .hasher import compute_action_key, resolve_sources, sha256_file
from .lockfile import LockfileManager
from .manifest import load_manifest_file_with_profiles, parse_manifest_data
from .models import BuildResult, Target, TargetOutcome, TargetStatus
from .remote_cache import RemoteCache
from .sandbox import ActionHandler, SandboxRunner

_MISSING = "MISSING"


class BuildEngine:
    def __init__(
        self,
        workspace_dir: str | Path,
        manifest: dict[str, Any] | str | Path | None = None,
        cache_dir: str | Path | None = None,
        build_dir: str | Path | None = None,
        remote_cache: RemoteCache | None = None,
        custom_actions: dict[str, ActionHandler] | None = None,
    ) -> None:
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
        if manifest is not None:
            self.load_manifest(manifest)
        elif (self.workspace_dir / "forge.json").is_file():
            self.load_manifest(self.workspace_dir / "forge.json")
        self._stats: dict[str, int] = {
            "builds": 0, "cache_hits": 0, "remote_hits": 0, "cache_misses": 0,
            "remote_errors": 0, "targets_built": 0, "targets_failed": 0,
        }
        self._stats_lock = threading.Lock()
        self._last_session_digests: set[str] = set()

    # ---- manifest / profiles ----
    def load_manifest(self, manifest: dict[str, Any] | str | Path) -> None:
        if isinstance(manifest, dict):
            self.targets, self.profiles = parse_manifest_data(manifest)
        else:
            self.targets, self.profiles = load_manifest_file_with_profiles(Path(manifest))
        self.graph = BuildGraph(self.targets)

    def register_action(self, name: str, handler: ActionHandler) -> None:
        self.sandbox.register_action(name, handler)

    def output_path(self, target_name: str, rel_output: str | None = None) -> Path:
        t = self.targets[target_name]
        rel = rel_output if rel_output is not None else t.outputs[0]
        return self.sandbox.target_output_dir(target_name) / rel

    def _effective_target(self, name: str, profile: str | None = None) -> Target:
        base = self.targets[name]
        if profile is None:
            return replace(base, sources=list(base.sources), deps=list(base.deps),
                           outputs=list(base.outputs), env=dict(base.env), params=dict(base.params))
        if profile not in self.profiles:
            raise ManifestError(f"Unknown profile: {profile}")
        spec = self.profiles[profile]
        env = dict(spec.get("env") or {})
        env.update(base.env)  # target-declared keys win
        toolchain = base.toolchain
        if base.toolchain == "default" and spec.get("toolchain"):
            toolchain = str(spec["toolchain"])
        return replace(base, sources=list(base.sources), deps=list(base.deps),
                       outputs=list(base.outputs), env=env, params=dict(base.params),
                       toolchain=toolchain)

    def _require_graph(self) -> BuildGraph:
        if self.graph is None:
            raise ForgeError("No manifest loaded")
        return self.graph

    # ---- helpers ----
    def _bump(self, key: str, n: int = 1) -> None:
        with self._stats_lock:
            self._stats[key] = self._stats.get(key, 0) + n

    def _dyndep_hashes_for(self, prev_record: dict[str, Any] | None) -> dict[str, str]:
        hashes: dict[str, str] = {}
        if not prev_record:
            return hashes
        dyn = prev_record.get("dynamic_deps") or {}
        if isinstance(dyn, dict):
            for rel in dyn:
                p = self.workspace_dir / rel
                hashes[rel] = sha256_file(p) if p.is_file() else _MISSING
        return hashes

    def _hash_dyndeps(self, discovered: list[str]) -> dict[str, str]:
        out: dict[str, str] = {}
        for rel in discovered:
            p = self.workspace_dir / rel
            out[rel] = sha256_file(p) if p.is_file() else _MISSING
        return out

    def _fingerprint(self, eff: Target, dep_digests: dict[str, dict[str, str]],
                     prev_record: dict[str, Any] | None) -> tuple[str, dict[str, Any]]:
        return compute_action_key(
            eff, self.workspace_dir,
            dep_output_digests=dep_digests,
            dynamic_dep_hashes=self._dyndep_hashes_for(prev_record),
        )

    def _diagnose(self, eff: Target, details: dict[str, Any], prev_record: dict[str, Any] | None) -> tuple[str, dict[str, Any]]:
        """Why would this target miss the cache, given a previous record?"""
        if prev_record is None:
            return "no_cache_entry", {}
        old_fp = prev_record.get("fingerprint")
        if not isinstance(old_fp, dict):
            return "cache_miss", {"target": eff.name}
        changed: dict[str, Any] = {}
        if old_fp.get("dep_digests") != details.get("dep_digests"):
            changed["deps"] = sorted(set(details.get("dep_digests", {})) | set(old_fp.get("dep_digests", {})))
            return "dep_changed", {"changed_fields": ["dep_digests"], "details": changed}
        if old_fp.get("dynamic_deps") != details.get("dynamic_deps"):
            changed["dynamic_deps"] = sorted(set(details.get("dynamic_deps", {})) | set(old_fp.get("dynamic_deps", {})))
            return "dyndep_changed", {"changed_fields": ["dynamic_deps"], "details": changed}
        if old_fp.get("sources") != details.get("sources"):
            old_s, new_s = old_fp.get("sources") or {}, details.get("sources") or {}
            changed["sources"] = sorted(set(old_s) | set(new_s))
            return "source_changed", {"changed_fields": ["sources"], "details": changed}
        if old_fp.get("env") != details.get("env"):
            changed["env"] = sorted(set(details.get("env", {})) | set(old_fp.get("env", {})))
            return "env_changed", {"changed_fields": ["env"], "details": changed}
        if old_fp.get("toolchain") != details.get("toolchain"):
            return "toolchain_changed", {"changed_fields": ["toolchain"],
                                         "details": {"from": old_fp.get("toolchain"), "to": details.get("toolchain")}}
        if old_fp.get("action") != details.get("action"):
            return "action_changed", {"changed_fields": ["action"]}
        if old_fp.get("params") != details.get("params"):
            return "params_changed", {"changed_fields": ["params"]}
        if old_fp.get("outputs") != details.get("outputs"):
            return "outputs_changed", {"changed_fields": ["outputs"]}
        return "cache_miss", {"changed_fields": []}

    def _disk_output_state(self, eff: Target, out_map: dict[str, str]) -> str:
        """'ok' | 'missing' | 'tampered' for materialized outputs on disk."""
        out_dir = self.sandbox.target_output_dir(eff.name)
        if not out_dir.exists():
            return "ok"  # nothing materialized yet; cache hit will restore
        for rel, dig in out_map.items():
            p = out_dir / rel
            if not p.is_file():
                return "missing"
            try:
                if sha256_file(p) != dig:
                    return "tampered"
            except OSError:
                return "tampered"
        return "ok"

    def _verify_local_blobs(self, out_map: dict[str, str], outputs: list[str]) -> dict[str, bytes] | None:
        if any(r not in out_map for r in outputs):
            return None
        blobs: dict[str, bytes] = {}
        try:
            for r in outputs:
                blobs[r] = self.cas.get_blob(out_map[r])  # verifies SHA-256
        except CacheError:
            return None
        return blobs

    def _find_remote_by_target(self, eff: Target, dep_digests: dict[str, dict[str, str]]) -> dict[str, Any] | None:
        """Find a remote record for `eff.name` whose stored key matches the
        key computed from *current* dynamic-dep contents.  This lets fresh
        engines hit remote records for dynamic-dep targets (whose keys embed
        discovered deps) without importing stale results."""
        if self.remote_cache is None:
            return None
        try:
            keys = self.remote_cache.list_action_keys()
        except (RemoteCacheError, OSError):
            return None
        for key in keys:
            try:
                rec = self.remote_cache.get_action(key)
            except (RemoteCacheError, OSError):
                continue
            if not rec or rec.get("target") != eff.name:
                continue
            dyn = rec.get("dynamic_deps") or {}
            hashes = {rel: (sha256_file(self.workspace_dir / rel)
                            if (self.workspace_dir / rel).is_file() else _MISSING)
                      for rel in dyn} if isinstance(dyn, dict) else {}
            cand_key, _ = compute_action_key(eff, self.workspace_dir,
                                             dep_output_digests=dep_digests,
                                             dynamic_dep_hashes=hashes)
            if cand_key == rec.get("action_key"):
                return rec
        return None

    def _resolve_dep_from_cache(self, dep_name: str) -> tuple[dict[str, Path], dict[str, str]] | None:
        """Materialize a dep's outputs from its latest CAS record (read-only-ish)."""
        rec = self.cas.get_action_by_target(dep_name)
        if not rec:
            return None
        out_map = rec.get("outputs") or {}
        base = self.targets.get(dep_name)
        if not base or any(r not in out_map for r in base.outputs):
            return None
        blobs = self._verify_local_blobs(out_map, base.outputs)
        if blobs is None:
            return None
        produced = self.sandbox.materialize_from_bytes(base, blobs)
        return produced, dict(out_map)

    # ---- core build over an explicit order ----
    def _build_order(self, order: list[str], workers: int, keep_going: bool,
                     push_remote: bool, profile: str | None) -> BuildResult:
        graph = self._require_graph()
        t0 = time.perf_counter()
        self._bump("builds")
        self._last_session_digests = set()
        dep_output_paths: dict[str, dict[str, Path]] = {}
        dep_output_digests: dict[str, dict[str, str]] = {}
        warnings: list[str] = []
        warn_lock = threading.Lock()

        def warn(msg: str) -> None:
            with warn_lock:
                warnings.append(msg)

        def run_one(name: str) -> TargetOutcome:
            st = time.perf_counter()
            eff = self._effective_target(name, profile)
            prev_record = self.cas.get_action_by_target(name)
            # Resolve dep outputs/digests (deps in order are already done;
            # deps outside the order come from CAS).
            d_digests: dict[str, dict[str, str]] = {}
            d_paths: dict[str, dict[str, Path]] = {}
            for d in eff.deps:
                if d in dep_output_digests:
                    d_digests[d] = dep_output_digests[d]
                    d_paths[d] = dep_output_paths.get(d, {})
                else:
                    resolved = self._resolve_dep_from_cache(d)
                    if resolved is None:
                        d_digests[d] = {}
                        d_paths[d] = {}
                    else:
                        d_paths[d], d_digests[d] = resolved
            action_key, details = self._fingerprint(eff, d_digests, prev_record)

            # Local cache (verify blobs; self-heal on corruption).
            cached = self.cas.get_action(action_key)
            if cached is not None:
                out_map = cached.get("outputs") or {}
                blobs = self._verify_local_blobs(out_map, eff.outputs)
                if blobs is not None:
                    state = self._disk_output_state(eff, out_map)
                    produced = self.sandbox.materialize_from_bytes(eff, blobs)
                    dep_output_paths[name] = produced
                    dep_output_digests[name] = dict(out_map)
                    self._last_session_digests.update(out_map.values())
                    self._bump("cache_hits")
                    reason = "missing_output" if state == "missing" else (
                        "output_tampered" if state == "tampered" else "cache_hit")
                    if state != "ok":
                        warn(f"{name}: output {state}; re-materialized from CAS")
                    return TargetOutcome(name=name, status=TargetStatus.CACHE_HIT,
                        action_key=action_key, output_digests=dict(out_map),
                        duration_ms=(time.perf_counter() - st) * 1000.0, reason=reason)
                # Corrupt / missing blob: evict and fall through.
                self.cas.delete_action(action_key)
                warn(f"{name}: corrupt/missing local cache entry; re-executing")
                # Remember for reason below.
                corrupt = True
            else:
                corrupt = False

            # Remote cache.
            if self.remote_cache is not None:
                try:
                    remote_rec = self.remote_cache.get_action(action_key)
                except (RemoteCacheError, OSError) as exc:
                    self._bump("remote_errors")
                    warn(f"{name}: remote lookup failed: {exc}")
                    remote_rec = None
                if remote_rec is not None:
                    try:
                        out_map = remote_rec.get("outputs") or {}
                        if any(r not in out_map for r in eff.outputs):
                            raise RemoteCacheError(f"remote record missing outputs for {name}")
                        blobs = {}
                        for r in eff.outputs:
                            data = self.remote_cache.get_blob(out_map[r])  # verified
                            if self.cas.put_blob(data) != out_map[r]:
                                raise RemoteCacheError("remote blob digest mismatch")
                            blobs[r] = data
                        self.cas.put_action(action_key, dict(remote_rec))
                        produced = self.sandbox.materialize_from_bytes(eff, blobs)
                        dep_output_paths[name] = produced
                        dep_output_digests[name] = dict(out_map)
                        self._last_session_digests.update(out_map.values())
                        self._bump("remote_hits")
                        return TargetOutcome(name=name, status=TargetStatus.REMOTE_HIT,
                            action_key=action_key, output_digests=dict(out_map),
                            duration_ms=(time.perf_counter() - st) * 1000.0, reason="remote_hit")
                    except (RemoteCacheError, OSError, CacheError) as exc:
                        self._bump("remote_errors")
                        warn(f"{name}: remote fetch failed ({exc}); falling back to local execution")

            # Dynamic-dep records are keyed by discovered deps a fresh
            # engine does not yet know; search by target instead.
            if self.remote_cache is not None:
                candidate = self._find_remote_by_target(eff, d_digests)
                if candidate is not None and candidate.get("action_key") != action_key:
                    try:
                        out_map = candidate.get("outputs") or {}
                        if any(r not in out_map for r in eff.outputs):
                            raise RemoteCacheError("remote record missing outputs")
                        blobs = {}
                        for r in eff.outputs:
                            data = self.remote_cache.get_blob(out_map[r])
                            if self.cas.put_blob(data) != out_map[r]:
                                raise RemoteCacheError("remote blob digest mismatch")
                            blobs[r] = data
                        self.cas.put_action(candidate["action_key"], dict(candidate))
                        self.cas.put_action(action_key, dict(candidate))
                        produced = self.sandbox.materialize_from_bytes(eff, blobs)
                        dep_output_paths[name] = produced
                        dep_output_digests[name] = dict(out_map)
                        self._last_session_digests.update(out_map.values())
                        self._bump("remote_hits")
                        return TargetOutcome(name=name, status=TargetStatus.REMOTE_HIT,
                            action_key=action_key, output_digests=dict(out_map),
                            duration_ms=(time.perf_counter() - st) * 1000.0, reason="remote_hit")
                    except (RemoteCacheError, OSError, CacheError) as exc:
                        self._bump("remote_errors")
                        warn(f"{name}: remote by-target fetch failed ({exc}); falling back")
            reason, _diag = self._diagnose(eff, details, prev_record)
            if corrupt:
                reason = "corrupt_cache"
            self._bump("cache_misses")
            src_files = resolve_sources(self.workspace_dir, eff.sources)
            try:
                produced, discovered = self.sandbox.run_discovered(eff, src_files, d_paths)
            except ExecutionError as exc:
                self._bump("targets_failed")
                return TargetOutcome(name=name, status=TargetStatus.FAILED,
                    action_key=action_key, duration_ms=(time.perf_counter() - st) * 1000.0,
                    error=str(exc), reason="execution_failed")
            out_digests = {rel: self.cas.put_file(p) for rel, p in produced.items()}
            # Re-key under the *discovered* dynamic-dep set: the lookup key
            # used the previous run's discovered set, so if discovery changed
            # (e.g. a dep is no longer read), the stored record must be keyed
            # by the new set or the next build would miss forever.
            new_dyn = self._hash_dyndeps(discovered)
            new_key, new_details = compute_action_key(
                eff, self.workspace_dir, dep_output_digests=d_digests,
                dynamic_dep_hashes=new_dyn)
            record = {
                "target": name, "action_key": new_key, "action": eff.action,
                "toolchain": eff.toolchain, "env": dict(eff.env), "params": dict(eff.params),
                "outputs": out_digests,
                "fingerprint": new_details,
                "dynamic_deps": new_dyn,
            }
            self.cas.put_action(new_key, record)
            if push_remote and self.remote_cache is not None:
                self._push_record(new_key, record, produced, warn)
            dep_output_paths[name] = produced
            dep_output_digests[name] = out_digests
            self._last_session_digests.update(out_digests.values())
            self._bump("targets_built")
            return TargetOutcome(name=name, status=TargetStatus.BUILT,
                action_key=new_key, output_digests=out_digests,
                duration_ms=(time.perf_counter() - st) * 1000.0, reason=reason)

        self.cas.begin_batch()
        try:
            outcomes = self.executor.execute(graph, order, run_one, workers=workers, keep_going=keep_going)
        finally:
            self.cas.end_batch()
        ok = all(o.status in (TargetStatus.BUILT, TargetStatus.CACHE_HIT, TargetStatus.REMOTE_HIT)
                 for o in outcomes.values()) and len(outcomes) == len(order)
        return BuildResult(ok=ok, outcomes=outcomes,
            reasons={k: v.reason for k, v in outcomes.items()},
            warnings=warnings, duration_ms=(time.perf_counter() - t0) * 1000.0)

    def _push_record(self, action_key: str, record: dict[str, Any],
                     produced: dict[str, Path], warn) -> None:
        """Push blobs first (verified), then publish the action record."""
        try:
            for rel, dig in record["outputs"].items():
                data = produced[rel].read_bytes()
                self.remote_cache.put_blob(dig, data)  # verifies digest
                # Verify by reading back.
                if self.remote_cache.get_blob(dig) != data:
                    raise RemoteCacheError(f"remote blob verification failed for {dig}")
            self.remote_cache.put_action(action_key, dict(record))
        except (RemoteCacheError, OSError) as exc:
            self._bump("remote_errors")
            warn(f"remote push failed for {action_key}: {exc}")

    def build(self, targets: list[str] | None = None, workers: int = 1,
              keep_going: bool = False, push_remote: bool = False,
              profile: str | None = None) -> BuildResult:
        graph = self._require_graph()
        if profile is not None and profile not in self.profiles:
            raise ManifestError(f"Unknown profile: {profile}")
        return self._build_order(graph.subgraph(targets), workers, keep_going, push_remote, profile)

    # ---- explainability (read-only) ----
    def explain(self, target_name: str, profile: str | None = None) -> dict[str, Any]:
        graph = self._require_graph()
        if target_name not in self.targets:
            raise ForgeError(f"Unknown target: {target_name}")
        if profile is not None and profile not in self.profiles:
            raise ManifestError(f"Unknown profile: {profile}")
        eff = self._effective_target(target_name, profile)
        prev_record = self.cas.get_action_by_target(target_name)
        dep_digests: dict[str, dict[str, str]] = {}
        for d in eff.deps:
            rec = self.cas.get_action_by_target(d)
            dep_digests[d] = dict(rec.get("outputs") or {}) if rec else {}
        action_key, details = self._fingerprint(eff, dep_digests, prev_record)
        base: dict[str, Any] = {"target": target_name, "action_key": action_key,
                                "profile": profile, "details": {}}
        cached = self.cas.get_action(action_key)
        if cached is not None:
            out_map = cached.get("outputs") or {}
            if self._verify_local_blobs(out_map, eff.outputs) is not None:
                state = self._disk_output_state(eff, out_map)
                if state == "missing":
                    base.update({"would_rebuild": False, "reason": "missing_output",
                                 "details": {"output_state": "missing", "restorable": True}})
                elif state == "tampered":
                    base.update({"would_rebuild": False, "reason": "output_tampered",
                                 "details": {"output_state": "tampered", "restorable": True}})
                else:
                    base.update({"would_rebuild": False, "reason": "cache_hit", "details": {}})
                return base
            base.update({"would_rebuild": True, "reason": "corrupt_cache",
                         "details": {"cached_entry": True}})
            return base
        if self.remote_cache is not None:
            try:
                remote_rec = self.remote_cache.get_action(action_key)
            except (RemoteCacheError, OSError):
                remote_rec = None
            if remote_rec is not None:
                try:
                    out_map = remote_rec.get("outputs") or {}
                    if all(r in out_map for r in eff.outputs) and all(
                        self.remote_cache.get_blob(out_map[r]) is not None for r in eff.outputs):
                        base.update({"would_rebuild": False, "reason": "remote_hit",
                                     "details": {"remote": True}})
                        return base
                except (RemoteCacheError, OSError):
                    pass
        reason, diag = self._diagnose(eff, details, prev_record)
        base.update({"would_rebuild": True, "reason": reason, "details": diag,
                     "fingerprint": details})
        return base

    # ---- watch-mode planning ----
    def _matches_changed(self, changed: str, target: Target, dyn_deps: dict[str, Any]) -> bool:
        norm = changed.replace("\\", "/")
        while norm.startswith("./"):
            norm = norm[2:]
        for rel in dyn_deps:
            if rel.replace("\\", "/") == norm:
                return True
        for pat in target.sources:
            p = pat.replace("\\", "/")
            if p == norm:
                return True
            if fnmatch.fnmatch(norm, p):
                return True
            try:
                if Path(norm).match(p):
                    return True
            except Exception:
                pass
        return False

    def plan_affected(self, changed_files: list[str]) -> list[str]:
        graph = self._require_graph()
        changed = [str(c) for c in changed_files]
        direct: set[str] = set()
        for name, target in self.targets.items():
            rec = self.cas.get_action_by_target(name)
            dyn = (rec or {}).get("dynamic_deps") or {}
            if any(self._matches_changed(c, target, dyn) for c in changed):
                direct.add(name)
        affected = set(direct)
        for name in direct:
            affected |= graph.transitive_dependents(name)
        return graph.topo_subset(affected)

    def build_affected(self, changed_files: list[str], workers: int = 1,
                       keep_going: bool = False, push_remote: bool = False,
                       profile: str | None = None) -> BuildResult:
        if profile is not None and profile not in self.profiles:
            raise ManifestError(f"Unknown profile: {profile}")
        affected = self.plan_affected(changed_files)
        if not affected:
            return BuildResult(ok=True)
        # Only build the affected subgraph if every dep outside it is
        # resolvable from CAS; otherwise fall back to a normal build.
        order_set = set(affected)
        for name in affected:
            for d in self.targets[name].deps:
                if d not in order_set and self._resolve_dep_from_cache(d) is None:
                    return self.build(targets=affected, workers=workers,
                                      keep_going=keep_going, push_remote=push_remote, profile=profile)
        return self._build_order(affected, workers, keep_going, push_remote, profile)

    # ---- remote sync ----
    def sync_remote(self, direction: str = "both") -> dict[str, Any]:
        if self.remote_cache is None:
            raise ForgeError("No remote cache configured")
        if direction not in ("push", "pull", "both"):
            raise ValueError(f"Unknown sync direction: {direction}")
        summary: dict[str, Any] = {"direction": direction, "pushed_actions": 0,
                                   "pushed_blobs": 0, "pulled_actions": 0,
                                   "pulled_blobs": 0, "errors": []}
        errors: list[str] = summary["errors"]  # type: ignore[assignment]

        def do_push() -> None:
            for key, rec in self.cas.all_actions().items():
                outs = rec.get("outputs") or {}
                try:
                    pushed_blobs = 0
                    for dig in outs.values():
                        data = self.cas.get_blob(dig)  # verified
                        if not self.remote_cache.has_blob(dig):
                            self.remote_cache.put_blob(dig, data)
                            pushed_blobs += 1
                    self.remote_cache.put_action(key, dict(rec))
                    summary["pushed_actions"] += 1
                    summary["pushed_blobs"] += pushed_blobs
                except (RemoteCacheError, OSError, CacheError) as exc:
                    errors.append(f"push {key}: {exc}")

        def do_pull() -> None:
            try:
                keys = self.remote_cache.list_action_keys()
            except (RemoteCacheError, OSError) as exc:
                errors.append(f"pull: {exc}")
                return
            for key in keys:
                try:
                    rec = self.remote_cache.get_action(key)
                    if rec is None or self.cas.get_action(key) is not None:
                        continue
                    outs = rec.get("outputs") or {}
                    pulled = 0
                    for dig in outs.values():
                        data = self.remote_cache.get_blob(dig)  # verified
                        self.cas.put_blob(data)
                        pulled += 1
                    self.cas.put_action(key, dict(rec))
                    summary["pulled_actions"] += 1
                    summary["pulled_blobs"] += pulled
                except (RemoteCacheError, OSError, CacheError) as exc:
                    errors.append(f"pull {key}: {exc}")

        if direction in ("push", "both"):
            do_push()
        if direction in ("pull", "both"):
            do_pull()
        return summary

    # ---- lockfile ----
    def _lockfile_entries(self, order: list[str], profile: str | None) -> dict[str, dict[str, Any]]:
        entries: dict[str, dict[str, Any]] = {}
        for name in order:
            eff = self._effective_target(name, profile)
            prev = self.cas.get_action_by_target(name)
            dep_digests: dict[str, dict[str, str]] = {}
            for d in eff.deps:
                rec = self.cas.get_action_by_target(d)
                dep_digests[d] = dict(rec.get("outputs") or {}) if rec else {}
            key, details = self._fingerprint(eff, dep_digests, prev)
            # Output digests only trusted if the cached record matches the
            # current action key; otherwise they describe stale state.
            outputs: dict[str, str] = {}
            if prev and prev.get("action_key") == key and isinstance(prev.get("outputs"), dict):
                outputs = dict(prev["outputs"])
            entries[name] = {
                "action": eff.action, "action_key": key, "toolchain": eff.toolchain,
                "deps": list(eff.deps), "env": dict(eff.env), "params": dict(eff.params),
                "outputs": outputs,
                "dynamic_deps": dict((prev or {}).get("dynamic_deps") or {}),
            }
        return entries

    def write_lockfile(self, targets: list[str] | None = None, profile: str | None = None) -> Path:
        graph = self._require_graph()
        if profile is not None and profile not in self.profiles:
            raise ManifestError(f"Unknown profile: {profile}")
        self.lockfile.write(self._lockfile_entries(graph.subgraph(targets), profile), profile=profile)
        return self.lock_path

    def verify_lockfile(self, targets: list[str] | None = None, profile: str | None = None) -> dict[str, Any]:
        graph = self._require_graph()
        if profile is not None and profile not in self.profiles:
            raise ManifestError(f"Unknown profile: {profile}")
        return self.lockfile.verify(
            self._lockfile_entries(graph.subgraph(targets), profile),
            has_blob=self.cas.verify_blob,
        )

    def gc(self) -> dict[str, int]:
        keep = set(self._last_session_digests) | self.lockfile.pinned_digests()
        return self.cas.gc(keep_digests=keep)

    def clean(self) -> None:
        if self.build_dir.exists():
            shutil.rmtree(self.build_dir)

    def stats(self) -> dict[str, Any]:
        # Read-only: snapshot counters, never mutate engine state.
        with self._stats_lock:
            out = dict(self._stats)
        out["cas"] = self.cas.stats()
        out["targets_loaded"] = len(self.targets)
        return out
