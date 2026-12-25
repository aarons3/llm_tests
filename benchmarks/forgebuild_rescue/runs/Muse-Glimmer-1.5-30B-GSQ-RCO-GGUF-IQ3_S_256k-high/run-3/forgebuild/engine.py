"""Top-level BuildEngine facade coordinating manifest, graph, CAS, remote cache, and executor."""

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
from .manifest import load_manifest_file_with_profiles, parse_manifest_with_profiles
from .models import BuildResult, Target, TargetOutcome, TargetStatus
from .remote_cache import RemoteCache
from .sandbox import ActionHandler, SandboxRunner


def _norm_rel(p: str) -> str:
    return str(p).replace("\\", "/").lstrip("./") if str(p).startswith("./") else str(p).replace("\\", "/")
    # leading ./ handled below in caller if needed


def _normalize(p: str) -> str:
    s = str(p).replace("\\", "/")
    while s.startswith("./"):
        s = s[2:]
    return s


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
        self.profiles: dict[str, Any] = {}
        self.graph: BuildGraph | None = None
        if manifest is not None:
            self.load_manifest(manifest)
        elif (self.workspace_dir / "forge.json").is_file():
            self.load_manifest(self.workspace_dir / "forge.json")

        self._stats_lock = threading.Lock()
        self._stats: dict[str, int] = {
            "builds": 0,
            "cache_hits": 0,
            "remote_hits": 0,
            "cache_misses": 0,
            "remote_errors": 0,
            "targets_built": 0,
            "targets_failed": 0,
        }
        self._last_session_digests: set[str] = set()

    # ---- manifest / profiles ----
    def load_manifest(self, manifest: dict[str, Any] | str | Path) -> None:
        if isinstance(manifest, dict):
            self.targets, self.profiles = parse_manifest_with_profiles(manifest)
        else:
            self.targets, self.profiles = load_manifest_file_with_profiles(Path(manifest))
        self.graph = BuildGraph(self.targets)

    def register_action(self, name: str, handler: ActionHandler) -> None:
        self.sandbox.register_action(name, handler)

    def output_path(self, target_name: str, rel_output: str | None = None) -> Path:
        t = self.targets[target_name]
        rel = rel_output if rel_output is not None else t.outputs[0]
        return self.sandbox.target_output_dir(target_name) / rel

    def _profile_spec(self, profile: str | None) -> dict[str, Any] | None:
        if profile is None:
            return None
        if profile not in self.profiles:
            raise ManifestError(f"Unknown profile: {profile}")
        return self.profiles[profile]

    def _effective_target(self, name: str, profile: str | None = None) -> Target:
        base = self.targets[name]
        spec = self._profile_spec(profile)
        if spec is None:
            return Target(
                name=base.name, action=base.action, sources=list(base.sources),
                deps=list(base.deps), outputs=list(base.outputs),
                env=dict(base.env), params=dict(base.params), toolchain=base.toolchain,
            )
        env = dict(spec.get("env") or {})
        env.update(base.env)  # target overrides profile
        toolchain = base.toolchain
        if base.toolchain == "default" and spec.get("toolchain"):
            toolchain = str(spec["toolchain"])
        return Target(
            name=base.name, action=base.action, sources=list(base.sources),
            deps=list(base.deps), outputs=list(base.outputs),
            env=env, params=dict(base.params), toolchain=toolchain,
        )

    def _effective_targets(self, profile: str | None = None) -> dict[str, Target]:
        return {name: self._effective_target(name, profile) for name in self.targets}

    def _bump(self, key: str, n: int = 1) -> None:
        with self._stats_lock:
            self._stats[key] = self._stats.get(key, 0) + n

    # ---- helpers ----
    def _dyn_deps_ok(self, rec: dict[str, Any]) -> tuple[bool, list[str]]:
        """Check recorded dyn_deps hashes against current files."""
        bad: list[str] = []
        dyn = rec.get("dyn_deps") or {}
        if isinstance(dyn, dict):
            for rel, expected in dyn.items():
                p = self.workspace_dir / _normalize(rel)
                if not p.is_file():
                    bad.append(rel)
                elif expected is not None and sha256_file(p) != expected:
                    bad.append(rel)
        return (not bad, bad)

    def _prev_record(self, name: str) -> dict[str, Any] | None:
        recs = self.cas.get_by_target(name)
        return recs[-1] if recs else None

    def _diff_reason(self, eff: Target, details: dict[str, Any], dep_digests: dict[str, dict[str, str]], prev: dict[str, Any] | None) -> str:
        if prev is None:
            return "no_cache_entry"
        if "dep_digests" in prev and prev.get("dep_digests") != {k: dict(sorted(v.items())) for k, v in dep_digests.items()}:
            return "dep_changed"
        if prev.get("sources") != details.get("sources"):
            return "source_changed"
        if prev.get("env") != details.get("env"):
            return "env_changed"
        if prev.get("toolchain") != eff.toolchain:
            return "toolchain_changed"
        if prev.get("action") != eff.action:
            return "action_changed"
        if prev.get("params") != details.get("params"):
            return "params_changed"
        if prev.get("outputs") and prev.get("outputs") != dict(details.get("outputs") or []):
            # outputs field in records is digest map; compare keys
            if sorted(prev.get("outputs", {}).keys()) != sorted(eff.outputs):
                return "action_changed"
        return "no_cache_entry"

    def _check_output_files(self, eff: Target, out_map: dict[str, str]) -> tuple[bool, str | None]:
        """Return (ok, problem) where problem is 'missing_output'/'output_tampered'."""
        for rel in eff.outputs:
            p = self.sandbox.target_output_dir(eff.name) / rel
            if not p.is_file():
                return False, "missing_output"
            try:
                if sha256_file(p) != out_map.get(rel):
                    return False, "output_tampered"
            except OSError:
                return False, "missing_output"
        return True, None

    def _cached_dep_digests(self, dep_name: str, profile: str | None) -> dict[str, str] | None:
        """Best-effort dep output digests from cache (for explain/lockfile)."""
        try:
            eff = self._effective_target(dep_name, profile)
        except Exception:
            return None
        for rec in self.cas.get_by_target(dep_name):
            outs = rec.get("outputs") or {}
            if all(r in outs for r in eff.outputs) and all(self.cas.has_blob(d) for d in outs.values()):
                # Prefer toolchain/env match if recorded
                if rec.get("toolchain") and rec.get("toolchain") != eff.toolchain:
                    continue
                return dict(outs)
        # Fallback: any record with outputs
        for rec in self.cas.get_by_target(dep_name):
            outs = rec.get("outputs") or {}
            if all(r in outs for r in eff.outputs):
                return dict(outs)
        return None

    def _resolve_cached_dep(self, dep_name: str, profile: str | None) -> tuple[dict[str, str], dict[str, Path]] | None:
        digests = self._cached_dep_digests(dep_name, profile)
        if digests is None:
            return None
        eff = self._effective_target(dep_name, profile)
        blobs: dict[str, bytes] = {}
        try:
            for rel in eff.outputs:
                blobs[rel] = self.cas.get_blob(digests[rel])
        except (CacheError, OSError):
            return None
        produced = self.sandbox.materialize_from_bytes(eff, blobs)
        return digests, produced

    def _push_remote(self, action_key: str, record: dict[str, Any], produced: dict[str, Path], warnings: list[str]) -> None:
        if self.remote_cache is None:
            return
        try:
            # Blobs first, verified, then action entry.
            for rel, digest in record.get("outputs", {}).items():
                data = produced[rel].read_bytes()
                self.remote_cache.put_blob(digest, data)
                # verify round-trip
                if self.remote_cache.get_blob(digest) != data:
                    raise RemoteCacheError(f"Remote verification failed for {digest}")
            self.remote_cache.put_action(action_key, record)
        except Exception as exc:
            self._bump("remote_errors")
            with self._stats_lock:
                warnings.append(f"Remote push failed for {action_key}: {exc}")

    # ---- build core ----
    def build(
        self,
        targets: list[str] | None = None,
        workers: int = 1,
        keep_going: bool = False,
        push_remote: bool = False,
        profile: str | None = None,
    ) -> BuildResult:
        if self.graph is None:
            raise ForgeError("No manifest loaded")
        self._profile_spec(profile)  # validate early
        order = self.graph.subgraph(targets)
        return self._execute_build(order, workers=workers, keep_going=keep_going, push_remote=push_remote, profile=profile)

    def _execute_build(
        self,
        order: list[str],
        workers: int = 1,
        keep_going: bool = False,
        push_remote: bool = False,
        profile: str | None = None,
        pre_resolved: dict[str, tuple[dict[str, str], dict[str, Path]]] | None = None,
    ) -> BuildResult:
        t0 = time.perf_counter()
        self._bump("builds")
        self._last_session_digests = set()
        dep_output_paths: dict[str, dict[str, Path]] = {}
        dep_output_digests: dict[str, dict[str, str]] = {}
        if pre_resolved:
            for name, (digests, produced) in pre_resolved.items():
                dep_output_digests[name] = dict(digests)
                dep_output_paths[name] = dict(produced)
        warnings: list[str] = []
        warn_lock = threading.Lock()

        def add_warning(msg: str) -> None:
            with warn_lock:
                warnings.append(msg)

        def run_one(name: str) -> TargetOutcome:
            st = time.perf_counter()
            try:
                eff = self._effective_target(name, profile)
            except Exception as exc:
                return TargetOutcome(name=name, status=TargetStatus.FAILED, error=str(exc), reason="execution_error", duration_ms=0.0)
            d_digests = {d: dep_output_digests.get(d, {}) for d in eff.deps}
            d_paths = {d: dep_output_paths.get(d, {}) for d in eff.deps}
            action_key, details = compute_action_key(eff, self.workspace_dir, dep_output_digests=d_digests)

            # Local cache
            cached = self.cas.get_action(action_key)
            reason_candidate: str | None = None
            if cached is not None:
                ok_dyn, bad_dyn = self._dyn_deps_ok(cached)
                if not ok_dyn:
                    reason_candidate = "dyndep_changed"
                else:
                    out_map = cached.get("outputs", {}) if isinstance(cached.get("outputs"), dict) else {}
                    if all(r in out_map for r in eff.outputs):
                        try:
                            blobs = {r: self.cas.get_blob(out_map[r]) for r in eff.outputs}
                        except (CacheError, OSError):
                            # Corrupt/missing blob: evict, rebuild (self-heal)
                            try:
                                self.cas.delete_action(action_key)
                            except Exception:
                                pass
                            reason_candidate = "corrupt_cache"
                            blobs = None  # type: ignore
                        if blobs is not None:
                            # Output tamper / missing check
                            files_ok, problem = self._check_output_files(eff, out_map)
                            if not files_ok:
                                produced = self.sandbox.materialize_from_bytes(eff, blobs)
                                dep_output_paths[name] = produced
                                dep_output_digests[name] = dict(out_map)
                                self._last_session_digests.update(out_map.values())
                                self._bump("cache_hits")
                                return TargetOutcome(
                                    name=name, status=TargetStatus.CACHE_HIT, action_key=action_key,
                                    output_digests=dict(out_map),
                                    duration_ms=(time.perf_counter() - st) * 1000.0,
                                    reason=problem or "cache_hit",
                                )
                            dep_output_paths[name] = {r: self.sandbox.target_output_dir(name) / r for r in eff.outputs}
                            dep_output_digests[name] = dict(out_map)
                            self._last_session_digests.update(out_map.values())
                            self._bump("cache_hits")
                            return TargetOutcome(
                                name=name, status=TargetStatus.CACHE_HIT, action_key=action_key,
                                output_digests=dict(out_map),
                                duration_ms=(time.perf_counter() - st) * 1000.0, reason="cache_hit",
                            )
                    # fall through to rebuild
                    if reason_candidate is None:
                        reason_candidate = "corrupt_cache"

            if reason_candidate is None:
                prev = self._prev_record(name)
                reason_candidate = self._diff_reason(eff, details, d_digests, prev)

            # Remote lookup (only if not already flagged dyn/corrupt rebuild)
            if self.remote_cache is not None and reason_candidate not in ("dyndep_changed", "corrupt_cache"):
                try:
                    remote_rec = self.remote_cache.get_action(action_key)
                except Exception as exc:
                    self._bump("remote_errors")
                    add_warning(f"Remote lookup failed for {name}: {exc}")
                    remote_rec = None
                if remote_rec is not None:
                    try:
                        out_map = remote_rec.get("outputs", {})
                        if not all(r in out_map for r in eff.outputs):
                            raise RemoteCacheError(f"Remote record missing outputs for {name}")
                        ok_dyn, _bad = self._dyn_deps_ok(remote_rec)
                        if not ok_dyn:
                            raise RemoteCacheError(f"Remote dyndeps stale for {name}")
                        blobs_r = {r: self.remote_cache.get_blob(out_map[r]) for r in eff.outputs}
                        # Verify digests match blob content (get_blob already verifies)
                        for b in blobs_r.values():
                            self.cas.put_blob(b)
                        # Store action locally after blobs are in local CAS
                        self.cas.put_action(action_key, dict(remote_rec), flush=False)
                        produced = self.sandbox.materialize_from_bytes(eff, blobs_r)
                        dep_output_paths[name] = produced
                        dep_output_digests[name] = dict(out_map)
                        self._last_session_digests.update(out_map.values())
                        self._bump("remote_hits")
                        return TargetOutcome(
                            name=name, status=TargetStatus.REMOTE_HIT, action_key=action_key,
                            output_digests=dict(out_map),
                            duration_ms=(time.perf_counter() - st) * 1000.0, reason="remote_hit",
                        )
                    except Exception as exc:
                        self._bump("remote_errors")
                        add_warning(f"Remote hit failed for {name}, falling back: {exc}")
                        # fall through to local execution

            # Execute
            self._bump("cache_misses")
            src_files = resolve_sources(self.workspace_dir, eff.sources)
            try:
                produced, discovered = self.sandbox.run_ex(eff, src_files, d_paths)
            except ExecutionError as exc:
                self._bump("targets_failed")
                return TargetOutcome(
                    name=name, status=TargetStatus.FAILED, action_key=action_key,
                    duration_ms=(time.perf_counter() - st) * 1000.0, error=str(exc), reason="execution_failed",
                )
            except Exception as exc:
                self._bump("targets_failed")
                return TargetOutcome(
                    name=name, status=TargetStatus.FAILED, action_key=action_key,
                    duration_ms=(time.perf_counter() - st) * 1000.0, error=str(exc), reason="execution_error",
                )
            out_digests = {rel: self.cas.put_file(p) for rel, p in produced.items()}
            dyn_deps: dict[str, str] = {}
            for rel in discovered:
                p = self.workspace_dir / _normalize(rel)
                if p.is_file():
                    try:
                        dyn_deps[_normalize(rel)] = sha256_file(p)
                    except OSError:
                        pass
            record: dict[str, Any] = {
                "target": name,
                "action_key": action_key,
                "action": eff.action,
                "toolchain": eff.toolchain,
                "env": dict(sorted(eff.env.items())),
                "params": dict(eff.params),
                "outputs": out_digests,
                "sources": details.get("sources", {}),
                "dep_digests": details.get("dep_digests", {}),
                "dyn_deps": dyn_deps,
            }
            self.cas.put_action(action_key, record, flush=False)
            if push_remote and self.remote_cache is not None:
                self._push_remote(action_key, record, produced, warnings)
            dep_output_paths[name] = produced
            dep_output_digests[name] = out_digests
            self._last_session_digests.update(out_digests.values())
            self._bump("targets_built")
            return TargetOutcome(
                name=name, status=TargetStatus.BUILT, action_key=action_key,
                output_digests=out_digests,
                duration_ms=(time.perf_counter() - st) * 1000.0,
                reason=reason_candidate or "no_cache_entry",
            )

        try:
            outcomes = self.executor.execute(self.graph, order, run_one, workers=workers, keep_going=keep_going)
        finally:
            try:
                self.cas.flush()
            except Exception:
                pass
        ok = all(
            o.status in (TargetStatus.BUILT, TargetStatus.CACHE_HIT, TargetStatus.REMOTE_HIT)
            for o in outcomes.values()
        ) and len(outcomes) == len(order)
        reasons = {k: v.reason for k, v in outcomes.items()}
        return BuildResult(
            ok=ok, outcomes=outcomes, reasons=reasons, warnings=warnings,
            duration_ms=(time.perf_counter() - t0) * 1000.0,
        )

    # ---- explain ----
    def explain(self, target_name: str, profile: str | None = None) -> dict[str, Any]:
        if self.graph is None or target_name not in self.targets:
            raise ForgeError(f"Unknown target: {target_name}")
        self._profile_spec(profile)
        # Compute keys sequentially in topological order so a dep whose
        # sources changed (hence would rebuild with new output digests)
        # is correctly reported as dep_changed for its dependents.
        dep_dirty: set[str] = set()
        eff_map: dict[str, Target] = {}
        details_map: dict[str, dict[str, Any]] = {}
        key_map: dict[str, str] = {}
        d_digests: dict[str, dict[str, str]] = {}
        for name in self.graph.subgraph([target_name]):
            eff_n = self._effective_target(name, profile)
            eff_map[name] = eff_n
            dd: dict[str, dict[str, str]] = {}
            for d in eff_n.deps:
                dd[d] = d_digests.get(d, {}) if d in d_digests else {}
            k_n, det_n = compute_action_key(eff_n, self.workspace_dir, dep_output_digests=dd)
            key_map[name] = k_n; details_map[name] = det_n
            rec_n = self.cas.get_action(k_n)
            if rec_n and isinstance(rec_n.get("outputs"), dict) and all(r in rec_n["outputs"] for r in eff_n.outputs):
                ok_dyn_n, _ = self._dyn_deps_ok(rec_n)
                if not ok_dyn_n:
                    dep_dirty.add(name)
                    d_digests[name] = {}
                else:
                    d_digests[name] = dict(rec_n["outputs"])
            else:
                dep_dirty.add(name)
                d_digests[name] = {}
        eff = eff_map[target_name]
        action_key = key_map[target_name]
        details = details_map[target_name]
        d_digests_target = {d: d_digests.get(d, {}) for d in eff.deps}
        cached = self.cas.get_action(action_key)
        if cached is not None and any(d in dep_dirty for d in eff.deps):
            prev_t = self._prev_record(target_name)
            return {
                "target": target_name, "action_key": action_key, "would_rebuild": True,
                "reason": "dep_changed",
                "details": {"current_dep_digests": d_digests_target, "previous_dep_digests": (prev_t or {}).get("dep_digests", {}), "dirty_deps": sorted(d for d in eff.deps if d in dep_dirty)},
            }
        if cached is not None:
            ok_dyn, bad_dyn = self._dyn_deps_ok(cached)
            if not ok_dyn:
                return {
                    "target": target_name, "action_key": action_key, "would_rebuild": True,
                    "reason": "dyndep_changed",
                    "details": {"dyn_deps_changed": bad_dyn, "dyn_deps": cached.get("dyn_deps", {})},
                }
            out_map = cached.get("outputs", {}) if isinstance(cached.get("outputs"), dict) else {}
            if all(r in out_map for r in eff.outputs):
                try:
                    for r in eff.outputs:
                        self.cas.get_blob(out_map[r])
                except (CacheError, OSError) as exc:
                    return {
                        "target": target_name, "action_key": action_key, "would_rebuild": True,
                        "reason": "corrupt_cache", "details": {"error": str(exc)},
                    }
                files_ok, problem = self._check_output_files(eff, out_map)
                if not files_ok:
                    return {
                        "target": target_name, "action_key": action_key, "would_rebuild": True,
                        "reason": problem or "missing_output", "details": {},
                    }
                return {
                    "target": target_name, "action_key": action_key, "would_rebuild": False,
                    "reason": "cache_hit", "details": {"outputs": out_map},
                }
            return {
                "target": target_name, "action_key": action_key, "would_rebuild": True,
                "reason": "corrupt_cache", "details": {},
            }
        prev = self._prev_record(target_name)
        if prev is None:
            return {
                "target": target_name, "action_key": action_key, "would_rebuild": True,
                "reason": "no_cache_entry", "details": {},
            }
        if any(d in dep_dirty for d in eff.deps):
            reason = "dep_changed"
        else:
            reason = self._diff_reason(eff, details, d_digests_target, prev)
        details_out: dict[str, Any] = {}
        if reason == "source_changed":
            details_out["sources_changed"] = sorted(set(details.get("sources", {})) ^ set(prev.get("sources", {})))
            # also differing hashes
            for k in set(details.get("sources", {})) & set(prev.get("sources", {})):
                if details["sources"][k] != prev["sources"][k]:
                    details_out.setdefault("sources_changed", []).append(k)
            details_out["current_sources"] = details.get("sources", {})
            details_out["previous_sources"] = prev.get("sources", {})
        elif reason == "env_changed":
            details_out["current_env"] = details.get("env", {})
            details_out["previous_env"] = prev.get("env", {})
        elif reason == "dep_changed":
            details_out["current_dep_digests"] = d_digests_target
            details_out["previous_dep_digests"] = prev.get("dep_digests", {})
        elif reason == "toolchain_changed":
            details_out["current_toolchain"] = eff.toolchain
            details_out["previous_toolchain"] = prev.get("toolchain")
        elif reason == "action_changed":
            details_out["current_action"] = eff.action
            details_out["previous_action"] = prev.get("action")
        elif reason == "params_changed":
            details_out["current_params"] = details.get("params", {})
            details_out["previous_params"] = prev.get("params", {})
        return {
            "target": target_name, "action_key": action_key, "would_rebuild": True,
            "reason": reason, "details": details_out,
        }

    # ---- watch mode ----
    def _matches_source(self, rel: str, pattern: str) -> bool:
        pat = _normalize(pattern)
        if pat == rel:
            return True
        # glob matching
        if fnmatch.fnmatch(rel, pat) or fnmatch.fnmatchcase(rel, pat):
            return True
        try:
            if Path(rel).match(pat):
                return True
        except Exception:
            pass
        # ** handling via fnmatch on parts: convert **/ to prefix check
        if "**/" in pat:
            suffix = pat.split("**/", 1)[1]
            if rel.endswith(suffix) or fnmatch.fnmatch(rel, pat.replace("**/", "")):
                return True
        return False

    def plan_affected(self, changed_files: list[str], profile: str | None = None) -> list[str]:
        if self.graph is None:
            raise ForgeError("No manifest loaded")
        if profile is not None:
            self._profile_spec(profile)
        changed = [_normalize(c) for c in changed_files]
        if not changed:
            return []
        # Pre-collect dyn deps per target from cache
        dyn_by_target: dict[str, set[str]] = {}
        try:
            for rec in self.cas.all_actions().values():
                name = rec.get("target")
                dyn = rec.get("dyn_deps") or {}
                if isinstance(dyn, dict):
                    dyn_by_target.setdefault(name, set()).update(_normalize(k) for k in dyn)
        except Exception:
            pass
        direct: set[str] = set()
        for name, t in self.targets.items():
            for rel in changed:
                if rel in dyn_by_target.get(name, set()):
                    direct.add(name)
                    break
                if any(self._matches_source(rel, pat) for pat in t.sources):
                    direct.add(name)
                    break
        if not direct:
            return []
        affected = set(direct)
        for name in direct:
            affected.update(self.graph.transitive_dependents(name))
        # Topological order via subgraph, but subgraph expands deps.
        # Filter to affected while preserving topological order: compute full order
        # then keep only affected (deps of affected are earlier, order preserved).
        try:
            full = self.graph.subgraph(sorted(affected, key=lambda n: list(self.targets.keys()).index(n)) if affected else [])
        except Exception:
            full = []
        # The above includes deps; filter:
        result = [n for n in full if n in affected]
        # Ensure any affected missing (shouldn't happen) appended in topo order via fallback
        if set(result) != affected:
            # Compute order with only affected as roots but deps outside set are
            # treated as satisfied by using filtered full order + remaining sorted by deps
            remaining = sorted(affected - set(result))
            result.extend(remaining)
        return result

    def build_affected(
        self,
        changed_files: list[str],
        workers: int = 1,
        keep_going: bool = False,
        push_remote: bool = False,
        profile: str | None = None,
    ) -> BuildResult:
        if self.graph is None:
            raise ForgeError("No manifest loaded")
        affected = self.plan_affected(changed_files, profile=profile)
        if not affected:
            return BuildResult(ok=True)
        # Try to build only affected, pre-resolving deps from cache
        deps_needed = set()
        for name in affected:
            deps_needed.update(self.targets[name].deps)
        deps_needed -= set(affected)
        pre_resolved: dict[str, tuple[dict[str, str], dict[str, Path]]] = {}
        all_resolved = True
        for dep in sorted(deps_needed):
            resolved = self._resolve_cached_dep(dep, profile)
            if resolved is None:
                all_resolved = False
                break
            pre_resolved[dep] = resolved
        if all_resolved:
            return self._execute_build(affected, workers=workers, keep_going=keep_going, push_remote=push_remote, profile=profile, pre_resolved=pre_resolved)
        # Fallback: build affected plus their dependencies (cache hits for deps)
        return self.build(targets=affected, workers=workers, keep_going=keep_going, push_remote=push_remote, profile=profile)

    # ---- remote sync ----
    def sync_remote(self, direction: str = "both") -> dict[str, Any]:
        if self.remote_cache is None:
            raise ForgeError("No remote cache configured")
        if direction not in ("push", "pull", "both"):
            raise ForgeError(f"Invalid sync direction: {direction}")
        errors: list[str] = []
        pushed_actions = pushed_blobs = pulled_actions = pulled_blobs = 0
        pushed_blob_set: set[str] = set()
        pulled_blob_set: set[str] = set()

        def do_push() -> None:
            nonlocal pushed_actions, pushed_blobs
            try:
                actions = self.cas.all_actions()
            except Exception as exc:
                errors.append(f"push: failed to list local actions: {exc}")
                return
            for key in sorted(actions):
                rec = actions[key]
                outputs = rec.get("outputs") or {}
                if not isinstance(outputs, dict) or not outputs:
                    continue
                try:
                    blob_data: dict[str, bytes] = {}
                    for digest in outputs.values():
                        blob_data[digest] = self.cas.get_blob(digest)
                    for digest, data in blob_data.items():
                        if digest not in pushed_blob_set:
                            self.remote_cache.put_blob(digest, data)
                            pushed_blob_set.add(digest)
                            pushed_blobs += 1
                        # verify
                        if self.remote_cache.get_blob(digest) != data:
                            raise RemoteCacheError(f"Remote verification failed for {digest}")
                    self.remote_cache.put_action(key, dict(rec))
                    pushed_actions += 1
                except Exception as exc:
                    self._bump("remote_errors")
                    errors.append(f"push {key}: {exc}")

        def do_pull() -> None:
            nonlocal pulled_actions, pulled_blobs
            try:
                keys = self.remote_cache.list_action_keys()
            except Exception as exc:
                self._bump("remote_errors")
                errors.append(f"pull: {exc}")
                return
            local_keys = set(self.cas.all_actions().keys())
            for key in keys:
                if key in local_keys:
                    continue
                try:
                    rec = self.remote_cache.get_action(key)
                    if rec is None:
                        continue
                    outputs = rec.get("outputs") or {}
                    if not isinstance(outputs, dict) or not outputs:
                        continue
                    blob_data: dict[str, bytes] = {}
                    for digest in outputs.values():
                        blob_data[digest] = self.remote_cache.get_blob(digest)
                    for digest, data in blob_data.items():
                        self.cas.put_blob(data)
                        if digest not in pulled_blob_set:
                            pulled_blob_set.add(digest)
                            pulled_blobs += 1
                    self.cas.put_action(key, dict(rec))
                    pulled_actions += 1
                except Exception as exc:
                    self._bump("remote_errors")
                    errors.append(f"pull {key}: {exc}")

        if direction in ("push", "both"):
            do_push()
        if direction in ("pull", "both"):
            do_pull()
        return {
            "direction": direction,
            "pushed_actions": pushed_actions,
            "pushed_blobs": pushed_blobs,
            "pulled_actions": pulled_actions,
            "pulled_blobs": pulled_blobs,
            "errors": errors,
        }

    # ---- lockfile ----
    def _lockfile_entries(self, order: list[str], profile: str | None = None) -> dict[str, dict[str, Any]]:
        dep_digests_map: dict[str, dict[str, str]] = {}
        entries: dict[str, dict[str, Any]] = {}
        for name in order:
            eff = self._effective_target(name, profile)
            d_digests = {d: dep_digests_map.get(d, {}) for d in eff.deps}
            key, details = compute_action_key(eff, self.workspace_dir, dep_output_digests=d_digests)
            rec = self.cas.get_action(key)
            outputs = dict(rec.get("outputs", {})) if rec and isinstance(rec.get("outputs"), dict) else {}
            dyn = dict(rec.get("dyn_deps", {})) if rec and isinstance(rec.get("dyn_deps"), dict) else {}
            entries[name] = {
                "action": eff.action,
                "toolchain": eff.toolchain,
                "env": dict(sorted(eff.env.items())),
                "params": dict(eff.params),
                "deps": list(eff.deps),
                "sources": details.get("sources", {}),
                "action_key": key,
                "outputs": outputs,
                "dyn_deps": dyn,
            }
            dep_digests_map[name] = outputs
        return entries

    def write_lockfile(self, targets: list[str] | None = None, profile: str | None = None) -> Path:
        if self.graph is None:
            raise ForgeError("No manifest loaded")
        self._profile_spec(profile)
        order = self.graph.subgraph(targets)
        entries = self._lockfile_entries(order, profile)
        self.lockfile.write(entries)
        return self.lock_path

    def verify_lockfile(self, targets: list[str] | None = None, profile: str | None = None) -> dict[str, Any]:
        if self.graph is None:
            raise ForgeError("No manifest loaded")
        self._profile_spec(profile)
        order = self.graph.subgraph(targets)
        current = self._lockfile_entries(order, profile)
        return self.lockfile.verify(current, has_blob=self.cas.has_blob)

    def gc(self) -> dict[str, int]:
        pinned: set[str] = set()
        try:
            pinned = self.lockfile.pinned_digests()
        except Exception:
            pinned = set()
        keep = set(self._last_session_digests) | pinned
        return self.cas.gc(keep_digests=keep)

    def clean(self) -> None:
        if self.build_dir.exists():
            shutil.rmtree(self.build_dir)

    def stats(self) -> dict[str, Any]:
        with self._stats_lock:
            out = dict(self._stats)
        out["cas"] = self.cas.stats()
        out["targets_loaded"] = len(self.targets)
        return out
