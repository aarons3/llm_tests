"""Top-level BuildEngine facade coordinating manifest, graph, CAS, remote cache, and executor."""

from __future__ import annotations

import dataclasses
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
from .hasher import compute_action_key, resolve_sources, sha256_bytes, sha256_file
from .lockfile import LockfileManager
from .manifest import load_manifest_file_full, parse_manifest_full
from .models import BuildResult, Target, TargetOutcome, TargetStatus
from .remote_cache import RemoteCache
from .sandbox import ActionHandler, SandboxRunner


def _norm_rel(p: str | Path, workspace: Path | None = None) -> str:
    s = str(p).replace("\\", "/")
    if workspace is not None and Path(s).is_absolute():
        try:
            s = Path(s).resolve().relative_to(Path(workspace).resolve()).as_posix()
        except Exception:
            pass
    while s.startswith("./"):
        s = s[2:]
    return s.lstrip("/")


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
        self._build_lock = threading.Lock()

    # -- manifest / profiles ------------------------------------------
    def load_manifest(self, manifest: dict[str, Any] | str | Path) -> None:
        if isinstance(manifest, dict):
            self.targets, self.profiles = parse_manifest_full(manifest)
        else:
            self.targets, self.profiles = load_manifest_file_full(Path(manifest))
        self.graph = BuildGraph(self.targets)

    def _resolve_profile(self, profile: str | None) -> dict[str, Any]:
        if profile is None:
            return {}
        if profile not in self.profiles:
            raise ManifestError(f"Unknown profile: {profile}")
        return self.profiles[profile]

    def _effective_target(self, target: Target, profile: str | None = None) -> Target:
        prof = self._resolve_profile(profile)
        if not prof:
            return target
        env = dict(prof.get("env") or {})
        env.update(target.env)  # target keys override profile keys
        toolchain = target.toolchain
        if target.toolchain == "default" and prof.get("toolchain"):
            toolchain = str(prof["toolchain"])
        return dataclasses.replace(target, env=env, toolchain=toolchain)

    def register_action(self, name: str, handler: ActionHandler) -> None:
        self.sandbox.register_action(name, handler)

    def output_path(self, target_name: str, rel_output: str | None = None) -> Path:
        t = self.targets[target_name]
        rel = rel_output if rel_output is not None else t.outputs[0]
        return self.sandbox.target_output_dir(target_name) / rel

    # -- stats helpers ---------------------------------------------------
    def _inc(self, key: str, n: int = 1) -> None:
        with self._stats_lock:
            self._stats[key] = self._stats.get(key, 0) + n

    # -- fingerprint helpers --------------------------------------------
    def _dynamic_current(self, target_name: str) -> dict[str, str]:
        stored = self.cas.get_dynamic_deps(target_name)
        out: dict[str, str] = {}
        for rel in sorted(stored):
            p = self.workspace_dir / rel
            out[rel] = sha256_file(p) if p.is_file() else "missing"
        return out

    def _compute_keys_for_order(self, order: list[str], profile: str | None = None):
        """Compute (key, fingerprint, dynamic_current) for each name in topo order."""
        result: dict[str, tuple[str, dict[str, Any], dict[str, str]]] = {}
        for name in order:
            eff = self._effective_target(self.targets[name], profile)
            dyn = self._dynamic_current(name)
            dep_keys: dict[str, str] = {}
            dep_digests: dict[str, dict[str, str]] = {}
            for d in eff.deps:
                if d in result:
                    dep_keys[d] = result[d][0]
                    rec = self.cas.get_action(result[d][0])
                    if rec and isinstance(rec.get("outputs"), dict):
                        dep_digests[d] = dict(rec["outputs"])
            key, fp = compute_action_key(
                eff, self.workspace_dir,
                dep_output_digests=dep_digests or None,
                dep_action_keys=dep_keys,
                dynamic_dep_digests=dyn,
            )
            result[name] = (key, fp, dyn)
        return result

    def _dynamic_matches(self, record: dict[str, Any]) -> tuple[bool, list[str]]:
        """Check record's stored dynamic deps against current file contents."""
        stored = record.get("dynamic_deps") if isinstance(record.get("dynamic_deps"), dict) else {}
        changed: list[str] = []
        for rel in sorted(stored):
            p = self.workspace_dir / rel
            cur = sha256_file(p) if p.is_file() else "missing"
            if cur != stored[rel]:
                changed.append(rel)
        return (not changed), changed

    def _diagnose(self, name: str, fp: dict[str, Any]) -> tuple[str, dict[str, Any]]:
        """Why does `fp` miss the cache? Compare against last record for target."""
        try:
            prev_records = [r for r in self.cas.all_actions().values()
                            if isinstance(r, dict) and r.get("target") == name]
        except Exception:
            prev_records = []
        if not prev_records:
            return "no_cache_entry", {}
        prev = prev_records[-1]
        pfp = prev.get("fingerprint")
        if not isinstance(pfp, dict):
            return "no_cache_entry", {"previous_record": True}
        details: dict[str, Any] = {}
        if fp.get("sources") != pfp.get("sources"):
            changed = sorted(k for k in set(fp.get("sources", {})) | set(pfp.get("sources", {}))
                             if fp.get("sources", {}).get(k) != pfp.get("sources", {}).get(k))
            details["sources_changed"] = changed
            details["sources"] = dict(fp.get("sources", {}))
            return "source_changed", details
        if fp.get("env") != pfp.get("env"):
            details["env_changed"] = sorted(
                k for k in set(fp.get("env", {})) | set(pfp.get("env", {}))
                if fp.get("env", {}).get(k) != pfp.get("env", {}).get(k))
            details["env"] = dict(fp.get("env", {}))
            return "env_changed", details
        if fp.get("toolchain") != pfp.get("toolchain"):
            details["toolchain"] = fp.get("toolchain")
            details["previous_toolchain"] = pfp.get("toolchain")
            return "toolchain_changed", details
        if fp.get("action") != pfp.get("action"):
            details["action"] = fp.get("action")
            details["previous_action"] = pfp.get("action")
            return "action_changed", details
        if fp.get("params") != pfp.get("params"):
            details["params_changed"] = sorted(
                k for k in set(fp.get("params", {})) | set(pfp.get("params", {}))
                if fp.get("params", {}).get(k) != pfp.get("params", {}).get(k))
            details["params"] = dict(fp.get("params", {}))
            return "params_changed", details
        if fp.get("dep_output_digests") != pfp.get("dep_output_digests") or \
           fp.get("dep_action_keys") != pfp.get("dep_action_keys"):
            details["deps_changed"] = sorted(set(fp.get("deps", [])) | set(pfp.get("deps", [])))
            details["dep_output_digests"] = dict(fp.get("dep_output_digests", {}))
            return "dep_changed", details
        if fp.get("outputs") != pfp.get("outputs"):
            details["outputs"] = list(fp.get("outputs", []))
            return "action_changed", details
        if fp.get("dynamic_deps") != pfp.get("dynamic_deps"):
            changed = sorted(set(fp.get("dynamic_deps", {})) ^ set(pfp.get("dynamic_deps", {})))
            changed += sorted(k for k in set(fp.get("dynamic_deps", {})) & set(pfp.get("dynamic_deps", {}))
                              if fp["dynamic_deps"][k] != pfp["dynamic_deps"][k])
            details["dynamic_deps_changed"] = sorted(set(changed))
            return "dynamic_dep_changed", details
        return "no_cache_entry", {"previous_record": True}

    def _outputs_intact(self, target: Target, out_map: dict[str, str]) -> tuple[bool, list[str]]:
        out_dir = self.sandbox.target_output_dir(target.name)
        problems: list[str] = []
        if not out_dir.is_dir():
            return False, ["output_dir_missing"]
        actual = {p.relative_to(out_dir).as_posix() for p in out_dir.rglob("*") if p.is_file()}
        expected = set(target.outputs)
        if actual != expected:
            problems.append(f"output_set_mismatch:{sorted(actual)}!={sorted(expected)}")
        for rel in target.outputs:
            p = out_dir / rel
            if not p.is_file():
                problems.append(f"missing:{rel}")
            elif sha256_file(p) != out_map.get(rel):
                problems.append(f"tampered:{rel}")
        return (not problems), problems

    # -- build -----------------------------------------------------------
    def build(
        self,
        targets: list[str] | None = None,
        workers: int = 1,
        keep_going: bool = False,
        push_remote: bool = False,
        profile: str | None = None,
        _restricted: bool = False,
        _precomputed_keys: dict[str, tuple[str, dict[str, Any], dict[str, str]]] | None = None,
    ) -> BuildResult:
        if self.graph is None:
            raise ForgeError("No manifest loaded")
        self._resolve_profile(profile)
        t0 = time.perf_counter()
        order = list(targets) if _restricted else self.graph.subgraph(targets)
        self._inc("builds")
        with self._build_lock:
            self._last_session_digests = set()

        dep_output_paths: dict[str, dict[str, Path]] = {}
        dep_output_digests: dict[str, dict[str, str]] = {}
        dep_action_keys: dict[str, str] = {}
        warnings: list[str] = []

        # Restricted (watch) mode: restore cached dep outputs without
        # counting them as outcomes.
        if _restricted and _precomputed_keys:
            for dep_name, (dkey, _fp, _dyn) in _precomputed_keys.items():
                if dep_name in order:
                    continue
                rec = self.cas.get_action(dkey)
                if rec and isinstance(rec.get("outputs"), dict):
                    try:
                        blobs = {r: self.cas.get_blob(d) for r, d in rec["outputs"].items()}
                        produced = self.sandbox.materialize_from_bytes(self.targets[dep_name], blobs)
                        dep_output_paths[dep_name] = produced
                        dep_output_digests[dep_name] = dict(rec["outputs"])
                        dep_action_keys[dep_name] = dkey
                    except (CacheError, OSError, KeyError):
                        pass

        def run_one(name: str) -> TargetOutcome:
            st = time.perf_counter()
            eff = self._effective_target(self.targets[name], profile)
            with self._build_lock:
                d_digests = {}
                d_paths = {}
                d_keys = {}
                for d in eff.deps:
                    if d in dep_output_digests:
                        d_digests[d] = dict(dep_output_digests[d])
                    elif _precomputed_keys and d in _precomputed_keys:
                        rec = self.cas.get_action(_precomputed_keys[d][0])
                        if rec and isinstance(rec.get("outputs"), dict):
                            d_digests[d] = dict(rec["outputs"])
                    if d in dep_output_paths:
                        d_paths[d] = dict(dep_output_paths[d])
                    if d in dep_action_keys:
                        d_keys[d] = dep_action_keys[d]
                    elif _precomputed_keys and d in _precomputed_keys:
                        d_keys[d] = _precomputed_keys[d][0]
            dyn_current = self._dynamic_current(name)
            action_key, fingerprint = compute_action_key(
                eff, self.workspace_dir,
                dep_output_digests=d_digests or None,
                dep_action_keys=d_keys,
                dynamic_dep_digests=dyn_current,
            )
            corrupt_flag = False
            dyn_mismatch = False

            # Local cache
            cached = self.cas.get_action(action_key)
            if cached is not None and not self._dynamic_matches(cached)[0]:
                dyn_mismatch = True
                cached = None
            if cached is not None:
                out_map = cached.get("outputs", {}) if isinstance(cached.get("outputs", {}), dict) else {}
                try:
                    if not all(r in out_map for r in eff.outputs):
                        raise CacheError(f"Cached entry for {name} missing outputs")
                    blobs = {r: self.cas.get_blob(out_map[r]) for r in eff.outputs}
                except (CacheError, OSError, KeyError) as exc:
                    corrupt_flag = True
                    warnings.append(f"corrupt local cache for {name}: {exc}")
                    try:
                        self.cas.delete_action(action_key)
                    except Exception:
                        pass
                    cached = None
                else:
                    if isinstance(cached.get("dynamic_deps"), dict):
                        self.cas.put_dynamic_deps(name, dict(cached["dynamic_deps"]))
                    intact, _problems = self._outputs_intact(eff, out_map)
                    if not intact:
                        produced = self.sandbox.materialize_from_bytes(eff, blobs)
                    else:
                        produced = {rel: self.sandbox.target_output_dir(name) / rel for rel in eff.outputs}
                    with self._build_lock:
                        dep_output_paths[name] = produced
                        dep_output_digests[name] = dict(out_map)
                        dep_action_keys[name] = action_key
                        self._last_session_digests.update(out_map.values())
                    self._inc("cache_hits")
                    return TargetOutcome(
                        name=name, status=TargetStatus.CACHE_HIT, action_key=action_key,
                        output_digests=dict(out_map),
                        duration_ms=(time.perf_counter() - st) * 1000.0, reason="cache_hit",
                    )

            # Remote cache
            if self.remote_cache is not None:
                try:
                    remote_rec = self.remote_cache.get_action(action_key)
                except (RemoteCacheError, OSError) as exc:
                    self._inc("remote_errors")
                    warnings.append(f"remote lookup failed for {name}: {exc}")
                    remote_rec = None
                if remote_rec is not None and not self._dynamic_matches(remote_rec)[0]:
                    dyn_mismatch = True
                    remote_rec = None
                if remote_rec is not None:
                    try:
                        out_map = remote_rec.get("outputs", {})
                        if not isinstance(out_map, dict) or not all(r in out_map for r in eff.outputs):
                            raise RemoteCacheError(f"Remote entry for {name} missing outputs")
                        blobs = {r: self.remote_cache.get_blob(out_map[r]) for r in eff.outputs}
                        for r, data in blobs.items():
                            if sha256_bytes(data) != out_map[r]:
                                raise RemoteCacheError(f"Remote blob digest mismatch for {name}:{r}")
                        for data in blobs.values():
                            self.cas.put_blob(data)
                        self.cas.put_action(action_key, remote_rec)
                        if isinstance(remote_rec.get("dynamic_deps"), dict):
                            self.cas.put_dynamic_deps(name, dict(remote_rec["dynamic_deps"]))
                        produced = self.sandbox.materialize_from_bytes(eff, blobs)
                        with self._build_lock:
                            dep_output_paths[name] = produced
                            dep_output_digests[name] = dict(out_map)
                            dep_action_keys[name] = action_key
                            self._last_session_digests.update(out_map.values())
                        self._inc("remote_hits")
                        return TargetOutcome(
                            name=name, status=TargetStatus.REMOTE_HIT, action_key=action_key,
                            output_digests=dict(out_map),
                            duration_ms=(time.perf_counter() - st) * 1000.0, reason="remote_hit",
                        )
                    except (RemoteCacheError, CacheError, OSError, KeyError) as exc:
                        self._inc("remote_errors")
                        warnings.append(f"remote hit failed for {name}, falling back: {exc}")
                        # fall through to local execution

            # Cache miss: execute
            self._inc("cache_misses")
            reason, _diag = self._diagnose(name, fingerprint)
            if corrupt_flag:
                reason = "corrupt_cache"
            elif dyn_mismatch:
                reason = "dynamic_dep_changed"
            src_files = resolve_sources(self.workspace_dir, eff.sources)
            try:
                produced = self.sandbox.run(eff, src_files, d_paths)
            except ExecutionError as exc:
                self._inc("targets_failed")
                return TargetOutcome(
                    name=name, status=TargetStatus.FAILED, action_key=action_key,
                    duration_ms=(time.perf_counter() - st) * 1000.0,
                    error=str(exc), reason="execution_failed",
                )
            discovered = list(self.sandbox.discovered_deps_by_target.get(name, []))
            dyn_new: dict[str, str] = {}
            for rel in sorted(discovered):
                p = self.workspace_dir / rel
                dyn_new[rel] = sha256_file(p) if p.is_file() else "missing"
            # Canonical key including discovered dynamic deps.
            canonical_key, canonical_fp = compute_action_key(
                eff, self.workspace_dir,
                dep_output_digests=d_digests or None,
                dep_action_keys=d_keys,
                dynamic_dep_digests=dyn_new,
            )
            out_digests = {rel: self.cas.put_file(p) for rel, p in produced.items()}
            record = {
                "target": name,
                "action_key": canonical_key,
                "toolchain": eff.toolchain,
                "action": eff.action,
                "deps": list(eff.deps),
                "env": dict(sorted(eff.env.items())),
                "params": dict(eff.params),
                "outputs": out_digests,
                "fingerprint": canonical_fp,
                "dynamic_deps": dyn_new,
            }
            self.cas.put_action(canonical_key, record)
            self.cas.put_dynamic_deps(name, dyn_new)
            if push_remote and self.remote_cache is not None:
                try:
                    # Blobs first, verified, then the action entry.
                    blob_ok = True
                    for rel, dig in out_digests.items():
                        data = produced[rel].read_bytes()
                        if sha256_bytes(data) != dig:
                            blob_ok = False
                            break
                        self.remote_cache.put_blob(dig, data)
                    if blob_ok:
                        self.remote_cache.put_action(canonical_key, record)
                    else:
                        warnings.append(f"remote push skipped for {name}: blob digest mismatch")
                except (RemoteCacheError, OSError) as exc:
                    self._inc("remote_errors")
                    warnings.append(f"remote push failed for {name}: {exc}")
            with self._build_lock:
                dep_output_paths[name] = produced
                dep_output_digests[name] = out_digests
                dep_action_keys[name] = canonical_key
                self._last_session_digests.update(out_digests.values())
            self._inc("targets_built")
            return TargetOutcome(
                name=name, status=TargetStatus.BUILT, action_key=canonical_key,
                output_digests=out_digests,
                duration_ms=(time.perf_counter() - st) * 1000.0, reason=reason,
            )

        outcomes = self.executor.execute(
            self.graph, order, run_one, workers=workers, keep_going=keep_going
        )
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
            ok=ok, outcomes=outcomes, reasons=reasons,
            warnings=warnings, duration_ms=(time.perf_counter() - t0) * 1000.0,
        )

    def explain(self, target_name: str, profile: str | None = None) -> dict[str, Any]:
        """Explain whether `target_name` is cached or why it needs to rebuild."""
        if self.graph is None or target_name not in self.targets:
            raise ForgeError(f"Unknown target: {target_name}")
        self._resolve_profile(profile)
        order = self.graph.subgraph([target_name])
        computed = self._compute_keys_for_order(order, profile)
        key, fp, _dyn = computed[target_name]
        eff = self._effective_target(self.targets[target_name], profile)
        cached = self.cas.get_action(key)
        if cached is not None and not self._dynamic_matches(cached)[0]:
            _ok, changed = self._dynamic_matches(cached)
            return {
                "target": target_name, "would_rebuild": True, "reason": "dynamic_dep_changed",
                "details": {"dynamic_deps_changed": changed, "action_key": key},
                "action_key": key, "cached": True, "profile": profile,
                "env": dict(sorted(eff.env.items())), "toolchain": eff.toolchain,
            }
        if cached is not None:
            out_map = cached.get("outputs", {}) if isinstance(cached.get("outputs", {}), dict) else {}
            try:
                if not all(r in out_map for r in eff.outputs):
                    raise CacheError("cached entry missing outputs")
                for r in eff.outputs:
                    self.cas.get_blob(out_map[r])
            except (CacheError, OSError, KeyError) as exc:
                return {
                    "target": target_name, "would_rebuild": True, "reason": "corrupt_cache",
                    "details": {"error": str(exc), "action_key": key},
                    "action_key": key, "cached": True, "profile": profile,
                    "env": dict(sorted(eff.env.items())), "toolchain": eff.toolchain,
                }
            intact, problems = self._outputs_intact(eff, out_map)
            if not intact:
                return {
                    "target": target_name, "would_rebuild": True, "reason": "missing_output",
                    "details": {"problems": problems, "action_key": key},
                    "action_key": key, "cached": True, "profile": profile,
                    "env": dict(sorted(eff.env.items())), "toolchain": eff.toolchain,
                }
            return {
                "target": target_name, "would_rebuild": False, "reason": "cache_hit",
                "details": {"action_key": key, "outputs": dict(out_map)},
                "action_key": key, "cached": True, "profile": profile,
                "env": dict(sorted(eff.env.items())), "toolchain": eff.toolchain,
            }
        reason, details = self._diagnose(target_name, fp)
        details = dict(details)
        details.setdefault("action_key", key)
        return {
            "target": target_name, "would_rebuild": True, "reason": reason,
            "details": details, "action_key": key, "cached": False, "profile": profile,
            "env": dict(sorted(eff.env.items())), "toolchain": eff.toolchain,
        }

    def plan_affected(self, changed_files: list[str], profile: str | None = None) -> list[str]:
        """Return topological list of targets affected by `changed_files`."""
        if self.graph is None:
            raise ForgeError("No manifest loaded")
        if profile is not None:
            self._resolve_profile(profile)
        changed = [_norm_rel(c, self.workspace_dir) for c in changed_files]
        changed_set = set(changed)
        direct: set[str] = set()
        for name, t in self.targets.items():
            dyn = self.cas.get_dynamic_deps(name)
            if any(rel in changed_set for rel in dyn):
                direct.add(name)
                continue
            for pat in t.sources:
                norm_pat = pat.replace("\\", "/")
                for c in changed:
                    if fnmatch.fnmatchcase(c, norm_pat) or c == norm_pat:
                        direct.add(name)
                        break
                if name in direct:
                    break
        affected: set[str] = set(direct)
        for name in direct:
            affected.update(self.graph.transitive_dependents(name))
        return [n for n in self.graph.subgraph() if n in affected]

    def build_affected(
        self,
        changed_files: list[str],
        workers: int = 1,
        keep_going: bool = False,
        push_remote: bool = False,
        profile: str | None = None,
    ) -> BuildResult:
        """Rebuild only the targets affected by `changed_files`."""
        affected = self.plan_affected(changed_files, profile=profile)
        if not affected:
            return BuildResult(ok=True)
        # Restricted build when every dep of an affected target is cached.
        try:
            expanded = self.graph.subgraph(affected)
            computed = self._compute_keys_for_order(expanded, profile)
            all_cached = all(
                self.cas.get_action(computed[d][0]) is not None
                for name in affected for d in self.targets[name].deps
            )
            if all_cached:
                return self.build(
                    targets=affected, workers=workers, keep_going=keep_going,
                    push_remote=push_remote, profile=profile,
                    _restricted=True, _precomputed_keys=computed,
                )
        except Exception:
            pass
        return self.build(
            targets=affected, workers=workers, keep_going=keep_going,
            push_remote=push_remote, profile=profile,
        )

    def sync_remote(self, direction: str = "both") -> dict[str, Any]:
        """Synchronize local CAS with configured remote cache."""
        if self.remote_cache is None:
            raise ForgeError("No remote cache configured")
        if direction not in ("push", "pull", "both"):
            raise ForgeError(f"Invalid sync direction: {direction}")
        summary: dict[str, Any] = {
            "direction": direction, "pushed_actions": 0, "pushed_blobs": 0,
            "pulled_actions": 0, "pulled_blobs": 0, "errors": [],
        }
        errors: list[str] = summary["errors"]
        # Offline probe: return a clean summary instead of crashing.
        try:
            self.remote_cache.list_action_keys()
        except (RemoteCacheError, OSError) as exc:
            errors.append(str(exc))
            return summary

        def do_pull() -> None:
            try:
                keys = self.remote_cache.list_action_keys()
            except (RemoteCacheError, OSError) as exc:
                errors.append(str(exc))
                return
            for key in keys:
                try:
                    rec = self.remote_cache.get_action(key)
                    if rec is None:
                        continue
                    out_map = rec.get("outputs", {})
                    if not isinstance(out_map, dict):
                        errors.append(f"skipping corrupt remote action {key}: bad outputs")
                        continue
                    blobs: dict[str, bytes] = {}
                    for rel, dig in out_map.items():
                        blobs[rel] = self.remote_cache.get_blob(dig)
                        if sha256_bytes(blobs[rel]) != dig:
                            raise RemoteCacheError(f"digest mismatch {dig}")
                    for rel, data in blobs.items():
                        if not self.cas.has_blob(out_map[rel]):
                            self.cas.put_blob(data)
                            summary["pulled_blobs"] += 1
                        else:
                            self.cas.put_blob(data)
                    if self.cas.get_action(key) is None:
                        self.cas.put_action(key, rec)
                        summary["pulled_actions"] += 1
                    if isinstance(rec.get("target"), str) and isinstance(rec.get("dynamic_deps"), dict):
                        self.cas.put_dynamic_deps(rec["target"], dict(rec["dynamic_deps"]))
                except (RemoteCacheError, CacheError, OSError, KeyError) as exc:
                    errors.append(f"pull {key}: {exc}")

        def do_push() -> None:
            for key, rec in sorted(self.cas.all_actions().items()):
                try:
                    out_map = rec.get("outputs", {})
                    if not isinstance(out_map, dict):
                        errors.append(f"skipping local action {key}: bad outputs")
                        continue
                    # Blobs first.
                    for dig in out_map.values():
                        if not isinstance(dig, str):
                            continue
                        if self.remote_cache.has_blob(dig):
                            continue
                        data = self.cas.get_blob(dig)
                        self.remote_cache.put_blob(dig, data)
                        summary["pushed_blobs"] += 1
                    if not self.remote_cache.has_action(key):
                        self.remote_cache.put_action(key, rec)
                        summary["pushed_actions"] += 1
                except (RemoteCacheError, CacheError, OSError, KeyError) as exc:
                    errors.append(f"push {key}: {exc}")

        if direction in ("pull", "both"):
            do_pull()
        if direction in ("push", "both"):
            do_push()
        try:
            self.cas.flush()
        except Exception:
            pass
        return summary

    def write_lockfile(self, targets: list[str] | None = None, profile: str | None = None) -> Path:
        if self.graph is None:
            raise ForgeError("No manifest loaded")
        self._resolve_profile(profile)
        order = self.graph.subgraph(targets)
        computed = self._compute_keys_for_order(order, profile)
        entries: dict[str, dict[str, Any]] = {}
        for name in order:
            eff = self._effective_target(self.targets[name], profile)
            key = computed[name][0]
            rec = self.cas.get_action(key)
            out_digests = dict(rec["outputs"]) if rec and isinstance(rec.get("outputs"), dict) else {}
            entries[name] = {
                "action": eff.action,
                "toolchain": eff.toolchain,
                "action_key": key,
                "deps": list(eff.deps),
                "outputs": out_digests,
                "env": dict(sorted(eff.env.items())),
                "params": dict(eff.params),
            }
        self.lockfile.write(entries, profile=profile)
        return self.lock_path

    def verify_lockfile(self, targets: list[str] | None = None, profile: str | None = None) -> dict[str, Any]:
        if self.graph is None:
            raise ForgeError("No manifest loaded")
        self._resolve_profile(profile)
        order = self.graph.subgraph(targets)
        computed = self._compute_keys_for_order(order, profile)
        current: dict[str, dict[str, Any]] = {}
        for name in order:
            eff = self._effective_target(self.targets[name], profile)
            key = computed[name][0]
            rec = self.cas.get_action(key)
            out_digests = dict(rec["outputs"]) if rec and isinstance(rec.get("outputs"), dict) else {}
            current[name] = {
                "action": eff.action,
                "toolchain": eff.toolchain,
                "action_key": key,
                "deps": list(eff.deps),
                "outputs": out_digests,
                "env": dict(sorted(eff.env.items())),
                "params": dict(eff.params),
            }
        return self.lockfile.verify(current, has_blob=self.cas.has_blob)

    def gc(self) -> dict[str, int]:
        """Run CAS garbage collection, preserving action & lockfile pins."""
        try:
            pinned = self.lockfile.pinned_digests()
        except Exception:
            pinned = set()
        keep = set(self._last_session_digests) | pinned
        return self.cas.gc(keep_digests=keep)

    def clean(self) -> None:
        """Remove materialized output directory."""
        if self.build_dir.exists():
            shutil.rmtree(self.build_dir)

    def stats(self) -> dict[str, Any]:
        # Read-only: copy counters, scan CAS, mutate nothing.
        with self._stats_lock:
            out = dict(self._stats)
        out["cas"] = self.cas.stats()
        out["targets_loaded"] = len(self.targets)
        return out
