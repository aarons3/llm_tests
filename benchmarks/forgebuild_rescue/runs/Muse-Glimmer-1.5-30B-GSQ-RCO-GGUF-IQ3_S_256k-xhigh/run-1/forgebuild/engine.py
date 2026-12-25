"""Top-level BuildEngine facade coordinating manifest, graph, CAS, remote cache, and executor."""

from __future__ import annotations

import fnmatch
import re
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


def _glob_to_regex(pat: str) -> re.Pattern:
    """Translate glob pattern to regex: * -> [^/]*, ** -> .*, ? -> [^/], [] classes."""
    i = 0
    out = []
    while i < len(pat):
        c = pat[i]
        if c == "*":
            if i + 1 < len(pat) and pat[i + 1] == "*":
                out.append(".*")
                i += 2
                # swallow a following '/' so **/ matches zero dirs
                if i < len(pat) and pat[i] == "/":
                    out.append("(?:/)?")
                    i += 1
            else:
                out.append("[^/]*")
                i += 1
        elif c == "?":
            out.append("[^/]")
            i += 1
        elif c == "[":
            j = pat.find("]", i + 1)
            if j == -1:
                out.append(re.escape(c))
                i += 1
            else:
                out.append(pat[i : j + 1])
                i = j + 1
        else:
            out.append(re.escape(c))
            i += 1
    return re.compile("^" + "".join(out) + "$")


def _pattern_matches(pattern: str, rel_path: str) -> bool:
    if pattern == rel_path:
        return True
    # Exact fnmatch fallback for simple patterns
    try:
        if fnmatch.fnmatchcase(rel_path, pattern):
            # fnmatch * crosses '/', which is too permissive for src/*.txt
            # Verify with glob regex when pattern contains '/' and single '*'
            # Use regex as authority when pattern has '*'
            if "*" in pattern:
                return bool(_glob_to_regex(pattern).match(rel_path))
            return True
    except Exception:
        pass
    try:
        return bool(_glob_to_regex(pattern).match(rel_path))
    except Exception:
        return False


def _norm_rel(p: str) -> str:
    n = str(p).replace("\\", "/")
    while n.startswith("./"):
        n = n[2:]
    return n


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
            "builds": 0,
            "cache_hits": 0,
            "remote_hits": 0,
            "cache_misses": 0,
            "remote_errors": 0,
            "targets_built": 0,
            "targets_failed": 0,
        }
        self._stats_lock = threading.Lock()
        self._state_lock = threading.Lock()
        self._last_session_digests: set[str] = set()

    # ----- manifest / profiles -----

    def load_manifest(self, manifest: dict[str, Any] | str | Path) -> None:
        if isinstance(manifest, dict):
            self.targets, self.profiles = parse_manifest_with_profiles(manifest)
        else:
            self.targets, self.profiles = load_manifest_file_with_profiles(Path(manifest))
        self.graph = BuildGraph(self.targets)
        # Validate eagerly so cycles surface as GraphError at load time
        self.graph.subgraph(None)

    def _validate_profile(self, profile: str | None) -> None:
        if profile is not None and profile not in self.profiles:
            raise ManifestError(f"Unknown profile: {profile}")

    def _effective_targets(self, profile: str | None = None) -> dict[str, Target]:
        self._validate_profile(profile)
        if profile is None:
            return {k: Target(k, v.action, list(v.sources), list(v.deps), list(v.outputs), dict(v.env), dict(v.params), v.toolchain) for k, v in self.targets.items()}
        spec = self.profiles[profile]
        prof_env: dict[str, str] = dict(spec.get("env") or {})
        prof_toolchain = spec.get("toolchain")
        out: dict[str, Target] = {}
        for name, v in self.targets.items():
            merged_env = {**prof_env, **v.env}
            toolchain = v.toolchain
            if v.toolchain == "default" and prof_toolchain:
                toolchain = str(prof_toolchain)
            out[name] = Target(name, v.action, list(v.sources), list(v.deps), list(v.outputs), merged_env, dict(v.params), toolchain)
        return out

    def _effective_target(self, name: str, profile: str | None = None) -> Target:
        return self._effective_targets(profile)[name]

    def register_action(self, name: str, handler: ActionHandler) -> None:
        self.sandbox.register_action(name, handler)

    def output_path(self, target_name: str, rel_output: str | None = None) -> Path:
        t = self.targets[target_name]
        rel = rel_output if rel_output is not None else t.outputs[0]
        return self.sandbox.target_output_dir(target_name) / rel

    # ----- helpers for cache / fingerprint -----

    def _dyn_hashes(self, rel_paths: list[str]) -> dict[str, str]:
        result: dict[str, str] = {}
        for rel in rel_paths:
            p = self.workspace_dir / rel
            try:
                result[rel] = sha256_file(p)
            except OSError:
                result[rel] = "missing"
        return result

    def _find_previous_record(self, target_name: str, details: dict[str, Any] | None = None) -> dict[str, Any] | None:
        """Best previous record for a target (by fingerprint closeness)."""
        try:
            all_recs = self.cas.all_actions()
        except Exception:
            return None
        candidates = [rec for rec in all_recs.values() if isinstance(rec, dict) and rec.get("target") == target_name]
        if not candidates:
            return None
        if len(candidates) == 1:
            return candidates[0]
        base = self.targets.get(target_name)
        if base is None:
            return candidates[0]
        def score(rec: dict[str, Any]) -> int:
            s = 0
            fp = rec.get("fingerprint") if isinstance(rec.get("fingerprint"), dict) else {}
            if details is not None:
                if fp.get("sources") == details.get("sources"):
                    s += 10
                if fp.get("env") == details.get("env"):
                    s += 3
                if fp.get("params") == details.get("params"):
                    s += 3
                if fp.get("dep_digests") == details.get("dep_digests"):
                    s += 3
            if rec.get("action") == base.action:
                s += 1
            if rec.get("toolchain") == base.toolchain:
                s += 1
            if rec.get("deps") == list(base.deps):
                s += 1
            if isinstance(fp, dict):
                if fp.get("outputs") == list(base.outputs):
                    s += 1
            return s
        return max(candidates, key=score)

    def _diff_reason(self, target: Target, details: dict[str, Any], prev: dict[str, Any] | None) -> tuple[str, dict[str, Any]]:
        """Given a previous record, determine why the current inputs differ."""
        if prev is None:
            return "no_cache_entry", {}
        fp = prev.get("fingerprint") if isinstance(prev.get("fingerprint"), dict) else None
        # Source changes (content hashes of resolved sources)
        if fp and isinstance(fp.get("sources"), dict):
            cur_src = details.get("sources") or {}
            old_src = fp["sources"]
            if cur_src != old_src:
                changed = sorted(set(cur_src) | set(old_src))
                diff = [k for k in changed if cur_src.get(k) != old_src.get(k)]
                return "source_changed", {"changed_sources": diff, "sources": cur_src, "previous_sources": old_src}
        # Dynamic deps (checked against prev's recorded dyn deps)
        if prev.get("dynamic_deps"):
            cur_dyn = self._dyn_hashes(list(prev["dynamic_deps"]))
            old_dyn = prev.get("dynamic_dep_hashes") or {}
            if cur_dyn != old_dyn:
                diff = sorted(k for k in set(cur_dyn) | set(old_dyn) if cur_dyn.get(k) != old_dyn.get(k))
                return "dynamic_dep_changed", {"changed_dynamic_deps": diff, "dynamic_deps": cur_dyn, "previous_dynamic_deps": old_dyn}
        # env
        old_env = fp.get("env") if fp else prev.get("env")
        if isinstance(old_env, dict) and dict(target.env) != old_env:
            return "env_changed", {"env": dict(target.env), "previous_env": old_env}
        # toolchain
        old_tc = fp.get("toolchain") if fp else prev.get("toolchain")
        if old_tc is not None and old_tc != target.toolchain:
            return "toolchain_changed", {"toolchain": target.toolchain, "previous_toolchain": old_tc}
        # action
        old_action = fp.get("action") if fp else prev.get("action")
        if old_action is not None and old_action != target.action:
            return "action_changed", {"action": target.action, "previous_action": old_action}
        # params
        if fp and isinstance(fp.get("params"), dict) and fp["params"] != dict(target.params):
            return "params_changed", {"params": dict(target.params), "previous_params": fp["params"]}
        # outputs
        if fp and fp.get("outputs") != list(target.outputs):
            return "outputs_changed", {"outputs": list(target.outputs), "previous_outputs": fp.get("outputs")}
        # dep digests
        if fp and isinstance(fp.get("dep_digests"), dict):
            cur_dep = details.get("dep_digests") or {}
            if cur_dep and fp["dep_digests"] != cur_dep:
                return "dep_changed", {"dep_digests": cur_dep, "previous_dep_digests": fp["dep_digests"]}
        # Fallback: previous entry exists but key differs for another reason
        if target.deps:
            return "dep_changed", {}
        return "no_cache_entry", {}

    def _check_cached_blobs(self, target: Target, record: dict[str, Any]) -> tuple[bool, str, dict[str, Any]]:
        """Validate a cached record's outputs. Returns (ok, reason, details)."""
        out_map = record.get("outputs") or record.get("output_digests") or {}
        if not isinstance(out_map, dict):
            return False, "missing_output", {"outputs": out_map}
        for rel in target.outputs:
            if rel not in out_map:
                return False, "missing_output", {"missing": [rel]}
        # Check existence then integrity (get_blob verifies)
        for rel in target.outputs:
            digest = out_map[rel]
            if not self.cas.has_blob(digest):
                return False, "missing_output", {"missing_output": rel, "digest": digest}
            try:
                self.cas.get_blob(digest)
            except CacheError:
                return False, "corrupt_cache", {"corrupt_output": rel, "digest": digest}
        # Dynamic deps validation
        dyn_deps = record.get("dynamic_deps") or []
        if dyn_deps:
            cur = self._dyn_hashes(list(dyn_deps))
            old = record.get("dynamic_dep_hashes") or {}
            if cur != old:
                diff = sorted(k for k in set(cur) | set(old) if cur.get(k) != old.get(k))
                return False, "dynamic_dep_changed", {"changed_dynamic_deps": diff, "dynamic_deps": cur, "previous_dynamic_deps": old}
        return True, "cache_hit", {}

    # ----- build -----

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
        self._validate_profile(profile)
        effective = self._effective_targets(profile)
        t0 = time.perf_counter()
        order = self.graph.subgraph(targets)
        with self._stats_lock:
            self._stats["builds"] += 1
        with self._state_lock:
            self._last_session_digests = set()

        dep_output_paths: dict[str, dict[str, Path]] = {}
        dep_output_digests: dict[str, dict[str, str]] = {}
        warnings: list[str] = []
        warnings_lock = threading.Lock()

        def _warn(msg: str) -> None:
            with warnings_lock:
                warnings.append(msg)

        def _inc(key: str, n: int = 1) -> None:
            with self._stats_lock:
                self._stats[key] = self._stats.get(key, 0) + n

        def run_one(name: str) -> TargetOutcome:
            st = time.perf_counter()
            target = effective[name]
            # deps already completed (executor guarantees); snapshot digests/paths
            d_digests = {d: dict(dep_output_digests.get(d, {})) for d in target.deps}
            d_paths = {d: dict(dep_output_paths.get(d, {})) for d in target.deps}
            action_key, details = compute_action_key(
                target,
                self.workspace_dir,
                dep_output_digests=d_digests,
            )

            # Local cache
            hint_reason: str | None = None
            hint_details: dict[str, Any] = {}
            cached = None
            try:
                cached = self.cas.get_action(action_key)
            except Exception:
                cached = None
            if cached is not None:
                ok, reason, det = self._check_cached_blobs(target, cached)
                if ok:
                    out_map = cached.get("outputs") or cached.get("output_digests") or {}
                    try:
                        blobs = {r: self.cas.get_blob(out_map[r]) for r in target.outputs}
                    except CacheError:
                        # Race / corruption between check and fetch
                        try:
                            self.cas.delete_action(action_key)
                        except Exception:
                            pass
                        hint_reason = "corrupt_cache"
                        blobs = None  # type: ignore
                    if blobs is not None:
                        produced = self.sandbox.materialize_from_bytes(target, blobs)
                        with self._state_lock:
                            dep_output_paths[name] = produced
                            dep_output_digests[name] = dict(out_map)
                            self._last_session_digests.update(out_map.values())
                        _inc("cache_hits")
                        return TargetOutcome(
                            name=name, status=TargetStatus.CACHE_HIT, action_key=action_key,
                            output_digests=dict(out_map),
                            duration_ms=(time.perf_counter() - st) * 1000.0, reason="cache_hit",
                        )
                else:
                    hint_reason = reason
                    hint_details = det
                    if reason in ("missing_output", "corrupt_cache"):
                        try:
                            self.cas.delete_action(action_key)
                        except Exception:
                            pass
                    # fall through to remote / execution

            # Remote cache
            if self.remote_cache is not None:
                try:
                    remote_rec = self.remote_cache.get_action(action_key)
                except (RemoteCacheError, OSError, CacheError) as exc:
                    _inc("remote_errors")
                    _warn(f"Remote cache lookup failed for {name}: {exc}")
                    remote_rec = None
                if remote_rec is not None:
                    # Validate dyndeps of remote record before trusting it
                    dyn_ok = True
                    dyn_reason = ""
                    if remote_rec.get("dynamic_deps"):
                        cur_dyn = self._dyn_hashes(list(remote_rec["dynamic_deps"]))
                        if cur_dyn != (remote_rec.get("dynamic_dep_hashes") or {}):
                            dyn_ok = False
                            dyn_reason = "dynamic_dep_changed"
                    out_map = remote_rec.get("outputs") or remote_rec.get("output_digests") or {}
                    if not dyn_ok or not all(r in out_map for r in target.outputs):
                        if not dyn_ok:
                            _warn(f"Remote cache entry for {name} rejected: dynamic deps changed")
                            if hint_reason is None:
                                hint_reason = dyn_reason
                        else:
                            _warn(f"Remote cache entry for {name} missing outputs")
                    else:
                        try:
                            blobs = {r: self.remote_cache.get_blob(out_map[r]) for r in target.outputs}  # type: ignore
                            # Verify before entering local CAS (get_blob already verifies)
                            for b in blobs.values():
                                self.cas.put_blob(b)
                            self.cas.put_action(action_key, remote_rec)
                            produced = self.sandbox.materialize_from_bytes(target, blobs)
                            with self._state_lock:
                                dep_output_paths[name] = produced
                                dep_output_digests[name] = dict(out_map)
                                self._last_session_digests.update(out_map.values())
                            _inc("remote_hits")
                            return TargetOutcome(
                                name=name, status=TargetStatus.REMOTE_HIT, action_key=action_key,
                                output_digests=dict(out_map),
                                duration_ms=(time.perf_counter() - st) * 1000.0, reason="remote_hit",
                            )
                        except (RemoteCacheError, OSError, CacheError) as exc:
                            _inc("remote_errors")
                            _warn(f"Remote cache fetch failed for {name}: {exc}; falling back to local execution")

            # Cache miss: execute
            _inc("cache_misses")
            prev_record = self._find_previous_record(name, details) if hint_reason is None else None
            # If hint from local check, prefer it; otherwise diff vs prev
            src_files = resolve_sources(self.workspace_dir, target.sources)
            try:
                produced, discovered = self.sandbox.run_with_discovered(target, src_files, d_paths)
            except ExecutionError as exc:
                _inc("targets_failed")
                return TargetOutcome(
                    name=name, status=TargetStatus.FAILED, action_key=action_key,
                    duration_ms=(time.perf_counter() - st) * 1000.0, error=str(exc), reason="execution_failed",
                )
            out_digests = {rel: self.cas.put_file(p) for rel, p in produced.items()}
            dyn_hashes = self._dyn_hashes(discovered) if discovered else {}
            record: dict[str, Any] = {
                "target": name,
                "action_key": action_key,
                "action": target.action,
                "toolchain": target.toolchain,
                "env": dict(target.env),
                "params": dict(target.params),
                "outputs": out_digests,
                "output_digests": dict(out_digests),
                "deps": list(target.deps),
                "dep_digests": {d: dict(dep_output_digests.get(d, {})) for d in target.deps},
                "dynamic_deps": list(discovered),
                "dynamic_dep_hashes": dyn_hashes,
                "fingerprint": details,
            }
            self.cas.put_action(action_key, record)
            if push_remote and self.remote_cache is not None:
                try:
                    # Blobs first, verified, then action entry
                    for rel, dig in out_digests.items():
                        data = produced[rel].read_bytes()
                        self.remote_cache.put_blob(dig, data)
                        # Verify by reading back
                        self.remote_cache.get_blob(dig)
                    self.remote_cache.put_action(action_key, record)
                except (RemoteCacheError, OSError, CacheError) as exc:
                    _inc("remote_errors")
                    _warn(f"Remote push failed for {name}: {exc}")

            with self._state_lock:
                dep_output_paths[name] = produced
                dep_output_digests[name] = out_digests
                self._last_session_digests.update(out_digests.values())
            _inc("targets_built")
            if hint_reason is not None:
                reason = hint_reason
            elif prev_record is not None:
                reason, _ = self._diff_reason(target, details, prev_record)
            else:
                reason = "no_cache_entry"
            return TargetOutcome(
                name=name, status=TargetStatus.BUILT, action_key=action_key,
                output_digests=out_digests,
                duration_ms=(time.perf_counter() - st) * 1000.0, reason=reason,
            )

        self.cas.begin_batch()
        try:
            outcomes = self.executor.execute(
                self.graph, order, run_one, workers=workers, keep_going=keep_going,
            )
        finally:
            self.cas.end_batch()
        ok = all(
            o.status in (TargetStatus.BUILT, TargetStatus.CACHE_HIT, TargetStatus.REMOTE_HIT)
            for o in outcomes.values()
        ) and len(outcomes) == len(order)
        reasons = {k: v.reason for k, v in outcomes.items()}
        return BuildResult(
            ok=ok, outcomes=outcomes, reasons=reasons, warnings=warnings,
            duration_ms=(time.perf_counter() - t0) * 1000.0,
        )

    def explain(self, target_name: str, profile: str | None = None) -> dict[str, Any]:
        """Explain whether `target_name` is cached or why it needs to rebuild."""
        if self.graph is None or target_name not in self.targets:
            raise ForgeError(f"Unknown target: {target_name}")
        self._validate_profile(profile)
        effective = self._effective_targets(profile)
        order = self.graph.subgraph([target_name])
        info: dict[str, dict[str, Any]] = {}
        for name in order:
            target = effective[name]
            dep_hit: dict[str, bool] = {}
            dep_digests: dict[str, dict[str, str]] = {}
            for d in target.deps:
                dep_hit[d] = bool(info.get(d, {}).get("hit"))
                if dep_hit[d]:
                    dep_digests[d] = info[d].get("output_digests", {})
            all_deps_hit = all(dep_hit.values()) if target.deps else True
            action_key, details = compute_action_key(target, self.workspace_dir, dep_output_digests=dep_digests)
            prev = self._find_previous_record(name, details)
            own_reason, own_details = self._diff_reason(target, details, prev) if prev else ("no_cache_entry", {})
            # Only treat own_reason as meaningful if prev exists and it is not fallback
            # _diff_reason returns no_cache_entry when prev is None or no diff; handle below.

            hit = False
            reason = "no_cache_entry"
            det: dict[str, Any] = {}
            output_digests: dict[str, str] = {}

            if not all_deps_hit:
                # Own changes take precedence over dep change
                if prev is not None and own_reason not in ("no_cache_entry", "dep_changed"):
                    reason = own_reason
                    det = dict(own_details)
                else:
                    # Check dyndep against prev
                    dyn_bad = False
                    if prev and prev.get("dynamic_deps"):
                        cur_dyn = self._dyn_hashes(list(prev["dynamic_deps"]))
                        if cur_dyn != (prev.get("dynamic_dep_hashes") or {}):
                            dyn_bad = True
                            det = {"changed_dynamic_deps": sorted(k for k in set(cur_dyn) | set(prev.get("dynamic_dep_hashes") or {}) if cur_dyn.get(k) != (prev.get("dynamic_dep_hashes") or {}).get(k))}
                    if dyn_bad:
                        reason = "dynamic_dep_changed"
                    else:
                        reason = "dep_changed"
                        det = {"changed_deps": [d for d, h in dep_hit.items() if not h]}
            else:
                cached = None
                try:
                    cached = self.cas.get_action(action_key)
                except Exception:
                    cached = None
                if cached is not None:
                    ok, r, d = self._check_cached_blobs(target, cached)
                    if ok:
                        hit = True
                        reason = "cache_hit"
                        det = {"action_key": action_key, "outputs": cached.get("outputs", {})}
                        output_digests = dict(cached.get("outputs") or cached.get("output_digests") or {})
                    else:
                        reason = r
                        det = dict(d)
                        det.setdefault("action_key", action_key)
                elif prev is not None:
                    if own_reason not in ("no_cache_entry",):
                        reason = own_reason
                        det = dict(own_details)
                    elif target.deps and prev.get("fingerprint") and isinstance(prev["fingerprint"].get("dep_digests"), dict):
                        # dep digests differ from stored (deps hit but new digests)
                        if prev["fingerprint"]["dep_digests"] != (details.get("dep_digests") or {}):
                            reason = "dep_changed"
                            det = {"dep_digests": details.get("dep_digests"), "previous_dep_digests": prev["fingerprint"]["dep_digests"]}
                        else:
                            reason = "no_cache_entry"
                    else:
                        reason = "no_cache_entry"
                        det = {}
                else:
                    reason = "no_cache_entry"
                    det = {}
            info[name] = {
                "hit": hit,
                "reason": reason,
                "details": det,
                "action_key": action_key,
                "output_digests": output_digests,
            }
        entry = info[target_name]
        return {
            "target": target_name,
            "would_rebuild": not entry["hit"],
            "reason": entry["reason"],
            "details": entry["details"],
            "action_key": entry["action_key"],
            "cached": entry["hit"],
            "hit": entry["hit"],
        }

    def plan_affected(self, changed_files: list[str]) -> list[str]:
        """Return topological list of targets affected by `changed_files`."""
        if self.graph is None:
            raise ForgeError("No manifest loaded")
        changed_norm = [_norm_rel(c) for c in changed_files]
        if not changed_norm:
            return []
        direct: set[str] = set()
        # Static sources / globs
        for name, t in self.targets.items():
            for pat in t.sources:
                for cf in changed_norm:
                    if _pattern_matches(pat, cf):
                        direct.add(name)
                        break
                if name in direct:
                    break
        # Dynamic deps: prefer exact-key cached record, fallback to any record for target
        # Compute in topo order using cached dep digests when available
        order_all = self.graph.subgraph(None)
        dep_digests_cache: dict[str, dict[str, str]] = {}
        for name in order_all:
            t = self.targets[name]
            d_digests = {d: dep_digests_cache.get(d, {}) for d in t.deps}
            try:
                key, _ = compute_action_key(t, self.workspace_dir, dep_output_digests=d_digests)
            except Exception:
                key = None
            rec = None
            if key:
                try:
                    rec = self.cas.get_action(key)
                except Exception:
                    rec = None
            dyn_deps: list[str] = []
            if rec is not None:
                # Exact-key record is authoritative, even if dyn_deps is empty
                dyn_deps = list(rec.get("dynamic_deps") or [])
                if rec.get("outputs"):
                    dep_digests_cache[name] = dict(rec["outputs"])
            else:
                # No exact-key record: fall back to the closest previous record
                prev = self._find_previous_record(name)
                if prev and prev.get("dynamic_deps"):
                    dyn_deps = list(prev["dynamic_deps"])
            for cf in changed_norm:
                if cf in dyn_deps:
                    direct.add(name)
                    break
        affected = set(direct)
        for name in direct:
            affected |= self.graph.transitive_dependents(name)
        # Topological order filtered to affected
        return [n for n in order_all if n in affected]

    def build_affected(
        self,
        changed_files: list[str],
        workers: int = 1,
        keep_going: bool = False,
        push_remote: bool = False,
        profile: str | None = None,
    ) -> BuildResult:
        """Rebuild only the targets affected by `changed_files`."""
        self._validate_profile(profile)
        affected = self.plan_affected(changed_files)
        if not affected:
            return BuildResult(ok=True)
        return self.build(
            targets=affected,
            workers=workers,
            keep_going=keep_going,
            push_remote=push_remote,
            profile=profile,
        )

    def sync_remote(self, direction: str = "both") -> dict[str, Any]:
        """Synchronize local CAS with configured remote cache."""
        if self.remote_cache is None:
            raise ForgeError("No remote cache configured")
        if direction not in ("push", "pull", "both"):
            raise ForgeError(f"Invalid sync direction: {direction}")
        result: dict[str, Any] = {
            "direction": direction,
            "pushed_actions": 0,
            "pushed_blobs": 0,
            "pulled_actions": 0,
            "pulled_blobs": 0,
            "errors": [],
        }
        errors: list[str] = result["errors"]  # type: ignore

        def _remote_err(msg: str) -> None:
            with self._stats_lock:
                self._stats["remote_errors"] = self._stats.get("remote_errors", 0) + 1
            errors.append(msg)

        if direction in ("push", "both"):
            try:
                local_actions = self.cas.all_actions()
            except Exception as exc:
                errors.append(f"Failed to read local actions: {exc}")
                local_actions = {}
            for key in sorted(local_actions):
                rec = local_actions[key]
                if not isinstance(rec, dict):
                    continue
                out_map = rec.get("outputs") or rec.get("output_digests") or {}
                if not isinstance(out_map, dict) or not out_map:
                    continue
                try:
                    existing = self.remote_cache.get_action(key)
                except (RemoteCacheError, OSError) as exc:
                    _remote_err(f"push {key}: remote lookup failed: {exc}")
                    continue
                if existing is not None and existing == rec:
                    continue
                # Blobs first
                ok = True
                for digest in out_map.values():
                    try:
                        if self.remote_cache.has_blob(digest):
                            continue
                        try:
                            data = self.cas.get_blob(digest)
                        except CacheError as exc:
                            errors.append(f"push {key}: local blob {digest} unavailable: {exc}")
                            ok = False
                            break
                        self.remote_cache.put_blob(digest, data)
                        # verify
                        self.remote_cache.get_blob(digest)
                        result["pushed_blobs"] += 1
                    except (RemoteCacheError, OSError, CacheError) as exc:
                        _remote_err(f"push {key}: blob {digest} failed: {exc}")
                        ok = False
                        break
                if not ok:
                    continue
                try:
                    self.remote_cache.put_action(key, rec)
                    result["pushed_actions"] += 1
                except (RemoteCacheError, OSError) as exc:
                    _remote_err(f"push {key}: put_action failed: {exc}")

        if direction in ("pull", "both"):
            try:
                keys = self.remote_cache.list_action_keys()
            except (RemoteCacheError, OSError) as exc:
                _remote_err(f"pull: list_action_keys failed: {exc}")
                keys = []
            for key in keys:
                try:
                    rec = self.remote_cache.get_action(key)
                except (RemoteCacheError, OSError) as exc:
                    _remote_err(f"pull {key}: get_action failed: {exc}")
                    continue
                if rec is None or not isinstance(rec, dict):
                    continue
                existing_local = None
                try:
                    existing_local = self.cas.get_action(key)
                except Exception:
                    existing_local = None
                if existing_local is not None and existing_local == rec:
                    continue
                out_map = rec.get("outputs") or rec.get("output_digests") or {}
                if not isinstance(out_map, dict) or not out_map:
                    errors.append(f"pull {key}: missing outputs")
                    continue
                ok = True
                fetched = 0
                for digest in out_map.values():
                    try:
                        if self.cas.has_blob(digest):
                            # verify existing
                            try:
                                self.cas.get_blob(digest)
                            except CacheError:
                                data = self.remote_cache.get_blob(digest)
                                self.cas.put_blob(data)
                                fetched += 1
                            continue
                        data = self.remote_cache.get_blob(digest)
                        self.cas.put_blob(data)
                        fetched += 1
                    except (RemoteCacheError, OSError, CacheError) as exc:
                        _remote_err(f"pull {key}: blob {digest} failed: {exc}")
                        ok = False
                        break
                if not ok:
                    continue
                try:
                    self.cas.put_action(key, rec)
                    result["pulled_actions"] += 1
                    result["pulled_blobs"] += fetched
                except Exception as exc:
                    errors.append(f"pull {key}: local put_action failed: {exc}")
        return result

    def write_lockfile(self, targets: list[str] | None = None, profile: str | None = None) -> Path:
        if self.graph is None:
            raise ForgeError("No manifest loaded")
        self._validate_profile(profile)
        effective = self._effective_targets(profile)
        order = self.graph.subgraph(targets)
        entries: dict[str, dict[str, Any]] = {}
        dep_digests_map: dict[str, dict[str, str]] = {}
        for name in order:
            t = effective[name]
            d_digests = {d: dep_digests_map.get(d, {}) for d in t.deps}
            key, details = compute_action_key(t, self.workspace_dir, dep_output_digests=d_digests)
            outputs: dict[str, str] = {}
            try:
                rec = self.cas.get_action(key)
            except Exception:
                rec = None
            if rec and isinstance(rec.get("outputs"), dict):
                outputs = dict(rec["outputs"])
                dep_digests_map[name] = outputs
            entries[name] = {
                "action": t.action,
                "toolchain": t.toolchain,
                "env": dict(t.env),
                "params": dict(t.params),
                "deps": list(t.deps),
                "action_key": key,
                "outputs": outputs,
                "output_digests": dict(outputs),
            }
        self.lockfile.write(entries)
        return self.lock_path

    def verify_lockfile(self, targets: list[str] | None = None, profile: str | None = None) -> dict[str, Any]:
        if self.graph is None:
            raise ForgeError("No manifest loaded")
        self._validate_profile(profile)
        effective = self._effective_targets(profile)
        order = self.graph.subgraph(targets)
        current: dict[str, dict[str, Any]] = {}
        dep_digests_map: dict[str, dict[str, str]] = {}
        for name in order:
            t = effective[name]
            d_digests = {d: dep_digests_map.get(d, {}) for d in t.deps}
            key, details = compute_action_key(t, self.workspace_dir, dep_output_digests=d_digests)
            outputs: dict[str, str] = {}
            try:
                rec = self.cas.get_action(key)
            except Exception:
                rec = None
            if rec and isinstance(rec.get("outputs"), dict):
                outputs = dict(rec["outputs"])
                dep_digests_map[name] = outputs
            current[name] = {
                "action": t.action,
                "toolchain": t.toolchain,
                "env": dict(t.env),
                "params": dict(t.params),
                "deps": list(t.deps),
                "action_key": key,
                "outputs": outputs,
                "output_digests": dict(outputs),
            }
        return self.lockfile.verify(current, has_blob=self.cas.has_blob)

    def gc(self) -> dict[str, int]:
        """Run CAS garbage collection."""
        keep: set[str] = set(self._last_session_digests)
        try:
            keep |= self.lockfile.pinned_digests()
        except Exception:
            pass
        try:
            keep |= self.cas._referenced_digests(self.cas.all_actions())
        except Exception:
            pass
        return self.cas.gc(keep_digests=keep)

    def clean(self) -> None:
        """Remove materialized output directory."""
        if self.build_dir.exists():
            shutil.rmtree(self.build_dir)

    def stats(self) -> dict[str, Any]:
        # Read-only: do not mutate _stats or write CAS index
        out = dict(self._stats)
        out["cas"] = self.cas.stats()
        out["targets_loaded"] = len(self.targets)
        return out
