"""Top-level BuildEngine facade coordinating manifest, graph, CAS, remote cache, and executor."""

from __future__ import annotations

import glob as globlib
import re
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
from .hasher import DigestCache, compute_action_key, resolve_sources
from .lockfile import LockfileManager
from .manifest import load_manifest_data, parse_manifest, parse_profiles
from .models import BuildResult, Target, TargetOutcome, TargetStatus
from .remote_cache import RemoteCache
from .sandbox import ActionHandler, SandboxRunner

_HIT_STATUSES = (TargetStatus.BUILT, TargetStatus.CACHE_HIT, TargetStatus.REMOTE_HIT)


class _SkipRecord(Exception):
    """Internal control-flow: skip syncing one action record."""


class _CacheMiss(Exception):
    def __init__(self, reason: str, detail: str = "") -> None:
        super().__init__(reason)
        self.reason = reason
        self.detail = detail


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
        self.digest_cache = DigestCache()
        self._eff_cache: dict[str | None, dict[str, Target]] = {}
        self._topo_cache: list[str] | None = None

    # ---------------------------------------------------------------- manifest

    def load_manifest(self, manifest: dict[str, Any] | str | Path) -> None:
        data: Any = manifest
        if not isinstance(data, dict):
            data = load_manifest_data(Path(data))
        if not isinstance(data, dict):
            raise ManifestError("Manifest must be a JSON object")
        self.targets = parse_manifest(data)
        self.profiles = parse_profiles(data)
        self.graph = BuildGraph(self.targets)
        self._eff_cache = {}
        self._topo_cache = None

    def register_action(self, name: str, handler: ActionHandler) -> None:
        self.sandbox.register_action(name, handler)

    def output_path(self, target_name: str, rel_output: str | None = None) -> Path:
        t = self.targets[target_name]
        rel = rel_output if rel_output is not None else t.outputs[0]
        return self.sandbox.target_output_dir(target_name) / rel

    def _bump(self, key: str, amount: int = 1) -> None:
        with self._stats_lock:
            self._stats[key] += amount

    def _warn(self, warnings: list[str], msg: str) -> None:
        with self._stats_lock:
            warnings.append(msg)

    # --------------------------------------------------------------- profiles

    def _effective_targets(self, profile: str | None) -> dict[str, Target]:
        """Targets as seen by a build: profile env merges beneath target env; profile
        toolchain applies only to targets whose toolchain is 'default'."""
        if not profile:
            return self.targets
        if profile not in self.profiles:
            known = ", ".join(sorted(self.profiles)) or "(none defined)"
            raise ManifestError(f"Unknown profile '{profile}'. Defined profiles: {known}")
        cached = self._eff_cache.get(profile)
        if cached is not None:
            return cached
        spec = self.profiles[profile]
        eff: dict[str, Target] = {}
        for name, t in self.targets.items():
            env = {**spec["env"], **t.env}
            toolchain = spec["toolchain"] if (t.toolchain == "default" and spec["toolchain"]) else t.toolchain
            if env == t.env and toolchain == t.toolchain:
                eff[name] = t
            else:
                eff[name] = replace(t, env=env, toolchain=toolchain)
        self._eff_cache[profile] = eff
        return eff

    # ------------------------------------------------------- record utilities

    def _latest_record(self, target_name: str) -> dict[str, Any] | None:
        return self.cas.latest_action_for_target(target_name)

    def _current_fingerprint(
        self,
        target: Target,
        dep_digests: dict[str, dict[str, str]],
    ) -> tuple[str, dict[str, Any]]:
        return compute_action_key(
            target,
            self.workspace_dir,
            dep_output_digests=dep_digests,
            all_targets=self.targets,
            hasher=self.digest_cache,
        )

    def _classify_reason(self, target_name: str, fp: dict[str, Any]) -> str:
        """Fine-grained reason for why the current fingerprint has no cache entry."""
        latest = self._latest_record(target_name)
        if latest is None:
            return "no_cache_entry"
        old = latest.get("fingerprint") or {}
        if not old:
            return "no_cache_entry"
        if old.get("action") != fp["action"]:
            return "action_changed"
        if old.get("params") != fp["params"]:
            return "params_changed"
        if old.get("env") != fp["env"]:
            return "env_changed"
        if old.get("toolchain") != fp["toolchain"]:
            return "toolchain_changed"
        if old.get("sources") != fp["sources"]:
            return "source_changed"
        if old.get("deps") != fp["deps"]:
            return "dep_changed"
        return "no_cache_entry"

    def _dep_output_digests_from_cache(self, target: Target) -> dict[str, dict[str, str]]:
        """Best-effort dep output digests (from the newest CAS record for each dep)."""
        out: dict[str, dict[str, str]] = {}
        for d in target.deps:
            rec = self._latest_record(d)
            if rec is not None and isinstance(rec.get("outputs"), dict):
                out[d] = dict(rec["outputs"])
        return out

    def _dyn_dep_drift(self, record: dict[str, Any]) -> list[str]:
        """Dynamic deps from a cached record that changed or vanished on disk."""
        bad: list[str] = []
        dyn = record.get("dynamic_deps")
        if not isinstance(dyn, dict):
            return bad
        for rel, digest in sorted(dyn.items()):
            cur = self.digest_cache.file_digest(self.workspace_dir / str(rel).replace("\\", "/"))
            if cur is None or cur != digest:
                bad.append(str(rel))
        return bad

    def _outputs_tampered(self, target: Target, out_map: dict[str, str]) -> list[str]:
        bad: list[str] = []
        out_dir = self.sandbox.target_output_dir(target.name)
        for rel, digest in out_map.items():
            p = out_dir / rel
            if p.is_file():
                if self.digest_cache.file_digest(p) != digest:
                    bad.append(rel)
        return bad

    # ------------------------------------------------------------ build()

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
        eff = self._effective_targets(profile)
        t0 = time.perf_counter()
        order = self.graph.subgraph(targets)
        self._bump("builds")

        dep_output_paths: dict[str, dict[str, Path]] = {}
        dep_output_digests: dict[str, dict[str, str]] = {}
        warnings: list[str] = []

        def run_one(name: str) -> TargetOutcome:
            st = time.perf_counter()
            target = eff[name]
            d_digests = {d: dep_output_digests.get(d, {}) for d in target.deps}
            d_paths = {d: dep_output_paths.get(d, {}) for d in target.deps}
            action_key, fp = self._current_fingerprint(target, d_digests)
            reason = "no_cache_entry"

            # ---- 1. local action cache
            rec = self.cas.get_action(action_key)
            if rec is not None:
                try:
                    reason = self._materialize_from_record(target, action_key, rec, dep_output_paths, dep_output_digests)
                    if reason == "output_tampered":
                        self._warn(
                            warnings,
                            f"outputs for '{name}' were tampered with externally; re-materialized verified artifact from CAS",
                        )
                    self._bump("cache_hits")
                    return TargetOutcome(
                        name=name,
                        status=TargetStatus.CACHE_HIT,
                        action_key=action_key,
                        output_digests=dict(rec.get("outputs", {})),
                        duration_ms=(time.perf_counter() - st) * 1000.0,
                        reason=reason,
                    )
                except _CacheMiss as miss:
                    reason = miss.reason
                    if reason == "corrupt_cache":
                        self._warn(warnings, f"evicted corrupt cache entry for '{name}': {miss.detail}")
                        self._evict_bad_blobs(rec)
                    self.cas.delete_action(action_key)
                    rec = None

            # ---- 2. remote action cache (verified, failure-tolerant)
            if rec is None and self.remote_cache is not None:
                rec = self._remote_lookup(action_key, warnings)
                if rec is not None:
                    try:
                        reason = self._materialize_from_record(target, action_key, rec, dep_output_paths, dep_output_digests)
                        if reason == "cache_hit":
                            reason = "remote_hit"
                        self._bump("remote_hits")
                        status = TargetStatus.REMOTE_HIT
                    except _CacheMiss as miss:
                        reason = miss.reason
                        if reason == "corrupt_cache":
                            self._warn(warnings, f"evicted corrupt cache entry for '{name}': {miss.detail}")
                            self._evict_bad_blobs(rec)
                        rec = None
                if rec is not None:
                    return TargetOutcome(
                        name=name,
                        status=status,
                        action_key=action_key,
                        output_digests=dict(rec.get("outputs", {})),
                        duration_ms=(time.perf_counter() - st) * 1000.0,
                        reason=reason,
                    )

            # ---- 3. execute locally
            self._bump("cache_misses")
            if rec is None and reason == "no_cache_entry":
                reason = self._classify_reason(name, fp)
            src_files = resolve_sources(self.workspace_dir, list(target.sources))
            ctx_holder: list[Any] = []
            try:
                produced = self.sandbox.run(target, src_files, d_paths, ctx_out=ctx_holder)
            except ExecutionError as exc:
                self._bump("targets_failed")
                return TargetOutcome(
                    name=name,
                    status=TargetStatus.FAILED,
                    action_key=action_key,
                    duration_ms=(time.perf_counter() - st) * 1000.0,
                    error=str(exc),
                    reason=reason if reason != "no_cache_entry" else "execution_failed",
                )

            out_digests: dict[str, str] = {}
            for rel, p in produced.items():
                dg = self.digest_cache.file_digest(p)
                if dg is None:
                    raise ExecutionError(
                        f"Target '{name}' vanished its declared output '{rel}' before it could be cached"
                    )
                self.cas.put_verified_blob(dg, p.read_bytes())
                out_digests[rel] = dg
            dyn_map: dict[str, str] = {}
            if ctx_holder and ctx_holder[0].discovered_deps:
                for rel in ctx_holder[0].discovered_deps:
                    dyn_map[rel] = self.digest_cache.file_digest(
                        self.workspace_dir / str(rel).replace("\\", "/")
                    ) or "<missing>"
            record = {
                "target": name,
                "action_key": action_key,
                "toolchain": target.toolchain,
                "profile": profile or None,
                "outputs": out_digests,
                "dynamic_deps": dyn_map,
                "fingerprint": fp,
                "updated_at": time.time_ns(),
            }
            self.cas.stage_action(action_key, record)
            if push_remote and self.remote_cache is not None:
                self._push_to_remote(action_key, record, produced, warnings)

            dep_output_paths[name] = produced
            dep_output_digests[name] = out_digests
            self._bump("targets_built")
            return TargetOutcome(
                name=name,
                status=TargetStatus.BUILT,
                action_key=action_key,
                output_digests=out_digests,
                duration_ms=(time.perf_counter() - st) * 1000.0,
                reason=reason,
            )

        outcomes = self.executor.execute(
            self.graph,
            order,
            run_one,
            workers=workers,
            keep_going=keep_going,
        )
        self.cas.flush()
        ok = (
            all(o.status in _HIT_STATUSES for o in outcomes.values())
            and len(outcomes) == len(order)
        )
        reasons = {k: v.reason for k, v in outcomes.items()}
        return BuildResult(
            ok=ok,
            outcomes=outcomes,
            reasons=reasons,
            warnings=warnings,
            duration_ms=(time.perf_counter() - t0) * 1000.0,
        )

    # ------------------------------------------------- cache materialization

    def _materialize_from_record(
        self,
        target: Target,
        action_key: str,
        rec: dict[str, Any],
        dep_output_paths: dict[str, dict[str, Path]],
        dep_output_digests: dict[str, dict[str, str]],
    ) -> str:
        """Verify + materialize outputs from a cache record.

        Returns the outcome reason; raises _CacheMiss when the record is not
        usable (missing/corrupt blobs, drifted dynamic deps).
        """
        out_map = rec.get("outputs")
        if not isinstance(out_map, dict) or not all(
            r in out_map and isinstance(out_map[r], str) and self.cas.has_blob(out_map[r])
            for r in target.outputs
        ):
            raise _CacheMiss("corrupt_cache", "cached output blob missing")

        drift = self._dyn_dep_drift(rec)
        if drift:
            raise _CacheMiss("dynamic_dep_changed", ",".join(drift))

        # Every CAS read verifies SHA-256 integrity (Ticket #3): a corrupt blob
        # raises and triggers eviction + re-execution (self-healing).
        blobs: dict[str, bytes] = {}
        for r in target.outputs:
            try:
                blobs[r] = self.cas.get_blob(out_map[r])
            except CacheError as exc:
                raise _CacheMiss("corrupt_cache", str(exc)) from exc

        # Verify materialized outputs by content digest (catches same-size,
        # mtime-preserving tampering via ctime-keyed re-hashing). Skip rewrites
        # when outputs already match the verified cached digests.
        out_dir = self.sandbox.target_output_dir(target.name)
        reason = "cache_hit"
        need_materialize = False
        for rel in target.outputs:
            p = out_dir / rel
            if not p.is_file():
                need_materialize = True
            elif self.digest_cache.file_digest(p) != out_map[rel]:
                reason = "output_tampered"
                need_materialize = True
        if need_materialize:
            self.sandbox.materialize_from_bytes(target, blobs)
            for r in target.outputs:
                self.digest_cache.remember_digest(out_dir / r, out_map[r])
        dep_output_paths[target.name] = {rel: out_dir / rel for rel in target.outputs}
        dep_output_digests[target.name] = dict(out_map)
        return reason

    def _evict_bad_blobs(self, rec: dict[str, Any]) -> None:
        outputs = rec.get("outputs") if isinstance(rec, dict) else None
        if not isinstance(outputs, dict):
            return
        for digest in outputs.values():
            if not isinstance(digest, str) or not self.cas.has_blob(digest):
                continue
            try:
                self.cas.get_blob(digest)
            except CacheError:
                self.cas.evict_blob(digest)

    def _remote_lookup(self, action_key: str, warnings: list[str]) -> dict[str, Any] | None:
        """Fetch + verify an action record and its blobs from the remote cache.

        Any outage / corruption degrades gracefully: the entry is skipped and
        the build falls back to local execution.
        """
        assert self.remote_cache is not None
        try:
            rec = self.remote_cache.get_action(action_key)
        except (RemoteCacheError, OSError) as exc:
            self._bump("remote_errors")
            self._warn(warnings, f"remote action lookup failed for {action_key[:16]}: {exc}")
            return None
        if rec is None:
            return None
        out_map = rec.get("outputs")
        if not isinstance(out_map, dict):
            self._bump("remote_errors")
            self._warn(warnings, f"remote action record malformed: {action_key[:16]}")
            return None
        try:
            for digest in set(out_map.values()):
                if not isinstance(digest, str):
                    raise RemoteCacheError("malformed blob digest in remote record")
                if not self.cas.has_blob(digest):
                    data = self.remote_cache.get_blob(digest)  # verified by RemoteCache
                    self.cas.put_verified_blob(digest, data)
        except (RemoteCacheError, OSError, CacheError) as exc:
            self._bump("remote_errors")
            self._warn(warnings, f"remote blob fetch failed for {action_key[:16]}: {exc}")
            return None
        # Verified: publish locally so subsequent builds hit locally.
        self.cas.put_action(action_key, rec)
        return rec

    def _push_to_remote(
        self,
        action_key: str,
        record: dict[str, Any],
        produced: dict[str, Path],
        warnings: list[str],
    ) -> None:
        """Push blobs (verified) BEFORE the action record so remotes never dangle."""
        assert self.remote_cache is not None
        try:
            for rel, digest in sorted(record["outputs"].items()):
                self.remote_cache.put_blob(digest, produced[rel].read_bytes())
            for digest in set(record["outputs"].values()):
                self.remote_cache.get_blob(digest)  # verify-before-publish read-back
            self.remote_cache.put_action(action_key, record)
        except (RemoteCacheError, OSError, CacheError) as exc:
            self._bump("remote_errors")
            self._warn(warnings, f"remote push failed for {action_key[:16]}: {exc}")

    # --------------------------------------------------------- explain()

    def _validity_view(self, eff: dict[str, Target]) -> tuple[dict[str, bool], dict[str, dict[str, str]]]:
        """Single topological pass computing, for every target, whether its
        current action key has a usable cache entry and the output digests a
        build would produce. O(V + E), iterative (safe for deep chains)."""
        assert self.graph is not None
        order = self.graph.subgraph(None)
        digests: dict[str, dict[str, str]] = {}
        valid: dict[str, bool] = {}
        for name in order:
            t = eff[name]
            dd = {d: digests.get(d, {}) for d in t.deps}
            action_key, _fp = self._current_fingerprint(t, dd)
            rec = self.cas.get_action(action_key)
            outd: dict[str, str] = {}
            ok = False
            if rec is not None:
                out_map = rec.get("outputs")
                if isinstance(out_map, dict) and all(
                    r in out_map
                    and isinstance(out_map[r], str)
                    and self.cas.has_blob(out_map[r])
                    for r in t.outputs
                ) and not self._dyn_dep_drift(rec):
                    ok = True
                    outd = dict(out_map)
            valid[name] = ok
            digests[name] = outd
        return valid, digests

    def explain(self, target_name: str, profile: str | None = None) -> dict[str, Any]:
        """Explain whether `target_name` is cached or why it needs to rebuild."""
        if self.graph is None or target_name not in self.targets:
            raise ForgeError(f"Unknown target: {target_name}")
        eff = self._effective_targets(profile)
        target = eff[target_name]
        valid, view_digests = self._validity_view(eff)
        dd = {d: view_digests.get(d, {}) for d in target.deps}
        action_key, fp = self._current_fingerprint(target, dd)
        stale_deps = sorted(d for d in target.deps if not valid.get(d, False))
        details: dict[str, Any] = {
            "action_key": action_key,
            "profile": profile,
            "sources": fp["sources"],
            "deps": {d: bool(v) for d, v in fp["deps"].items()},
            "toolchain": target.toolchain,
        }
        if valid.get(target_name, False):
            rec = self.cas.get_action(action_key) or {}
            tampered = self._outputs_tampered(target, rec.get("outputs", {}))
            if tampered:
                details["outputs_stale"] = tampered
                details["note"] = "will re-materialize verified artifact from CAS"
            return {
                "target": target_name,
                "would_rebuild": False,
                "reason": "cache_hit",
                "action_key": action_key,
                "details": details,
            }

        rec = self.cas.get_action(action_key)
        if rec is not None:
            # fingerprint matches a cached record, but its outputs/dynamic deps
            # are unusable.
            if self._dyn_dep_drift(rec):
                details["dynamic_deps_changed"] = self._dyn_dep_drift(rec)
                return {
                    "target": target_name,
                    "would_rebuild": True,
                    "reason": "dynamic_dep_changed",
                    "action_key": action_key,
                    "details": details,
                }
            return {
                "target": target_name,
                "would_rebuild": True,
                "reason": "corrupt_cache",
                "action_key": action_key,
                "details": details,
            }

        if stale_deps:
            details["changed_deps"] = stale_deps
            return {
                "target": target_name,
                "would_rebuild": True,
                "reason": "dep_changed",
                "action_key": action_key,
                "details": details,
            }

        # No cache entry for the current fingerprint: explain the drift.
        if self.remote_cache is not None:
            try:
                remote_rec = self.remote_cache.get_action(action_key)
            except (RemoteCacheError, OSError):
                remote_rec = None
            if remote_rec is not None and isinstance(remote_rec.get("outputs"), dict):
                return {
                    "target": target_name,
                    "would_rebuild": False,
                    "reason": "remote_hit",
                    "action_key": action_key,
                    "details": {**details, "note": "will fetch verified artifact from remote cache"},
                }
        latest = self._latest_record(target_name)
        if latest is None:
            return {
                "target": target_name,
                "would_rebuild": True,
                "reason": "no_cache_entry",
                "action_key": action_key,
                "details": details,
            }
        old_fp = latest.get("fingerprint") or {}
        changed_files: list[str] = []
        old_srcs: dict[str, str] = dict(old_fp.get("sources") or {})
        new_srcs: dict[str, str] = dict(fp.get("sources") or {})
        for rel in sorted(set(old_srcs) | set(new_srcs)):
            if old_srcs.get(rel) != new_srcs.get(rel):
                changed_files.append(rel)
        changed_deps = [
            d for d in sorted(set(old_fp.get("deps", {})) | set(fp.get("deps", {})))
            if (old_fp.get("deps") or {}).get(d) != (fp.get("deps") or {}).get(d)
        ]
        reason = self._classify_reason(target_name, fp)
        if reason == "no_cache_entry":
            drift = self._dyn_dep_drift(latest)
            if drift:
                reason = "dynamic_dep_changed"
                details["dynamic_deps_changed"] = drift
        details["changed_files"] = changed_files
        details["changed_deps"] = changed_deps
        return {
            "target": target_name,
            "would_rebuild": True,
            "reason": reason,
            "action_key": action_key,
            "details": details,
        }

    # ------------------------------------------------ watch mode (plan/build_affected)

    def _normalized_changed(self, changed_files: list[str]) -> set[str]:
        norm: set[str] = set()
        for f in changed_files:
            p = Path(str(f).replace("\\", "/"))
            if p.is_absolute():
                try:
                    p = p.resolve().relative_to(self.workspace_dir)
                except ValueError:
                    pass
            norm.add(p.as_posix())
        return norm

    def _matches_source_pattern(self, pattern: str, norm_file: str) -> bool:
        pat = str(pattern).replace("\\", "/")
        if pat == norm_file:
            return True
        if any(ch in pat for ch in "*?["):
            rx = globlib.translate(pat, recursive=True)
            if isinstance(rx, tuple):  # older fnmatch-style translate API
                rx = rx[0]
            try:
                return re.fullmatch(rx, norm_file) is not None
            except (re.error, ValueError):
                return False
        return False

    def plan_affected(self, changed_files: list[str]) -> list[str]:
        """Return topological list of targets affected by `changed_files`.

        Matches direct sources, glob patterns, AND previously recorded dynamic
        (ctx.record_dep) dependencies; then adds transitive dependents.
        """
        if self.graph is None:
            raise ForgeError("No manifest loaded")
        changed = self._normalized_changed(changed_files)
        if not changed:
            return []

        direct: set[str] = set()
        for name, t in self.targets.items():
            for pat in t.sources:
                if any(self._matches_source_pattern(pat, f) for f in changed):
                    direct.add(name)
                    break
        # dynamic deps recorded in the newest action record per target
        for f in changed:
            for name in self.targets:
                if name in direct:
                    continue
                rec = self._latest_record(name)
                if rec and f in (rec.get("dynamic_deps") or {}):
                    direct.add(name)

        affected = set(direct)
        for name in direct:
            affected.add(name)
            affected |= self.graph.transitive_dependents(name)

        if self._topo_cache is None:
            self._topo_cache = self.graph.subgraph(None)
        return [n for n in self._topo_cache if n in affected]

    def build_affected(
        self,
        changed_files: list[str],
        workers: int = 1,
        keep_going: bool = False,
        push_remote: bool = False,
        profile: str | None = None,
    ) -> BuildResult:
        """Rebuild only the targets affected by `changed_files`."""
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

    # ------------------------------------------------------------ remote sync

    def sync_remote(self, direction: str = "both") -> dict[str, Any]:
        """Synchronize local CAS with configured remote cache.

        Push ordering guarantee: blobs are uploaded + verified BEFORE the action
        record is published, so other builds never observe dangling actions.
        """
        if self.remote_cache is None:
            raise ForgeError("No remote cache configured")
        if direction not in ("push", "pull", "both"):
            raise ForgeError(f"Invalid sync direction: {direction!r}")
        summary: dict[str, Any] = {
            "direction": direction,
            "pushed_actions": 0,
            "pushed_blobs": 0,
            "pulled_actions": 0,
            "pulled_blobs": 0,
            "errors": [],
        }
        assert self.remote_cache is not None

        if direction in ("push", "both"):
            try:
                remote_keys = set(self.remote_cache.list_action_keys())
            except (RemoteCacheError, OSError) as exc:
                summary["errors"].append(f"remote listing failed: {exc}")
                remote_keys = set()
            for key, rec in sorted(self.cas.all_actions().items()):
                if key in remote_keys:
                    continue
                outputs = rec.get("outputs")
                if not isinstance(outputs, dict):
                    summary["errors"].append(f"skip action {key[:16]}: malformed outputs")
                    continue
                try:
                    for digest in sorted(set(outputs.values())):
                        if not isinstance(digest, str):
                            raise CacheError("malformed digest")
                        data = self.cas.get_blob(digest)  # verifies local integrity
                        try:
                            self.remote_cache.put_blob(digest, data)
                            summary["pushed_blobs"] += 1
                        except RemoteCacheError as exc:
                            summary["errors"].append(f"push blob {digest[:16]}: {exc}")
                            raise _SkipRecord(str(exc))
                    self.remote_cache.put_action(key, rec)
                    summary["pushed_actions"] += 1
                except _SkipRecord:
                    continue
                except (RemoteCacheError, OSError, CacheError) as exc:
                    summary["errors"].append(f"push action {key[:16]}: {exc}")
                    continue

        if direction in ("pull", "both"):
            try:
                remote_keys = self.remote_cache.list_action_keys()
            except (RemoteCacheError, OSError) as exc:
                summary["errors"].append(f"remote listing failed: {exc}")
                remote_keys = []
            local = self.cas.all_actions()
            for key in remote_keys:
                if key in local:
                    continue
                try:
                    rec = self.remote_cache.get_action(key)
                except (RemoteCacheError, OSError) as exc:
                    summary["errors"].append(f"pull action {key[:16]}: {exc}")
                    continue
                if rec is None:
                    continue
                outputs = rec.get("outputs")
                if not isinstance(outputs, dict):
                    summary["errors"].append(f"skip remote action {key[:16]}: malformed outputs")
                    continue
                ok = True
                for digest in sorted(set(outputs.values())):
                    if not isinstance(digest, str) or not digest:
                        summary["errors"].append(f"skip remote action {key[:16]}: malformed digest")
                        ok = False
                        break
                    if self.cas.has_blob(digest):
                        continue
                    try:
                        data = self.remote_cache.get_blob(digest)  # verified remotely
                        self.cas.put_verified_blob(digest, data)  # verified locally
                        summary["pulled_blobs"] += 1
                    except (RemoteCacheError, OSError, CacheError) as exc:
                        summary["errors"].append(f"pull blob {digest[:16]}: {exc}")
                        ok = False
                        break
                if ok:
                    self.cas.put_action(key, rec)
                    summary["pulled_actions"] += 1
        return summary

    # ------------------------------------------------------------- lockfile

    def _lockfile_entries(
        self, order: list[str], eff: dict[str, Target]
    ) -> dict[str, dict[str, Any]]:
        """Per-target lockfile entries computed in topological order so action
        keys embed dependency output digests from the newest cache records."""
        dep_digests: dict[str, dict[str, str]] = {}
        entries: dict[str, dict[str, Any]] = {}
        for name in order:
            t = eff[name]
            dd = {d: dep_digests.get(d, {}) for d in t.deps}
            action_key, _fp = self._current_fingerprint(t, dd)
            rec = self.cas.get_action(action_key) or self._latest_record(name)
            outputs = dict(rec.get("outputs", {})) if rec else {}
            dyn = dict(rec.get("dynamic_deps", {})) if rec else {}
            if outputs:
                dep_digests[name] = outputs
            entries[name] = {
                "action": t.action,
                "toolchain": t.toolchain,
                "deps": sorted(t.deps),
                "env": dict(t.env),
                "action_key": action_key,
                "outputs": outputs,
                "dynamic_deps": dyn,
            }
        return entries

    def write_lockfile(self, targets: list[str] | None = None, profile: str | None = None) -> Path:
        if self.graph is None:
            raise ForgeError("No manifest loaded")
        order = self.graph.subgraph(targets)
        eff = self._effective_targets(profile)
        entries = self._lockfile_entries(order, eff)
        self.lockfile.write(entries, profile=profile)
        return self.lock_path

    def verify_lockfile(self, targets: list[str] | None = None, profile: str | None = None) -> dict[str, Any]:
        if self.graph is None:
            raise ForgeError("No manifest loaded")
        order = self.graph.subgraph(targets)
        eff = self._effective_targets(profile)
        current = self._lockfile_entries(order, eff)
        report = self.lockfile.verify(current, has_blob=self.cas.has_blob)
        if (report.get("profile") or None) != (profile or None):
            report["ok"] = False
            report["profile_mismatch"] = True
        return report

    # ------------------------------------------------------------------- misc

    def gc(self) -> dict[str, int]:
        """Run CAS garbage collection, preserving everything still referenced
        by live action-cache records and pinned by the active lockfile."""
        actions = self.cas.all_actions()
        removed_actions = 0
        for key, rec in sorted(actions.items()):
            outputs = rec.get("outputs")
            if not isinstance(outputs, dict):
                continue
            if any(
                not self.cas.has_blob(d)
                for d in outputs.values()
                if isinstance(d, str) and d
            ):
                self.cas.delete_action(key)
                removed_actions += 1
        keep = self.lockfile.pinned_digests()
        result = self.cas.gc(keep_digests=keep)
        result["removed_actions"] = removed_actions
        return result

    def clean(self) -> None:
        """Remove materialized output directory."""
        if self.build_dir.exists():
            shutil.rmtree(self.build_dir)

    def stats(self) -> dict[str, Any]:
        """Read-only diagnostic snapshot (no state mutations)."""
        with self._stats_lock:
            out = dict(self._stats)
        out["cas"] = self.cas.stats()
        out["targets_loaded"] = len(self.targets)
        return out
