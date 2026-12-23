"""Top-level BuildEngine facade coordinating manifest, graph, CAS, remote cache, and executor."""

from __future__ import annotations

import shutil
import time
from pathlib import Path
from typing import Any

from .cas import LocalCAS
from .errors import CacheError, ExecutionError, ForgeError
from .executor import DAGExecutor
from .graph import BuildGraph
from .hasher import compute_action_key, resolve_sources
from .lockfile import LockfileManager
from .manifest import load_manifest_file, parse_manifest
from .models import BuildResult, Target, TargetOutcome, TargetStatus
from .remote_cache import RemoteCache
from .sandbox import ActionHandler, SandboxRunner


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
        self._last_session_digests: set[str] = set()

    def load_manifest(self, manifest: dict[str, Any] | str | Path) -> None:
        if isinstance(manifest, dict):
            self.targets = parse_manifest(manifest)
        else:
            self.targets = load_manifest_file(Path(manifest))
        self.graph = BuildGraph(self.targets)

    def register_action(self, name: str, handler: ActionHandler) -> None:
        self.sandbox.register_action(name, handler)

    def output_path(self, target_name: str, rel_output: str | None = None) -> Path:
        t = self.targets[target_name]
        rel = rel_output if rel_output is not None else t.outputs[0]
        return self.sandbox.target_output_dir(target_name) / rel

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
        t0 = time.perf_counter()
        order = self.graph.subgraph(targets)
        self._stats["builds"] += 1
        self._last_session_digests = set()

        dep_output_paths: dict[str, dict[str, Path]] = {}
        dep_output_digests: dict[str, dict[str, str]] = {}
        warnings: list[str] = []

        def run_one(name: str) -> TargetOutcome:
            st = time.perf_counter()
            target = self.targets[name]
            d_digests = {d: dep_output_digests.get(d, {}) for d in target.deps}
            d_paths = {d: dep_output_paths.get(d, {}) for d in target.deps}
            action_key, _details = compute_action_key(
                target,
                self.workspace_dir,
                dep_output_digests=d_digests,
                all_targets=self.targets,
            )

            # Check local action cache
            cached = self.cas.get_action(action_key)
            if cached is not None:
                out_map: dict[str, str] = cached.get("outputs", {})
                if all(r in out_map and self.cas.has_blob(out_map[r]) for r in target.outputs):
                    blobs = {r: self.cas.get_blob(out_map[r]) for r in target.outputs}
                    produced = self.sandbox.materialize_from_bytes(target, blobs)
                    dep_output_paths[name] = produced
                    dep_output_digests[name] = dict(out_map)
                    self._last_session_digests.update(out_map.values())
                    self._stats["cache_hits"] += 1
                    return TargetOutcome(
                        name=name,
                        status=TargetStatus.CACHE_HIT,
                        action_key=action_key,
                        output_digests=dict(out_map),
                        duration_ms=(time.perf_counter() - st) * 1000.0,
                        reason="cache_hit",
                    )

            # Check remote cache if configured
            if self.remote_cache is not None:
                remote_rec = self.remote_cache.get_action(action_key)
                if remote_rec is not None:
                    out_map = remote_rec.get("outputs", {})
                    blobs = {r: self.remote_cache.get_blob(out_map[r]) for r in target.outputs}
                    for b in blobs.values():
                        self.cas.put_blob(b)
                    self.cas.put_action(action_key, remote_rec)
                    produced = self.sandbox.materialize_from_bytes(target, blobs)
                    dep_output_paths[name] = produced
                    dep_output_digests[name] = dict(out_map)
                    self._last_session_digests.update(out_map.values())
                    self._stats["remote_hits"] += 1
                    return TargetOutcome(
                        name=name,
                        status=TargetStatus.REMOTE_HIT,
                        action_key=action_key,
                        output_digests=dict(out_map),
                        duration_ms=(time.perf_counter() - st) * 1000.0,
                        reason="remote_hit",
                    )

            # Cache miss: execute action
            self._stats["cache_misses"] += 1
            src_files = resolve_sources(self.workspace_dir, target.sources)
            try:
                produced = self.sandbox.run(target, src_files, d_paths)
            except ExecutionError as exc:
                self._stats["targets_failed"] += 1
                return TargetOutcome(
                    name=name,
                    status=TargetStatus.FAILED,
                    action_key=action_key,
                    duration_ms=(time.perf_counter() - st) * 1000.0,
                    error=str(exc),
                    reason="execution_failed",
                )

            out_digests = {rel: self.cas.put_file(p) for rel, p in produced.items()}
            record = {
                "target": name,
                "action_key": action_key,
                "toolchain": target.toolchain,
                "outputs": out_digests,
            }
            self.cas.put_action(action_key, record)
            if push_remote and self.remote_cache is not None:
                self.remote_cache.put_action(action_key, record)
                for rel, dig in out_digests.items():
                    self.remote_cache.put_blob(dig, produced[rel].read_bytes())

            dep_output_paths[name] = produced
            dep_output_digests[name] = out_digests
            self._last_session_digests.update(out_digests.values())
            self._stats["targets_built"] += 1
            return TargetOutcome(
                name=name,
                status=TargetStatus.BUILT,
                action_key=action_key,
                output_digests=out_digests,
                duration_ms=(time.perf_counter() - st) * 1000.0,
                reason="no_cache_entry",
            )

        outcomes = self.executor.execute(
            self.graph,
            order,
            run_one,
            workers=workers,
            keep_going=keep_going,
        )
        ok = all(
            o.status in (TargetStatus.BUILT, TargetStatus.CACHE_HIT, TargetStatus.REMOTE_HIT)
            for o in outcomes.values()
        ) and len(outcomes) == len(order)
        reasons = {k: v.reason for k, v in outcomes.items()}
        return BuildResult(
            ok=ok,
            outcomes=outcomes,
            reasons=reasons,
            warnings=warnings,
            duration_ms=(time.perf_counter() - t0) * 1000.0,
        )

    def explain(self, target_name: str, profile: str | None = None) -> dict[str, Any]:
        """Explain whether `target_name` is cached or why it needs to rebuild."""
        if self.graph is None or target_name not in self.targets:
            raise ForgeError(f"Unknown target: {target_name}")
        return {
            "target": target_name,
            "would_rebuild": True,
            "reason": "unknown",
            "details": {},
        }

    def plan_affected(self, changed_files: list[str]) -> list[str]:
        """Return topological list of targets affected by `changed_files`."""
        if self.graph is None:
            raise ForgeError("No manifest loaded")
        return []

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

    def sync_remote(self, direction: str = "both") -> dict[str, Any]:
        """Synchronize local CAS with configured remote cache."""
        if self.remote_cache is None:
            raise ForgeError("No remote cache configured")
        return {
            "direction": direction,
            "pushed_actions": 0,
            "pushed_blobs": 0,
            "pulled_actions": 0,
            "pulled_blobs": 0,
            "errors": [],
        }

    def write_lockfile(self, targets: list[str] | None = None, profile: str | None = None) -> Path:
        if self.graph is None:
            raise ForgeError("No manifest loaded")
        order = self.graph.subgraph(targets)
        entries: dict[str, dict[str, Any]] = {}
        for name in order:
            t = self.targets[name]
            entries[name] = {
                "action": t.action,
                "toolchain": t.toolchain,
                "deps": list(t.deps),
            }
        self.lockfile.write(entries)
        return self.lock_path

    def verify_lockfile(self, targets: list[str] | None = None, profile: str | None = None) -> dict[str, Any]:
        if self.graph is None:
            raise ForgeError("No manifest loaded")
        order = self.graph.subgraph(targets)
        current: dict[str, dict[str, Any]] = {}
        for name in order:
            t = self.targets[name]
            current[name] = {
                "action": t.action,
                "toolchain": t.toolchain,
                "deps": list(t.deps),
            }
        return self.lockfile.verify(current, has_blob=self.cas.has_blob)

    def gc(self) -> dict[str, int]:
        """Run CAS garbage collection."""
        return self.cas.gc(keep_digests=self._last_session_digests)

    def clean(self) -> None:
        """Remove materialized output directory."""
        if self.build_dir.exists():
            shutil.rmtree(self.build_dir)

    def stats(self) -> dict[str, Any]:
        out = dict(self._stats)
        out["cas"] = self.cas.stats()
        out["targets_loaded"] = len(self.targets)
        return out
