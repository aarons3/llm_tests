"""Top-level BuildEngine facade coordinating all build and cache subsystems."""

from __future__ import annotations

import fnmatch
import shutil
import threading
import time
from copy import deepcopy
from functools import lru_cache
from pathlib import Path, PurePosixPath, PureWindowsPath
from typing import Any

from .cas import LocalCAS
from .errors import CacheError, ExecutionError, ForgeError, ManifestError
from .executor import DAGExecutor
from .graph import BuildGraph
from .hasher import compute_action_key, resolve_sources, sha256_bytes, sha256_file
from .lockfile import LockfileManager
from .manifest import parse_manifest_document, read_manifest_file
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
        self.profiles: dict[str, dict[str, Any]] = {}
        self._profile_cache: dict[str, dict[str, Target]] = {}
        self._manifest_data: dict[str, Any] = {}
        if manifest is not None:
            self.load_manifest(manifest)
        elif (self.workspace_dir / "forge.json").is_file():
            self.load_manifest(self.workspace_dir / "forge.json")

        self._stats_lock = threading.RLock()
        self._state_lock = threading.RLock()
        self._stats: dict[str, int] = {
            "builds": 0,
            "cache_hits": 0,
            "remote_hits": 0,
            "cache_misses": 0,
            "remote_errors": 0,
            "targets_built": 0,
            "targets_failed": 0,
            "output_repairs": 0,
            "corrupt_caches": 0,
        }
        self._last_session_digests: set[str] = set()

    # ------------------------------------------------------------------ manifest
    def load_manifest(self, manifest: dict[str, Any] | str | Path) -> None:
        if isinstance(manifest, dict):
            data = deepcopy(manifest)
        else:
            path = Path(manifest)
            if not path.is_absolute() and not path.exists():
                workspace_path = self.workspace_dir / path
                if workspace_path.exists():
                    path = workspace_path
            data = read_manifest_file(path)
        targets, profiles = parse_manifest_document(data)
        self.targets = targets
        self.profiles = profiles
        self._manifest_data = data
        self.graph = BuildGraph(targets)
        self._profile_cache = {}

    def _targets_for_profile(self, profile: str | None) -> dict[str, Target]:
        if self.graph is None:
            raise ForgeError("No manifest loaded")
        if profile is None:
            return self.targets
        if profile not in self.profiles:
            raise ManifestError(f"Unknown build profile: {profile}")
        if profile in self._profile_cache:
            return self._profile_cache[profile]
        settings = self.profiles[profile]
        resolved: dict[str, Target] = {}
        for name, base in self.targets.items():
            env = dict(settings.get("env", {}))
            env.update(base.env)  # Target values have highest precedence.
            toolchain = base.toolchain
            if toolchain == "default":
                toolchain = settings.get("toolchain", toolchain)
            resolved[name] = Target(
                name=base.name,
                action=base.action,
                sources=list(base.sources),
                deps=list(base.deps),
                outputs=list(base.outputs),
                env=env,
                params=deepcopy(base.params),
                toolchain=toolchain,
            )
        self._profile_cache[profile] = resolved
        return resolved

    def register_action(self, name: str, handler: ActionHandler) -> None:
        self.sandbox.register_action(name, handler)

    def output_path(self, target_name: str, rel_output: str | None = None) -> Path:
        target = self.targets[target_name]
        rel = rel_output if rel_output is not None else target.outputs[0]
        target_dir = self.sandbox.target_output_dir(target_name)
        path = target_dir / rel
        try:
            path.resolve().relative_to(target_dir.resolve())
        except ValueError as exc:
            raise ExecutionError(f"Output path escapes target directory: {rel!r}") from exc
        return path

    # --------------------------------------------------------------- path helpers
    def _safe_workspace_path(self, rel_path: str) -> Path:
        norm = str(rel_path).replace("\\", "/")
        path = PurePosixPath(norm)
        if (
            not norm
            or path.is_absolute()
            or PureWindowsPath(norm).is_absolute()
            or ".." in path.parts
        ):
            raise CacheError(f"Unsafe workspace-relative path: {rel_path!r}")
        candidate = self.workspace_dir.joinpath(*path.parts).resolve()
        try:
            candidate.relative_to(self.workspace_dir)
        except ValueError as exc:
            raise CacheError(f"Path escapes workspace: {rel_path!r}") from exc
        return candidate

    @staticmethod
    def _normalize_relative(rel_path: str) -> str:
        norm = str(rel_path).replace("\\", "/")
        path = PurePosixPath(norm)
        if not norm or path.is_absolute() or PureWindowsPath(norm).is_absolute() or ".." in path.parts:
            raise ForgeError(f"Expected a safe workspace-relative path: {rel_path!r}")
        return path.as_posix()

    # -------------------------------------------------------------- cache helpers
    def _inc(self, key: str, amount: int = 1) -> None:
        with self._stats_lock:
            self._stats[key] += amount

    @staticmethod
    def _record_shape(record: dict[str, Any], target: Target, action_key: str, profile: str | None) -> bool:
        if not isinstance(record, dict) or record.get("target") != target.name:
            return False
        if record.get("profile") != profile or record.get("action_key", action_key) != action_key:
            return False
        outputs = record.get("outputs")
        if not isinstance(outputs, dict) or set(outputs) != set(target.outputs):
            return False
        return all(isinstance(value, str) and value for value in outputs.values())

    def _dynamic_status(self, record: dict[str, Any]) -> tuple[bool, dict[str, Any]]:
        recorded = record.get("dynamic_deps", {})
        if not isinstance(recorded, dict):
            return False, {"error": "invalid_dynamic_deps"}
        for rel, expected in recorded.items():
            try:
                path = self._safe_workspace_path(rel)
                if not path.exists():
                    # A missing file recorded by the action is a stable state;
                    # deleting a previously present file still invalidates it.
                    if expected is None:
                        continue
                    return False, {"missing": rel}
                if not path.is_file():
                    return False, {"missing": rel, "error": "not a regular file"}
                actual = sha256_file(path)
            except (OSError, CacheError) as exc:
                return False, {"missing": rel, "error": str(exc)}
            if actual != expected:
                return False, {"changed": rel, "expected": expected, "actual": actual}
        return True, {}

    def _current_dynamic_deps(self, record: dict[str, Any]) -> dict[str, str | None]:
        recorded = record.get("dynamic_deps", {})
        if not isinstance(recorded, dict):
            return {}
        current: dict[str, str | None] = {}
        for rel in recorded:
            try:
                path = self._safe_workspace_path(rel)
                current[rel] = sha256_file(path) if path.is_file() else None
            except (OSError, CacheError):
                current[rel] = None
        return current

    def _output_state(self, target: Target, output_digests: dict[str, str]) -> str:
        out_dir = self.sandbox.target_output_dir(target.name)
        missing = False
        tampered = False
        for rel, expected in output_digests.items():
            path = out_dir / rel
            if path.is_symlink() or not path.is_file():
                missing = True
                continue
            try:
                if sha256_file(path) != expected:
                    tampered = True
            except OSError:
                tampered = True
        if out_dir.exists():
            expected_paths = set(target.outputs)
            try:
                for path in out_dir.rglob("*"):
                    if path.is_symlink() or path.is_file():
                        rel = path.relative_to(out_dir).as_posix()
                        if rel not in expected_paths:
                            tampered = True
            except OSError:
                tampered = True
        if missing:
            return "missing"
        return "tampered" if tampered else "ok"

    def _materialized_complete(self, target: Target) -> tuple[dict[str, Path], dict[str, str]] | None:
        paths: dict[str, Path] = {}
        digests: dict[str, str] = {}
        out_dir = self.sandbox.target_output_dir(target.name)
        for rel in target.outputs:
            path = out_dir / rel
            if path.is_symlink() or not path.is_file():
                return None
            try:
                digests[rel] = sha256_file(path)
            except OSError:
                return None
            paths[rel] = path
        return paths, digests

    def _local_cache_outcome(
        self,
        target: Target,
        action_key: str,
        profile: str | None,
    ) -> tuple[TargetOutcome | None, str, dict[str, Any]]:
        try:
            record = self.cas.get_action(action_key)
        except Exception as exc:
            self._inc("corrupt_caches")
            return None, "corrupt_cache", {"error": str(exc)}
        if record is None:
            return None, "no_cache_entry", {}
        if not self._record_shape(record, target, action_key, profile):
            self.cas.delete_action(action_key, expected=record)
            self._inc("corrupt_caches")
            return None, "corrupt_cache", {"record": record}
        dynamic_ok, dynamic_details = self._dynamic_status(record)
        if not dynamic_ok:
            return None, "dynamic_dep_changed", dynamic_details

        blobs: dict[str, bytes] = {}
        output_digests = dict(record["outputs"])
        for rel, digest in output_digests.items():
            try:
                blobs[rel] = self.cas.get_blob(digest)
            except CacheError as exc:
                self.cas.evict_blob(digest)
                self.cas.delete_action(action_key, expected=record)
                self._inc("corrupt_caches")
                return None, "corrupt_cache", {"output": rel, "error": str(exc)}

        output_state = self._output_state(target, output_digests)
        try:
            if output_state == "ok":
                produced = {
                    rel: self.sandbox.target_output_dir(target.name) / rel
                    for rel in target.outputs
                }
                reason = "cache_hit"
            else:
                produced = self.sandbox.materialize_from_bytes(target, blobs)
                reason = "missing_output" if output_state == "missing" else "output_tampered"
                self._inc("output_repairs")
        except (OSError, KeyError) as exc:
            return None, "output_materialization_failed", {"error": str(exc)}
        self._inc("cache_hits")
        return (
            TargetOutcome(
                name=target.name,
                status=TargetStatus.CACHE_HIT,
                action_key=action_key,
                output_digests=output_digests,
                reason=reason,
            ),
            reason,
            {"output_state": output_state},
        )

    def _remote_cache_outcome(
        self,
        target: Target,
        action_key: str,
        profile: str | None,
        pending_actions: dict[str, dict[str, Any]] | None = None,
    ) -> tuple[TargetOutcome | None, str, dict[str, Any]]:
        if self.remote_cache is None:
            return None, "no_cache_entry", {}
        try:
            record = self.remote_cache.get_action(action_key)
        except Exception as exc:
            self._inc("remote_errors")
            return None, "remote_error", {"error": str(exc)}
        if record is None:
            return None, "no_cache_entry", {}
        if not self._record_shape(record, target, action_key, profile):
            self._inc("remote_errors")
            return None, "remote_error", {"error": "invalid remote action record"}
        dynamic_ok, dynamic_details = self._dynamic_status(record)
        if not dynamic_ok:
            return None, "dynamic_dep_changed", dynamic_details
        output_digests = dict(record["outputs"])
        try:
            blobs: dict[str, bytes] = {}
            for rel, digest in output_digests.items():
                data = self.remote_cache.get_blob(digest)
                if sha256_bytes(data) != digest:
                    raise CacheError(f"Remote blob digest mismatch: {digest}")
                blobs[rel] = data
            # Publish locally only after every remote blob has been verified.
            if pending_actions is None:
                self.cas.put_blobs_and_action(action_key, record, blobs)
            else:
                for rel, data in blobs.items():
                    if self.cas.put_blob(data) != output_digests[rel]:
                        raise CacheError(f"Local blob digest mismatch: {output_digests[rel]}")
                with self._state_lock:
                    pending_actions[action_key] = record
            if self._output_state(target, output_digests) == "ok":
                produced = {
                    rel: self.sandbox.target_output_dir(target.name) / rel
                    for rel in target.outputs
                }
            else:
                produced = self.sandbox.materialize_from_bytes(target, blobs)
                self._inc("output_repairs")
        except Exception as exc:
            self._inc("remote_errors")
            return None, "remote_error", {"error": str(exc)}
        self._inc("remote_hits")
        return (
            TargetOutcome(
                name=target.name,
                status=TargetStatus.REMOTE_HIT,
                action_key=action_key,
                output_digests=output_digests,
                reason="remote_hit",
            ),
            "remote_hit",
            {"record": record},
        )

    @staticmethod
    def _sync_outputs(action_key: str, record: dict[str, Any]) -> dict[str, str]:
        if record.get("action_key", action_key) != action_key:
            raise CacheError(f"Remote action key mismatch: {action_key}")
        if not isinstance(record.get("target"), str) or not record.get("target"):
            raise CacheError(f"Action record {action_key} has no valid target")
        outputs = record.get("outputs")
        if not isinstance(outputs, dict) or not outputs:
            raise CacheError(f"Action record {action_key} has no valid outputs object")
        for rel, digest in outputs.items():
            path = PurePosixPath(str(rel))
            if (
                not isinstance(rel, str)
                or not rel
                or path.is_absolute()
                or PureWindowsPath(str(rel)).is_absolute()
                or ".." in path.parts
                or ".." in PureWindowsPath(str(rel)).parts
                or not isinstance(digest, str)
            ):
                raise CacheError(f"Invalid output metadata in action record {action_key}")
        return dict(outputs)

    def _push_record(
        self,
        action_key: str,
        record: dict[str, Any],
        blobs: dict[str, bytes],
    ) -> None:
        if self.remote_cache is None:
            return
        outputs = record.get("outputs")
        if not isinstance(outputs, dict) or set(blobs) != set(outputs):
            raise CacheError("Refusing to push an incomplete action record")
        # Blob publication and verification deliberately precede action publication.
        for rel, data in blobs.items():
            digest = record["outputs"][rel]
            self.remote_cache.put_blob(digest, data)
            if self.remote_cache.get_blob(digest) != data:
                raise CacheError(f"Remote verification failed for blob {digest}")
        self.remote_cache.put_action(action_key, record)

    @staticmethod
    def _changed_fields(current: dict[str, Any], previous: dict[str, Any] | None) -> list[str]:
        if not isinstance(previous, dict):
            return ["action_key"]
        fields: list[str] = []
        if any(current.get(key) != previous.get(key) for key in ("sources", "source_files", "source_patterns")):
            fields.append("sources")
        if current.get("env") != previous.get("env"):
            fields.append("env")
        if current.get("toolchain") != previous.get("toolchain"):
            fields.append("toolchain")
        if current.get("action") != previous.get("action"):
            fields.append("action")
        if current.get("params") != previous.get("params"):
            fields.append("params")
        if current.get("dep_outputs") != previous.get("dep_outputs") or current.get("deps") != previous.get("deps"):
            fields.append("deps")
        if current.get("outputs") != previous.get("outputs"):
            fields.append("outputs")
        if current.get("profile") != previous.get("profile"):
            fields.append("profile")
        if not fields and current != previous:
            fields.append("action_key")
        return fields

    @staticmethod
    def _change_details(
        current: dict[str, Any], previous: dict[str, Any] | None
    ) -> dict[str, Any]:
        if not isinstance(previous, dict):
            return {}
        changes: dict[str, Any] = {}
        old_sources = previous.get("sources", {})
        new_sources = current.get("sources", {})
        if not isinstance(old_sources, dict):
            old_sources = {}
        if not isinstance(new_sources, dict):
            new_sources = {}
        old_sources = {str(key): value for key, value in old_sources.items()}
        new_sources = {str(key): value for key, value in new_sources.items()}
        if any(current.get(key) != previous.get(key) for key in ("sources", "source_files", "source_patterns")):
            changes["sources"] = {
                "added": sorted(set(new_sources) - set(old_sources)),
                "removed": sorted(set(old_sources) - set(new_sources)),
                "changed": sorted(
                    path for path in set(old_sources) & set(new_sources)
                    if old_sources[path] != new_sources[path]
                ),
                "files_before": previous.get("source_files", []),
                "files_after": current.get("source_files", []),
                "patterns_before": previous.get("source_patterns", []),
                "patterns_after": current.get("source_patterns", []),
            }
        for field in ("env", "toolchain", "action", "params", "outputs", "profile"):
            if current.get(field) != previous.get(field):
                changes[field] = {"before": previous.get(field), "after": current.get(field)}
        if current.get("deps") != previous.get("deps") or current.get("dep_outputs") != previous.get("dep_outputs"):
            changes["deps"] = {
                "before": previous.get("dep_outputs", {}),
                "after": current.get("dep_outputs", {}),
                "deps_before": previous.get("deps", []),
                "deps_after": current.get("deps", []),
            }
        return changes

    @classmethod
    def _changed_reason(cls, current: dict[str, Any], previous: dict[str, Any] | None) -> str:
        fields = cls._changed_fields(current, previous)
        if not fields:
            return "action_key_changed"
        field = fields[0]
        return {
            "sources": "source_changed",
            "env": "env_changed",
            "toolchain": "toolchain_changed",
            "action": "action_changed",
            "params": "params_changed",
            "deps": "dep_changed",
            "outputs": "outputs_changed",
            "profile": "profile_changed",
        }.get(field, "action_key_changed")

    @staticmethod
    def _candidate_sort_key(record: dict[str, Any]) -> tuple[float, str]:
        updated = record.get("updated_at", 0)
        if not isinstance(updated, (int, float)):
            updated = 0
        return (updated, str(record.get("action_key", "")))

    def _candidate_record(
        self,
        actions: dict[str, dict[str, Any]],
        target_name: str,
        profile: str | None,
    ) -> dict[str, Any] | None:
        candidates = [record for record in actions.values() if record.get("target") == target_name]
        same_profile = [record for record in candidates if record.get("profile") == profile]
        if same_profile:
            candidates = same_profile
        if not candidates:
            return None
        return max(candidates, key=self._candidate_sort_key)

    # ---------------------------------------------------------------------- build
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
        order = self.graph.subgraph(targets)
        return self._build_order(order, workers, keep_going, push_remote, profile)

    def _build_order(
        self,
        order: list[str],
        workers: int,
        keep_going: bool,
        push_remote: bool,
        profile: str | None,
        count_build: bool = True,
    ) -> BuildResult:
        effective_targets = self._targets_for_profile(profile)
        t0 = time.perf_counter()
        if count_build:
            self._inc("builds")
        with self._state_lock:
            self._last_session_digests = set()
        known_actions = self.cas.all_actions()
        known_by_target: dict[str, dict[str, dict[str, Any]]] = {}
        for action_key, record in known_actions.items():
            target_name = record.get("target")
            if isinstance(target_name, str):
                known_by_target.setdefault(target_name, {})[action_key] = record
        # Stage blobs immediately and commit action metadata once per build.
        pending_actions: dict[str, dict[str, Any]] = {}
        dep_output_paths: dict[str, dict[str, Path]] = {}
        dep_output_digests: dict[str, dict[str, str]] = {}
        warnings: list[str] = []
        order_set = set(order)

        def warn(message: str) -> None:
            with self._stats_lock:
                warnings.append(message)

        def set_state(name: str, produced: dict[str, Path], digests: dict[str, str]) -> None:
            with self._state_lock:
                dep_output_paths[name] = produced
                dep_output_digests[name] = dict(digests)
                self._last_session_digests.update(digests.values())

        def add_known(action_key: str, record: dict[str, Any]) -> None:
            with self._state_lock:
                known_actions[action_key] = deepcopy(record)
                target_name = record.get("target")
                if isinstance(target_name, str):
                    known_by_target.setdefault(target_name, {})[action_key] = deepcopy(record)

        def push_if_requested(
            name: str,
            action_key: str,
            record: dict[str, Any],
            blobs: dict[str, bytes],
        ) -> None:
            if not push_remote or self.remote_cache is None:
                return
            try:
                self._push_record(action_key, record, blobs)
            except Exception as exc:
                self._inc("remote_errors")
                warn(f"Remote push failed for '{name}': {exc}")

        def push_local_if_requested(name: str, action_key: str) -> None:
            if not push_remote or self.remote_cache is None:
                return
            try:
                record = self.cas.get_action(action_key)
                if record is None:
                    return
                blobs = {
                    rel: self.cas.get_blob(digest)
                    for rel, digest in record["outputs"].items()
                }
                push_if_requested(name, action_key, record, blobs)
            except Exception as exc:
                self._inc("remote_errors")
                warn(f"Remote push failed for '{name}': {exc}")

        # Watch-mode builds have a restricted order.  Prepare dependencies which
        # are outside that order from existing outputs or verified CAS records.
        external = {
            dep
            for name in order
            for dep in effective_targets[name].deps
            if dep not in order_set
        }
        for dependency in sorted(external):
            produced, digests = self._external_dep_state(dependency, profile)
            if produced is not None:
                set_state(dependency, produced, digests)

        def run_one(name: str) -> TargetOutcome:
            started = time.perf_counter()
            target = effective_targets[name]
            with self._state_lock:
                if any(
                    dep not in order_set and dep not in dep_output_digests
                    for dep in target.deps
                ):
                    self._inc("targets_failed")
                    return TargetOutcome(
                        name=name,
                        status=TargetStatus.FAILED,
                        action_key="",
                        duration_ms=(time.perf_counter() - started) * 1000.0,
                        error="dependency output is not available",
                        reason="dependency_not_ready",
                    )
                dep_digests = {dep: dict(dep_output_digests.get(dep, {})) for dep in target.deps}
                dep_paths = {dep: dict(dep_output_paths.get(dep, {})) for dep in target.deps}
            action_key, details = compute_action_key(
                target,
                self.workspace_dir,
                dep_output_digests=dep_digests,
                profile=profile,
            )

            local, miss_reason, miss_details = self._local_cache_outcome(target, action_key, profile)
            if local is not None:
                push_local_if_requested(name, action_key)
                set_state(
                    name,
                    {rel: self.sandbox.target_output_dir(name) / rel for rel in target.outputs},
                    local.output_digests,
                )
                return local

            self._inc("cache_misses")
            if miss_reason == "corrupt_cache":
                warn(f"Local cache corruption bypassed for '{name}': {miss_details}")
            if miss_reason == "no_cache_entry":
                with self._state_lock:
                    candidates = list(known_by_target.get(name, {}).values())
                    same_profile = [
                        record for record in candidates if record.get("profile") == profile
                    ]
                    candidate_pool = same_profile or candidates
                    candidate = max(
                        candidate_pool, key=self._candidate_sort_key
                    ) if candidate_pool else None
                if candidate is not None:
                    miss_reason = self._changed_reason(details, candidate.get("fingerprint"))

            if self.remote_cache is not None and miss_reason != "corrupt_cache":
                remote, remote_reason, remote_details = self._remote_cache_outcome(
                    target, action_key, profile, pending_actions=pending_actions
                )
                if remote is not None:
                    record = remote_details.get("record")
                    if isinstance(record, dict):
                        add_known(action_key, record)
                    set_state(name, {
                        rel: self.sandbox.target_output_dir(name) / rel for rel in target.outputs
                    }, remote.output_digests)
                    return remote
                if remote_reason == "remote_error":
                    warn(f"Remote cache fallback for '{name}': {remote_details.get('error', 'error')}")
                elif remote_reason == "dynamic_dep_changed":
                    miss_reason = remote_reason

            input_files = resolve_sources(self.workspace_dir, target.sources)
            try:
                produced, discovered = self.sandbox.run_with_metadata(target, input_files, dep_paths)
                dynamic_deps: dict[str, str | None] = {}
                for rel in discovered:
                    path = self._safe_workspace_path(rel)
                    dynamic_deps[rel] = sha256_file(path) if path.is_file() else None
                blobs: dict[str, bytes] = {}
                output_digests: dict[str, str] = {}
                for rel, path in produced.items():
                    data = path.read_bytes()
                    blobs[rel] = data
                    output_digests[rel] = sha256_bytes(data)
                record = {
                    "target": name,
                    "action_key": action_key,
                    "profile": profile,
                    "toolchain": target.toolchain,
                    "outputs": output_digests,
                    "dynamic_deps": dynamic_deps,
                    "fingerprint": details,
                    "updated_at": time.time_ns(),
                }
                for rel, data in blobs.items():
                    if self.cas.put_blob(data) != output_digests[rel]:
                        raise CacheError(f"Local blob digest mismatch: {output_digests[rel]}")
                with self._state_lock:
                    pending_actions[action_key] = record
                add_known(action_key, record)
                push_if_requested(name, action_key, record, blobs)
            except Exception as exc:
                self._inc("targets_failed")
                return TargetOutcome(
                    name=name,
                    status=TargetStatus.FAILED,
                    action_key=action_key,
                    duration_ms=(time.perf_counter() - started) * 1000.0,
                    error=str(exc),
                    reason="execution_failed" if isinstance(exc, ExecutionError) else "cache_error",
                )

            set_state(name, produced, output_digests)
            self._inc("targets_built")
            return TargetOutcome(
                name=name,
                status=TargetStatus.BUILT,
                action_key=action_key,
                output_digests=output_digests,
                duration_ms=(time.perf_counter() - started) * 1000.0,
                reason=miss_reason,
            )

        outcomes = self.executor.execute(
            self.graph,
            order,
            run_one,
            workers=workers,
            keep_going=keep_going,
        )
        # Merge successful records once, without dropping sibling-engine updates.
        self.cas.put_actions(pending_actions)
        successful = {TargetStatus.BUILT, TargetStatus.CACHE_HIT, TargetStatus.REMOTE_HIT}
        ok = len(outcomes) == len(order) and all(outcome.status in successful for outcome in outcomes.values())
        return BuildResult(
            ok=ok,
            outcomes=outcomes,
            reasons={name: outcome.reason for name, outcome in outcomes.items()},
            warnings=warnings,
            duration_ms=(time.perf_counter() - t0) * 1000.0,
        )

    def _external_dep_state(
        self,
        name: str,
        profile: str | None,
    ) -> tuple[dict[str, Path] | None, dict[str, str]]:
        target = self._targets_for_profile(profile)[name]
        materialized = self._materialized_complete(target)
        actions = self.cas.all_actions()
        records = [
            record for record in actions.values()
            if record.get("target") == name and record.get("profile") == profile
        ]
        valid: list[tuple[dict[str, Any], dict[str, str]]] = []
        for record in records:
            key = record.get("action_key", "")
            if not isinstance(key, str) or not self._record_shape(record, target, key, profile):
                continue
            if not self._dynamic_status(record)[0]:
                continue
            outputs = dict(record["outputs"])
            try:
                blobs = {rel: self.cas.get_blob(digest) for rel, digest in outputs.items()}
            except CacheError:
                continue
            valid.append((record, outputs))
            if self._output_state(target, outputs) == "ok" and materialized is not None:
                return materialized[0], outputs
        for record, outputs in valid:
            try:
                blobs = {rel: self.cas.get_blob(digest) for rel, digest in outputs.items()}
                produced = self.sandbox.materialize_from_bytes(target, blobs)
                return produced, outputs
            except (OSError, CacheError, KeyError):
                continue
        if materialized is not None and not self.profiles:
            return materialized
        return None, {}

    # -------------------------------------------------------------------- explain
    def explain(self, target_name: str, profile: str | None = None) -> dict[str, Any]:
        """Inspect cache state without executing actions or changing build stats."""
        if self.graph is None or target_name not in self.targets:
            raise ForgeError(f"Unknown target: {target_name}")
        effective = self._targets_for_profile(profile)
        closure = self.graph.subgraph([target_name])
        actions = self.cas.all_actions()
        analyses: dict[str, dict[str, Any]] = {}

        for name in closure:
            target = effective[name]
            dep_digests: dict[str, dict[str, str]] = {}
            dep_rebuilds: list[str] = []
            for dependency in target.deps:
                analysis = analyses[dependency]
                dep_digests[dependency] = analysis["output_digests"]
                if analysis["would_rebuild"]:
                    dep_rebuilds.append(dependency)
            action_key, fingerprint = compute_action_key(
                target, self.workspace_dir, dep_output_digests=dep_digests, profile=profile
            )
            record = actions.get(action_key)
            output_digests: dict[str, str] = {}
            details: dict[str, Any] = {
                "changed_fields": [],
                "dep_rebuilds": dep_rebuilds,
            }
            would_rebuild = True
            reason = "no_cache_entry"

            if record is not None:
                if not self._record_shape(record, target, action_key, profile):
                    reason = "corrupt_cache"
                    details["error"] = "invalid action record"
                else:
                    output_digests = dict(record["outputs"])
                    dynamic_ok, dynamic_details = self._dynamic_status(record)
                    details["dynamic_deps"] = record.get("dynamic_deps", {})
                    details.update(dynamic_details)
                    if not dynamic_ok:
                        reason = "dynamic_dep_changed"
                    elif any(not self.cas.has_blob(digest) for digest in output_digests.values()):
                        reason = "corrupt_cache"
                    else:
                        output_state = self._output_state(target, output_digests)
                        details["output_state"] = output_state
                        details["output_tampered"] = output_state == "tampered"
                        details["missing_output"] = output_state == "missing"
                        if dep_rebuilds:
                            reason = "dep_changed"
                        else:
                            would_rebuild = False
                            reason = "cache_hit"
            else:
                materialized = self._materialized_complete(target)
                if materialized is not None:
                    output_digests = materialized[1]
                if not dep_rebuilds and self.remote_cache is not None:
                    try:
                        remote_record = self.remote_cache.get_action(action_key)
                        if remote_record is not None:
                            if not self._record_shape(remote_record, target, action_key, profile):
                                reason = "corrupt_cache"
                                details["remote_error"] = "invalid remote action record"
                            else:
                                dynamic_ok, dynamic_details = self._dynamic_status(remote_record)
                                details.update(dynamic_details)
                                if not dynamic_ok:
                                    reason = "dynamic_dep_changed"
                                else:
                                    remote_outputs = dict(remote_record["outputs"])
                                    for digest in remote_outputs.values():
                                        self.remote_cache.get_blob(digest)
                                    output_digests = remote_outputs
                                    would_rebuild = False
                                    reason = "remote_hit"
                                    details["remote_hit"] = True
                    except Exception as exc:
                        details["remote_error"] = str(exc)
                if would_rebuild and not dep_rebuilds:
                    candidate = self._candidate_record(actions, name, profile)
                    if candidate is not None:
                        previous = candidate.get("fingerprint")
                        details["changed_fields"] = self._changed_fields(fingerprint, previous)
                        details["changes"] = self._change_details(fingerprint, previous)
                        reason = self._changed_reason(fingerprint, previous)
                        if isinstance(candidate.get("outputs"), dict):
                            output_digests = dict(candidate["outputs"])
            if dep_rebuilds:
                would_rebuild = True
                if reason in {"no_cache_entry", "cache_hit", "remote_hit", "action_key_changed"}:
                    reason = "dep_changed"
            analyses[name] = {
                "target": name,
                "profile": profile,
                "action_key": action_key,
                "would_rebuild": would_rebuild,
                "reason": reason,
                "output_digests": output_digests,
                "details": details,
            }
        result = dict(analyses[target_name])
        # Internal analysis data is not part of the public explanation schema.
        result.pop("output_digests", None)
        return result

    # ---------------------------------------------------------------- watch mode
    @staticmethod
    def _glob_match(path: str, pattern: str) -> bool:
        path_parts = PurePosixPath(path).parts
        pattern_parts = PurePosixPath(pattern).parts

        def segment_matches(pattern: str, value: str) -> bool:
            # Python glob wildcards do not match a leading dot unless the
            # pattern segment itself starts with a dot.
            if value.startswith(".") and not pattern.startswith("."):
                return False
            return fnmatch.fnmatchcase(value, pattern)

        @lru_cache(maxsize=None)
        def match(pattern_index: int, path_index: int) -> bool:
            if pattern_index == len(pattern_parts):
                return path_index == len(path_parts)
            part = pattern_parts[pattern_index]
            if part == "**":
                return match(pattern_index + 1, path_index) or (
                    path_index < len(path_parts)
                    and not path_parts[path_index].startswith(".")
                    and match(pattern_index, path_index + 1)
                )
            return (
                path_index < len(path_parts)
                and segment_matches(part, path_parts[path_index])
                and match(pattern_index + 1, path_index + 1)
            )

        return match(0, 0)

    def _planning_actions(self) -> dict[str, dict[str, Any]]:
        actions = self.cas.all_actions()
        if self.remote_cache is None:
            return actions
        try:
            keys = self.remote_cache.list_action_keys()
        except Exception:
            return actions
        for action_key in keys:
            if action_key in actions:
                continue
            try:
                record = self.remote_cache.get_action(action_key)
                if record is not None:
                    actions[action_key] = record
            except Exception:
                # Planning remains useful during an outage or with one bad entry.
                continue
        return actions

    def _plan_affected(self, changed_files: list[str], profile: str | None) -> list[str]:
        if self.graph is None:
            raise ForgeError("No manifest loaded")
        effective = self._targets_for_profile(profile)
        changed = {self._normalize_relative(path) for path in changed_files}
        if not changed:
            return []
        actions = self._planning_actions()
        order = self.graph.subgraph()
        current_outputs: dict[str, dict[str, str]] = {}
        active_dynamic: dict[str, set[str]] = {name: set() for name in effective}
        # Only the record for the current action key is active.  Historical
        # records may contain dependencies which a later action no longer reads.
        for name in order:
            target = effective[name]
            dep_digests: dict[str, dict[str, str]] = {}
            for dependency in target.deps:
                if dependency in current_outputs:
                    dep_digests[dependency] = current_outputs[dependency]
                else:
                    dep_digests[dependency] = self._current_output_digests(
                        dependency, profile, actions
                    )
            action_key, _ = compute_action_key(
                target, self.workspace_dir, dep_output_digests=dep_digests, profile=profile
            )
            record = actions.get(action_key)
            if (
                record is not None
                and record.get("target") == name
                and record.get("profile") == profile
            ):
                recorded = record.get("dynamic_deps", {})
                recorded_items = recorded if isinstance(recorded, dict) else recorded
                if isinstance(recorded_items, (dict, list)):
                    for item in recorded_items:
                        try:
                            active_dynamic[name].add(self._normalize_relative(str(item)))
                        except ForgeError:
                            # Ignore unsafe metadata from a corrupt old record.
                            continue
                if isinstance(record.get("outputs"), dict):
                    current_outputs[name] = dict(record["outputs"])
            materialized = self._materialized_complete(target)
            if materialized is not None and name not in current_outputs:
                current_outputs[name] = materialized[1]
            elif name not in current_outputs:
                current_outputs[name] = {}
        direct: set[str] = set()
        for name, target in effective.items():
            for path in changed:
                if any(self._glob_match(path, self._normalize_relative(pattern)) for pattern in target.sources):
                    direct.add(name)
                    break
                if path in active_dynamic[name]:
                    direct.add(name)
                    break
        affected = set(direct)
        stack = list(direct)
        while stack:
            current = stack.pop()
            for child in self.graph.dependents.get(current, []):
                if child not in affected:
                    affected.add(child)
                    stack.append(child)
        return [name for name in order if name in affected]

    def plan_affected(self, changed_files: list[str]) -> list[str]:
        """Return direct and transitive dependents in topological order."""
        return self._plan_affected(changed_files, None)

    def build_affected(
        self,
        changed_files: list[str],
        workers: int = 1,
        keep_going: bool = False,
        push_remote: bool = False,
        profile: str | None = None,
    ) -> BuildResult:
        """Build only the affected watch-mode subgraph (plus missing prerequisites)."""
        affected = self._plan_affected(changed_files, profile)
        if not affected:
            return BuildResult(ok=True)
        effective = self._targets_for_profile(profile)
        affected_set = set(affected)
        external = {
            dep for name in affected for dep in effective[name].deps if dep not in affected_set
        }
        missing = [
            dep for dep in sorted(external)
            if self._external_dep_state(dep, profile)[0] is None
        ]
        prerequisite_duration = 0.0
        if missing:
            # A clean watch workspace may need an unchanged prerequisite.  Build
            # that prerequisite closure, but do not expose it as an affected outcome.
            prerequisite = self._build_order(
                self.graph.subgraph(missing), workers, keep_going, push_remote, profile,
                count_build=False,
            )
            prerequisite_duration = prerequisite.duration_ms
            if not prerequisite.ok:
                self._inc("builds")
                outcomes = {
                    name: TargetOutcome(
                        name=name, status=TargetStatus.SKIPPED, reason="dependency_failed"
                    )
                    for name in affected
                }
                return BuildResult(
                    ok=False,
                    outcomes=outcomes,
                    reasons={name: "dependency_failed" for name in affected},
                    warnings=prerequisite.warnings,
                )
        result = self._build_order(affected, workers, keep_going, push_remote, profile)
        result.duration_ms += prerequisite_duration
        return result

    # --------------------------------------------------------------------- remote
    def sync_remote(self, direction: str = "both") -> dict[str, Any]:
        """Push/pull complete verified records and return a JSON-safe summary."""
        if self.remote_cache is None:
            raise ForgeError("No remote cache configured")
        if direction not in {"push", "pull", "both"}:
            raise ForgeError(f"Invalid remote sync direction: {direction}")
        summary: dict[str, Any] = {
            "direction": direction,
            "pushed_actions": 0,
            "pushed_blobs": 0,
            "pulled_actions": 0,
            "pulled_blobs": 0,
            "errors": [],
        }
        initial_actions = self.cas.all_actions()
        initial_local_keys = set(initial_actions)
        failed_push_keys: set[str] = set()
        preexisting_remote_keys: set[str] | None = None
        if direction == "both":
            try:
                preexisting_remote_keys = set(self.remote_cache.list_action_keys())
            except Exception as exc:
                summary["errors"].append(f"list remote actions: {exc}")
                self._inc("remote_errors")
                preexisting_remote_keys = set()

        if direction in {"push", "both"}:
            for action_key, record in initial_actions.items():
                try:
                    outputs = self._sync_outputs(action_key, record)
                    blobs = {
                        rel: self.cas.get_blob(digest)
                        for rel, digest in outputs.items()
                    }
                    self._push_record(action_key, record, blobs)
                    summary["pushed_actions"] += 1
                    summary["pushed_blobs"] += len(blobs)
                except Exception as exc:
                    summary["errors"].append(f"push {action_key}: {exc}")
                    failed_push_keys.add(action_key)
                    self._inc("remote_errors")
        if direction in {"pull", "both"}:
            if direction == "both":
                # Do not pull records just pushed or already present locally;
                # a failed push remains eligible for a remote repair pull.
                keys = sorted(
                    (preexisting_remote_keys or set())
                    - (initial_local_keys - failed_push_keys)
                )
            else:
                try:
                    keys = self.remote_cache.list_action_keys()
                except Exception as exc:
                    summary["errors"].append(f"list remote actions: {exc}")
                    self._inc("remote_errors")
                    keys = []
            for action_key in keys:
                try:
                    record = self.remote_cache.get_action(action_key)
                    if record is None:
                        continue
                    outputs = self._sync_outputs(action_key, record)
                    blobs = {
                        rel: self.remote_cache.get_blob(digest)
                        for rel, digest in outputs.items()
                    }
                    self.cas.put_blobs_and_action(action_key, record, blobs)
                    summary["pulled_actions"] += 1
                    summary["pulled_blobs"] += len(blobs)
                except Exception as exc:
                    summary["errors"].append(f"pull {action_key}: {exc}")
                    self._inc("remote_errors")
        return summary

    # ------------------------------------------------------------------- lockfile
    def _current_output_digests(
        self,
        name: str,
        profile: str | None,
        actions: dict[str, dict[str, Any]],
    ) -> dict[str, str]:
        target = self._targets_for_profile(profile)[name]
        matching = [
            record for record in actions.values()
            if record.get("target") == name and record.get("profile") == profile
        ]
        if matching:
            record = max(matching, key=self._candidate_sort_key)
            outputs = record.get("outputs", {})
            if isinstance(outputs, dict):
                return dict(outputs)
        # With no profiles, materialized files are the only available state.
        # With profiles, never borrow another profile's materialized outputs.
        if not self.profiles:
            materialized = self._materialized_complete(target)
            if materialized is not None:
                return materialized[1]
        return {}

    def _lock_entries(
        self, order: list[str], profile: str | None, refresh_dynamic: bool = False
    ) -> dict[str, dict[str, Any]]:
        effective = self._targets_for_profile(profile)
        actions = self.cas.all_actions()
        entries: dict[str, dict[str, Any]] = {}
        processed: dict[str, dict[str, str]] = {}
        for name in order:
            target = effective[name]
            dep_digests: dict[str, dict[str, str]] = {}
            for dependency in target.deps:
                if dependency in processed:
                    dep_digests[dependency] = processed[dependency]
                else:
                    dep_digests[dependency] = self._current_output_digests(
                        dependency, profile, actions
                    )
            action_key, _ = compute_action_key(
                target, self.workspace_dir, dep_output_digests=dep_digests, profile=profile
            )
            record = actions.get(action_key)
            matching = [
                candidate for candidate in actions.values()
                if candidate.get("target") == name and candidate.get("profile") == profile
            ]
            if (
                record is not None
                and self._record_shape(record, target, action_key, profile)
                and isinstance(record.get("outputs"), dict)
            ):
                outputs = dict(record["outputs"])
            elif matching:
                latest = max(matching, key=self._candidate_sort_key)
                outputs = dict(latest.get("outputs", {})) if isinstance(latest.get("outputs", {}), dict) else {}
            elif not self.profiles:
                materialized = self._materialized_complete(target)
                outputs = materialized[1] if materialized is not None else {}
            else:
                outputs = {}
            if record is None:
                dynamic = {}
            elif refresh_dynamic:
                dynamic = self._current_dynamic_deps(record)
            else:
                recorded_dynamic = record.get("dynamic_deps", {})
                dynamic = dict(recorded_dynamic) if isinstance(recorded_dynamic, dict) else {}
            entries[name] = {
                "action_key": action_key,
                "action": target.action,
                "toolchain": target.toolchain,
                "deps": list(target.deps),
                "outputs": outputs,
                "dynamic_deps": dynamic,
            }
            processed[name] = outputs
        return entries

    def write_lockfile(self, targets: list[str] | None = None, profile: str | None = None) -> Path:
        if self.graph is None:
            raise ForgeError("No manifest loaded")
        order = self.graph.subgraph(targets)
        self.lockfile.write(self._lock_entries(order, profile), profile=profile)
        return self.lock_path

    def verify_lockfile(self, targets: list[str] | None = None, profile: str | None = None) -> dict[str, Any]:
        if self.graph is None:
            raise ForgeError("No manifest loaded")
        order = self.graph.subgraph(targets)
        effective = self._targets_for_profile(profile)
        current = self._lock_entries(order, profile, refresh_dynamic=True)
        report = self.lockfile.verify(current, has_blob=self.cas.has_blob, profile=profile)
        locked_data = self.lockfile.read() or {"targets": {}}
        for name in order:
            expected = locked_data["targets"].get(name, {}).get("outputs", {})
            if isinstance(expected, dict) and expected:
                out_dir = self.sandbox.target_output_dir(name)
                # clean() removes the whole build directory and is not lock drift.
                # An existing directory with tampered/missing files is drift.
                if out_dir.exists() and self._output_state(effective[name], expected) != "ok":
                    if name not in report["changed"]:
                        report["changed"].append(name)
        report["changed"].sort()
        report["ok"] = not (
            report["added"] or report["removed"] or report["changed"]
            or report["missing_blobs"] or report.get("profile_changed")
        )
        return report

    def gc(self) -> dict[str, int]:
        """Collect unreachable blobs while preserving actions and lockfile pins."""
        pins = set(self._last_session_digests)
        pins.update(self.lockfile.pinned_digests())
        return self.cas.gc(keep_digests=pins)

    def clean(self) -> None:
        if self.build_dir.is_symlink() or self.build_dir.is_file():
            self.build_dir.unlink()
        elif self.build_dir.exists():
            shutil.rmtree(self.build_dir)

    def stats(self) -> dict[str, Any]:
        with self._stats_lock:
            result = dict(self._stats)
        result["cas"] = self.cas.stats()
        result["targets_loaded"] = len(self.targets)
        return result
