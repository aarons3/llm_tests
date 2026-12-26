"""Top-level BuildEngine facade coordinating all build subsystems."""

from __future__ import annotations

import fnmatch
import shutil
import threading
import time
from dataclasses import replace
from pathlib import Path, PureWindowsPath
from typing import Any, Callable

from .cas import LocalCAS
from .errors import CacheError, ExecutionError, ForgeError, LockfileError, ManifestError
from .executor import DAGExecutor
from .graph import BuildGraph
from .hasher import compute_action_key, resolve_sources, sha256_file
from .lockfile import LockfileManager
from .manifest import load_manifest_document, parse_manifest_document
from .models import ActionContext, BuildResult, Target, TargetOutcome, TargetStatus
from .remote_cache import RemoteCache
from .sandbox import ActionHandler, SandboxRunner


_SUCCESS = {TargetStatus.BUILT, TargetStatus.CACHE_HIT, TargetStatus.REMOTE_HIT}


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
            # All local index misses, including those satisfied remotely.
            "local_misses": 0,
            "remote_errors": 0,
            "targets_built": 0,
            "targets_failed": 0,
        }
        self._stats_lock = threading.Lock()
        self._warning_lock = threading.Lock()
        self._last_session_digests: set[str] = set()

    def _increment(self, key: str) -> None:
        with self._stats_lock:
            self._stats[key] += 1

    def _warning(self, warnings: list[str], message: str) -> None:
        with self._warning_lock:
            warnings.append(message)

    def load_manifest(self, manifest: dict[str, Any] | str | Path) -> None:
        if isinstance(manifest, dict):
            targets, profiles = parse_manifest_document(manifest)
        else:
            targets, profiles = load_manifest_document(Path(manifest))
        self.targets = targets
        self.profiles = profiles
        self.graph = BuildGraph(self.targets)

    def register_action(self, name: str, handler: ActionHandler) -> None:
        self.sandbox.register_action(name, handler)

    def _targets_for_profile(self, profile: str | None) -> dict[str, Target]:
        if profile is None:
            return self.targets
        if profile not in self.profiles:
            raise ManifestError(f"Unknown build profile: {profile}")
        profile_data = self.profiles[profile]
        result: dict[str, Target] = {}
        for name, target in self.targets.items():
            # Profile environment is a base layer; target values win.
            env = dict(profile_data.get("env", {}))
            env.update(target.env)
            toolchain = target.toolchain
            if toolchain == "default" and profile_data.get("toolchain") is not None:
                toolchain = profile_data["toolchain"]
            result[name] = replace(target, env=env, toolchain=toolchain)
        return result

    def output_path(self, target_name: str, rel_output: str | None = None) -> Path:
        target = self.targets[target_name]
        rel = rel_output if rel_output is not None else target.outputs[0]
        return self.sandbox.target_output_dir(target_name) / rel

    @staticmethod
    def _normalize_rel(value: str) -> str:
        normalized = str(value).replace("\\", "/")
        path = Path(normalized)
        if (
            not normalized
            or path.is_absolute()
            or PureWindowsPath(normalized).is_absolute()
            or ".." in path.parts
        ):
            raise ForgeError(f"Path must be workspace-relative: {value!r}")
        return path.as_posix()

    def _file_digest(self, rel_path: str) -> str | None:
        path = self.workspace_dir / Path(rel_path)
        if not path.exists() and not path.is_symlink():
            return None
        if not path.is_file():
            # A directory or broken symlink is a different state from an absent
            # file and must invalidate a previously recorded dependency.
            return "non-file"
        return sha256_file(path)

    @staticmethod
    def _record_dynamic(record: dict[str, Any] | None) -> list[str]:
        if not record:
            return []
        value = record.get("dynamic_deps", [])
        if not isinstance(value, list) or any(not isinstance(item, str) for item in value):
            return []
        return list(value)

    def _current_dynamic_digests(self, dynamic_deps: list[str]) -> dict[str, str | None]:
        result: dict[str, str | None] = {}
        for raw in dynamic_deps:
            try:
                rel = self._normalize_rel(raw)
            except ForgeError:
                # Keep inspection/lockfile drift reporting non-fatal on a
                # malformed record; record validation will reject it explicitly.
                result[str(raw)] = None
                continue
            try:
                result[rel] = self._file_digest(rel)
            except OSError:
                result[rel] = "unreadable"
        return result

    def _validate_record(
        self,
        target: Target,
        record: dict[str, Any],
        blob_reader: Callable[[str], bytes],
    ) -> tuple[dict[str, bytes] | None, str, dict[str, Any]]:
        """Validate record shape, dynamic inputs, and every referenced blob."""
        if not isinstance(record, dict):
            return None, "corrupt_cache", {"error": "action record is not an object"}
        if record.get("target") not in (None, target.name):
            return None, "corrupt_cache", {"error": "action record target mismatch"}
        outputs = record.get("outputs")
        if not isinstance(outputs, dict) or set(outputs) != set(target.outputs):
            return None, "corrupt_cache", {"error": "declared outputs do not match action record"}
        if any(not isinstance(outputs[rel], str) for rel in target.outputs):
            return None, "corrupt_cache", {"error": "invalid output digest"}

        dynamic = record.get("dynamic_deps", [])
        stored = record.get("dynamic_dep_digests", {})
        if not isinstance(dynamic, list) or any(not isinstance(item, str) for item in dynamic):
            return None, "corrupt_cache", {"error": "invalid dynamic dependency list"}
        if not isinstance(stored, dict) or any(
            value is not None and not isinstance(value, str) for value in stored.values()
        ):
            return None, "corrupt_cache", {"error": "invalid dynamic dependency digests"}
        try:
            current = self._current_dynamic_digests(dynamic)
        except (ForgeError, OSError) as exc:
            return None, "corrupt_cache", {"error": str(exc)}
        try:
            expected = {self._normalize_rel(item): stored.get(self._normalize_rel(item)) for item in dynamic}
        except ForgeError as exc:
            return None, "corrupt_cache", {"error": str(exc)}
        if any(value == "unreadable" for value in current.values()):
            return None, "corrupt_cache", {
                "error": "dynamic dependency is unreadable",
                "dynamic_deps": current,
            }
        if current != expected or set(stored) != set(current):
            return None, "dynamic_dep_changed", {
                "dynamic_deps": current,
                "cached_dynamic_deps": expected,
            }

        try:
            blobs = {rel: blob_reader(outputs[rel]) for rel in target.outputs}
        except (CacheError, OSError) as exc:
            return None, "corrupt_cache", {"error": str(exc), "outputs": dict(outputs)}
        return blobs, "", {"outputs": dict(outputs), "dynamic_deps": current}

    def _output_state(self, target: Target, digests: dict[str, str]) -> str:
        out_dir = self.sandbox.target_output_dir(target.name)
        if out_dir.is_symlink():
            return "output_tampered"
        if not out_dir.is_dir():
            return "missing_output"
        expected = set(target.outputs)
        actual: set[str] = set()
        try:
            for path in out_dir.rglob("*"):
                if path.is_symlink():
                    return "output_tampered"
                if not path.is_file():
                    continue
                rel = path.relative_to(out_dir).as_posix()
                actual.add(rel)
                if rel not in expected or sha256_file(path) != digests.get(rel):
                    return "output_tampered"
        except OSError:
            return "output_tampered"
        if expected - actual:
            return "missing_output"
        return "ok"

    def _actual_output_digests(self, target: Target) -> dict[str, str | None]:
        result: dict[str, str | None] = {}
        out_dir = self.sandbox.target_output_dir(target.name)
        for rel in target.outputs:
            path = out_dir / rel
            try:
                result[rel] = sha256_file(path) if path.is_file() and not path.is_symlink() else None
            except OSError:
                result[rel] = None
        return result

    @staticmethod
    def _fingerprint(record: dict[str, Any]) -> dict[str, Any]:
        fingerprint = record.get("fingerprint")
        if isinstance(fingerprint, dict):
            return fingerprint
        # Read older/hand-written records gracefully when explaining drift.
        return {
            "action": record.get("action"),
            "env": record.get("env", {}),
            "toolchain": record.get("toolchain"),
            "params": record.get("params", {}),
            "source_patterns": record.get("source_patterns", []),
            "sources": record.get("sources", {}),
            "deps": record.get("deps", []),
            "dep_outputs": record.get("dep_outputs", {}),
            "dep_action_keys": record.get("dep_action_keys", {}),
            "outputs": record.get("output_names", record.get("outputs", [])),
        }

    def _previous_record(
        self,
        previous_records: dict[str, dict[str, Any]],
        target_name: str,
        profile: str | None,
    ) -> tuple[str, dict[str, Any]] | tuple[None, None]:
        candidates = [
            (key, record)
            for key, record in previous_records.items()
            if record.get("target") == target_name
        ]
        if not candidates:
            return None, None
        if profile is not None:
            matching = [(key, record) for key, record in candidates if record.get("profile") == profile]
            if matching:
                candidates = matching
        return candidates[-1]

    def _miss_reason(
        self,
        previous_records: dict[str, dict[str, Any]],
        target_name: str,
        profile: str | None,
        current: dict[str, Any],
    ) -> tuple[str, dict[str, Any]]:
        previous_key, previous = self._previous_record(previous_records, target_name, profile)
        if previous is None:
            return "no_cache_entry", {"previous_action_key": None}
        old = self._fingerprint(previous)
        changes: dict[str, Any] = {}
        fields = (
            ("action", "action_changed"),
            ("env", "env_changed"),
            ("toolchain", "toolchain_changed"),
            ("params", "params_changed"),
            ("sources", "source_changed"),
            ("source_patterns", "source_changed"),
            ("deps", "dep_changed"),
            ("dep_outputs", "dep_changed"),
            ("dep_action_keys", "dep_changed"),
            ("outputs", "output_changed"),
        )
        reasons: dict[str, str] = {}
        for field, reason in fields:
            if old.get(field) != current.get(field):
                changes[field] = {"old": old.get(field), "new": current.get(field)}
                reasons[field] = reason
        # Keep the first high-impact reason stable and useful to callers.
        priority = [
            "action_changed",
            "env_changed",
            "toolchain_changed",
            "params_changed",
            "source_changed",
            "dep_changed",
            "output_changed",
        ]
        reason = next((item for item in priority if item in reasons.values()), "no_cache_entry")
        return reason, {"previous_action_key": previous_key, "changes": changes}

    def _push_record(
        self,
        record: dict[str, Any],
        produced_bytes: dict[str, bytes],
        pushed_blobs: set[str],
        warnings: list[str],
    ) -> None:
        if self.remote_cache is None:
            return
        try:
            outputs = record["outputs"]
            for rel, digest in outputs.items():
                if digest in pushed_blobs:
                    continue
                data = produced_bytes.get(rel)
                if data is None:
                    data = self.cas.get_blob(digest)
                # RemoteCache verifies both the data/digest and the stored blob.
                self.remote_cache.put_blob(digest, data)
                pushed_blobs.add(digest)
            # RemoteCache.put_action verifies all blobs again before publishing.
            record = dict(record)
            action_key = record.get("action_key")
            if not isinstance(action_key, str) or not action_key:
                raise CacheError(f"Action record for {record.get('target', '?')} has no action key")
            self.remote_cache.put_action(action_key, record)
        except (CacheError, OSError) as exc:
            self._increment("remote_errors")
            self._warning(warnings, f"Remote push failed for {record.get('target', '?')}: {exc}")

    def _fetch_remote(
        self,
        target: Target,
        action_key: str,
        warnings: list[str],
    ) -> tuple[dict[str, Any] | None, dict[str, bytes] | None, str, dict[str, Any]]:
        if self.remote_cache is None:
            return None, None, "no_remote_entry", {}
        try:
            record = self.remote_cache.get_action(action_key)
        except (CacheError, OSError) as exc:
            self._increment("remote_errors")
            self._warning(warnings, f"Remote lookup failed for {target.name}: {exc}")
            return None, None, "remote_error", {"error": str(exc)}
        if record is None:
            return None, None, "no_remote_entry", {}
        if not isinstance(record, dict):
            self._increment("remote_errors")
            self._warning(warnings, f"Remote action record for {target.name} is not an object")
            return None, None, "remote_error", {"error": "record is not an object"}
        if record.get("action_key") not in (None, action_key):
            self._increment("remote_errors")
            self._warning(warnings, f"Remote action key mismatch for {target.name}")
            return None, None, "remote_error", {"error": "action key mismatch"}
        blobs, reason, details = self._validate_record(target, record, self.remote_cache.get_blob)
        if blobs is None:
            if reason != "dynamic_dep_changed":
                self._increment("remote_errors")
                self._warning(warnings, f"Remote cache entry rejected for {target.name}: {details}")
            return None, None, reason, details
        try:
            for rel, data in blobs.items():
                stored_digest = self.cas.put_blob(data)
                if stored_digest != record["outputs"][rel]:
                    raise CacheError(f"Remote/local digest mismatch for {target.name}")
            record = dict(record)
            record["action_key"] = action_key
            self.cas.put_action(action_key, record, persist=False)
        except (CacheError, OSError) as exc:
            self._increment("remote_errors")
            self._warning(warnings, f"Could not import remote entry for {target.name}: {exc}")
            return None, None, "remote_error", {"error": str(exc)}
        return record, blobs, "remote_hit", details

    def _resolve_external_dependencies(
        self,
        order: list[str],
        targets: dict[str, Target],
        dep_output_paths: dict[str, dict[str, Path]],
        dep_output_digests: dict[str, dict[str, str]],
        dep_action_keys: dict[str, str],
    ) -> None:
        """Resolve unchanged dependencies outside an exact affected subgraph."""
        selected = set(order)
        needed: set[str] = set()
        stack = [
            dep
            for name in order
            for dep in self.targets[name].deps
            if dep not in selected
        ]
        while stack:
            name = stack.pop()
            if name in needed:
                continue
            needed.add(name)
            stack.extend(self.targets[name].deps)
        if not needed:
            return
        for name in self.graph.subgraph(list(needed)):  # type: ignore[union-attr]
            if name in selected:
                continue
            target = targets[name]
            if any(dep in selected and dep not in dep_output_digests for dep in target.deps):
                raise CacheError(f"Cannot resolve dependency state for {name}")
            key, _ = compute_action_key(
                target,
                self.workspace_dir,
                dep_output_digests={dep: dep_output_digests.get(dep, {}) for dep in target.deps},
                dep_action_keys={dep: dep_action_keys.get(dep, "") for dep in target.deps},
            )
            record = self.cas.get_action(key)
            blobs: dict[str, bytes] | None = None
            if record is not None:
                if record.get("action_key") not in (None, key):
                    raise CacheError(f"Unchanged dependency '{name}' has an action key mismatch")
                blobs, reason, _ = self._validate_record(target, record, self.cas.get_blob)
                if blobs is None:
                    raise CacheError(f"Unchanged dependency '{name}' has invalid cache state: {reason}")
                produced = self.sandbox.materialize_from_bytes(target, blobs)
                out_map = dict(record["outputs"])
            else:
                # A watch build is explicitly limited to affected targets.  If an
                # unchanged dependency has no index entry, its materialized files
                # are the best available input; missing files cannot be guessed.
                produced: dict[str, Path] = {}
                out_map: dict[str, str] = {}
                for rel in target.outputs:
                    path = self.sandbox.target_output_dir(name) / rel
                    if path.is_symlink() or not path.is_file():
                        raise CacheError(f"Unchanged dependency '{name}' has no cached or materialized output '{rel}'")
                    produced[rel] = path
                    out_map[rel] = sha256_file(path)
            dep_output_paths[name] = produced
            dep_output_digests[name] = out_map
            dep_action_keys[name] = key

    def build(
        self,
        targets: list[str] | None = None,
        workers: int = 1,
        keep_going: bool = False,
        push_remote: bool = False,
        profile: str | None = None,
    ) -> BuildResult:
        return self._build_impl(targets, workers, keep_going, push_remote, profile, exact=False)

    def _build_impl(
        self,
        targets: list[str] | None,
        workers: int,
        keep_going: bool,
        push_remote: bool,
        profile: str | None,
        exact: bool,
    ) -> BuildResult:
        if self.graph is None:
            raise ForgeError("No manifest loaded")
        resolved_targets = self._targets_for_profile(profile)  # validates profile first
        self.graph.subgraph()  # validate the full manifest, including unrelated cycles
        order = self.graph.subgraph(targets, include_dependencies=not exact)
        if not order:
            return BuildResult(ok=True)
        started = time.perf_counter()
        self._increment("builds")
        self._last_session_digests = set()
        previous_records = self.cas.all_actions()
        dep_output_paths: dict[str, dict[str, Path]] = {}
        dep_output_digests: dict[str, dict[str, str]] = {}
        dep_action_keys: dict[str, str] = {}
        if exact:
            self._resolve_external_dependencies(
                order, resolved_targets, dep_output_paths, dep_output_digests, dep_action_keys
            )
        warnings: list[str] = []
        pushed_blobs: set[str] = set()

        def accept(
            name: str,
            produced: dict[str, Path],
            out_map: dict[str, str],
            key: str,
        ) -> None:
            dep_output_paths[name] = produced
            dep_output_digests[name] = dict(out_map)
            dep_action_keys[name] = key
            self._last_session_digests.update(out_map.values())

        def run_one(name: str) -> TargetOutcome:
            target_started = time.perf_counter()
            target = resolved_targets[name]
            key, details = compute_action_key(
                target,
                self.workspace_dir,
                dep_output_digests={dep: dep_output_digests.get(dep, {}) for dep in target.deps},
                dep_action_keys={dep: dep_action_keys.get(dep, "") for dep in target.deps},
            )
            record = self.cas.get_action(key)
            local_reason = ""
            local_details: dict[str, Any] = {}
            if record is not None:
                if record.get("action_key") not in (None, key):
                    blobs = None
                    local_reason = "corrupt_cache"
                    local_details = {"error": "action key mismatch"}
                else:
                    blobs, local_reason, local_details = self._validate_record(
                        target, record, self.cas.get_blob
                    )
                if blobs is not None:
                    output_state = self._output_state(target, record["outputs"])
                    if output_state == "ok":
                        produced = {
                            rel: self.sandbox.target_output_dir(name) / rel
                            for rel in target.outputs
                        }
                    else:
                        produced = self.sandbox.materialize_from_bytes(target, blobs)
                    accept(name, produced, record["outputs"], key)
                    self._increment("cache_hits")
                    reason = "cache_hit" if output_state == "ok" else output_state
                    if push_remote:
                        self._push_record(record, {}, pushed_blobs, warnings)
                    return TargetOutcome(
                        name=name,
                        status=TargetStatus.CACHE_HIT,
                        action_key=key,
                        output_digests=dict(record["outputs"]),
                        duration_ms=(time.perf_counter() - target_started) * 1000.0,
                        reason=reason,
                        details={"output_state": output_state, "fingerprint": details},
                    )
                # A malformed/corrupt local entry must not be copied to output.
                self.cas.delete_action(key, persist=False)
                if local_reason == "corrupt_cache":
                    self._warning(warnings, f"Local cache entry rejected for {name}: {local_details}")
            else:
                blobs = None

            # A local miss is also the trigger for automatic remote lookup.
            # Keep the legacy cache_misses counter as local execution misses;
            # local_misses additionally records misses satisfied by remote hits.
            self._increment("local_misses")
            remote_record: dict[str, Any] | None = None
            remote_blobs: dict[str, bytes] | None = None
            remote_reason = "no_remote_entry"
            remote_details: dict[str, Any] = {}
            if self.remote_cache is not None:
                remote_record, remote_blobs, remote_reason, remote_details = self._fetch_remote(
                    target, key, warnings
                )
            if remote_record is not None and remote_blobs is not None:
                output_state = self._output_state(target, remote_record["outputs"])
                if output_state == "ok":
                    produced = {
                        rel: self.sandbox.target_output_dir(name) / rel
                        for rel in target.outputs
                    }
                else:
                    produced = self.sandbox.materialize_from_bytes(target, remote_blobs)
                accept(name, produced, remote_record["outputs"], key)
                self._increment("remote_hits")
                if push_remote:
                    self._push_record(remote_record, remote_blobs, pushed_blobs, warnings)
                return TargetOutcome(
                    name=name,
                    status=TargetStatus.REMOTE_HIT,
                    action_key=key,
                    output_digests=dict(remote_record["outputs"]),
                    duration_ms=(time.perf_counter() - target_started) * 1000.0,
                    reason="remote_hit",
                    details={"remote": True, "output_state": output_state, "fingerprint": details},
                )

            if local_reason:
                reason = local_reason
                reason_details = local_details
            elif remote_reason == "dynamic_dep_changed":
                reason = "dynamic_dep_changed"
                reason_details = remote_details
            else:
                reason, reason_details = self._miss_reason(previous_records, name, profile, details)
                if remote_reason in ("corrupt_cache", "remote_error"):
                    reason_details = {
                        **reason_details,
                        "remote_reason": remote_reason,
                        "remote": remote_details,
                    }
                    if remote_reason == "corrupt_cache":
                        reason = "corrupt_cache"

            self._increment("cache_misses")
            source_files = resolve_sources(self.workspace_dir, target.sources)
            try:
                produced, ctx = self.sandbox.run_with_context(
                    target,
                    source_files,
                    {dep: dep_output_paths.get(dep, {}) for dep in target.deps},
                )
                dynamic_deps = list(ctx.discovered_deps)
                dynamic_digests = self._current_dynamic_digests(dynamic_deps)
                produced_bytes = {rel: path.read_bytes() for rel, path in produced.items()}
                out_digests = {rel: self.cas.put_blob(data) for rel, data in produced_bytes.items()}
                record = {
                    "target": name,
                    "action_key": key,
                    "toolchain": target.toolchain,
                    "action": target.action,
                    "env": dict(target.env),
                    "params": details["params"],
                    "profile": profile,
                    "outputs": out_digests,
                    "output_names": list(target.outputs),
                    "sources": details["sources"],
                    "source_patterns": list(target.sources),
                    "deps": list(target.deps),
                    "dep_outputs": details["dep_outputs"],
                    "dep_action_keys": details["dep_action_keys"],
                    "dynamic_deps": dynamic_deps,
                    "dynamic_dep_digests": dynamic_digests,
                    "fingerprint": details,
                }
                self.cas.put_action(key, record, persist=False)
                # ``previous_records`` is a read-only snapshot shared by
                # workers.  Each target executes at most once per build, so
                # mutating it here could race another worker's explanation.
            except ExecutionError as exc:
                self._increment("targets_failed")
                return TargetOutcome(
                    name=name,
                    status=TargetStatus.FAILED,
                    action_key=key,
                    duration_ms=(time.perf_counter() - target_started) * 1000.0,
                    error=str(exc),
                    reason="execution_failed",
                    details=reason_details,
                )
            except (OSError, CacheError) as exc:
                self._increment("targets_failed")
                return TargetOutcome(
                    name=name,
                    status=TargetStatus.FAILED,
                    action_key=key,
                    duration_ms=(time.perf_counter() - target_started) * 1000.0,
                    error=str(exc),
                    reason="execution_failed",
                    details=reason_details,
                )
            accept(name, produced, out_digests, key)
            self._increment("targets_built")
            if push_remote:
                self._push_record(record, produced_bytes, pushed_blobs, warnings)
            return TargetOutcome(
                name=name,
                status=TargetStatus.BUILT,
                action_key=key,
                output_digests=out_digests,
                duration_ms=(time.perf_counter() - target_started) * 1000.0,
                reason=reason,
                details=reason_details,
            )

        def run_one_guarded(name: str) -> TargetOutcome:
            try:
                return run_one(name)
            except Exception as exc:
                # The executor also protects against callback bugs, but this
                # wrapper keeps target failure counts accurate for unexpected
                # filesystem, serialization, or callback errors.
                self._increment("targets_failed")
                return TargetOutcome(
                    name=name,
                    status=TargetStatus.FAILED,
                    error=str(exc),
                    reason="execution_error",
                )

        try:
            outcomes = self.executor.execute(
                self.graph,
                order,
                run_one_guarded,
                workers=workers,
                keep_going=keep_going,
            )
        finally:
            # Even a failed build persists successful sibling work.  Deferred
            # records make this one merged write rather than one per target.
            self.cas.flush_actions()
        ok = len(outcomes) == len(order) and all(o.status in _SUCCESS for o in outcomes.values())
        return BuildResult(
            ok=ok,
            outcomes=outcomes,
            reasons={name: outcome.reason for name, outcome in outcomes.items()},
            warnings=warnings,
            duration_ms=(time.perf_counter() - started) * 1000.0,
        )

    def _current_entries(
        self,
        order: list[str],
        targets: dict[str, Target],
        profile: str | None,
        allow_missing: bool,
        repair: bool = False,
    ) -> dict[str, dict[str, Any]]:
        """Create current lockfile entries without executing actions."""
        entries: dict[str, dict[str, Any]] = {}
        dep_digests: dict[str, dict[str, str]] = {}
        dep_keys: dict[str, str] = {}
        for name in order:
            target = targets[name]
            key, details = compute_action_key(
                target,
                self.workspace_dir,
                dep_output_digests={dep: dep_digests.get(dep, {}) for dep in target.deps},
                dep_action_keys={dep: dep_keys.get(dep, "") for dep in target.deps},
            )
            record = self.cas.get_action(key)
            blobs: dict[str, bytes] | None = None
            if record is not None and record.get("action_key") in (None, key):
                blobs, _, _ = self._validate_record(target, record, self.cas.get_blob)
            record_outputs = record.get("outputs", {}) if record else {}
            if not isinstance(record_outputs, dict):
                record_outputs = {}
            output_state = self._output_state(target, record_outputs)
            verified_out_map: dict[str, str] | None = None
            if blobs is not None:
                verified_out_map = dict(record["outputs"])
                out_map: dict[str, str | None] = dict(record["outputs"])
                if output_state != "ok":
                    if repair:
                        try:
                            self.sandbox.materialize_from_bytes(target, blobs)
                        except OSError as exc:
                            raise LockfileError(
                                f"Could not restore output for '{name}': {exc}"
                            ) from exc
                        output_state = "ok"
                    else:
                        out_map = self._actual_output_digests(target)
                dynamic = self._record_dynamic(record)
            else:
                out_map = self._actual_output_digests(target)
                dynamic = self._record_dynamic(record)
            dynamic_digests = self._current_dynamic_digests(dynamic)
            if not allow_missing and (
                blobs is None
                or output_state != "ok"
                or any(v is None for v in out_map.values())
                or any(v in ("unreadable", "non-file") for v in dynamic_digests.values())
            ):
                raise LockfileError(f"Target '{name}' has no complete verified build to lock")
            entry = {
                "target": name,
                "action": target.action,
                "action_key": key,
                "toolchain": target.toolchain,
                "profile": profile,
                "env": dict(target.env),
                "params": details["params"],
                "deps": list(target.deps),
                "source_patterns": list(target.sources),
                "sources": details["sources"],
                "dep_outputs": details["dep_outputs"],
                "dep_action_keys": details["dep_action_keys"],
                "output_names": list(target.outputs),
                "outputs": out_map,
                "output_digests": dict(out_map),
                "verified_output_digests": verified_out_map,
                "output_state": output_state,
                "dynamic_deps": dynamic,
                "dynamic_dep_digests": dynamic_digests,
            }
            entries[name] = entry
            # Downstream cache identity is based on the verified upstream
            # artifact, even if the materialized directory is currently drifted.
            dep_digests[name] = (
                verified_out_map
                if verified_out_map is not None
                else {rel: value for rel, value in out_map.items() if value is not None}
            )
            dep_keys[name] = key
        return entries

    def explain(self, target_name: str, profile: str | None = None) -> dict[str, Any]:
        """Explain a cache hit, repair, or rebuild without changing build state."""
        if self.graph is None or target_name not in self.targets:
            raise ForgeError(f"Unknown target: {target_name}")
        targets = self._targets_for_profile(profile)
        self.graph.subgraph()  # validate the full manifest before inspection
        order = self.graph.subgraph([target_name])
        entries = self._current_entries(order, targets, profile, allow_missing=True)
        target = targets[target_name]
        dep_digests = {
            dep: (
                entries[dep]["verified_output_digests"]
                if entries[dep]["verified_output_digests"] is not None
                else entries[dep]["output_digests"]
            )
            for dep in target.deps
        }
        dep_keys = {dep: entries[dep]["action_key"] for dep in target.deps}
        key, details = compute_action_key(
            target,
            self.workspace_dir,
            dep_output_digests=dep_digests,
            dep_action_keys=dep_keys,
        )
        record = self.cas.get_action(key)
        if record is not None:
            if record.get("action_key") not in (None, key):
                blobs = None
                reason = "corrupt_cache"
                validation_details = {"error": "action key mismatch"}
            else:
                blobs, reason, validation_details = self._validate_record(target, record, self.cas.get_blob)
            if blobs is not None:
                output_state = self._output_state(target, record["outputs"])
                return {
                    "target": target_name,
                    "profile": profile,
                    "action_key": key,
                    "would_rebuild": False,
                    "reason": "cache_hit" if output_state == "ok" else output_state,
                    "details": {
                        "output_state": output_state,
                        "fingerprint": details,
                        **validation_details,
                    },
                }
            return {
                "target": target_name,
                "profile": profile,
                "action_key": key,
                "would_rebuild": True,
                "reason": reason,
                "details": validation_details,
            }

        reason, miss_details = self._miss_reason(self.cas.all_actions(), target_name, profile, details)
        result_details: dict[str, Any] = {
            "fingerprint": details,
            **miss_details,
        }
        if self.remote_cache is not None:
            try:
                remote_record = self.remote_cache.get_action(key)
                if remote_record is not None:
                    remote_blobs, remote_reason, remote_details = self._validate_record(
                        target, remote_record, self.remote_cache.get_blob
                    )
                    if remote_blobs is not None:
                        return {
                            "target": target_name,
                            "profile": profile,
                            "action_key": key,
                            "would_rebuild": False,
                            "reason": "remote_hit",
                            "details": {**result_details, "remote": True, **remote_details},
                        }
                    result_details["remote_reason"] = remote_reason
                    result_details["remote"] = remote_details
                    if remote_reason == "corrupt_cache":
                        reason = "corrupt_cache"
            except (CacheError, OSError) as exc:
                result_details["remote_error"] = str(exc)
        return {
            "target": target_name,
            "profile": profile,
            "action_key": key,
            "would_rebuild": True,
            "reason": reason,
            "details": result_details,
        }

    @staticmethod
    def _matches_source(rel_path: str, pattern: str) -> bool:
        """Match a complete relative path using glob segment semantics.

        ``fnmatch`` alone is insufficient because its ``*`` crosses ``/``.
        This small iterative NFA gives ``*`` and ``?`` segment-local behavior
        and gives a whole ``**`` segment zero-or-more-directory behavior.
        """
        pattern = pattern.replace("\\", "/")
        while pattern.startswith("./"):
            pattern = pattern[2:]
        patterns = pattern.split("/")
        paths = rel_path.split("/")

        def closure(states: set[int]) -> set[int]:
            result = set(states)
            stack = list(states)
            while stack:
                index = stack.pop()
                if index < len(patterns) and patterns[index] == "**" and index + 1 not in result:
                    result.add(index + 1)
                    stack.append(index + 1)
            return result

        states = closure({0})
        for segment in paths:
            next_states: set[int] = set()
            for index in states:
                if index >= len(patterns):
                    continue
                if patterns[index] == "**":
                    # Consume this segment and remain at the same ** segment.
                    next_states.add(index)
                elif fnmatch.fnmatch(segment, patterns[index]):
                    next_states.add(index + 1)
            states = closure(next_states)
            if not states:
                return False
        return len(patterns) in closure(states)

    def plan_affected(self, changed_files: list[str], profile: str | None = None) -> list[str]:
        """Return direct and transitive dependents in topological order."""
        if self.graph is None:
            raise ForgeError("No manifest loaded")
        self.graph.subgraph()  # validate the full manifest before planning
        targets = self._targets_for_profile(profile)
        changed = {self._normalize_rel(path) for path in changed_files}
        if not changed:
            return []
        actions = self.cas.all_actions()
        dynamic_candidates = {
            name
            for name in targets
            if any(
                record.get("target") == name and self._record_dynamic(record)
                for record in actions.values()
            )
        }
        dynamic_by_target: dict[str, set[str]] = {name: set() for name in dynamic_candidates}
        if dynamic_candidates:
            # Historical records can contain dependencies that an action no
            # longer uses.  Select only the record for the current action key;
            # otherwise an old include file would cause a spurious watch build.
            # With no explicit profile, consider each declared profile so a
            # caller does not lose dynamic metadata merely by omitting profile=.
            profile_options = [profile] if profile is not None else [None] + list(self.profiles)
            for option in profile_options:
                resolved = self._targets_for_profile(option)
                entries = self._current_entries(
                    self.graph.subgraph(), resolved, option, allow_missing=True
                )
                for name in dynamic_candidates:
                    record = actions.get(entries[name]["action_key"])
                    if (
                        record is not None
                        and record.get("target") in (None, name)
                        and record.get("action_key") in (None, entries[name]["action_key"])
                    ):
                        dynamic_by_target[name].update(self._record_dynamic(record))

        directly_affected: set[str] = set()
        for name, target in targets.items():
            if any(
                self._matches_source(path, pattern)
                for path in changed
                for pattern in target.sources
            ):
                directly_affected.add(name)
                continue
            dynamic_changed = False
            for path in dynamic_by_target.get(name, set()):
                try:
                    if self._normalize_rel(path) in changed:
                        dynamic_changed = True
                        break
                except ForgeError:
                    # Ignore malformed dynamic metadata; a normal build will
                    # quarantine/rebuild the affected action instead.
                    continue
            if dynamic_changed:
                directly_affected.add(name)
        affected: set[str] = set(directly_affected)
        stack = list(directly_affected)
        while stack:
            name = stack.pop()
            for dependent in self.graph.dependents.get(name, []):
                if dependent not in affected:
                    affected.add(dependent)
                    stack.append(dependent)
        if not affected:
            return []
        return self.graph.subgraph(list(affected), include_dependencies=False)

    def build_affected(
        self,
        changed_files: list[str],
        workers: int = 1,
        keep_going: bool = False,
        push_remote: bool = False,
        profile: str | None = None,
    ) -> BuildResult:
        affected = self.plan_affected(changed_files, profile=profile)
        if not affected:
            return BuildResult(ok=True)
        return self._build_impl(
            affected,
            workers,
            keep_going,
            push_remote,
            profile,
            exact=True,
        )

    def sync_remote(self, direction: str = "both") -> dict[str, Any]:
        """Synchronize verified local/remote records and blobs."""
        if self.remote_cache is None:
            raise ForgeError("No remote cache configured")
        if direction not in ("push", "pull", "both"):
            raise ForgeError(f"Invalid remote sync direction: {direction}")
        summary: dict[str, Any] = {
            "direction": direction,
            "pushed_actions": 0,
            "pushed_blobs": 0,
            "pulled_actions": 0,
            "pulled_blobs": 0,
            "errors": [],
        }

        def error(message: str) -> None:
            summary["errors"].append(message)
            self._increment("remote_errors")

        if direction in ("push", "both"):
            pushed_blobs: set[str] = set()
            for key, record in self.cas.all_actions().items():
                try:
                    outputs = record.get("outputs")
                    if not isinstance(outputs, dict):
                        raise CacheError(f"Invalid outputs in action {key}")
                    dynamic = record.get("dynamic_deps", [])
                    stored = record.get("dynamic_dep_digests", {})
                    if (
                        not isinstance(dynamic, list)
                        or any(not isinstance(item, str) for item in dynamic)
                        or not isinstance(stored, dict)
                        or any(value is not None and not isinstance(value, str) for value in stored.values())
                    ):
                        raise CacheError(f"Invalid dynamic metadata in action {key}")
                    for digest in outputs.values():
                        if digest in pushed_blobs:
                            continue
                        data = self.cas.get_blob(digest)
                        self.remote_cache.put_blob(digest, data)
                        pushed_blobs.add(digest)
                        summary["pushed_blobs"] += 1
                    self.remote_cache.put_action(key, record)
                    summary["pushed_actions"] += 1
                except (CacheError, OSError) as exc:
                    error(f"push {key}: {exc}")

        if direction in ("pull", "both"):
            try:
                keys = self.remote_cache.list_action_keys()
            except (CacheError, OSError) as exc:
                error(f"list remote actions: {exc}")
                keys = []
            pulled_blobs: set[str] = set()
            for key in keys:
                try:
                    record = self.remote_cache.get_action(key)
                    if record is None:
                        continue
                    if not isinstance(record, dict):
                        raise CacheError(f"Remote action {key} is not an object")
                    outputs = record.get("outputs")
                    if not isinstance(outputs, dict):
                        raise CacheError(f"Invalid outputs in remote action {key}")
                    dynamic = record.get("dynamic_deps", [])
                    stored = record.get("dynamic_dep_digests", {})
                    if (
                        not isinstance(dynamic, list)
                        or any(not isinstance(item, str) for item in dynamic)
                        or not isinstance(stored, dict)
                        or any(value is not None and not isinstance(value, str) for value in stored.values())
                    ):
                        raise CacheError(f"Invalid dynamic metadata in remote action {key}")
                    blobs: dict[str, bytes] = {}
                    for rel, digest in outputs.items():
                        data = self.remote_cache.get_blob(digest)
                        if self.cas.put_blob(data) != digest:
                            raise CacheError(f"Digest mismatch importing {digest}")
                        blobs[rel] = data
                        if digest not in pulled_blobs:
                            pulled_blobs.add(digest)
                            summary["pulled_blobs"] += 1
                    record = dict(record)
                    record["action_key"] = key
                    self.cas.put_action(key, record, persist=False)
                    summary["pulled_actions"] += 1
                except (CacheError, OSError) as exc:
                    error(f"pull {key}: {exc}")
            self.cas.flush_actions()
        return summary

    def write_lockfile(self, targets: list[str] | None = None, profile: str | None = None) -> Path:
        if self.graph is None:
            raise ForgeError("No manifest loaded")
        resolved = self._targets_for_profile(profile)
        self.graph.subgraph()  # validate the full manifest before locking
        order = self.graph.subgraph(targets)
        try:
            entries = self._current_entries(
                order, resolved, profile, allow_missing=False, repair=True
            )
        except LockfileError:
            # Preserve the old metadata-only use case (write a lock before the
            # first build).  Never hide corruption of an existing action record.
            selected = set(order)
            if any(
                record.get("target") in selected
                for record in self.cas.all_actions().values()
            ) or any(
                self.sandbox.target_output_dir(name).exists() for name in selected
            ):
                raise
            entries = self._current_entries(
                order, resolved, profile, allow_missing=True, repair=True
            )
        self.lockfile.write(entries)
        return self.lock_path

    def verify_lockfile(self, targets: list[str] | None = None, profile: str | None = None) -> dict[str, Any]:
        if self.graph is None:
            raise ForgeError("No manifest loaded")
        resolved = self._targets_for_profile(profile)
        self.graph.subgraph()  # validate the full manifest before verification
        order = self.graph.subgraph(targets)
        current = self._current_entries(order, resolved, profile, allow_missing=True)
        return self.lockfile.verify(current, has_blob=self.cas.has_blob)

    def gc(self) -> dict[str, int]:
        """Run CAS GC while preserving action entries, session outputs, and lock pins."""
        pinned = self.lockfile.pinned_digests()
        return self.cas.gc(keep_digests=self._last_session_digests | pinned)

    def clean(self) -> None:
        if self.build_dir.is_symlink() or (self.build_dir.exists() and not self.build_dir.is_dir()):
            self.build_dir.unlink()
        elif self.build_dir.exists():
            shutil.rmtree(self.build_dir)

    def stats(self) -> dict[str, Any]:
        with self._stats_lock:
            out = dict(self._stats)
        out["cas"] = self.cas.stats()
        out["targets_loaded"] = len(self.targets)
        return out
