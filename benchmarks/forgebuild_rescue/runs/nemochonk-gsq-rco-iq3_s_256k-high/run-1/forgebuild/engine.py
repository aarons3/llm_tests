"""Top-level BuildEngine facade coordinating all build subsystems."""

from __future__ import annotations

import shutil
import threading
import time
from pathlib import Path
from typing import Any

from .cas import LocalCAS
from .errors import CacheError, ExecutionError, ForgeError, LockfileError, RemoteCacheError
from .executor import DAGExecutor
from .graph import BuildGraph
from .hasher import (
    dynamic_dep_digests,
    dynamic_deps_match,
    fingerprint_key,
    make_fingerprint,
    path_matches_patterns,
    resolve_sources,
    sha256_bytes,
    sha256_file,
)
from .lockfile import LockfileManager
from .manifest import load_manifest_document, parse_manifest_document, targets_for_profile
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
        self.profiles: dict[str, dict[str, Any]] = {}
        self.graph: BuildGraph | None = None
        self._resolved_profiles: dict[str | None, dict[str, Target]] = {}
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
        self._last_session_digests: set[str] = set()

    def load_manifest(self, manifest: dict[str, Any] | str | Path) -> None:
        if isinstance(manifest, dict):
            self.targets, self.profiles = parse_manifest_document(manifest)
        else:
            self.targets, self.profiles = load_manifest_document(Path(manifest))
        self.graph = BuildGraph(self.targets)
        self._resolved_profiles = {}

    def register_action(self, name: str, handler: ActionHandler) -> None:
        self.sandbox.register_action(name, handler)

    def _targets_for_profile(self, profile: str | None) -> dict[str, Target]:
        if profile not in self._resolved_profiles:
            self._resolved_profiles[profile] = targets_for_profile(self.targets, self.profiles, profile)
        return self._resolved_profiles[profile]

    def output_path(self, target_name: str, rel_output: str | None = None) -> Path:
        target = self.targets[target_name]
        rel = rel_output if rel_output is not None else target.outputs[0]
        return self.sandbox.target_output_dir(target_name) / rel

    @staticmethod
    def _latest_map(actions: dict[str, dict[str, Any]]) -> dict[tuple[str, str | None], dict[str, Any]]:
        latest: dict[tuple[str, str | None], dict[str, Any]] = {}
        for record in actions.values():
            name = record.get("target")
            if not isinstance(name, str):
                continue
            profile = record.get("profile") or None
            key = (name, profile if isinstance(profile, str) else None)
            previous = latest.get(key)
            def revision(value: dict[str, Any]) -> int:
                try:
                    return int(value.get("revision", 0))
                except (TypeError, ValueError):
                    return 0
            if previous is None or (
                revision(record), str(record.get("action_key", ""))
            ) > (revision(previous), str(previous.get("action_key", ""))):
                latest[key] = record
        return latest

    def _add_warning(self, warnings: list[str], message: str) -> None:
        if message not in warnings:
            warnings.append(message)

    def _stats_add(self, key: str, amount: int = 1) -> None:
        with self._stats_lock:
            self._stats[key] += amount

    @staticmethod
    def _compare_fingerprints(current: dict[str, Any], previous: dict[str, Any]) -> tuple[str, dict[str, Any]]:
        checks = [
            ("action", "action_changed"),
            ("sources", "source_changed"),
            ("env", "env_changed"),
            ("toolchain", "toolchain_changed"),
            ("params", "params_changed"),
            ("outputs", "output_changed"),
            ("deps", "dep_changed"),
            ("profile", "profile_changed"),
        ]
        changed_fields = [field for field, _ in checks if current.get(field) != previous.get(field)]
        reason = "no_cache_entry"
        for field, label in checks:
            if field in changed_fields:
                reason = label
                break
        return reason, {
            "changed_fields": changed_fields,
            "previous": previous,
            "current": current,
        }

    def _metadata_check(
        self,
        record: dict[str, Any],
        target: Target,
        fingerprint: dict[str, Any],
        action_key: str,
    ) -> tuple[str, dict[str, Any]]:
        if record.get("action_key") not in (None, action_key):
            return "corrupt_cache", {"error": "action key mismatch"}
        if record.get("target") not in (None, target.name):
            return "corrupt_cache", {"error": "target mismatch"}
        old_fingerprint = record.get("fingerprint")
        if old_fingerprint is not None and old_fingerprint != fingerprint:
            reason, details = self._compare_fingerprints(fingerprint, old_fingerprint)
            details["error"] = "cached fingerprint differs from current fingerprint"
            return reason, details
        if "dynamic_deps" not in record:
            # Accept records written by older RemoteCache/LocalCAS clients.  New
            # engine-written records always include both dynamic metadata fields.
            return "", {"dynamic_deps": {}, "legacy_record": True}
        ok, details = dynamic_deps_match(self.workspace_dir, record)
        if not ok:
            return "dynamic_dep_changed", details
        return "", details

    def _record_blobs(
        self, record: dict[str, Any], target: Target, remote: bool = False
    ) -> tuple[dict[str, bytes], dict[str, str]]:
        outputs = record.get("outputs")
        if not isinstance(outputs, dict) or set(outputs) != set(target.outputs):
            raise CacheError(f"Invalid output map for target '{target.name}'")
        out_map: dict[str, str] = {}
        blobs: dict[str, bytes] = {}
        for rel in target.outputs:
            digest = outputs.get(rel)
            if not isinstance(digest, str):
                raise CacheError(f"Missing output digest for '{target.name}:{rel}'")
            out_map[rel] = digest
            if remote:
                if self.remote_cache is None:
                    raise RemoteCacheError("No remote cache configured")
                data = self.remote_cache.get_blob(digest)
                if sha256_bytes(data) != digest:
                    raise RemoteCacheError(f"Remote blob SHA-256 mismatch: {digest}")
                blobs[rel] = data
            else:
                blobs[rel] = self.cas.get_blob(digest)
        return blobs, out_map

    def _output_state(self, target: Target, out_map: dict[str, str]) -> tuple[bool, dict[str, Any]]:
        out_dir = self.sandbox.target_output_dir(target.name)
        if not out_dir.is_dir():
            return False, {"state": "missing_output", "target": target.name}
        expected = set(target.outputs)
        actual: set[str] = set()
        mismatched: list[str] = []
        missing: list[str] = []
        try:
            for path in out_dir.rglob("*"):
                if path.is_file() or path.is_symlink():
                    actual.add(path.relative_to(out_dir).as_posix())
            for rel in target.outputs:
                path = out_dir / rel
                if not path.is_file():
                    missing.append(rel)
                elif sha256_file(path) != out_map.get(rel):
                    mismatched.append(rel)
        except OSError as exc:
            return False, {"state": "output_tampered", "error": str(exc)}
        if missing or mismatched or actual - expected:
            state = "missing_output" if missing and not mismatched else "output_tampered"
            return False, {
                "state": state,
                "missing": missing,
                "mismatched": mismatched,
                "unexpected": sorted(actual - expected),
            }
        return True, {"state": "ok"}

    def _accept_outputs(
        self,
        name: str,
        target: Target,
        blobs: dict[str, bytes],
        out_map: dict[str, str],
        dep_output_paths: dict[str, dict[str, Path]],
        dep_output_digests: dict[str, dict[str, str]],
        session_digests: set[str],
        session_lock: threading.Lock,
    ) -> tuple[dict[str, Path], dict[str, Any]]:
        output_ok, output_details = self._output_state(target, out_map)
        if output_ok:
            out_dir = self.sandbox.target_output_dir(name)
            produced = {rel: out_dir / rel for rel in target.outputs}
        else:
            produced = self.sandbox.materialize_from_bytes(target, blobs)
            output_details["repaired"] = True
        dep_output_paths[name] = produced
        dep_output_digests[name] = dict(out_map)
        with session_lock:
            session_digests.update(out_map.values())
        return produced, output_details

    def _push_record(
        self,
        action_key: str,
        record: dict[str, Any],
        blobs: dict[str, bytes],
        warnings: list[str],
    ) -> bool:
        if self.remote_cache is None:
            return False
        try:
            # RemoteCache.push_record uploads and verifies blobs before the
            # action JSON, preventing dangling remote action entries.
            push_record = getattr(self.remote_cache, "push_record", None)
            if push_record is not None:
                push_record(action_key, record, blobs)
            else:
                # Preserve compatibility with remote backends implementing only
                # the original put_blob/put_action API.
                outputs = record.get("outputs") or {}
                for rel, digest in outputs.items():
                    data = blobs[rel]
                    if sha256_bytes(data) != digest:
                        raise RemoteCacheError(f"Blob mismatch for {action_key}:{rel}")
                    self.remote_cache.put_blob(digest, data)
                self.remote_cache.put_action(action_key, record)
            return True
        except Exception as exc:
            self._stats_add("remote_errors")
            self._add_warning(warnings, f"Remote push failed for {action_key}: {exc}")
            return False

    def _build(
        self,
        targets: list[str] | None,
        workers: int,
        keep_going: bool,
        push_remote: bool,
        profile: str | None,
        report_only: list[str] | None = None,
    ) -> BuildResult:
        if self.graph is None:
            raise ForgeError("No manifest loaded")
        effective = self._targets_for_profile(profile)  # validates profile name
        t0 = time.perf_counter()
        order = self.graph.subgraph(targets)
        self._stats_add("builds")
        session_digests: set[str] = set()
        session_lock = threading.Lock()
        self._last_session_digests = session_digests
        dep_output_paths: dict[str, dict[str, Path]] = {}
        dep_output_digests: dict[str, dict[str, str]] = {}
        warnings = list(self.cas.warnings)
        pending_actions: dict[str, dict[str, Any]] = {}
        pending_lock = threading.Lock()
        remote_down = False
        remote_lock = threading.Lock()
        actions_snapshot = self.cas.all_actions()
        latest = self._latest_map(actions_snapshot)

        def run_one(name: str) -> TargetOutcome:
            nonlocal remote_down
            started = time.perf_counter()
            target = effective[name]
            action_key = ""
            miss_reason = "no_cache_entry"
            miss_details: dict[str, Any] = {}
            try:
                fingerprint = make_fingerprint(
                    target, self.workspace_dir,
                    {d: dep_output_digests.get(d, {}) for d in target.deps}, profile,
                )
                action_key = fingerprint_key(fingerprint)
                cached = self.cas.get_action(action_key)
                if cached is None:
                    previous = latest.get((name, profile))
                    if previous is not None and isinstance(previous.get("fingerprint"), dict):
                        miss_reason, miss_details = self._compare_fingerprints(
                            fingerprint, previous["fingerprint"]
                        )
                blobs: dict[str, bytes] = {}
                out_map: dict[str, str] = {}
                if cached is not None:
                    miss_reason, miss_details = self._metadata_check(cached, target, fingerprint, action_key)
                    if not miss_reason:
                        try:
                            blobs, out_map = self._record_blobs(cached, target)
                        except (CacheError, OSError) as exc:
                            miss_reason = "corrupt_cache"
                            miss_details = {"error": str(exc)}
                    if not miss_reason:
                        try:
                            _, output_details = self._accept_outputs(
                                name, target, blobs, out_map, dep_output_paths,
                                dep_output_digests, session_digests, session_lock,
                            )
                        except (CacheError, OSError) as exc:
                            miss_reason = "corrupt_cache"
                            miss_details = {"error": str(exc)}
                        else:
                            self._stats_add("cache_hits")
                            details = dict(miss_details)
                            details.update({"action_key": action_key, "fingerprint": fingerprint, "output": output_details})
                            if push_remote and self.remote_cache is not None:
                                self._push_record(action_key, cached, blobs, warnings)
                            return TargetOutcome(
                                name=name, status=TargetStatus.CACHE_HIT, action_key=action_key,
                                output_digests=dict(out_map), duration_ms=(time.perf_counter() - started) * 1000.0,
                                reason="cache_hit", details=details,
                            )
                    # A bad local entry is bypassed; execution below will replace
                    # it after writing verified blobs.  Delete only this exact
                    # revision so a sibling engine's newer record is not removed.
                    if miss_reason == "corrupt_cache":
                        try:
                            self.cas.delete_action(action_key, expected=cached)
                        except (CacheError, OSError):
                            pass

                if self.remote_cache is not None:
                    with remote_lock:
                        is_down = remote_down
                    if not is_down:
                        try:
                            remote_record = self.remote_cache.get_action(action_key)
                        except Exception as exc:
                            with remote_lock:
                                remote_down = True
                            self._stats_add("remote_errors")
                            self._add_warning(warnings, f"Remote lookup failed for {name}: {exc}")
                            remote_record = None
                        if remote_record is not None:
                            remote_reason, remote_details = self._metadata_check(
                                remote_record, target, fingerprint, action_key
                            )
                            if remote_reason == "corrupt_cache":
                                self._stats_add("remote_errors")
                                self._add_warning(warnings, f"Corrupt remote action for {name}: {remote_details}")
                            if not remote_reason:
                                try:
                                    blobs, out_map = self._record_blobs(remote_record, target, remote=True)
                                except Exception as exc:
                                    remote_reason = "corrupt_cache"
                                    remote_details = {"error": str(exc)}
                                    self._stats_add("remote_errors")
                                    self._add_warning(warnings, f"Remote blob fallback for {name}: {exc}")
                            if not remote_reason:
                                try:
                                    # Publish every verified blob locally before
                                    # making the fetched action record visible.
                                    for rel, digest in out_map.items():
                                        self.cas.put_blob(blobs[rel])
                                    remote_record = dict(remote_record)
                                    remote_record["action_key"] = action_key
                                    remote_record["target"] = name
                                    remote_record["profile"] = profile
                                    _, output_details = self._accept_outputs(
                                        name, target, blobs, out_map, dep_output_paths,
                                        dep_output_digests, session_digests, session_lock,
                                    )
                                    with pending_lock:
                                        pending_actions[action_key] = remote_record
                                except (CacheError, OSError) as exc:
                                    remote_reason = "corrupt_cache"
                                    remote_details = {"error": str(exc)}
                                    self._stats_add("remote_errors")
                                    self._add_warning(warnings, f"Remote fallback failed for {name}: {exc}")
                                else:
                                    self._stats_add("remote_hits")
                                    details = dict(remote_details)
                                    details.update({"action_key": action_key, "fingerprint": fingerprint, "output": output_details})
                                    return TargetOutcome(
                                        name=name, status=TargetStatus.REMOTE_HIT, action_key=action_key,
                                        output_digests=dict(out_map), duration_ms=(time.perf_counter() - started) * 1000.0,
                                        reason="remote_hit", details=details,
                                    )

                # No verified local or remote artifact: execute locally.
                self._stats_add("cache_misses")
                source_files = resolve_sources(self.workspace_dir, target.sources)
                produced, discovered = self.sandbox.run_with_deps(
                    target, source_files,
                    {d: dep_output_paths.get(d, {}) for d in target.deps},
                )
                blob_data = {rel: produced[rel].read_bytes() for rel in target.outputs}
                out_digests = {rel: self.cas.put_blob(blob_data[rel]) for rel in target.outputs}
                dynamic_hashes = dynamic_dep_digests(self.workspace_dir, discovered)
                record = {
                    "target": name,
                    "action_key": action_key,
                    "profile": profile,
                    "toolchain": target.toolchain,
                    "action": target.action,
                    "env": dict(target.env),
                    "params": fingerprint["params"],
                    "sources": fingerprint["sources"],
                    "outputs": out_digests,
                    "deps": fingerprint["deps"],
                    "fingerprint": fingerprint,
                    "dynamic_deps": sorted(discovered),
                    "dynamic_dep_digests": dynamic_hashes,
                }
                with pending_lock:
                    pending_actions[action_key] = record
                if push_remote and self.remote_cache is not None:
                    self._push_record(action_key, record, blob_data, warnings)
                dep_output_paths[name] = produced
                dep_output_digests[name] = out_digests
                with session_lock:
                    session_digests.update(out_digests.values())
                self._stats_add("targets_built")
                details = dict(miss_details)
                details.update({"action_key": action_key, "fingerprint": fingerprint, "dynamic_deps": dynamic_hashes})
                return TargetOutcome(
                    name=name, status=TargetStatus.BUILT, action_key=action_key,
                    output_digests=out_digests, duration_ms=(time.perf_counter() - started) * 1000.0,
                    reason=miss_reason, details=details,
                )
            except ExecutionError as exc:
                self._stats_add("targets_failed")
                return TargetOutcome(
                    name=name, status=TargetStatus.FAILED, action_key=action_key,
                    duration_ms=(time.perf_counter() - started) * 1000.0,
                    error=str(exc), reason="execution_failed", details=miss_details,
                )
            except Exception as exc:
                self._stats_add("targets_failed")
                return TargetOutcome(
                    name=name, status=TargetStatus.FAILED, action_key=action_key,
                    duration_ms=(time.perf_counter() - started) * 1000.0,
                    error=str(exc), reason="execution_failed", details=miss_details,
                )

        outcomes = self.executor.execute(self.graph, order, run_one, workers=workers, keep_going=keep_going)
        # Publish local action metadata once per build, after all referenced
        # blobs have been written.  LocalCAS merges this batch under a lock, so
        # sibling engine instances cannot be overwritten by stale in-memory maps.
        try:
            with pending_lock:
                batch = dict(pending_actions)
            self.cas.put_actions(batch)
        except (CacheError, OSError) as exc:
            self._add_warning(warnings, f"Could not persist action cache batch: {exc}")

        all_ok = all(
            outcome.status in (TargetStatus.BUILT, TargetStatus.CACHE_HIT, TargetStatus.REMOTE_HIT)
            for outcome in outcomes.values()
        ) and len(outcomes) == len(order)
        if report_only is not None:
            reported = set(report_only)
            outcomes = {name: outcome for name, outcome in outcomes.items() if name in reported}
        reasons = {name: outcome.reason for name, outcome in outcomes.items()}
        explanations = {name: outcome.details for name, outcome in outcomes.items()}
        return BuildResult(
            ok=all_ok,
            outcomes=outcomes,
            reasons=reasons,
            warnings=warnings,
            duration_ms=(time.perf_counter() - t0) * 1000.0,
            explanations=explanations,
        )

    def build(
        self,
        targets: list[str] | None = None,
        workers: int = 1,
        keep_going: bool = False,
        push_remote: bool = False,
        profile: str | None = None,
    ) -> BuildResult:
        return self._build(targets, workers, keep_going, push_remote, profile)

    def explain(self, target_name: str, profile: str | None = None) -> dict[str, Any]:
        """Explain cache validity without executing actions or changing outputs."""
        if self.graph is None or target_name not in self.targets:
            raise ForgeError(f"Unknown target: {target_name}")
        effective = self._targets_for_profile(profile)
        order = self.graph.subgraph([target_name])
        snapshot = self.cas.all_actions()
        latest = self._latest_map(snapshot)
        dep_digests: dict[str, dict[str, str]] = {}
        invalid: set[str] = set()
        final: dict[str, Any] | None = None

        for name in order:
            target = effective[name]
            try:
                fingerprint = make_fingerprint(
                    target, self.workspace_dir,
                    {d: dep_digests.get(d, {}) for d in target.deps}, profile,
                )
                action_key = fingerprint_key(fingerprint)
            except Exception as exc:
                final = {
                    "target": name, "profile": profile, "would_rebuild": True,
                    "reason": "source_error", "details": {"error": str(exc)},
                }
                break
            record = snapshot.get(action_key)
            reason = "no_cache_entry"
            details: dict[str, Any] = {"action_key": action_key, "fingerprint": fingerprint}
            valid = False
            if record is not None:
                reason, details_extra = self._metadata_check(record, target, fingerprint, action_key)
                details.update(details_extra)
                if not reason:
                    try:
                        _, out_map = self._record_blobs(record, target)
                        output_ok, output_details = self._output_state(target, out_map)
                        details["output"] = output_details
                        if not output_ok:
                            details["repair_reason"] = output_details.get("state")
                            details["repair_required"] = True
                        dep_digests[name] = dict(out_map)
                        valid = True
                        reason = "cache_hit"
                    except (CacheError, OSError) as exc:
                        reason = "corrupt_cache"
                        details["error"] = str(exc)
            else:
                previous = latest.get((name, profile))
                if previous is not None and isinstance(previous.get("fingerprint"), dict):
                    reason, comparison = self._compare_fingerprints(fingerprint, previous["fingerprint"])
                    details.update(comparison)
                    old_outputs = previous.get("outputs")
                    if isinstance(old_outputs, dict):
                        dep_digests[name] = dict(old_outputs)
                if any(dep in invalid for dep in target.deps):
                    reason = "dep_changed"
                    details["upstream_invalid"] = sorted(d for d in target.deps if d in invalid)
            if any(dep in invalid for dep in target.deps) and valid:
                # An upstream target that must be rebuilt invalidates downstream
                # explanations even if its old output digest happens to match.
                valid = False
                reason = "dep_changed"
                details["upstream_invalid"] = sorted(d for d in target.deps if d in invalid)
            if record is not None and not valid:
                invalid.add(name)
                old_outputs = record.get("outputs")
                if isinstance(old_outputs, dict):
                    dep_digests[name] = dict(old_outputs)
            elif not valid and name != target_name:
                invalid.add(name)
            if name == target_name:
                final = {
                    "target": name,
                    "profile": profile,
                    "would_rebuild": not valid,
                    "reason": reason,
                    "details": details,
                    "cache_hit": valid,
                }
                output_details = details.get("output") or {}
                if valid and output_details.get("state") not in (None, "ok"):
                    final["repair_required"] = True
                    final["repair_reason"] = output_details.get("state")
                break
        if final is None:
            final = {"target": target_name, "would_rebuild": True, "reason": "no_cache_entry", "details": {}}
        return final

    @staticmethod
    def _normalize_changed(path: str) -> str:
        norm = str(path).replace("\\", "/")
        while norm.startswith("./"):
            norm = norm[2:]
        return norm.strip("/")

    def plan_affected(self, changed_files: list[str], profile: str | None = None) -> list[str]:
        """Return topological direct and transitive dependents of changed inputs."""
        if self.graph is None:
            raise ForgeError("No manifest loaded")
        self._targets_for_profile(profile)  # validate profile even for an empty change set
        changed = {self._normalize_changed(path) for path in changed_files}
        if not changed:
            return []
        snapshot = self.cas.all_actions()
        latest = self._latest_map(snapshot)
        directly: set[str] = set()
        for name, target in self.targets.items():
            if any(path_matches_patterns(path, target.sources) for path in changed):
                directly.add(name)
                continue
            # Include dynamic deps from the latest record for each profile.  The
            # optional profile argument lets watch mode avoid cross-profile union.
            records = [
                record for (target_name, rec_profile), record in latest.items()
                if target_name == name and rec_profile == profile
            ]
            for record in records:
                dynamic = record.get("dynamic_deps") or []
                if isinstance(dynamic, list) and any(self._normalize_changed(path) in changed for path in dynamic):
                    directly.add(name)
                    break
        return self.graph.affected_order(directly)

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
        # Unchanged dependencies are included only as cache-restoration
        # prerequisites; the public result contains exactly the affected nodes.
        return self._build(affected, workers, keep_going, push_remote, profile, report_only=affected)

    def sync_remote(self, direction: str = "both") -> dict[str, Any]:
        """Synchronize verified local/remote records with graceful error reporting."""
        if self.remote_cache is None:
            raise ForgeError("No remote cache configured")
        if direction not in ("push", "pull", "both"):
            raise ValueError("direction must be 'push', 'pull', or 'both'")
        summary: dict[str, Any] = {
            "direction": direction,
            "pushed_actions": 0,
            "pushed_blobs": 0,
            "pulled_actions": 0,
            "pulled_blobs": 0,
            "errors": [],
        }
        pushed_blobs: set[str] = set()
        pulled_blobs: set[str] = set()
        try:
            # This also gives one clean offline error rather than one per target.
            remote_keys = self.remote_cache.list_action_keys()
        except Exception as exc:
            summary["errors"].append(str(exc))
            self._stats_add("remote_errors")
            remote_keys = []
            if direction in ("push", "both"):
                return summary

        if direction in ("push", "both"):
            for action_key, record in self.cas.all_actions().items():
                outputs = record.get("outputs")
                if not isinstance(outputs, dict):
                    summary["errors"].append(f"Invalid local action {action_key}: missing outputs")
                    continue
                blobs: dict[str, bytes] = {}
                try:
                    for rel, digest in outputs.items():
                        blobs[rel] = self.cas.get_blob(digest)
                    push_record = getattr(self.remote_cache, "push_record", None)
                    if push_record is not None:
                        push_record(action_key, record, blobs)
                    else:
                        for rel, digest in outputs.items():
                            data = blobs[rel]
                            if sha256_bytes(data) != digest:
                                raise RemoteCacheError(f"Blob mismatch for {action_key}:{rel}")
                            self.remote_cache.put_blob(digest, data)
                        self.remote_cache.put_action(action_key, record)
                except Exception as exc:
                    summary["errors"].append(f"Push {action_key}: {exc}")
                    self._stats_add("remote_errors")
                    continue
                summary["pushed_actions"] += 1
                pushed_blobs.update(outputs.values())
        summary["pushed_blobs"] = len(pushed_blobs)

        if direction in ("pull", "both"):
            for action_key in remote_keys:
                try:
                    record = self.remote_cache.get_action(action_key)
                    if record is None:
                        continue
                    if record.get("action_key") not in (None, action_key):
                        raise RemoteCacheError(f"Remote action key mismatch for {action_key}")
                    outputs = record.get("outputs")
                    if not isinstance(outputs, dict) or not outputs:
                        raise RemoteCacheError("missing or empty outputs map")
                    blobs: dict[str, bytes] = {}
                    for rel, digest in outputs.items():
                        data = self.remote_cache.get_blob(digest)
                        if sha256_bytes(data) != digest:
                            raise RemoteCacheError(f"Remote blob SHA-256 mismatch: {digest}")
                        blobs[rel] = data
                    # Verify every remote blob before publishing any local action.
                    for rel, digest in outputs.items():
                        self.cas.put_blob(blobs[rel])
                    self.cas.put_action(action_key, record)
                except Exception as exc:
                    summary["errors"].append(f"Pull {action_key}: {exc}")
                    self._stats_add("remote_errors")
                    continue
                summary["pulled_actions"] += 1
                pulled_blobs.update(outputs.values())
        summary["pulled_blobs"] = len(pulled_blobs)
        return summary

    def _lock_entries(self, order: list[str], profile: str | None, for_verify: bool) -> dict[str, dict[str, Any]]:
        effective = self._targets_for_profile(profile)
        entries: dict[str, dict[str, Any]] = {}
        dep_digests: dict[str, dict[str, str]] = {}
        latest = self._latest_map(self.cas.all_actions())
        for name in order:
            target = effective[name]
            fingerprint = make_fingerprint(
                target, self.workspace_dir,
                {d: dep_digests.get(d, {}) for d in target.deps}, profile,
            )
            action_key = fingerprint_key(fingerprint)
            record = self.cas.get_action(action_key)
            valid_record = False
            if record is not None:
                reason, _ = self._metadata_check(record, target, fingerprint, action_key)
                if not reason:
                    try:
                        _, out_map = self._record_blobs(record, target)
                        valid_record = True
                    except (CacheError, OSError):
                        valid_record = False
            if valid_record and record is not None:
                outputs = dict(record["outputs"])
                dynamic_deps = list(record.get("dynamic_deps") or [])
                dynamic_hashes = dict(record.get("dynamic_dep_digests") or {})
            else:
                if not for_verify:
                    raise LockfileError(f"Target '{name}' has not been built with current inputs")
                # Verification must report drift even before a rebuild.  Use
                # materialized output hashes when available; otherwise leave an
                # empty map so the changed action key is still visible.
                outputs = {}
                out_dir = self.sandbox.target_output_dir(name)
                if all((out_dir / rel).is_file() for rel in target.outputs):
                    outputs = {rel: sha256_file(out_dir / rel) for rel in target.outputs}
                previous = latest.get((name, profile))
                dynamic_deps = list((previous or {}).get("dynamic_deps") or [])
                dynamic_hashes = dynamic_dep_digests(self.workspace_dir, dynamic_deps)
            entry = {
                "action_key": action_key,
                "action": target.action,
                "toolchain": target.toolchain,
                "deps": list(target.deps),
                "outputs": outputs,
                "env": dict(target.env),
                "params": fingerprint["params"],
                "sources": fingerprint["sources"],
                "dynamic_deps": dynamic_deps,
                "dynamic_dep_digests": dynamic_hashes,
                "fingerprint": fingerprint,
                "profile": profile,
            }
            entries[name] = entry
            dep_digests[name] = outputs
        return entries

    def write_lockfile(self, targets: list[str] | None = None, profile: str | None = None) -> Path:
        if self.graph is None:
            raise ForgeError("No manifest loaded")
        order = self.graph.subgraph(targets)
        try:
            entries = self._lock_entries(order, profile, for_verify=False)
        except LockfileError:
            # Preserve the original ability to request a lockfile before a
            # build.  Build only the missing/stale prerequisites, then lock the
            # verified artifacts rather than writing empty output digests.
            result = self.build(targets=order, profile=profile)
            if not result.ok:
                raise LockfileError(f"Could not build targets for lockfile: {result.outcomes}")
            entries = self._lock_entries(order, profile, for_verify=False)
        self.lockfile.write(entries)
        return self.lock_path

    def verify_lockfile(self, targets: list[str] | None = None, profile: str | None = None) -> dict[str, Any]:
        if self.graph is None:
            raise ForgeError("No manifest loaded")
        order = self.graph.subgraph(targets)
        current = self._lock_entries(order, profile, for_verify=True)
        if targets is not None:
            # A scoped verification must not report unrelated targets as removed.
            locked_data = self.lockfile.read()
            if locked_data is None:
                raise LockfileError(f"Lockfile not found: {self.lock_path}")
            scoped = {
                name: entry for name, entry in locked_data["targets"].items() if name in order
            }
            return self._verify_with_locked(current, scoped)
        return self.lockfile.verify(current, has_blob=self.cas.has_blob)

    def _verify_with_locked(self, current: dict[str, dict[str, Any]], locked: dict[str, dict[str, Any]]) -> dict[str, Any]:
        # Keep LockfileManager's comparison logic while allowing a scoped view.
        added = sorted(set(current) - set(locked))
        removed = sorted(set(locked) - set(current))
        changed = sorted(name for name in set(current) & set(locked) if current[name] != locked[name])
        missing = sorted({
            digest
            for entry in locked.values()
            for digest in ((entry.get("outputs") or entry.get("output_digests") or {}).values())
            if isinstance(digest, str) and not self.cas.has_blob(digest)
        })
        return {
            "ok": not added and not removed and not changed and not missing,
            "added": added, "removed": removed, "changed": changed,
            "changed_details": {
                name: {"locked": locked[name], "current": current[name]} for name in changed
            },
            "missing_blobs": missing,
        }

    def gc(self) -> dict[str, int]:
        """Collect only blobs unreferenced by actions, session, and lockfile."""
        pinned = self.lockfile.pinned_digests()
        keep = set(pinned) | set(self._last_session_digests)
        # LocalCAS.gc additionally preserves every action-index output reference.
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
