"""Top-level BuildEngine facade coordinating manifest, graph, CAS, remote
cache, executor, lockfile, and build explainability.

Key behaviors
-------------
* Content-addressed action keys (see :mod:`forgebuild.hasher`) make stale
  cache hits impossible for any input change, including same-second edits.
* Local cache hits verify materialized outputs by content hash; tampered or
  deleted outputs are cleanly re-materialized from verified CAS blobs.
* Corrupt/missing cached blobs are evicted, bypassed, and self-healed by
  re-execution instead of crashing or serving bad data.
* A configured :class:`RemoteCache` is consulted automatically on local
  misses (SHA-256 verified before entering local CAS) and degraded gracefully
  on outages/corruption.  Pushes upload+verify blobs *before* publishing
  action records so remote records are never dangling.
* Dynamic dependencies discovered via ``ctx.record_dep()`` are persisted in
  action records (and remote records); their current contents are re-verified
  against the recorded digests on every subsequent cache hit, local or remote.
* Multiple engines may share one ``cache_dir`` safely: the CAS merges
  action-index writes at flush time instead of clobbering each other.
"""

from __future__ import annotations

import shutil
import threading
import time
from pathlib import Path
from typing import Any

from .cas import LocalCAS
from .errors import CacheError, ExecutionError, ForgeError, ManifestError, RemoteCacheError
from .executor import DAGExecutor
from .graph import BuildGraph
from .hasher import (
    compute_action_key,
    dyndep_fingerprint,
    matches_glob,
    resolve_sources,
    sha256_bytes,
    sha256_file,
)
from .lockfile import LockfileManager
from .manifest import load_manifest_file_with_profiles, parse_manifest_with_profiles
from .models import BuildResult, Target, TargetOutcome, TargetStatus
from .remote_cache import RemoteCache
from .sandbox import ActionHandler, SandboxRunner

# Reason priority used when several fingerprint fields changed at once,
# mapped to the fingerprint-diff detail key that proves the change.
_REASON_PRIORITY = (
    ("source_changed", "sources"),
    ("dep_changed", "deps"),
    ("env_changed", "env"),
    ("toolchain_changed", "toolchain"),
    ("action_changed", "action"),
    ("params_changed", "params"),
)


def _norm_rel(path: str) -> str:
    s = str(path).replace("\\", "/")
    while s.startswith("./"):
        s = s[2:]
    return s.lstrip("/")


_MISSING = object()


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
        self._profile_targets: dict[str | None, dict[str, Target]] = {}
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
            "targets_skipped": 0,
            "tamper_events": 0,
            "cache_corruptions": 0,
            "remote_pushed_actions": 0,
            "remote_pushed_blobs": 0,
        }
        self._last_session_digests: set[str] = set()
        self._dep_lock = threading.Lock()

        if self.cas.index_quarantine:
            # Surface corrupted-index recovery to callers without crashing.
            self._index_recovery_warning = self.cas.index_quarantine
        else:
            self._index_recovery_warning = None

    # ------------------------------------------------------------------ #
    # Manifest / profiles
    # ------------------------------------------------------------------ #

    def load_manifest(self, manifest: dict[str, Any] | str | Path) -> None:
        if isinstance(manifest, dict):
            self.targets, self.profiles = parse_manifest_with_profiles(manifest)
        else:
            self.targets, self.profiles = load_manifest_file_with_profiles(Path(manifest))
        self.graph = BuildGraph(self.targets)
        self._profile_targets = {}

    def _resolve_profile(self, profile: str | None) -> dict[str, Any] | None:
        if profile is None:
            return None
        if profile not in self.profiles:
            raise ManifestError(f"Unknown build profile: {profile!r}")
        return self.profiles[profile]

    def effective_targets(self, profile: str | None = None) -> dict[str, Target]:
        """Targets with the given profile applied.

        Precedence: profile ``env`` merges *beneath* target ``env``
        (target-declared keys win); profile ``toolchain`` applies only to
        targets whose manifest toolchain is ``"default"``.
        """
        cached = self._profile_targets.get(profile, _MISSING)
        if cached is not _MISSING:
            return cached
        prof = self._resolve_profile(profile)
        if prof is None:
            result = dict(self.targets)
        else:
            result = {}
            prof_env = prof.get("env", {})
            prof_tc = prof.get("toolchain")
            for name, t in self.targets.items():
                env = dict(prof_env)
                env.update(t.env)
                toolchain = t.toolchain
                if prof_tc is not None and t.toolchain == "default":
                    toolchain = prof_tc
                result[name] = Target(
                    name=t.name,
                    action=t.action,
                    sources=list(t.sources),
                    deps=list(t.deps),
                    outputs=list(t.outputs),
                    env=env,
                    params=dict(t.params),
                    toolchain=toolchain,
                )
        self._profile_targets[profile] = result
        return result

    def register_action(self, name: str, handler: ActionHandler) -> None:
        self.sandbox.register_action(name, handler)

    def output_path(self, target_name: str, rel_output: str | None = None) -> Path:
        t = self.targets[target_name]
        rel = rel_output if rel_output is not None else t.outputs[0]
        return self.sandbox.target_output_dir(target_name) / rel

    # ------------------------------------------------------------------ #
    # Fingerprint diffing / explainability helpers
    # ------------------------------------------------------------------ #

    def _latest_records_by_target(self) -> dict[str, dict[str, Any]]:
        latest: dict[str, dict[str, Any]] = {}
        for rec in self.cas.all_actions().values():
            name = rec.get("target")
            if not isinstance(name, str):
                continue
            prev = latest.get(name)
            if prev is None or float(rec.get("built_at", 0.0)) >= float(prev.get("built_at", 0.0)):
                latest[name] = rec
        return latest

    @staticmethod
    def _diff_fingerprints(
        prev: dict[str, Any] | None, cur: dict[str, Any]
    ) -> tuple[str, dict[str, Any]]:
        """Compare a cached fingerprint against the current one.

        Returns ``(primary_reason, structured_details)``.
        """
        if prev is None:
            return "no_cache_entry", {}
        prev_fp = prev.get("fingerprint")
        if not isinstance(prev_fp, dict):
            return "cache_entry_incomplete", {}

        details: dict[str, Any] = {}

        def _map_diff(field: str) -> None:
            old_map = prev_fp.get(field) or {}
            new_map = cur.get(field) or {}
            changed: list[dict[str, Any]] = []
            added: list[str] = []
            removed: list[str] = []
            for rel in sorted(set(old_map) | set(new_map)):
                a, b = old_map.get(rel), new_map.get(rel)
                if a == b:
                    continue
                if a is None:
                    added.append(rel)
                elif b is None:
                    removed.append(rel)
                else:
                    changed.append({"path": rel, "old": a, "new": b})
            if changed or added or removed:
                details[field] = {"changed": changed, "added": added, "removed": removed}

        _map_diff("sources")

        old_deps = prev_fp.get("deps") or {}
        new_deps = cur.get("deps") or {}
        dep_changes: dict[str, dict[str, Any]] = {}
        for dep in sorted(set(old_deps) | set(new_deps)):
            a, b = old_deps.get(dep) or {}, new_deps.get(dep) or {}
            if a != b:
                dep_changes[dep] = {"old": a, "new": b}
        if dep_changes:
            details["deps"] = dep_changes

        for field in ("env", "toolchain", "action", "params"):
            if prev_fp.get(field) != cur.get(field):
                details[field] = {"old": prev_fp.get(field), "new": cur.get(field)}

        for reason, detail_key in _REASON_PRIORITY:
            if detail_key in details:
                return reason, details
        return "key_mismatch", details

    def _dyndep_check(self, rec: dict[str, Any]) -> tuple[bool, dict[str, Any]]:
        """Verify previously discovered dynamic deps still match their contents.

        Returns ``(ok, diff)`` where ``diff`` maps each changed/removed dyndep
        to its old and new content digest.  Records without dyndeps (or
        without recorded hashes) always pass.
        """
        rels = [d for d in (rec.get("dyndeps") or []) if isinstance(d, str)]
        hashes = rec.get("dyndep_hashes")
        if not rels or not isinstance(hashes, dict):
            return True, {}
        current = dyndep_fingerprint(self.workspace_dir, rels)
        diff: dict[str, Any] = {}
        for rel in rels:
            old, new = hashes.get(rel), current.get(rel)
            if old != new:
                diff[rel] = {"old": old, "new": new}
        return (not diff), diff

    def explain(self, target_name: str, profile: str | None = None) -> dict[str, Any]:
        """Explain whether ``target_name`` is cached or why it will rebuild.

        Returns a structured dict with ``would_rebuild``, ``reason`` and
        ``details`` describing exactly which inputs/fields/deps changed.
        The analysis is *transitive*: a target whose dependencies will
        themselves rebuild is reported as ``dep_changed`` even though its
        own current action key may still match the cache.  Computed
        iteratively in topological order (no recursion limits) and strictly
        read-only.
        """
        if self.graph is None:
            raise ForgeError("No manifest loaded")
        if target_name not in self.targets:
            raise ForgeError(f"Unknown target: {target_name}")
        self._resolve_profile(profile)

        targets = self.effective_targets(profile)
        order = self.graph.subgraph([target_name])  # dependencies first
        latest = self._latest_records_by_target()

        state: dict[str, dict[str, Any]] = {}
        for name in order:
            t = targets[name]
            prev = latest.get(name)
            d_digests = {d: (latest.get(d) or {}).get("outputs", {}) for d in t.deps}
            action_key, fp = compute_action_key(
                t, self.workspace_dir, dep_output_digests=d_digests
            )

            # 1) Own input/field drift is the closest root cause.
            own_reason: str | None = None
            own_details: dict[str, Any] = {}
            if prev is not None:
                r, details = self._diff_fingerprints(prev, fp)
                if r not in ("no_cache_entry", "cache_entry_incomplete", "key_mismatch"):
                    own_reason, own_details = r, details

            # 2) Dependencies that will rebuild invalidate this target too.
            rebuilding_deps = [d for d in t.deps if state.get(d, {}).get("would_rebuild")]

            if own_reason is not None:
                state[name] = {
                    "would_rebuild": True,
                    "reason": own_reason,
                    "details": own_details,
                    "action_key": action_key,
                }
                continue
            if rebuilding_deps:
                dep_info: dict[str, Any] = {}
                for d in rebuilding_deps:
                    ds = state[d]
                    info: dict[str, Any] = {"reason": ds["reason"]}
                    if ds["reason"] != "dep_changed":
                        info["details"] = ds.get("details", {})
                    dep_info[d] = info
                state[name] = {
                    "would_rebuild": True,
                    "reason": "dep_changed",
                    "details": {"deps": dep_info},
                    "action_key": action_key,
                }
                continue

            # 3) Verify the current key against the local cache.
            cached = self.cas.get_action(action_key)
            if cached is not None:
                out_map = cached.get("outputs") or {}
                missing = [
                    r
                    for r in t.outputs
                    if r not in out_map or not self.cas.has_blob(out_map[r])
                ]
                if missing:
                    state[name] = {
                        "would_rebuild": True,
                        "reason": "missing_output",
                        "details": {"missing_outputs": missing},
                        "action_key": action_key,
                    }
                    continue
                corrupt = [
                    r
                    for r in t.outputs
                    if r in out_map and not self.cas.verify_blob(out_map[r])
                ]
                if corrupt:
                    state[name] = {
                        "would_rebuild": True,
                        "reason": "corrupt_cache",
                        "details": {"corrupt_outputs": corrupt},
                        "action_key": action_key,
                    }
                    continue
                dyndep_ok, dyndep_diff = self._dyndep_check(cached)
                if not dyndep_ok:
                    state[name] = {
                        "would_rebuild": True,
                        "reason": "dyndep_changed",
                        "details": {"dyndeps": dyndep_diff},
                        "action_key": action_key,
                    }
                    continue
                state[name] = {
                    "would_rebuild": False,
                    "reason": "cache_hit",
                    "details": {"outputs": dict(out_map)},
                    "action_key": action_key,
                }
                continue

            # 4) No cache entry for the current key.
            state[name] = {
                "would_rebuild": True,
                "reason": "no_cache_entry",
                "details": {},
                "action_key": action_key,
            }

        st = state[target_name]
        return {
            "target": target_name,
            "profile": profile,
            "action_key": st["action_key"],
            "would_rebuild": st["would_rebuild"],
            "reason": st["reason"],
            "details": st["details"],
        }

    # ------------------------------------------------------------------ #
    # Building
    # ------------------------------------------------------------------ #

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
        self._resolve_profile(profile)
        targets_for = self.effective_targets(profile)
        order = self.graph.subgraph(targets)
        self._stats["builds"] += 1
        self._last_session_digests = set()

        warnings: list[str] = []
        if self.cas.index_quarantine:
            warnings.append(self.cas.index_quarantine)

        dep_output_paths: dict[str, dict[str, Path]] = {}
        dep_output_digests: dict[str, dict[str, str]] = {}
        latest = self._latest_records_by_target()
        details: dict[str, dict[str, Any]] = {}

        def record_warning(msg: str) -> None:
            warnings.append(msg)

        def run_one(name: str) -> TargetOutcome:
            st = time.perf_counter()
            target = targets_for[name]
            with self._dep_lock:
                d_digests = {d: dict(dep_output_digests.get(d, {})) for d in target.deps}
                d_paths = {d: dict(dep_output_paths.get(d, {})) for d in target.deps}

            prev = latest.get(name)
            forced_reason: str | None = None
            forced_details: dict[str, Any] | None = None

            action_key, fp = compute_action_key(
                target,
                self.workspace_dir,
                dep_output_digests=d_digests,
            )

            # ---------------- local action cache ----------------
            cached = self.cas.get_action(action_key)
            if cached is not None:
                out_map = cached.get("outputs") or {}
                if all(r in out_map for r in target.outputs):
                    # Dynamic deps discovered by a previous run must still
                    # match their recorded contents (catches same-second edits
                    # and deletions without polluting the action key).
                    dyndep_ok, dyndep_diff = self._dyndep_check(cached)
                    if not dyndep_ok:
                        forced_reason = "dyndep_changed"
                        forced_details = {"dyndeps": dyndep_diff}
                    else:
                        forced_reason = None
                        forced_details = None
                    # Verify blobs exist & are intact before trusting them
                    # (skipped when dyndeps are already stale).
                    blobs: dict[str, bytes] | None = None
                    corrupt_rel: str | None = None
                    if forced_reason is None:
                        blobs = {}
                        try:
                            for rel in target.outputs:
                                blobs[rel] = self.cas.get_blob(out_map[rel])
                        except CacheError as exc:
                            corrupt_rel = str(exc)
                            blobs = None
                    if blobs is not None and forced_reason is None:
                        # Tamper check on materialized outputs (content hash,
                        # so same-size/same-mtime edits are still caught).
                        tampered = self._outputs_tampered(name, target, out_map)
                        produced: dict[str, Path] = {}
                        if tampered:
                            produced = self.sandbox.materialize_from_bytes(target, blobs)
                            self._stats["tamper_events"] += 1
                            record_warning(
                                f"Output tamper detected for target '{name}'; "
                                "re-materialized verified artifact from CAS"
                            )
                        else:
                            out_dir = self.sandbox.target_output_dir(name)
                            produced = {rel: out_dir / rel for rel in target.outputs}
                        with self._dep_lock:
                            dep_output_paths[name] = produced
                            dep_output_digests[name] = dict(out_map)
                        self._last_session_digests.update(out_map.values())
                        self._stats["cache_hits"] += 1
                        outcome = TargetOutcome(
                            name=name,
                            status=TargetStatus.CACHE_HIT,
                            action_key=action_key,
                            output_digests=dict(out_map),
                            duration_ms=(time.perf_counter() - st) * 1000.0,
                            reason="cache_hit",
                        )
                        details[name] = {"action_key": action_key, "cache": "local"}
                        return outcome
                    # Corrupt/missing cached blob: evict the bad entry and
                    # fall through to a clean rebuild (self-healing).  Stale
                    # dyndeps keep the record (the rebuild overwrites it).
                    if blobs is None and forced_reason is None:
                        self.cas.delete_action(action_key)
                        self._stats["cache_corruptions"] += 1
                        record_warning(
                            f"Cached artifact for target '{name}' was corrupt or missing "
                            f"({corrupt_rel}); entry evicted, rebuilding"
                        )
                        details[name] = {"action_key": action_key, "corrupt_cache": corrupt_rel}
                else:
                    # Record references outputs we don't know about: evict.
                    self.cas.delete_action(action_key)
                    self._stats["cache_corruptions"] += 1
                    record_warning(
                        f"Action cache entry for target '{name}' is incomplete; evicted, rebuilding"
                    )

            # ---------------- remote cache lookup ----------------
            if self.remote_cache is not None:
                remote_result = self._try_remote(name, target, action_key, fp, warnings)
                if remote_result is not None:
                    outcome, produced, out_map = remote_result
                    with self._dep_lock:
                        dep_output_paths[name] = produced
                        dep_output_digests[name] = dict(out_map)
                    self._last_session_digests.update(out_map.values())
                    return outcome

            # ---------------- cache miss: execute ----------------
            self._stats["cache_misses"] += 1
            src_files = resolve_sources(self.workspace_dir, target.sources)
            try:
                produced, dyndeps = self.sandbox.run(target, src_files, d_paths)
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
                "fingerprint": fp,
                "dyndeps": dyndeps,
                "dyndep_hashes": dyndep_fingerprint(self.workspace_dir, dyndeps),
                "built_at": time.time(),
            }
            self.cas.put_action(action_key, record)

            if push_remote and self.remote_cache is not None:
                self._push_to_remote(name, action_key, record, produced, warnings)

            with self._dep_lock:
                dep_output_paths[name] = produced
                dep_output_digests[name] = dict(out_digests)
            self._last_session_digests.update(out_digests.values())
            self._stats["targets_built"] += 1

            if forced_reason is not None:
                reason = forced_reason
                if forced_details:
                    details[name] = forced_details
            else:
                reason, diff = self._diff_fingerprints(prev, fp) if prev else ("no_cache_entry", {})
                if diff:
                    details[name] = diff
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

        self._stats["targets_skipped"] = sum(
            1 for o in outcomes.values() if o.status == TargetStatus.SKIPPED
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
            details=details,
            warnings=warnings,
            duration_ms=(time.perf_counter() - t0) * 1000.0,
        )

    # ------------------------------------------------------------------ #
    # Build internals: cache hit helpers, remote paths
    # ------------------------------------------------------------------ #

    def _outputs_tampered(
        self, name: str, target: Target, out_map: dict[str, str]
    ) -> bool:
        """Content-hash verification of materialized outputs (read-only)."""
        out_dir = self.sandbox.target_output_dir(name)
        expected = set(target.outputs)
        try:
            actual = {p.relative_to(out_dir).as_posix() for p in out_dir.rglob("*") if p.is_file()}
        except OSError:
            return True
        if actual != expected:
            return True
        for rel in target.outputs:
            p = out_dir / rel
            try:
                if not p.is_file() or sha256_file(p) != out_map[rel]:
                    return True
            except OSError:
                return True
        return False

    def _try_remote(
        self,
        name: str,
        target: Target,
        action_key: str,
        fp: dict[str, Any],
        warnings: list[str],
    ) -> tuple[TargetOutcome, dict[str, Path], dict[str, str]] | None:
        """Attempt a verified remote cache hit; None means 'fall back to local'."""
        assert self.remote_cache is not None
        st = time.perf_counter()
        try:
            remote_rec = self.remote_cache.get_action(action_key)
        except (RemoteCacheError, OSError) as exc:
            self._stats["remote_errors"] += 1
            warnings.append(f"Remote cache lookup failed for '{name}': {exc}")
            return None
        if remote_rec is None:
            return None
        out_map = remote_rec.get("outputs") or {}
        if not all(r in out_map for r in target.outputs):
            warnings.append(f"Remote action record for '{name}' is incomplete; building locally")
            return None
        # Dynamic deps recorded by the pushing build must still match the
        # current workspace contents, even for remote hits.
        dyndep_ok, _ = self._dyndep_check(remote_rec)
        if not dyndep_ok:
            warnings.append(
                f"Remote record for '{name}' references stale dynamic deps; building locally"
            )
            return None
        blobs: dict[str, bytes] = {}
        try:
            for rel in target.outputs:
                data = self.remote_cache.get_blob(out_map[rel])
                # Belt-and-braces: never let unverified bytes reach local CAS.
                if sha256_bytes(data) != out_map[rel]:
                    raise RemoteCacheError(
                        f"Remote blob for '{name}' failed SHA-256 verification: {out_map[rel]}"
                    )
                blobs[rel] = data
        except (RemoteCacheError, OSError) as exc:
            self._stats["remote_errors"] += 1
            warnings.append(f"Remote cache fetch failed for '{name}': {exc}")
            return None
        for rel, data in blobs.items():
            self.cas.put_blob(data)
        # Enrich the remote record with local-only metadata (keeping all
        # remote fields, including dyndeps) so later diffing works.
        local_rec = dict(remote_rec)
        local_rec.setdefault("fingerprint", fp)
        local_rec.setdefault("built_at", time.time())
        self.cas.put_action(action_key, local_rec)
        produced = self.sandbox.materialize_from_bytes(target, blobs)
        self._stats["remote_hits"] += 1
        outcome = TargetOutcome(
            name=name,
            status=TargetStatus.REMOTE_HIT,
            action_key=action_key,
            output_digests=dict(out_map),
            duration_ms=(time.perf_counter() - st) * 1000.0,
            reason="remote_hit",
        )
        return outcome, produced, dict(out_map)

    def _push_to_remote(
        self,
        name: str,
        action_key: str,
        record: dict[str, Any],
        produced: dict[str, Path],
        warnings: list[str],
    ) -> None:
        """Push blobs (uploaded + verified) BEFORE publishing the action record."""
        assert self.remote_cache is not None
        out_map = record.get("outputs", {})
        try:
            for rel, digest in out_map.items():
                if not self.remote_cache.has_blob(digest):
                    self.remote_cache.put_blob(digest, produced[rel].read_bytes())
                    self._stats["remote_pushed_blobs"] += 1
        except (RemoteCacheError, OSError) as exc:
            self._stats["remote_errors"] += 1
            warnings.append(f"Remote push of blobs for '{name}' failed: {exc}; action record not published")
            return
        try:
            self.remote_cache.put_action(action_key, record)
            self._stats["remote_pushed_actions"] += 1
        except (RemoteCacheError, OSError) as exc:
            self._stats["remote_errors"] += 1
            warnings.append(f"Remote push of action record for '{name}' failed: {exc}")

    # ------------------------------------------------------------------ #
    # Remote sync
    # ------------------------------------------------------------------ #

    def sync_remote(self, direction: str = "both") -> dict[str, Any]:
        """Synchronize local CAS with the configured remote cache.

        Push order is blobs-first (verified) then action records, so remote
        readers never observe dangling action entries.  Corrupt or offline
        entries are tolerated and reported in ``errors``.
        """
        if self.remote_cache is None:
            raise ForgeError("No remote cache configured")
        if direction not in ("push", "pull", "both"):
            raise ForgeError(f"Unknown sync direction: {direction!r}")
        summary: dict[str, Any] = {
            "direction": direction,
            "pushed_actions": 0,
            "pushed_blobs": 0,
            "pulled_actions": 0,
            "pulled_blobs": 0,
            "errors": [],
        }
        self.cas.flush()

        if direction in ("push", "both"):
            try:
                self.remote_cache.list_action_keys()  # connectivity probe
            except (RemoteCacheError, OSError) as exc:
                summary["errors"].append(f"push skipped, remote unreachable: {exc}")
            else:
                for key, rec in sorted(self.cas.all_actions().items()):
                    try:
                        out_map = rec.get("outputs") or {}
                        for rel, digest in out_map.items():
                            if self.remote_cache.has_blob(digest):
                                continue
                            data = self.cas.get_blob(digest)  # verified read
                            self.remote_cache.put_blob(digest, data)
                            summary["pushed_blobs"] += 1
                        self.remote_cache.put_action(key, rec)
                        summary["pushed_actions"] += 1
                    except (RemoteCacheError, OSError, CacheError) as exc:
                        summary["errors"].append(f"push {key}: {exc}")

        if direction in ("pull", "both"):
            try:
                remote_keys = self.remote_cache.list_action_keys()
            except (RemoteCacheError, OSError) as exc:
                summary["errors"].append(f"pull skipped, remote unreachable: {exc}")
            else:
                for key in remote_keys:
                    try:
                        if self.cas.get_action(key) is not None:
                            continue  # already local
                        rec = self.remote_cache.get_action(key)
                        if rec is None:
                            continue
                        out_map = rec.get("outputs") or {}
                        for rel, digest in out_map.items():
                            data = self.remote_cache.get_blob(digest)  # verified read
                            self.cas.put_blob(data)
                            summary["pulled_blobs"] += 1
                        self.cas.put_action(key, rec)
                        summary["pulled_actions"] += 1
                    except (RemoteCacheError, OSError, CacheError) as exc:
                        summary["errors"].append(f"pull {key}: {exc}")
        return summary

    # ------------------------------------------------------------------ #
    # Watch-mode planning
    # ------------------------------------------------------------------ #

    def plan_affected(self, changed_files: list[str]) -> list[str]:
        """Return the topologically ordered list of targets affected by changes.

        A target is directly affected when a changed file matches one of its
        declared ``sources`` (literal path or glob) or is one of the dynamic
        dependencies previously discovered for it via ``ctx.record_dep()``.
        All transitive dependents are included.
        """
        if self.graph is None:
            raise ForgeError("No manifest loaded")
        changed = {_norm_rel(f) for f in changed_files if _norm_rel(f)}
        affected: set[str] = set()
        if not changed:
            return []

        latest = self._latest_records_by_target()
        dyndeps_by_target: dict[str, set[str]] = {}
        for name, rec in latest.items():
            rels = { _norm_rel(d) for d in rec.get("dyndeps", []) if isinstance(d, str) }
            if rels:
                dyndeps_by_target[name] = rels

        for name, t in self.targets.items():
            if name in affected:
                continue
            for pat in t.sources:
                if any(matches_glob(cf, pat) for cf in changed):
                    affected.add(name)
                    break
            if name not in affected:
                dyndeps = dyndeps_by_target.get(name)
                if dyndeps and changed & dyndeps:
                    affected.add(name)

        if not affected:
            return []
        full = set(affected)
        for name in list(affected):
            full |= self.graph.transitive_dependents(name)
        # Preserve global topological order.
        return [n for n in self.graph.subgraph(None) if n in full]

    def build_affected(
        self,
        changed_files: list[str],
        workers: int = 1,
        keep_going: bool = False,
        push_remote: bool = False,
        profile: str | None = None,
    ) -> BuildResult:
        """Rebuild only the targets affected by ``changed_files``.

        Returns an empty, ok :class:`BuildResult` when nothing is affected.
        """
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

    # ------------------------------------------------------------------ #
    # Lockfile / GC / stats
    # ------------------------------------------------------------------ #

    def _lock_entries(self, profile: str | None = None) -> dict[str, dict[str, Any]]:
        """Compute lockfile entries for the current manifest state."""
        if self.graph is None:
            raise ForgeError("No manifest loaded")
        self._resolve_profile(profile)
        targets = self.effective_targets(profile)
        order = self.graph.subgraph(None)
        latest = self._latest_records_by_target()
        entries: dict[str, dict[str, Any]] = {}
        for name in order:
            t = targets[name]
            d_digests = {d: (latest.get(d) or {}).get("outputs", {}) for d in t.deps}
            dyndep_rels = [d for d in (latest.get(name) or {}).get("dyndeps", []) if isinstance(d, str)]
            action_key, fp = compute_action_key(
                t, self.workspace_dir, dep_output_digests=d_digests
            )
            prev = latest.get(name)
            outputs: dict[str, str] = {}
            if prev and prev.get("action_key") == action_key:
                outputs = dict(prev.get("outputs") or {})
            entries[name] = {
                "action_key": action_key,
                "action": t.action,
                "toolchain": t.toolchain,
                "deps": list(t.deps),
                "env": dict(t.env),
                "sources": dict(fp.get("sources", {})),
                "dyndeps": sorted(dyndep_rels),
                "outputs": outputs,
            }
        return entries

    def write_lockfile(self, targets: list[str] | None = None, profile: str | None = None) -> Path:
        entries = self._lock_entries(profile)
        if targets:
            entries = {k: v for k, v in entries.items() if k in set(targets)}
        self.lockfile.write(entries)
        return self.lock_path

    def verify_lockfile(self, targets: list[str] | None = None, profile: str | None = None) -> dict[str, Any]:
        entries = self._lock_entries(profile)
        if targets:
            entries = {k: v for k, v in entries.items() if k in set(targets)}
        return self.lockfile.verify(entries, has_blob=self.cas.has_blob)

    def gc(self) -> dict[str, int]:
        """Run CAS garbage collection, preserving live references.

        Blobs referenced by any action-cache record and blobs pinned by the
        active ``forge.lock`` are never collected.
        """
        self.cas.flush()
        keep = set(self._last_session_digests)
        try:
            keep |= self.lockfile.pinned_digests()
        except ForgeError:
            pass
        return self.cas.gc(keep_digests=keep)

    def clean(self) -> None:
        """Remove materialized output directory."""
        if self.build_dir.exists():
            shutil.rmtree(self.build_dir)

    def stats(self) -> dict[str, Any]:
        """Read-only snapshot of engine statistics (never mutates state)."""
        out = dict(self._stats)
        out["cas"] = self.cas.stats()
        out["targets_loaded"] = len(self.targets)
        return out
