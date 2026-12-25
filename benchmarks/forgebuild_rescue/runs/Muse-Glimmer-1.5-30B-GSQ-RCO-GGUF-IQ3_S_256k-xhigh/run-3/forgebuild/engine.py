"""Top-level BuildEngine facade coordinating manifest, graph, CAS, remote cache, and executor."""

from __future__ import annotations

import dataclasses
import shutil
import threading
import time
from pathlib import Path
from typing import Any

from .cas import LocalCAS
from .errors import CacheError, ExecutionError, ForgeError, ManifestError, RemoteCacheError
from .executor import DAGExecutor
from .graph import BuildGraph
from .hasher import compute_action_key, pattern_matches_file, resolve_sources, sha256_file
from .lockfile import LockfileManager
from .manifest import load_manifest_data, load_manifest_file, parse_manifest, parse_profiles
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
        self._session_lock = threading.Lock()

    # ---- manifest / profiles ------------------------------------------

    def load_manifest(self, manifest: dict[str, Any] | str | Path) -> None:
        if isinstance(manifest, dict):
            self.profiles = parse_profiles(manifest)
            self.targets = parse_manifest(manifest)
        else:
            data = load_manifest_data(Path(manifest))
            self.profiles = parse_profiles(data)
            self.targets = parse_manifest(data)
        self.graph = BuildGraph(self.targets)

    def _resolve_profile(self, profile: str | None) -> dict[str, Any]:
        if profile is None:
            return {}
        if profile not in self.profiles:
            raise ManifestError(f"Unknown profile: {profile}")
        return self.profiles[profile]

    def _effective_target(self, target: Target, profile: str | None) -> Target:
        prof = self._resolve_profile(profile)
        if not prof:
            return target
        env = dict(prof.get("env") or {})
        env.update(target.env)  # target keys override profile keys
        toolchain = target.toolchain
        if target.toolchain == "default" and prof.get("toolchain"):
            toolchain = str(prof["toolchain"])
        return dataclasses.replace(target, env=env, toolchain=toolchain)

    def _inc(self, key: str, amount: int = 1) -> None:
        with self._stats_lock:
            self._stats[key] = self._stats.get(key, 0) + amount

    def register_action(self, name: str, handler: ActionHandler) -> None:
        self.sandbox.register_action(name, handler)

    def output_path(self, target_name: str, rel_output: str | None = None) -> Path:
        t = self.targets[target_name]
        rel = rel_output if rel_output is not None else t.outputs[0]
        return self.sandbox.target_output_dir(target_name) / rel

    # ---- helpers for cache records ------------------------------------

    def _dyndep_status(self, record: dict[str, Any], hash_cache: dict[str, str], hash_lock: threading.Lock) -> tuple[bool, list[str]]:
        """(ok, problems) comparing stored dyndep digests to current files."""
        digests = record.get("dyndep_digests")
        if not isinstance(digests, dict) or not digests:
            return True, []
        problems: list[str] = []
        for rel, expected in sorted(digests.items()):
            p = self.workspace_dir / rel
            if not p.is_file():
                problems.append(f"{rel}: missing")
                continue
            try:
                actual = sha256_file(p)
            except OSError:
                problems.append(f"{rel}: unreadable")
                continue
            if actual != expected:
                problems.append(f"{rel}: changed")
        return (not problems), problems

    def _output_state(self, target: Target, out_map: dict[str, str]) -> tuple[bool, bool]:
        """(any_missing, any_tampered) for materialized outputs."""
        missing = False
        tampered = False
        for rel in target.outputs:
            p = self.sandbox.target_output_dir(target.name) / rel
            if not p.is_file():
                missing = True
            elif rel in out_map:
                try:
                    if sha256_file(p) != out_map[rel]:
                        tampered = True
                except OSError:
                    tampered = True
        return missing, tampered

    def _classify(self, eff: Target, details: dict[str, Any], prev_records: list[dict[str, Any]]) -> str:
        if not prev_records:
            return "no_cache_entry"
        rec = prev_records[-1]
        if rec.get("action") != eff.action:
            return "action_changed"
        if rec.get("toolchain") != eff.toolchain:
            return "toolchain_changed"
        if rec.get("env") is not None and rec.get("env") != dict(eff.env):
            return "env_changed"
        if rec.get("params") is not None and rec.get("params") != dict(eff.params):
            return "params_changed"
        if rec.get("outputs") is not None and set(rec.get("outputs", {}).keys()) != set(eff.outputs):
            return "action_changed"
        stored_sources = rec.get("sources")
        if isinstance(stored_sources, dict) and stored_sources != details.get("sources"):
            return "source_changed"
        stored_deps = rec.get("dep_digests")
        if isinstance(stored_deps, dict) and stored_deps != details.get("dep_digests"):
            return "dep_changed"
        # Fall back: key differed for some other recorded reason
        if rec.get("action_key") != details.get("action_key"):
            return "source_changed"
        return "no_cache_entry"

    def _record_from(self, name: str, eff: Target, action_key: str, details: dict[str, Any],
                     out_digests: dict[str, str], dyndeps: list[str], dyndep_digests: dict[str, str],
                     dep_digests: dict[str, dict[str, str]]) -> dict[str, Any]:
        return {
            "target": name,
            "action_key": action_key,
            "action": eff.action,
            "toolchain": eff.toolchain,
            "env": dict(eff.env),
            "params": dict(eff.params),
            "deps": list(eff.deps),
            "outputs": dict(out_digests),
            "sources": dict(details.get("sources", {})),
            "source_patterns": list(eff.sources),
            "dep_digests": {k: dict(v) for k, v in dep_digests.items()},
            "dyndeps": sorted(dyndeps),
            "dyndep_digests": dict(dyndep_digests),
        }

    # ---- build ----------------------------------------------------------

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
        self._resolve_profile(profile)
        t0 = time.perf_counter()
        order = self.graph.subgraph(targets)
        self._inc("builds")
        with self._session_lock:
            self._last_session_digests = set()

        hash_cache: dict[str, str] = {}
        hash_lock = threading.Lock()
        warnings: list[str] = []
        warn_lock = threading.Lock()

        def warn(msg: str) -> None:
            with warn_lock:
                warnings.append(msg)

        # Snapshot previous records once (O(N)) for reason classification
        try:
            prev_by_target = self.cas.actions_by_target()
        except Exception:
            prev_by_target = {}

        dep_output_paths: dict[str, dict[str, Path]] = {}
        dep_output_digests: dict[str, dict[str, str]] = {}
        batch: dict[str, dict[str, Any]] = {}
        batch_lock = threading.Lock()

        def run_one(name: str) -> TargetOutcome:
            st = time.perf_counter()
            eff = self._effective_target(self.targets[name], profile)
            d_digests = {d: dep_output_digests.get(d, {}) for d in eff.deps}
            d_paths = {d: dep_output_paths.get(d, {}) for d in eff.deps}
            action_key, details = compute_action_key(
                eff, self.workspace_dir, dep_output_digests=d_digests,
                hash_cache=hash_cache, hash_lock=hash_lock,
            )
            details["action_key"] = action_key
            prev_records = prev_by_target.get(name, [])

            def finish_hit(status: TargetStatus, reason: str, out_map: dict[str, str], blobs: dict[str, bytes], stat_key: str) -> TargetOutcome:
                produced = self.sandbox.materialize_from_bytes(eff, blobs)
                dep_output_paths[name] = produced
                dep_output_digests[name] = dict(out_map)
                with self._session_lock:
                    self._last_session_digests.update(out_map.values())
                self._inc(stat_key)
                return TargetOutcome(
                    name=name, status=status, action_key=action_key,
                    output_digests=dict(out_map),
                    duration_ms=(time.perf_counter() - st) * 1000.0, reason=reason,
                )

            corrupt = False
            dyndep_bad = False

            # --- local cache ---
            cached = None
            try:
                cached = self.cas.get_action(action_key)
            except Exception as exc:
                warn(f"Local cache lookup failed for {name}: {exc}")
                corrupt = True
            if cached is not None:
                out_map = cached.get("outputs") if isinstance(cached.get("outputs"), dict) else None
                if out_map is not None and all(r in out_map and isinstance(out_map[r], str) for r in eff.outputs):
                    try:
                        blobs = {r: self.cas.get_blob(out_map[r]) for r in eff.outputs}
                    except (CacheError, OSError) as exc:
                        corrupt = True
                        warn(f"Corrupt local cache for {name}: {exc}")
                        try:
                            self.cas.delete_action(action_key)
                        except Exception:
                            pass
                        cached = None
                    else:
                        ok_dyn, _problems = self._dyndep_status(cached, hash_cache, hash_lock)
                        if not ok_dyn:
                            dyndep_bad = True
                        else:
                            missing, tampered = self._output_state(eff, out_map)
                            reason = "missing_output" if missing else ("output_tampered" if tampered else "cache_hit")
                            return finish_hit(TargetStatus.CACHE_HIT, reason, out_map, blobs, "cache_hits")
                else:
                    # Malformed record: treat as miss / corrupt
                    corrupt = True
                    warn(f"Malformed local cache record for {name}")

            # --- remote cache ---
            if self.remote_cache is not None:
                try:
                    remote_rec = self.remote_cache.get_action(action_key)
                except (RemoteCacheError, OSError, CacheError) as exc:
                    self._inc("remote_errors")
                    warn(f"Remote cache lookup failed for {name}: {exc}")
                    remote_rec = None
                if remote_rec is not None:
                    rout = remote_rec.get("outputs") if isinstance(remote_rec.get("outputs"), dict) else None
                    if rout is not None and all(r in rout for r in eff.outputs):
                        try:
                            rblobs = {r: self.remote_cache.get_blob(rout[r]) for r in eff.outputs}
                        except (RemoteCacheError, OSError, CacheError) as exc:
                            self._inc("remote_errors")
                            warn(f"Remote cache blob failed for {name}: {exc}")
                        else:
                            ok_dyn, _ = self._dyndep_status(remote_rec, hash_cache, hash_lock)
                            if not ok_dyn:
                                dyndep_bad = True
                            else:
                                # Populate local CAS: blobs first, then action
                                try:
                                    for b in rblobs.values():
                                        self.cas.put_blob(b)
                                    self.cas.put_action(action_key, remote_rec)
                                except Exception as exc:
                                    warn(f"Failed to store remote hit locally for {name}: {exc}")
                                return finish_hit(TargetStatus.REMOTE_HIT, "remote_hit", rout, rblobs, "remote_hits")
                    else:
                        self._inc("remote_errors")
                        warn(f"Malformed remote cache record for {name}")

            # --- execute ---
            self._inc("cache_misses")
            src_files = resolve_sources(self.workspace_dir, eff.sources)
            try:
                produced, discovered = self.sandbox.run_ex(eff, src_files, d_paths)
            except ExecutionError as exc:
                self._inc("targets_failed")
                return TargetOutcome(
                    name=name, status=TargetStatus.FAILED, action_key=action_key,
                    duration_ms=(time.perf_counter() - st) * 1000.0, error=str(exc),
                    reason="execution_failed",
                )
            out_digests = {rel: self.cas.put_file(p) for rel, p in produced.items()}
            # Dyndep digests at record time
            dyndep_digests: dict[str, str] = {}
            for rel in sorted(set(discovered)):
                p = self.workspace_dir / rel
                if p.is_file():
                    try:
                        dyndep_digests[rel] = sha256_file(p)
                    except OSError:
                        pass
            record = self._record_from(name, eff, action_key, details, out_digests,
                                       discovered, dyndep_digests, d_digests)
            with batch_lock:
                batch[action_key] = record
            if push_remote and self.remote_cache is not None:
                try:
                    # Blobs BEFORE the action record
                    for rel, dig in out_digests.items():
                        self.remote_cache.put_blob(dig, produced[rel].read_bytes())
                    self.remote_cache.put_action(action_key, record)
                except (RemoteCacheError, OSError, CacheError) as exc:
                    self._inc("remote_errors")
                    warn(f"Remote push failed for {name}: {exc}")
            dep_output_paths[name] = produced
            dep_output_digests[name] = out_digests
            with self._session_lock:
                self._last_session_digests.update(out_digests.values())
            self._inc("targets_built")
            if corrupt:
                reason = "corrupt_cache"
            elif dyndep_bad:
                reason = "dyndep_changed"
            else:
                reason = self._classify(eff, details, prev_records)
            return TargetOutcome(
                name=name, status=TargetStatus.BUILT, action_key=action_key,
                output_digests=out_digests,
                duration_ms=(time.perf_counter() - st) * 1000.0, reason=reason,
            )

        outcomes = self.executor.execute(
            self.graph, order, run_one, workers=workers, keep_going=keep_going,
        )
        # Single batched index write for all freshly built targets
        if batch:
            try:
                self.cas.put_actions(batch)
            except Exception as exc:
                warnings.append(f"Failed to persist action cache: {exc}")
        ok = all(
            o.status in (TargetStatus.BUILT, TargetStatus.CACHE_HIT, TargetStatus.REMOTE_HIT)
            for o in outcomes.values()
        ) and len(outcomes) == len(order)
        reasons = {k: v.reason for k, v in outcomes.items()}
        return BuildResult(
            ok=ok, outcomes=outcomes, reasons=reasons, warnings=warnings,
            duration_ms=(time.perf_counter() - t0) * 1000.0,
        )

    # ---- explain ----------------------------------------------------------

    def explain(self, target_name: str, profile: str | None = None) -> dict[str, Any]:
        if self.graph is None or target_name not in self.targets:
            raise ForgeError(f"Unknown target: {target_name}")
        self._resolve_profile(profile)
        order = self.graph.subgraph([target_name])
        hash_cache: dict[str, str] = {}
        hash_lock = threading.Lock()
        try:
            by_target = self.cas.actions_by_target()
        except Exception:
            by_target = {}
        dep_digests_est: dict[str, dict[str, str]] = {}
        info: dict[str, dict[str, Any]] = {}

        for name in order:
            eff = self._effective_target(self.targets[name], profile)
            d_digests = {d: dep_digests_est.get(d, {}) for d in eff.deps}
            action_key, details = compute_action_key(
                eff, self.workspace_dir, dep_output_digests=d_digests,
                hash_cache=hash_cache, hash_lock=hash_lock,
            )
            details["action_key"] = action_key
            records = by_target.get(name, [])
            dep_rebuild = [d for d in eff.deps if info.get(d, {}).get("would_rebuild")]
            # Exact cache entry?
            exact = next((r for r in records if r.get("action_key") == action_key), None)
            would = True
            reason = "no_cache_entry"
            det: dict[str, Any] = {
                "current_action_key": action_key,
                "cached_action_keys": [r.get("action_key", "") for r in records],
                "sources": details.get("sources", {}),
                "dep_digests": details.get("dep_digests", {}),
                "deps": list(eff.deps),
                "deps_would_rebuild": dep_rebuild,
            }
            if exact is not None:
                ok_dyn, problems = self._dyndep_status(exact, hash_cache, hash_lock)
                out_map = exact.get("outputs") if isinstance(exact.get("outputs"), dict) else {}
                blob_bad = False
                for dig in out_map.values():
                    try:
                        self.cas.get_blob(dig)
                    except Exception:
                        blob_bad = True
                        break
                missing, tampered = self._output_state(eff, out_map) if out_map else (True, False)
                if not ok_dyn:
                    reason = "dyndep_changed"; would = True
                    det["dyndep_problems"] = problems
                elif blob_bad:
                    reason = "corrupt_cache"; would = True
                elif missing:
                    reason = "missing_output"; would = True
                elif tampered:
                    reason = "output_tampered"; would = True
                else:
                    reason = "cache_hit"; would = False
                det["dyndeps"] = exact.get("dyndeps", [])
                if out_map:
                    dep_digests_est[name] = dict(out_map)
            elif records:
                reason = self._classify(eff, details, records)
                if dep_rebuild and reason not in ("source_changed", "env_changed", "toolchain_changed", "action_changed", "params_changed"):
                    reason = "dep_changed"
                would = True
            else:
                reason = "no_cache_entry"; would = True
            info[name] = {"target": name, "would_rebuild": would, "reason": reason, "details": det}
            if not would and exact is not None and isinstance(exact.get("outputs"), dict):
                dep_digests_est[name] = dict(exact["outputs"])
        return info[target_name]

    # ---- watch mode ---------------------------------------------------------

    def _normalize_rel(self, path: str) -> str:
        p = str(path).replace("\\", "/")
        try:
            abs_p = Path(p)
            if abs_p.is_absolute():
                return str(abs_p.relative_to(self.workspace_dir)).replace("\\", "/")
        except Exception:
            pass
        while p.startswith("./"):
            p = p[2:]
        return p.lstrip("/")

    def plan_affected(self, changed_files: list[str]) -> list[str]:
        if self.graph is None:
            raise ForgeError("No manifest loaded")
        changed = [self._normalize_rel(f) for f in changed_files if f]
        if not changed:
            return []
        try:
            by_target = self.cas.actions_by_target()
        except Exception:
            by_target = {}
        direct: set[str] = set()
        for name, t in self.targets.items():
            hit = False
            for cf in changed:
                for pat in t.sources:
                    if pattern_matches_file(pat, cf):
                        hit = True
                        break
                if hit:
                    break
            if not hit:
                # Dynamic deps discovered in any cached record for this target
                for rec in by_target.get(name, []):
                    dyndeps = rec.get("dyndeps") or []
                    if any(self._normalize_rel(d) in changed for d in dyndeps):
                        hit = True
                        break
                    # Also check stored dyndep_digests keys
                    dd = rec.get("dyndep_digests") or {}
                    if isinstance(dd, dict) and any(self._normalize_rel(k) in changed for k in dd):
                        hit = True
                        break
            if hit:
                direct.add(name)
        if not direct:
            return []
        affected = set(direct)
        for name in direct:
            affected.update(self.graph.transitive_dependents(name))
        # Topological order restricted to affected set
        try:
            full = self.graph.subgraph(sorted(affected))
        except Exception:
            full = sorted(affected)
        return [n for n in full if n in affected]

    def build_affected(
        self,
        changed_files: list[str],
        workers: int = 1,
        keep_going: bool = False,
        push_remote: bool = False,
        profile: str | None = None,
    ) -> BuildResult:
        affected = self.plan_affected(changed_files)
        if not affected:
            return BuildResult(ok=True)
        return self.build(
            targets=affected, workers=workers, keep_going=keep_going,
            push_remote=push_remote, profile=profile,
        )

    # ---- remote sync ---------------------------------------------------------

    def sync_remote(self, direction: str = "both") -> dict[str, Any]:
        if self.remote_cache is None:
            raise ForgeError("No remote cache configured")
        if direction not in ("push", "pull", "both"):
            raise ForgeError(f"Invalid sync direction: {direction}")
        result: dict[str, Any] = {
            "direction": direction, "pushed_actions": 0, "pushed_blobs": 0,
            "pulled_actions": 0, "pulled_blobs": 0, "errors": [],
        }
        if direction in ("push", "both"):
            try:
                actions = self.cas.all_actions()
            except Exception as exc:
                result["errors"].append(f"local actions read failed: {exc}")
                actions = {}
            for key, rec in sorted(actions.items()):
                out_map = rec.get("outputs") if isinstance(rec.get("outputs"), dict) else {}
                try:
                    for dig in out_map.values():
                        data = self.cas.get_blob(dig)
                        self.remote_cache.put_blob(dig, data)
                        result["pushed_blobs"] += 1
                    # Action published only after all blobs are in place
                    self.remote_cache.put_action(key, rec)
                    result["pushed_actions"] += 1
                except Exception as exc:
                    result["errors"].append(f"push {key}: {exc}")
        if direction in ("pull", "both"):
            try:
                keys = self.remote_cache.list_action_keys()
            except Exception as exc:
                result["errors"].append(f"list remote actions failed: {exc}")
                keys = []
            pulled: dict[str, dict[str, Any]] = {}
            for key in keys:
                try:
                    rec = self.remote_cache.get_action(key)
                    if rec is None:
                        continue
                    out_map = rec.get("outputs") if isinstance(rec.get("outputs"), dict) else {}
                    if not out_map:
                        result["errors"].append(f"pull {key}: missing outputs")
                        continue
                    for dig in out_map.values():
                        data = self.remote_cache.get_blob(dig)
                        self.cas.put_blob(data)
                        result["pulled_blobs"] += 1
                    pulled[key] = rec
                    result["pulled_actions"] += 1
                except Exception as exc:
                    result["errors"].append(f"pull {key}: {exc}")
            if pulled:
                try:
                    self.cas.put_actions(pulled)
                except Exception as exc:
                    result["errors"].append(f"pull store failed: {exc}")
        return result

    # ---- lockfile -------------------------------------------------------------

    def _lockfile_entries(self, order: list[str], profile: str | None) -> dict[str, dict[str, Any]]:
        hash_cache: dict[str, str] = {}
        hash_lock = threading.Lock()
        try:
            by_target = self.cas.actions_by_target()
        except Exception:
            by_target = {}
        dep_digests: dict[str, dict[str, str]] = {}
        entries: dict[str, dict[str, Any]] = {}
        for name in order:
            eff = self._effective_target(self.targets[name], profile)
            d_digests = {d: dep_digests.get(d, {}) for d in eff.deps}
            action_key, details = compute_action_key(
                eff, self.workspace_dir, dep_output_digests=d_digests,
                hash_cache=hash_cache, hash_lock=hash_lock,
            )
            # Prefer a cached record matching the current key for outputs
            rec = None
            for r in by_target.get(name, []):
                if r.get("action_key") == action_key:
                    rec = r
                    break
            if rec is None and by_target.get(name):
                rec = by_target[name][-1]
            outputs = dict(rec.get("outputs")) if rec and isinstance(rec.get("outputs"), dict) else {}
            if outputs:
                dep_digests[name] = outputs
            entries[name] = {
                "action": eff.action,
                "action_key": action_key,
                "toolchain": eff.toolchain,
                "env": dict(eff.env),
                "params": dict(eff.params),
                "deps": list(eff.deps),
                "outputs": outputs,
                "dyndeps": list(rec.get("dyndeps", [])) if rec else [],
            }
        return entries

    def write_lockfile(self, targets: list[str] | None = None, profile: str | None = None) -> Path:
        if self.graph is None:
            raise ForgeError("No manifest loaded")
        self._resolve_profile(profile)
        order = self.graph.subgraph(targets)
        entries = self._lockfile_entries(order, profile)
        self.lockfile.write(entries, profile=profile)
        return self.lock_path

    def verify_lockfile(self, targets: list[str] | None = None, profile: str | None = None) -> dict[str, Any]:
        if self.graph is None:
            raise ForgeError("No manifest loaded")
        self._resolve_profile(profile)
        order = self.graph.subgraph(targets)
        current = self._lockfile_entries(order, profile)
        return self.lockfile.verify(current, has_blob=self.cas.has_blob)

    # ---- gc / clean / stats ------------------------------------------------------

    def gc(self) -> dict[str, int]:
        keep: set[str] = set(self._last_session_digests)
        try:
            keep.update(self.lockfile.pinned_digests())
        except Exception:
            pass
        return self.cas.gc(keep_digests=keep)

    def clean(self) -> None:
        if self.build_dir.exists():
            shutil.rmtree(self.build_dir)

    def stats(self) -> dict[str, Any]:
        # Read-only: copy counters, no state mutation
        with self._stats_lock:
            out: dict[str, Any] = dict(self._stats)
        out["cas"] = self.cas.stats()
        out["targets_loaded"] = len(self.targets)
        out["profiles"] = sorted(self.profiles.keys())
        return out
