"""Content-based source, action, and dependency fingerprinting."""

from __future__ import annotations

import glob
import hashlib
import json
from pathlib import Path
from typing import Any

from .models import Target


def _relative_name(workspace_dir: Path, path: Path) -> str:
    return path.relative_to(workspace_dir).as_posix()


def resolve_sources(workspace_dir: Path, patterns: list[str]) -> list[Path]:
    """Expand workspace-relative paths/globs in a deterministic order.

    The returned list is sorted by relative path rather than by glob implementation
    order, so adding/removing a match changes the fingerprint deterministically.
    """
    found: dict[str, Path] = {}
    for pattern in patterns:
        raw = str(workspace_dir / pattern)
        matches = glob.glob(raw, recursive=True)
        if not matches and (workspace_dir / pattern).is_file():
            matches = [raw]
        for match in matches:
            path = Path(match)
            if path.is_file():
                try:
                    rel = _relative_name(workspace_dir, path)
                except ValueError:
                    # Manifest paths are intended to be workspace-relative.  Do
                    # not silently hash files outside the workspace.
                    continue
                found[rel] = path
    return [found[name] for name in sorted(found)]


def _canonical(value: Any) -> str:
    return json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=False, default=str)


def _json_safe(value: Any) -> Any:
    """Return a stable JSON-compatible metadata representation."""
    try:
        return json.loads(json.dumps(value, ensure_ascii=False, default=str))
    except (TypeError, ValueError):
        return str(value)


def compute_action_key(
    target: Target,
    workspace_dir: Path,
    dep_output_digests: dict[str, dict[str, str]] | None = None,
    all_targets: dict[str, Target] | None = None,
    dep_action_keys: dict[str, str] | None = None,
    dynamic_deps: dict[str, str | None] | None = None,
) -> tuple[str, dict[str, Any]]:
    """Compute a hermetic action key and its comparable fingerprint details.

    Source contents and relative names are hashed, never mtimes or sizes alone.
    Dependency output digests (and, when supplied by the engine, dependency action
    keys) are included so a downstream target cannot reuse an artifact produced
    from stale upstream inputs.  ``all_targets`` is retained for API compatibility;
    there is intentionally no recursive graph walk here.
    """
    del all_targets  # The key is local and iterative; no recursive re-hashing.
    dep_output_digests = dep_output_digests or {}
    dep_action_keys = dep_action_keys or {}
    src_files = resolve_sources(workspace_dir, target.sources)
    src_meta: dict[str, str] = {}
    for path in src_files:
        src_meta[_relative_name(workspace_dir, path)] = sha256_file(path)

    dep_outputs = {
        name: dict(dep_output_digests.get(name, {}))
        for name in target.deps
    }
    dep_keys = {name: dep_action_keys.get(name, "") for name in target.deps}
    details: dict[str, Any] = {
        "action": target.action,
        "env": dict(sorted(target.env.items())),
        "toolchain": target.toolchain,
        "params": _json_safe(target.params),
        "source_patterns": list(target.sources),
        "sources": src_meta,
        "deps": list(target.deps),
        "dep_outputs": dep_outputs,
        "dep_action_keys": dep_keys,
        "outputs": list(target.outputs),
    }
    if dynamic_deps is not None:
        details["dynamic_deps"] = dict(dynamic_deps)

    payload = {
        "version": 2,
        "name": target.name,
        "action": target.action,
        "env": details["env"],
        "toolchain": target.toolchain,
        "params": details["params"],
        "source_patterns": list(target.sources),
        "sources": src_meta,
        "deps": list(target.deps),
        "dep_outputs": dep_outputs,
        "dep_action_keys": dep_keys,
        "outputs": list(target.outputs),
    }
    if dynamic_deps is not None:
        payload["dynamic_deps"] = dict(dynamic_deps)
    key = hashlib.sha256(_canonical(payload).encode("utf-8")).hexdigest()
    return key, details


def sha256_bytes(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        while True:
            chunk = handle.read(65536)
            if not chunk:
                break
            digest.update(chunk)
    return digest.hexdigest()
