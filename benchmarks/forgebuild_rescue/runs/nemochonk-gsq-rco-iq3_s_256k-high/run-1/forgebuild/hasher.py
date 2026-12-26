"""Content-based source, action, and dependency fingerprints."""

from __future__ import annotations

import fnmatch
import glob
import hashlib
import json
from pathlib import Path
from typing import Any, Iterable

from .models import Target


def _normal_rel(path: str) -> str:
    norm = str(path).replace("\\", "/")
    while norm.startswith("./"):
        norm = norm[2:]
    return norm


def _relative_name(workspace_dir: Path, path: Path) -> str:
    try:
        return path.resolve().relative_to(workspace_dir.resolve()).as_posix()
    except ValueError:
        # Source paths are expected to be workspace-relative.  Keeping an
        # absolute fallback makes the error deterministic for unusual callers.
        return path.as_posix()


def resolve_sources(workspace_dir: Path, patterns: list[str]) -> list[Path]:
    """Expand source paths/globs deterministically, relative to the workspace."""
    found: list[Path] = []
    seen: set[Path] = set()
    for pat in patterns:
        raw = str(workspace_dir / pat)
        matches = glob.glob(raw, recursive=True)
        if not matches and (workspace_dir / pat).is_file():
            matches = [raw]
        for match in sorted(matches):
            p = Path(match)
            if p.is_file() and p not in seen:
                seen.add(p)
                found.append(p)
    return sorted(found, key=lambda p: _relative_name(workspace_dir, p))


def sha256_bytes(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as fh:
        while True:
            chunk = fh.read(65536)
            if not chunk:
                break
            h.update(chunk)
    return h.hexdigest()


def _json_default(value: Any) -> Any:
    if isinstance(value, Path):
        return value.as_posix()
    if isinstance(value, (set, frozenset)):
        return sorted(value)
    return str(value)


def canonical_json(value: Any) -> str:
    return json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=False, default=_json_default)


def _json_value(value: Any) -> Any:
    return json.loads(canonical_json(value))


def source_fingerprint(target: Target, workspace_dir: Path) -> dict[str, Any]:
    """Hash every matched source's relative name and bytes, never timestamps."""
    files: list[dict[str, str]] = []
    for path in resolve_sources(workspace_dir, target.sources):
        files.append({"path": _relative_name(workspace_dir, path), "sha256": sha256_file(path)})
    return {"patterns": list(target.sources), "files": files}


def make_fingerprint(
    target: Target,
    workspace_dir: Path,
    dep_output_digests: dict[str, dict[str, str]] | None = None,
    profile: str | None = None,
) -> dict[str, Any]:
    """Return the complete deterministic input to an action cache key."""
    deps = dep_output_digests or {}
    return {
        "target": target.name,
        "action": target.action,
        "toolchain": target.toolchain,
        "env": dict(sorted(target.env.items())),
        "params": _json_value(target.params),
        "outputs": list(target.outputs),
        "sources": source_fingerprint(target, workspace_dir),
        "deps": [
            {"name": name, "outputs": dict(sorted(deps.get(name, {}).items()))}
            for name in target.deps
        ],
        # A profile is part of the key even when two profiles happen to have
        # identical effective settings.  This makes cross-profile isolation
        # explicit and avoids relying on accidental equality of outputs.
        "profile": profile or "",
    }


def fingerprint_key(fingerprint: dict[str, Any]) -> str:
    return hashlib.sha256(canonical_json(fingerprint).encode("utf-8")).hexdigest()


def compute_action_key(
    target: Target,
    workspace_dir: Path,
    dep_output_digests: dict[str, dict[str, str]] | None = None,
    all_targets: dict[str, Target] | None = None,
    profile: str | None = None,
) -> tuple[str, dict[str, Any]]:
    """Compute a cache key and its structured fingerprint details.

    ``all_targets`` remains accepted for backwards compatibility.  Dependency
    contents are represented by their actual output digests, so recursively
    re-walking (and re-hashing) the whole DAG is unnecessary.
    """
    del all_targets
    fingerprint = make_fingerprint(target, workspace_dir, dep_output_digests, profile)
    return fingerprint_key(fingerprint), fingerprint


def dynamic_dep_digests(workspace_dir: Path, paths: Iterable[str]) -> dict[str, str | None]:
    """Hash discovered files; ``None`` represents a deliberately missing file."""
    result: dict[str, str | None] = {}
    for rel in sorted(set(paths)):
        path = workspace_dir / Path(rel)
        result[rel] = sha256_file(path) if path.is_file() else None
    return result


def dynamic_deps_match(workspace_dir: Path, record: dict[str, Any]) -> tuple[bool, dict[str, Any]]:
    """Check persisted dynamic dependencies against current workspace bytes."""
    paths = record.get("dynamic_deps") or []
    if not isinstance(paths, list):
        return False, {"error": "invalid dynamic dependency metadata"}
    old = record.get("dynamic_dep_digests")
    if not isinstance(old, dict):
        # Records from older versions did not persist enough information to
        # validate dynamic inputs safely.
        return False, {"error": "dynamic dependency hashes missing"}
    current = dynamic_dep_digests(workspace_dir, paths)
    if current != old:
        changed = sorted(k for k in set(current) | set(old) if current.get(k) != old.get(k))
        return False, {"changed": changed, "current": current, "previous": old}
    return True, {"files": current}


def _match_segments(pattern: list[str], path: list[str]) -> bool:
    """Match glob segments, giving ``**`` its usual zero-or-more meaning."""
    # Dynamic programming avoids recursion on deeply nested paths.
    reachable = {0}
    for pat in pattern:
        next_reachable: set[int] = set()
        for i in reachable:
            if pat == "**":
                next_reachable.update(range(i, len(path) + 1))
            elif i < len(path) and fnmatch.fnmatch(path[i], pat):
                next_reachable.add(i + 1)
        reachable = next_reachable
        if not reachable:
            return False
    return len(path) in reachable


def path_matches_patterns(rel_path: str, patterns: Iterable[str]) -> bool:
    """Return whether a workspace-relative path matches a source pattern."""
    rel = _normal_rel(rel_path).strip("/")
    path_parts = rel.split("/") if rel else []
    for pattern in patterns:
        pat = _normal_rel(str(pattern)).strip("/")
        if _match_segments(pat.split("/") if pat else [""], path_parts):
            return True
    return False
