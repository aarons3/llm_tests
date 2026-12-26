"""Deterministic content hashing for sources and action cache keys."""

from __future__ import annotations

import glob
import hashlib
import json
from pathlib import Path, PureWindowsPath
from typing import Any

from .models import Target


def _relative_name(workspace_dir: Path, path: Path) -> str:
    return path.relative_to(workspace_dir).as_posix()


def resolve_sources(workspace_dir: Path, patterns: list[str]) -> list[Path]:
    """Expand source paths/globs in declaration order, deterministically.

    Files are hashed by content elsewhere; sorting each glob's matches also makes
    the order independent of filesystem enumeration order.
    """
    workspace_dir = Path(workspace_dir).resolve()
    found: list[Path] = []
    seen: set[Path] = set()
    for pattern in patterns:
        normalized_pattern = str(pattern).replace("\\", "/")
        pattern_path = Path(normalized_pattern)
        if (
            pattern_path.is_absolute()
            or PureWindowsPath(str(pattern)).is_absolute()
            or ".." in pattern_path.parts
            or ".." in PureWindowsPath(str(pattern)).parts
        ):
            raise ValueError(f"Unsafe source path/pattern: {pattern!r}")
        raw_pattern = str(workspace_dir / normalized_pattern)
        matches = glob.glob(raw_pattern, recursive=True)
        ordered = sorted(matches, key=lambda m: _relative_name(workspace_dir, Path(m)))
        if not ordered and (workspace_dir / normalized_pattern).is_file():
            ordered = [str(workspace_dir / normalized_pattern)]
        for match in ordered:
            path = Path(match)
            try:
                path.resolve().relative_to(workspace_dir)
            except ValueError as exc:
                raise ValueError(f"Source escapes workspace: {match}") from exc
            if path.is_file() and path not in seen:
                seen.add(path)
                found.append(path)
    return found


def _json_value(value: Any) -> str:
    return json.dumps(value, sort_keys=True, separators=(",", ":"), default=str)


def compute_action_key(
    target: Target,
    workspace_dir: Path,
    dep_output_digests: dict[str, dict[str, str]] | None = None,
    all_targets: dict[str, Target] | None = None,
    profile: str | None = None,
) -> tuple[str, dict[str, Any]]:
    """Return a content-based action key and its human-readable fingerprint.

    ``all_targets`` is retained for API compatibility.  Dependency *outputs*,
    rather than a recursive walk of the manifest, are the dependency input to the
    key.  This both avoids recursion on deep graphs and ensures that a changed
    upstream artifact invalidates its consumers.
    """
    del all_targets  # The key is intentionally a function of direct inputs only.
    workspace_dir = Path(workspace_dir).resolve()
    src_files = resolve_sources(workspace_dir, target.sources)
    source_digests: dict[str, str] = {}
    source_files: list[str] = []
    for path in src_files:
        rel = _relative_name(workspace_dir, path)
        source_files.append(rel)
        source_digests[rel] = sha256_file(path)

    dep_outputs = dep_output_digests or {}
    details: dict[str, Any] = {
        "name": target.name,
        "action": target.action,
        "sources": source_digests,
        "source_files": source_files,
        "source_patterns": list(target.sources),
        "deps": list(target.deps),
        "dep_outputs": {name: dict(dep_outputs.get(name, {})) for name in target.deps},
        "outputs": list(target.outputs),
        "env": dict(target.env),
        "toolchain": target.toolchain,
        "params": target.params,
        "profile": profile,
    }
    # A single canonical payload avoids ambiguous concatenations.  Source digests
    # are already in the payload, so large files are never loaded into memory.
    h = hashlib.sha256()
    h.update(_json_value(details).encode("utf-8"))
    return h.hexdigest(), details


def sha256_bytes(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with Path(path).open("rb") as handle:
        while True:
            chunk = handle.read(65536)
            if not chunk:
                break
            h.update(chunk)
    return h.hexdigest()
