"""Action and source input hashing.

Content-based (SHA-256 of file bytes), not metadata-based, so same-second /
same-length edits invalidate correctly.  Only *direct* dependency output
digests are folded in, giving O(V+E) overall instead of a recursive
transitive walk per target.
"""
from __future__ import annotations

import glob
import hashlib
import json
from pathlib import Path
from typing import Any

from .models import Target

_GLOB_META = "*?["


def resolve_sources(workspace_dir: Path, patterns: list[str]) -> list[Path]:
    """Expand source file paths / globs relative to workspace_dir (sorted)."""
    found: list[Path] = []
    seen: set[str] = set()
    for pat in patterns:
        raw = str(workspace_dir / pat)
        matches = sorted(glob.glob(raw, recursive=True))
        if not matches and (workspace_dir / pat).is_file():
            matches = [raw]
        for m in matches:
            p = Path(m)
            if p.is_file():
                key = str(p.resolve()) if _is_safe(p) else str(p)
                # Use absolute string for dedup; keep first occurrence.
                if str(p) not in seen:
                    seen.add(str(p))
                    found.append(p)
    found.sort(key=lambda p: _rel_sort_key(workspace_dir, p))
    return found


def _is_safe(p: Path) -> bool:
    try:
        return True
    except Exception:
        return False


def _rel_sort_key(workspace_dir: Path, p: Path) -> str:
    try:
        return str(p.relative_to(workspace_dir)).replace("\\", "/")
    except Exception:
        return str(p)


def _rel_posix(workspace_dir: Path, p: Path) -> str:
    try:
        return str(p.relative_to(workspace_dir)).replace("\\", "/")
    except Exception:
        return str(p)


def _is_glob(pat: str) -> bool:
    return any(c in pat for c in _GLOB_META)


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


def _canonical_json(obj: Any) -> str:
    return json.dumps(obj, sort_keys=True, default=str)


def compute_action_key(
    target: Target,
    workspace_dir: Path,
    dep_output_digests: dict[str, dict[str, str]] | None = None,
    all_targets: dict[str, Target] | None = None,
) -> tuple[str, dict[str, Any]]:
    """Compute a cache key for `target`. Returns (key, fingerprint_details).

    Includes: name, action, env, toolchain, params, outputs, content hashes
    of resolved sources (sorted), missing literal sources, and direct dep
    output digests.  `all_targets` is accepted for backwards compatibility
    but no longer triggers a transitive recursive walk.
    """
    dep_output_digests = dep_output_digests or {}
    h = hashlib.sha256()
    def upd(b: bytes) -> None:
        h.update(b); h.update(b"\x00")

    upd(target.name.encode())
    upd(target.action.encode())
    upd(target.toolchain.encode())
    upd(_canonical_json(dict(sorted(target.env.items()))).encode())
    upd(_canonical_json(target.params).encode())
    upd(_canonical_json(list(target.outputs)).encode())

    # Sources: content hash, sorted by relative path.
    src_meta: dict[str, str] = {}
    missing: list[str] = []
    # Track which literal patterns were missing.
    for pat in target.sources:
        if not _is_glob(pat) and not (workspace_dir / pat).is_file():
            missing.append(pat.replace("\\", "/"))
    src_files = resolve_sources(workspace_dir, target.sources)
    for p in src_files:
        rel = _rel_posix(workspace_dir, p)
        try:
            digest = sha256_file(p)
        except OSError:
            digest = "MISSING"
            missing.append(rel)
        src_meta[rel] = digest
        upd(rel.encode()); upd(digest.encode())
    for m in sorted(set(missing)):
        upd(f"MISSING:{m}".encode())

    # Direct deps only.
    dep_meta: dict[str, dict[str, str]] = {}
    for dname in sorted(target.deps):
        digs = dep_output_digests.get(dname) or {}
        dep_meta[dname] = dict(sorted(digs.items()))
        upd(dname.encode())
        upd(_canonical_json(dep_meta[dname] or {"__missing__": True}).encode())

    details: dict[str, Any] = {
        "sources": src_meta,
        "deps": list(target.deps),
        "dep_digests": dep_meta,
        "env": dict(sorted(target.env.items())),
        "toolchain": target.toolchain,
        "action": target.action,
        "params": dict(target.params),
        "outputs": list(target.outputs),
        "missing_sources": sorted(set(missing)),
    }
    return h.hexdigest(), details
