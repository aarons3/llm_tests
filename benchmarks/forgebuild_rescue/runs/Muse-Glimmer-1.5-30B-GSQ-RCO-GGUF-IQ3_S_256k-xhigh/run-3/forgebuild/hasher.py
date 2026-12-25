"""Action and source input hashing."""

from __future__ import annotations

import fnmatch
import glob
import hashlib
import json
import threading
from pathlib import Path
from typing import Any

from .models import Target


def resolve_sources(workspace_dir: Path, patterns: list[str]) -> list[Path]:
    """Expand source file paths / globs relative to workspace_dir.

    Results are deduplicated and sorted by workspace-relative path for
    determinism.
    """
    found: dict[str, Path] = {}
    for pat in patterns:
        raw = str(workspace_dir / pat)
        matches = glob.glob(raw, recursive=True)
        if not matches and (workspace_dir / pat).is_file():
            matches = [raw]
        for m in matches:
            p = Path(m)
            if p.is_file():
                try:
                    rel = str(p.relative_to(workspace_dir))
                except ValueError:
                    rel = str(p)
                # Normalize separators for stable identity
                rel_norm = rel.replace("\\", "/")
                if rel_norm not in found:
                    found[rel_norm] = p
    return [found[k] for k in sorted(found)]


def _file_hash_cached(path: Path, cache: dict[str, str] | None, lock: threading.Lock | None) -> str:
    if cache is None:
        return sha256_file(path)
    key = str(path)
    if lock is not None:
        with lock:
            if key in cache:
                return cache[key]
    digest = sha256_file(path)
    if lock is not None:
        with lock:
            cache[key] = digest
    else:
        cache[key] = digest
    return digest


def compute_action_key(
    target: Target,
    workspace_dir: Path,
    dep_output_digests: dict[str, dict[str, str]] | None = None,
    all_targets: dict[str, Target] | None = None,
    hash_cache: dict[str, str] | None = None,
    hash_lock: threading.Lock | None = None,
) -> tuple[str, dict[str, Any]]:
    """Compute a cache key for `target`.

    Content-based (SHA-256 of file bytes, never mtime/size) and includes
    name, action, toolchain, env, params, outputs, source patterns,
    per-source content hashes, and the *actual* output digests of direct
    dependencies (transitive invalidation propagates through those
    digests, O(V+E) overall -- no recursive dep walking).

    Returns (action_key_hex, fingerprint_details).
    """
    h = hashlib.sha256()
    h.update(b"v2\0")
    h.update(target.name.encode("utf-8"))
    h.update(b"\0")
    h.update(target.action.encode("utf-8"))
    h.update(b"\0")
    h.update(target.toolchain.encode("utf-8"))
    h.update(b"\0")
    # env (sorted)
    for k in sorted(target.env):
        h.update(k.encode("utf-8"))
        h.update(b"=")
        h.update(str(target.env[k]).encode("utf-8"))
        h.update(b"\0")
    # params canonical JSON
    h.update(json.dumps(target.params, sort_keys=True, default=str).encode("utf-8"))
    h.update(b"\0")
    # outputs in declared order
    for out in target.outputs:
        h.update(out.encode("utf-8"))
        h.update(b"\0")
    # source patterns (so renaming pattern / glob change invalidates)
    for pat in list(target.sources):
        h.update(str(pat).encode("utf-8"))
        h.update(b"\0")

    src_files = resolve_sources(workspace_dir, list(target.sources))
    src_meta: dict[str, str] = {}
    for p in src_files:
        try:
            rel = str(p.relative_to(workspace_dir)).replace("\\", "/")
        except ValueError:
            rel = str(p).replace("\\", "/")
        digest = _file_hash_cached(p, hash_cache, hash_lock)
        src_meta[rel] = digest
        h.update(rel.encode("utf-8"))
        h.update(b"\0")
        h.update(digest.encode("utf-8"))
        h.update(b"\0")

    # Direct dependency names + their actual output digests
    dep_digests: dict[str, dict[str, str]] = {}
    for dname in sorted(target.deps):
        h.update(dname.encode("utf-8"))
        h.update(b"\0")
        digests = (dep_output_digests or {}).get(dname, {})
        # Deterministic sorted output digests
        for rel in sorted(digests):
            h.update(rel.encode("utf-8"))
            h.update(b"=")
            h.update(str(digests[rel]).encode("utf-8"))
            h.update(b"\0")
        dep_digests[dname] = dict(digests)

    key = h.hexdigest()
    details: dict[str, Any] = {
        "name": target.name,
        "action": target.action,
        "toolchain": target.toolchain,
        "env": dict(target.env),
        "params": dict(target.params),
        "outputs": list(target.outputs),
        "sources": src_meta,
        "source_patterns": list(target.sources),
        "deps": list(target.deps),
        "dep_digests": dep_digests,
    }
    return key, details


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


def pattern_matches_file(pattern: str, rel_path: str) -> bool:
    """Does a source pattern (exact path or glob) match rel_path?"""
    pat = str(pattern).replace("\\", "/")
    rel = str(rel_path).replace("\\", "/")
    if pat == rel:
        return True
    if any(c in pat for c in "*?["):
        return fnmatch.fnmatch(rel, pat)
    return False
