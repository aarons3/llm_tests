"""Action fingerprinting and content hashing.

Ticket #1 fixes: action keys are now based on *content* digests (SHA-256) of
source files plus every field that can influence the action (env, toolchain,
params, declared outputs) and the digest of each direct dependency's outputs
(which yields transitive invalidation without recursive re-hashing).

Ticket #4 fixes: a small stat-based digest cache keeps warm rebuilds at
O(bytes-changed) instead of O(all bytes), and there is no recursion.
"""

from __future__ import annotations

import glob
import hashlib
import json
import os
from pathlib import Path
from typing import Any

from .models import Target


def resolve_sources(workspace_dir: Path, patterns: list[str]) -> list[Path]:
    """Expand source file paths / globs relative to workspace_dir (deterministic order)."""
    workspace_dir = Path(workspace_dir)
    found: set[Path] = set()
    for pat in patterns:
        raw = str(workspace_dir / str(pat).replace("\\", "/"))
        matches = glob.glob(raw, recursive=True)
        if not matches and (workspace_dir / str(pat).replace("\\", "/")).is_file():
            matches = [raw]
        for m in matches:
            p = Path(m)
            try:
                if p.is_file():
                    found.add(p.resolve())
            except OSError:
                continue
    # Deterministic ordering across platforms/filesystems.
    return sorted(found, key=lambda p: str(p))


def to_rel_key(path: Path, workspace_dir: Path) -> str:
    """Normalized workspace-relative path key (always forward slashes)."""
    try:
        rel = Path(path).resolve().relative_to(Path(workspace_dir).resolve())
    except ValueError:
        rel = Path(path)
    return rel.as_posix()


class DigestCache:
    """Cache of file content digests invalidated by (size, mtime_ns, ctime_ns).

    Same-second / same-length edits change ``st_mtime_ns`` with nanosecond (or
    100ns on Windows) resolution, so content is re-hashed whenever any byte of
    the stat signature changes. Writing a file always bumps ``st_ctime_ns``
    (which cannot be forged via utime), so output tampering that preserves
    size and mtime is still detected. Unchanged files only pay for a ``stat()``.
    """

    def __init__(self) -> None:
        self._cache: dict[str, tuple[int, int, int, str]] = {}

    def file_digest(self, path: Path) -> str | None:
        key = str(Path(path))
        try:
            st = os.stat(path)
        except OSError:
            self._cache.pop(key, None)
            return None
        entry = self._cache.get(key)
        if (
            entry is not None
            and entry[0] == st.st_size
            and entry[1] == st.st_mtime_ns
            and entry[2] == st.st_ctime_ns
        ):
            return entry[3]
        digest = sha256_file(Path(path))
        self._cache[key] = (st.st_size, st.st_mtime_ns, st.st_ctime_ns, digest)
        return digest

    def peek(self, path: Path) -> str | None:
        """Cached digest without touching the filesystem (may be stale)."""
        entry = self._cache.get(str(Path(path)))
        return entry[3] if entry else None

    def remember_digest(self, path: Path, digest: str) -> None:
        """Seed the cache with a known digest for the file's current stat."""
        try:
            st = os.stat(path)
        except OSError:
            return
        self._cache[str(path)] = (st.st_size, st.st_mtime_ns, st.st_ctime_ns, digest)

    def forget(self, path: Path) -> None:
        self._cache.pop(str(Path(path)), None)


def _canonical(obj: Any) -> str:
    return json.dumps(obj, sort_keys=True, separators=(",", ":"), default=str)


def compute_fingerprint(
    target: Target,
    workspace_dir: Path,
    dep_output_digests: dict[str, dict[str, str]] | None = None,
    hasher: DigestCache | None = None,
) -> dict[str, Any]:
    """Content-addressed fingerprint of everything that affects a target's action."""
    hasher = hasher or DigestCache()
    dep_map = dep_output_digests or {}
    sources: dict[str, str] = {}
    for p in resolve_sources(workspace_dir, list(target.sources)):
        rel = to_rel_key(p, workspace_dir)
        sources[rel] = hasher.file_digest(p) or "<missing>"
    return {
        "action": target.action,
        "toolchain": target.toolchain,
        "params": target.params,
        "env": target.env,
        "outputs": sorted(target.outputs),
        "sources": sources,
        "deps": {d: dict(dep_map.get(d, {})) for d in sorted(target.deps)},
    }


def compute_action_key(
    target: Target,
    workspace_dir: Path,
    dep_output_digests: dict[str, dict[str, str]] | None = None,
    all_targets: dict[str, Target] | None = None,
    hasher: DigestCache | None = None,
) -> tuple[str, dict[str, Any]]:
    """Compute a cache key for `target`.

    Returns (action_key_hex, fingerprint_details).

    The key covers: action name, toolchain, params, env, declared outputs,
    the *content digest* of every resolved source, and the output digests of
    every direct dependency. Because a dependency's output digest changes
    whenever its own inputs change, invalidation propagates transitively while
    each target is hashed exactly once per build (O(V+E) overall).
    """
    fp = compute_fingerprint(target, workspace_dir, dep_output_digests, hasher)
    h = hashlib.sha256()
    h.update(b"forgebuild/v2:")
    h.update(target.name.encode("utf-8"))
    h.update(_canonical(fp).encode("utf-8"))
    return h.hexdigest(), fp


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
