"""Action and source input hashing.

Keys are content-based: source file *contents* (not size/mtime), effective
env, toolchain, action, params, declared outputs, dependency output digests
and previously discovered dynamic dependencies.  No recursive traversal of
the dependency graph is performed -- dependency output digests already
encode the transitive state, so key computation is O(sources + deps).
"""

from __future__ import annotations

import glob
import hashlib
import json
from pathlib import Path
from typing import Any

from .models import Target

_MISSING = "MISSING"


def resolve_sources(workspace_dir: Path, patterns: list[str]) -> list[Path]:
    """Expand source file paths / globs relative to workspace_dir (sorted)."""
    workspace_dir = Path(workspace_dir)
    found: list[Path] = []
    seen: set[Path] = set()
    for pat in patterns:
        raw = str(workspace_dir / pat)
        matches = glob.glob(raw, recursive=True)
        if not matches and (workspace_dir / pat).is_file():
            matches = [raw]
        for m in sorted(matches):
            p = Path(m)
            try:
                if p.is_file() and p.resolve() not in seen:
                    seen.add(p.resolve())
                    found.append(p)
            except OSError:
                continue
    found.sort(key=lambda p: _rel_key(workspace_dir, p))
    return found


def _rel_key(workspace_dir: Path, p: Path) -> str:
    try:
        return str(p.relative_to(workspace_dir)).replace("\\", "/")
    except ValueError:
        return str(p).replace("\\", "/")


def hash_file_content(path: Path) -> str:
    return sha256_file(path)


def compute_action_key(
    target: Target,
    workspace_dir: Path,
    dep_output_digests: dict[str, dict[str, str]] | None = None,
    all_targets: dict[str, Target] | None = None,
    dynamic_dep_hashes: dict[str, str] | None = None,
) -> tuple[str, dict[str, Any]]:
    """Compute a cache key for `target`. Returns (hex, fingerprint details).

    `all_targets` is accepted for backwards compatibility but deliberately
    unused: transitive state is captured by `dep_output_digests`.
    """
    workspace_dir = Path(workspace_dir)
    h = hashlib.sha256()
    h.update(target.name.encode("utf-8"))
    h.update(b"\x00")
    h.update(target.action.encode("utf-8"))
    h.update(b"\x00")
    h.update(target.toolchain.encode("utf-8"))
    h.update(b"\x00")
    # Canonical env / params (order-independent).
    h.update(json.dumps(dict(sorted(target.env.items())), sort_keys=True).encode("utf-8"))
    h.update(b"\x00")
    h.update(json.dumps(target.params, sort_keys=True, default=str).encode("utf-8"))
    h.update(b"\x00")
    for out in sorted(target.outputs):
        h.update(out.encode("utf-8"))
        h.update(b"\x00")

    src_files = resolve_sources(workspace_dir, list(target.sources))
    src_hashes: dict[str, str] = {}
    for p in src_files:
        rel = _rel_key(workspace_dir, p)
        try:
            digest = sha256_file(p)
        except OSError:
            digest = _MISSING
        src_hashes[rel] = digest
        h.update(rel.encode("utf-8"))
        h.update(b"\x00")
        h.update(digest.encode("utf-8"))
        h.update(b"\x00")

    dep_digests: dict[str, dict[str, str]] = {}
    if dep_output_digests:
        for dep in sorted(dep_output_digests):
            inner = dict(sorted(dep_output_digests[dep].items()))
            dep_digests[dep] = inner
            h.update(dep.encode("utf-8"))
            h.update(b"\x00")
            for rel in sorted(inner):
                h.update(rel.encode("utf-8"))
                h.update(b"\x00")
                h.update(inner[rel].encode("utf-8"))
                h.update(b"\x00")

    dyn_hashes: dict[str, str] = {}
    if dynamic_dep_hashes:
        for rel in sorted(dynamic_dep_hashes):
            dyn_hashes[rel] = dynamic_dep_hashes[rel]
            h.update("dyn:".encode("utf-8") + rel.encode("utf-8"))
            h.update(b"\x00")
            h.update(dynamic_dep_hashes[rel].encode("utf-8"))
            h.update(b"\x00")

    details: dict[str, Any] = {
        "target": target.name,
        "action": target.action,
        "toolchain": target.toolchain,
        "env": dict(sorted(target.env.items())),
        "params": target.params,
        "outputs": list(target.outputs),
        "sources": src_hashes,
        "deps": list(target.deps),
        "dep_digests": dep_digests,
        "dynamic_deps": dyn_hashes,
    }
    return h.hexdigest(), details


def sha256_bytes(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with Path(path).open("rb") as fh:
        while True:
            chunk = fh.read(65536)
            if not chunk:
                break
            h.update(chunk)
    return h.hexdigest()
