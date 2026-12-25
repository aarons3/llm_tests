"""Action and source input hashing (content-based, O(V+E))."""

from __future__ import annotations

import glob
import hashlib
import json
from pathlib import Path
from typing import Any

from .models import Target


def resolve_sources(workspace_dir: Path, patterns: list[str]) -> list[Path]:
    """Expand source file paths / globs relative to workspace_dir (sorted, deduped)."""
    workspace_dir = Path(workspace_dir)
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
                found[rel] = p
    return [found[k] for k in sorted(found.keys())]


def _canonical_params(params: dict[str, Any]) -> str:
    return json.dumps(params, sort_keys=True, default=str, separators=(",", ":"))


def compute_action_key(
    target: Target,
    workspace_dir: Path,
    dep_output_digests: dict[str, dict[str, str]] | None = None,
    all_targets: dict[str, Target] | None = None,
) -> tuple[str, dict[str, Any]]:
    """Compute a cache key from content hashes (not mtime/size).

    Includes name, action, toolchain, env, params, outputs, source
    content hashes (by relative path), and direct dependency output
    digests. No recursive walk over the graph: dependency invalidation
    propagates via dep output digests, giving O(1) per dependency.
    """
    workspace_dir = Path(workspace_dir)
    dep_output_digests = dep_output_digests or {}
    h = hashlib.sha256()
    h.update(b"v1\x00")
    h.update(target.name.encode("utf-8")); h.update(b"\x00")
    h.update(target.action.encode("utf-8")); h.update(b"\x00")
    h.update(target.toolchain.encode("utf-8")); h.update(b"\x00")
    for k in sorted(target.env):
        h.update(k.encode("utf-8")); h.update(b"="); h.update(str(target.env[k]).encode("utf-8")); h.update(b"\x00")
    h.update(_canonical_params(dict(target.params)).encode("utf-8")); h.update(b"\x00")
    for out in sorted(target.outputs):
        h.update(out.encode("utf-8")); h.update(b"\x00")

    src_files = resolve_sources(workspace_dir, list(target.sources))
    src_hashes: dict[str, str] = {}
    for p in src_files:
        try:
            rel = str(p.relative_to(workspace_dir))
        except ValueError:
            rel = str(p)
        digest = sha256_file(p)
        src_hashes[rel] = digest
        h.update(rel.encode("utf-8")); h.update(b"\x00")
        h.update(digest.encode("utf-8")); h.update(b"\x00")

    dep_digests_norm: dict[str, dict[str, str]] = {}
    for dep in sorted(target.deps):
        digests = dep_output_digests.get(dep) or {}
        dep_digests_norm[dep] = dict(sorted(digests.items()))
        h.update(dep.encode("utf-8")); h.update(b"\x00")
        for out_rel in sorted(digests):
            h.update(out_rel.encode("utf-8")); h.update(b"\x00")
            h.update(digests[out_rel].encode("utf-8")); h.update(b"\x00")

    key = h.hexdigest()
    details: dict[str, Any] = {
        "sources": src_hashes,
        "deps": list(target.deps),
        "dep_digests": dep_digests_norm,
        "env": dict(sorted(target.env.items())),
        "toolchain": target.toolchain,
        "action": target.action,
        "params": dict(target.params),
        "outputs": list(target.outputs),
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
