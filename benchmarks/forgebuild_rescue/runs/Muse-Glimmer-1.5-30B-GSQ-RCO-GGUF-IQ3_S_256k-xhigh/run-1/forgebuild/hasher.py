"""Action and source input hashing.

Content-addressed: hashes file *contents* (not size/mtime), relative
paths, env/toolchain/action/params/outputs, source patterns and
direct dependency output digests. No recursive dep walking.
"""

from __future__ import annotations

import glob
import hashlib
import json
import os
from pathlib import Path
from typing import Any

from .models import Target


def _rel_posix(p: Path, workspace_dir: Path) -> str:
    try:
        return str(Path(os.path.relpath(p, workspace_dir)).as_posix())
    except Exception:
        return p.as_posix()


def _resolve_one(workspace_dir: Path, pat: str) -> list[Path]:
    raw = str(workspace_dir / pat)
    matches = glob.glob(raw, recursive=True)
    if not matches and (workspace_dir / pat).is_file():
        matches = [raw]
    out: list[Path] = []
    for m in matches:
        p = Path(m)
        if p.is_file():
            out.append(p)
    return out


def resolve_sources(workspace_dir: Path, patterns: list[str]) -> list[Path]:
    """Expand source file paths / globs relative to workspace_dir.

    Deterministic: sorted by workspace-relative posix path, deduplicated.
    """
    found: list[Path] = []
    seen: set[str] = set()
    for pat in patterns:
        for p in _resolve_one(workspace_dir, pat):
            key = _rel_posix(p, workspace_dir)
            if key not in seen:
                seen.add(key)
                found.append(p)
    found.sort(key=lambda p: _rel_posix(p, workspace_dir))
    return found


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


def _hash_file_or_missing(p: Path) -> str:
    try:
        return sha256_file(p)
    except OSError:
        return "missing"


def compute_action_key(
    target: Target,
    workspace_dir: Path,
    dep_output_digests: dict[str, dict[str, str]] | None = None,
    all_targets: dict[str, Target] | None = None,
    dynamic_dep_hashes: dict[str, str] | None = None,
) -> tuple[str, dict[str, Any]]:
    """Compute a cache key for `target`.

    Returns (action_key_hex, fingerprint_details).
    `all_targets` is retained for backward compatibility but is *not*
    walked recursively: transitive invalidation flows through
    `dep_output_digests` (direct deps' digests), which themselves
    encode their inputs.
    """
    dep_output_digests = dep_output_digests or {}
    h = hashlib.sha256()

    def upd_str(s: str) -> None:
        h.update(s.encode("utf-8"))
        h.update(b"\x00")

    upd_str("v2")
    upd_str(target.name)
    upd_str(target.action)
    upd_str(target.toolchain)

    # env sorted
    for k in sorted(target.env):
        upd_str(f"env:{k}={target.env[k]}")

    # params canonical JSON
    try:
        params_json = json.dumps(target.params, sort_keys=True, default=str)
    except Exception:
        params_json = str(target.params)
    upd_str(f"params:{params_json}")

    # outputs in declared order
    for out in target.outputs:
        upd_str(f"output:{out}")

    # source patterns in declared order (rename / pattern change matters)
    for pat in target.sources:
        upd_str(f"pattern:{pat}")

    # resolved sources: rel path + content hash, sorted
    src_hashes: dict[str, str] = {}
    missing_patterns: list[str] = []
    for pat in target.sources:
        resolved = _resolve_one(workspace_dir, pat)
        if not resolved:
            missing_patterns.append(pat)
            upd_str(f"missing-pattern:{pat}")
    src_files = resolve_sources(workspace_dir, target.sources)
    for p in src_files:
        rel = _rel_posix(p, workspace_dir)
        digest = _hash_file_or_missing(p)
        src_hashes[rel] = digest
        upd_str(f"source:{rel}:{digest}")

    # deps: name + their output digests (sorted)
    dep_digests_detail: dict[str, dict[str, str]] = {}
    for dep in target.deps:
        upd_str(f"dep:{dep}")
        dmap = dep_output_digests.get(dep)
        if dmap:
            dep_digests_detail[dep] = dict(sorted(dmap.items()))
            for rel in sorted(dmap):
                upd_str(f"dep-digest:{dep}:{rel}={dmap[rel]}")
        else:
            dep_digests_detail[dep] = {}

    # dynamic deps (previous build's discovered deps, when known)
    dyn_detail: dict[str, str] = {}
    if dynamic_dep_hashes:
        for rel in sorted(dynamic_dep_hashes):
            dyn_detail[rel] = dynamic_dep_hashes[rel]
            upd_str(f"dyndep:{rel}:{dynamic_dep_hashes[rel]}")

    key = h.hexdigest()
    details: dict[str, Any] = {
        "name": target.name,
        "action": target.action,
        "toolchain": target.toolchain,
        "env": dict(target.env),
        "params": dict(target.params),
        "outputs": list(target.outputs),
        "sources": src_hashes,
        "source_patterns": list(target.sources),
        "missing_patterns": missing_patterns,
        "deps": list(target.deps),
        "dep_digests": dep_digests_detail,
        "dynamic_dep_hashes": dyn_detail,
    }
    return key, details
