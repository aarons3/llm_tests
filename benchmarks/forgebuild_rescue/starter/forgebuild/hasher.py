"""Action and source input hashing."""

from __future__ import annotations

import glob
import hashlib
import os
from pathlib import Path
from typing import Any

from .models import Target


def resolve_sources(workspace_dir: Path, patterns: list[str]) -> list[Path]:
    """Expand source file paths / globs relative to workspace_dir."""
    found: list[Path] = []
    seen: set[Path] = set()
    for pat in patterns:
        raw = str(workspace_dir / pat)
        matches = glob.glob(raw, recursive=True)
        if not matches and (workspace_dir / pat).is_file():
            matches = [raw]
        for m in matches:
            p = Path(m)
            if p.is_file() and p not in seen:
                seen.add(p)
                found.append(p)
    return found


def compute_action_key(
    target: Target,
    workspace_dir: Path,
    dep_output_digests: dict[str, dict[str, str]] | None = None,
    all_targets: dict[str, Target] | None = None,
) -> tuple[str, dict[str, Any]]:
    """Compute a cache key for `target`.

    Returns (action_key_hex, fingerprint_details).
    """
    h = hashlib.sha256()
    h.update(target.name.encode("utf-8"))
    h.update(target.action.encode("utf-8"))

    # Fingerprint source files using filesystem metadata for speed
    src_files = resolve_sources(workspace_dir, target.sources)
    src_meta: dict[str, str] = {}
    for p in src_files:
        st = os.stat(p)
        sig = f"{st.st_size}:{int(st.st_mtime)}"
        rel = str(p.relative_to(workspace_dir))
        h.update(rel.encode("utf-8"))
        h.update(sig.encode("utf-8"))
        src_meta[rel] = sig

    # Include transitive dependency graph structure
    def walk_deps(t: Target) -> None:
        for dname in t.deps:
            h.update(dname.encode("utf-8"))
            if all_targets and dname in all_targets:
                walk_deps(all_targets[dname])

    walk_deps(target)

    for out in target.outputs:
        h.update(out.encode("utf-8"))

    key = h.hexdigest()
    details = {
        "sources": src_meta,
        "deps": list(target.deps),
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
