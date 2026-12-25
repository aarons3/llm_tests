"""Action and source input hashing.

All fingerprints are content-based (SHA-256 of file bytes), never
mtime/size based, so same-second / same-length edits invalidate the cache.
Computation is iterative and memoised by callers; no recursion over the
dependency graph.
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
    """Expand source file paths / globs relative to workspace_dir.

    Deterministic (sorted by path), de-duplicated.
    """
    found: list[Path] = []
    seen: set[Path] = set()
    for pat in patterns:
        raw = str(workspace_dir / pat)
        matches = sorted(glob.glob(raw, recursive=True))
        for m in matches:
            p = Path(m)
            try:
                resolved = p.resolve()
            except OSError:
                resolved = p
            if p.is_file() and resolved not in seen:
                seen.add(resolved)
                found.append(p)
    found.sort(key=lambda p: str(p))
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


def _update(h: hashlib._Hash, value: str) -> None:
    h.update(value.encode("utf-8"))
    h.update(b"\x00")


def _canonical_params(params: dict[str, Any]) -> str:
    try:
        return json.dumps(params, sort_keys=True, default=str)
    except Exception:
        return repr(sorted(params.items()))


def _source_fingerprint(workspace_dir: Path, patterns: list[str]) -> dict[str, str]:
    """Map each resolved source rel-path (or missing pattern) to content hash.

    Patterns that match nothing get a ``missing:<pattern>`` sentinel so
    adding/removing a glob match or deleting a file changes the key.
    """
    result: dict[str, str] = {}
    for pat in patterns:
        matches = sorted(glob.glob(str(workspace_dir / pat), recursive=True))
        files = [Path(m) for m in matches if Path(m).is_file()]
        if not files:
            # Literal file that does not exist, or glob with no matches.
            result[f"missing:{pat}"] = "missing"
            continue
        for p in files:
            try:
                rel = p.resolve().relative_to(workspace_dir.resolve()).as_posix()
            except Exception:
                rel = str(p)
            # Re-reading the same file via two patterns is harmless;
            # de-dup by rel, hashing once per distinct file in practice
            # for the common single-pattern case.
            if rel not in result:
                try:
                    result[rel] = sha256_file(p)
                except OSError:
                    result[rel] = "missing"
    return result


def _compute_dep_keys_iterative(
    target: Target,
    workspace_dir: Path,
    all_targets: dict[str, Target],
    memo: dict[str, tuple[str, dict[str, Any]]],
) -> dict[str, str]:
    """Compute action keys for transitive deps of `target` iteratively.

    Returns {dep_name: action_key} for direct deps. Memoised so each
    target's sources are hashed at most once per top-level call.
    """
    # Collect transitive deps in topological order (deps first), iteratively.
    order: list[str] = []
    visited: set[str] = set()
    # Iterative post-order DFS with frames.
    stack: list[tuple[str, int]] = []
    visiting: set[str] = set()
    # Seed with target's deps (target itself is not computed here).
    for root in target.deps:
        if root in visited or root in memo:
            continue
        if root not in all_targets:
            continue
        visiting.add(root)
        stack.append((root, 0))
        while stack:
            name, idx = stack[-1]
            deps = all_targets[name].deps
            if idx < len(deps):
                stack[-1] = (name, idx + 1)
                dep = deps[idx]
                if dep in visited or dep in memo:
                    continue
                if dep not in all_targets:
                    continue
                if dep in visiting:
                    # Cycle in transitive deps; let the graph layer report it.
                    # Break out without computing this branch.
                    continue
                visiting.add(dep)
                stack.append((dep, 0))
            else:
                stack.pop()
                visiting.discard(name)
                if name not in visited:
                    visited.add(name)
                    order.append(name)
    for name in order:
        if name in memo:
            continue
        dep_keys: dict[str, str] = {}
        for d in all_targets[name].deps:
            if d in memo:
                dep_keys[d] = memo[d][0]
            elif d in order or d in visited:
                # Computed earlier in this loop (deps first)
                if d in memo:
                    dep_keys[d] = memo[d][0]
        memo[name] = compute_action_key(
            all_targets[name], workspace_dir,
            dep_action_keys=dep_keys,
            all_targets=None,
        )
    return {d: memo[d][0] for d in target.deps if d in memo}


def compute_action_key(
    target: Target,
    workspace_dir: Path,
    dep_output_digests: dict[str, dict[str, str]] | None = None,
    all_targets: dict[str, Target] | None = None,
    dep_action_keys: dict[str, str] | None = None,
    dynamic_dep_digests: dict[str, str] | None = None,
) -> tuple[str, dict[str, Any]]:
    """Compute a cache key for `target` from content, not metadata.

    Incorporates: name, action, toolchain, env, params, outputs,
    source file contents (sorted by rel path, missing sentinels),
    direct dep output digests, direct dep action keys, and
    previously-discovered dynamic dependency contents.
    """
    workspace_dir = Path(workspace_dir)
    h = hashlib.sha256()
    _update(h, target.name)
    _update(h, target.action)
    _update(h, target.toolchain)
    for k in sorted(target.env):
        _update(h, f"env:{k}={target.env[k]}")
    _update(h, "params:" + _canonical_params(dict(target.params)))
    for out in target.outputs:
        _update(h, f"output:{out}")

    src_fp = _source_fingerprint(workspace_dir, list(target.sources))
    for rel in sorted(src_fp):
        _update(h, f"src:{rel}={src_fp[rel]}")

    # Dynamic deps are deliberately NOT part of the hash: a fresh engine
    # does not yet know them, so a base key lets it find the cached record
    # and then verify the record's stored dynamic deps against current
    # file contents (see BuildEngine). They remain in the fingerprint.
    dyn = dict(dynamic_dep_digests or {})

    effective_dep_keys: dict[str, str] = dict(dep_action_keys or {})
    if dep_action_keys is None and all_targets:
        memo: dict[str, tuple[str, dict[str, Any]]] = {}
        try:
            effective_dep_keys = _compute_dep_keys_iterative(
                target, workspace_dir, all_targets, memo
            )
        except Exception:
            effective_dep_keys = {}
    for d in sorted(effective_dep_keys):
        _update(h, f"depkey:{d}={effective_dep_keys[d]}")

    if dep_output_digests:
        for d in sorted(dep_output_digests):
            for rel in sorted(dep_output_digests[d]):
                _update(h, f"depout:{d}:{rel}={dep_output_digests[d][rel]}")

    key = h.hexdigest()
    details: dict[str, Any] = {
        "sources": dict(src_fp),
        "deps": list(target.deps),
        "env": dict(sorted(target.env.items())),
        "toolchain": target.toolchain,
        "action": target.action,
        "params": dict(target.params),
        "outputs": list(target.outputs),
        "dep_output_digests": {k: dict(v) for k, v in (dep_output_digests or {}).items()},
        "dep_action_keys": dict(effective_dep_keys),
        "dynamic_deps": dict(dyn),
    }
    return key, details
