"""Action and source input hashing.

Action keys are content-addressed: they are derived from SHA-256 digests of
source file *contents* (never size/mtime metadata), the declared action name,
toolchain, env, params, and the resolved output digests of upstream
dependencies.  This guarantees that any content change -- even a same-second,
same-length edit -- deterministically invalidates the cache.
"""

from __future__ import annotations

import fnmatch
import hashlib
import json
from pathlib import Path
from typing import Any, Iterable

from .models import Target

# Bump when the key derivation scheme changes so that stale caches from older
# versions can never produce false hits.
KEY_VERSION = "forgebuild-action-v2"


def _canonical_json(obj: Any) -> str:
    return json.dumps(obj, sort_keys=True, separators=(",", ":"), default=str)


def _has_glob_magic(pattern: str) -> bool:
    return any(ch in pattern for ch in "*?[")


def _norm_rel(path: str) -> str:
    s = str(path).replace("\\", "/")
    while s.startswith("./"):
        s = s[2:]
    return s.lstrip("/")


def resolve_sources(workspace_dir: Path, patterns: list[str]) -> list[Path]:
    """Expand source file paths / globs relative to workspace_dir.

    Uses :meth:`pathlib.Path.glob` so workspace paths containing glob
    metacharacters are handled safely on every platform.  Results are
    deduplicated and returned in deterministic (sorted, POSIX-relative) order.
    """
    found: list[Path] = []
    seen: set[str] = set()
    for pat in patterns:
        pat_norm = _norm_rel(pat)
        if not pat_norm:
            continue
        if _has_glob_magic(pat_norm):
            try:
                matches = [p for p in workspace_dir.glob(pat_norm) if p.is_file()]
            except (OSError, ValueError):
                matches = []
        else:
            literal = workspace_dir / pat_norm
            matches = [literal] if literal.is_file() else []
        for p in matches:
            try:
                rel = p.relative_to(workspace_dir).as_posix()
            except ValueError:
                rel = p.as_posix()
            if rel not in seen:
                seen.add(rel)
                found.append(p)
    found.sort(key=lambda p: p.as_posix())
    return found


def source_fingerprint(
    workspace_dir: Path, patterns: list[str]
) -> dict[str, str]:
    """Map workspace-relative source path -> SHA-256 of its *content*.

    Declared literal source paths that do not exist are recorded with the
    sentinel digest ``"missing"`` so that appearing/disappearing files change
    the action key.  Glob patterns that match nothing contribute no entry.
    """
    fp: dict[str, str] = {}
    for p in resolve_sources(workspace_dir, patterns):
        rel = p.relative_to(workspace_dir).as_posix()
        fp[rel] = sha256_file(p)
    # Declared literal paths that do not exist are sentinel-marked so that
    # their later appearance changes the action key.
    for pat in patterns:
        pat_norm = _norm_rel(pat)
        if pat_norm and not _has_glob_magic(pat_norm) and pat_norm not in fp:
            fp[pat_norm] = "missing"
    return fp


def dyndep_fingerprint(workspace_dir: Path, rel_paths: Iterable[str]) -> dict[str, str]:
    """Fingerprint previously discovered dynamic dependencies by current content.

    Deleted dynamic deps are recorded with the ``"missing"`` sentinel so their
    removal invalidates the action key (forcing a rebuild).
    """
    fp: dict[str, str] = {}
    for rel in rel_paths:
        rel_norm = _norm_rel(rel)
        if not rel_norm:
            continue
        p = workspace_dir / rel_norm
        fp[rel_norm] = sha256_file(p) if p.is_file() else "missing"
    return fp


def compute_action_key(
    target: Target,
    workspace_dir: Path,
    dep_output_digests: dict[str, dict[str, str]] | None = None,
    all_targets: dict[str, Target] | None = None,  # accepted for backwards compatibility; unused
) -> tuple[str, dict[str, Any]]:
    """Compute the content-addressed cache key for ``target``.

    Returns ``(action_key_hex, fingerprint_details)``.  The key folds in:
    target name, action, toolchain, env, params, content digests of all source
    files, and the resolved output digests of direct dependencies.  Dep
    digests are taken from ``dep_output_digests`` (already resolved by the
    executor in topological order) so no recursive re-walking of the graph
    happens -- key computation is O(sources + direct deps) per target.

    Dynamic dependencies discovered at runtime are deliberately *not* part of
    the key (they are unknown before first execution); instead the engine
    verifies the recorded dyndep fingerprints against current file contents
    on every cache hit, local or remote.
    """
    dep_output_digests = dep_output_digests or {}

    src_fp = source_fingerprint(workspace_dir, target.sources)

    h = hashlib.sha256()
    h.update(KEY_VERSION.encode("utf-8"))
    h.update(b"\x00")
    h.update(target.name.encode("utf-8"))
    h.update(b"\x00")
    h.update(target.action.encode("utf-8"))
    h.update(b"\x00")
    h.update(str(target.toolchain).encode("utf-8"))
    h.update(b"\x00")
    h.update(_canonical_json(target.env).encode("utf-8"))
    h.update(b"\x00")
    h.update(_canonical_json(target.params).encode("utf-8"))
    h.update(b"\x00")
    for rel in sorted(src_fp):
        h.update(b"S")
        h.update(rel.encode("utf-8"))
        h.update(b"\x00")
        h.update(src_fp[rel].encode("utf-8"))
        h.update(b"\x00")
    for dep_name in sorted(target.deps):
        h.update(b"E")
        h.update(dep_name.encode("utf-8"))
        h.update(b"\x00")
        for rel in sorted(dep_output_digests.get(dep_name, {})):
            h.update(rel.encode("utf-8"))
            h.update(b"\x00")
            h.update(dep_output_digests[dep_name][rel].encode("utf-8"))
            h.update(b"\x00")
    for out in sorted(target.outputs):
        h.update(b"O")
        h.update(out.encode("utf-8"))
        h.update(b"\x00")

    details: dict[str, Any] = {
        "action": target.action,
        "toolchain": target.toolchain,
        "env": dict(target.env),
        "params": dict(target.params),
        "sources": dict(src_fp),
        "deps": {d: dict(dep_output_digests.get(d, {})) for d in target.deps},
        "outputs": list(target.outputs),
    }
    return h.hexdigest(), details


def matches_glob(rel_path: str, pattern: str) -> bool:
    """True if workspace-relative ``rel_path`` matches source ``pattern``.

    Matching is case-sensitive (``fnmatchcase``) so watch-mode planning
    behaves identically on Windows and POSIX.
    """
    rel = _norm_rel(rel_path)
    pat = _norm_rel(pattern)
    if not _has_glob_magic(pat):
        return rel == pat or rel == pat.rstrip("/")
    # Directory patterns like "src/*" should match nested files too.
    if fnmatch.fnmatchcase(rel, pat):
        return True
    if pat.endswith("/*"):
        return rel.startswith(pat[:-1])  # "src/" prefix
    return False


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
