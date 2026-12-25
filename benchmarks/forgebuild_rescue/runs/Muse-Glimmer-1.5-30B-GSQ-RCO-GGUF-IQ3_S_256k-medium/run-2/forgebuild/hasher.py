"""Action and source input hashing (content-based, O(V+E))."""
from __future__ import annotations
import glob, hashlib, json
from pathlib import Path
from typing import Any
from .models import Target

def resolve_sources(workspace_dir: Path, patterns: list[str]) -> list[Path]:
    found: list[Path] = []
    seen: set[Path] = set()
    for pat in patterns:
        raw = str(workspace_dir / pat)
        matches = glob.glob(raw, recursive=True)
        if not matches and (workspace_dir / pat).is_file():
            matches = [raw]
        for m in sorted(matches):
            p = Path(m)
            if p.is_file() and p not in seen:
                seen.add(p)
                found.append(p)
    return sorted(found, key=lambda p: _rel(workspace_dir, p))

def _rel(workspace_dir: Path, p: Path) -> str:
    try:
        return p.relative_to(workspace_dir).as_posix()
    except ValueError:
        return str(p)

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

def compute_action_key(target, workspace_dir, dep_output_digests=None, all_targets=None, dyndeps=None, extra=None):
    """Content-based key. dyndeps: dict rel->digest or None marker. Returns (key, fingerprint)."""
    dep_output_digests = dep_output_digests or {}
    dyndeps = dyndeps or {}
    h = hashlib.sha256()
    def upd(v: str): h.update(v.encode("utf-8")); h.update(b"\x00")
    upd(target.name); upd(target.action); upd(target.toolchain)
    upd(json.dumps(target.env, sort_keys=True))
    upd(json.dumps(target.params, sort_keys=True, default=str))
    upd(json.dumps(sorted(target.outputs)))
    # sources by content
    src_meta: dict[str, str] = {}
    for p in resolve_sources(workspace_dir, target.sources):
        rel = _rel(workspace_dir, p)
        try:
            d = sha256_file(p)
        except OSError:
            d = "__MISSING__"
        src_meta[rel] = d
        upd(f"source:{rel}:{d}")
    # dep output digests (direct deps only; transitive via dep digests)
    dep_meta: dict[str, dict[str, str]] = {}
    for dname in sorted(target.deps):
        dm = dict(dep_output_digests.get(dname, {}) or {})
        dep_meta[dname] = dm
        upd(f"dep:{dname}:{json.dumps(dm, sort_keys=True)}")
    # dyndeps
    dyn_meta: dict[str, str] = {}
    for rel in sorted(dyndeps):
        dyn_meta[rel] = dyndeps[rel]
        upd(f"dyndep:{rel}:{dyndeps[rel]}")
    if extra:
        upd(json.dumps(extra, sort_keys=True, default=str))
    details = {"sources": src_meta, "deps": list(target.deps), "dep_digests": dep_meta,
               "dyndeps": dyn_meta, "env": dict(target.env), "toolchain": target.toolchain,
               "action": target.action, "params": dict(target.params), "outputs": list(target.outputs)}
    return h.hexdigest(), details

# Backwards-compatible helper for current dyndep file digests
def current_dyndep_digests(workspace_dir: Path, dyndeps: dict[str, str] | None) -> dict[str, str]:
    out: dict[str, str] = {}
    for rel, _old in (dyndeps or {}).items():
        p = workspace_dir / rel
        out[rel] = sha256_file(p) if p.is_file() else "__MISSING__"
    return out
