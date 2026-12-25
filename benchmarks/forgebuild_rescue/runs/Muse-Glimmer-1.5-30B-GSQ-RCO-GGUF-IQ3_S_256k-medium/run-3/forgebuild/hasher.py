"""Action and source input hashing (content-based, O(V+E))."""
from __future__ import annotations
import glob, hashlib, json, os
from pathlib import Path
from typing import Any
from .models import Target

def resolve_sources(workspace_dir: Path, patterns: list[str]) -> list[Path]:
    found: list[Path] = []; seen: set[Path] = set()
    for pat in patterns:
        raw = str(workspace_dir / pat)
        matches = glob.glob(raw, recursive=True)
        if not matches and (workspace_dir / pat).is_file():
            matches = [raw]
        for m in matches:
            p = Path(m)
            if p.is_file() and p not in seen:
                seen.add(p); found.append(p)
    return sorted(found, key=lambda p: str(p))

def sha256_bytes(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()

def sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as fh:
        while True:
            chunk = fh.read(65536)
            if not chunk: break
            h.update(chunk)
    return h.hexdigest()

def _rel(workspace_dir: Path, p: Path) -> str:
    try: return str(Path(os.path.relpath(p, workspace_dir)).as_posix())
    except Exception: return str(p)

def compute_action_key(target, workspace_dir, dep_output_digests=None, all_targets=None, dyndep_digests=None, dyndep_missing=None) -> tuple[str, dict[str, Any]]:
    # all_targets kept for backwards compat; dep digests are authoritative (no recursive walk)
    dep_output_digests = dep_output_digests or {}
    dyndep_digests = dyndep_digests or {}
    dyndep_missing = dyndep_missing or []
    h = hashlib.sha256()
    def upd(x): h.update(x.encode("utf-8") if isinstance(x, str) else x)
    upd("v2"); upd(target.name); upd(target.action)
    upd(json.dumps(target.toolchain, sort_keys=True))
    upd(json.dumps(target.env, sort_keys=True))
    upd(json.dumps(target.params, sort_keys=True, default=str))
    upd(json.dumps(sorted(target.outputs)))
    src_meta: dict[str, str] = {}
    for p in resolve_sources(workspace_dir, target.sources):
        rel = _rel(workspace_dir, p)
        try: dig = sha256_file(p)
        except OSError: dig = "__missing__"
        src_meta[rel] = dig
        upd("src"); upd(rel); upd(dig)
    # dep output digests (direct only; transitivity via dep outputs)
    dep_meta: dict[str, dict[str, str]] = {}
    for d in sorted(target.deps):
        dmap = dep_output_digests.get(d, {})
        dep_meta[d] = dict(sorted(dmap.items()))
        upd("dep"); upd(d); upd(json.dumps(dep_meta[d], sort_keys=True))
    dyn_meta: dict[str, str] = {}
    for rel in sorted(dyndep_digests):
        dyn_meta[rel] = dyndep_digests[rel]; upd("dyndep"); upd(rel); upd(dyndep_digests[rel])
    for rel in sorted(dyndep_missing):
        dyn_meta[rel] = "__missing__"; upd("dyndep-missing"); upd(rel)
    details = {"sources": src_meta, "deps": list(target.deps), "dep_digests": dep_meta,
               "dyndeps": dyn_meta, "env": dict(target.env), "toolchain": target.toolchain,
               "action": target.action, "params": dict(target.params), "outputs": list(target.outputs)}
    return h.hexdigest(), details

def fingerprint_for(target, workspace_dir, dep_output_digests=None, dyndep_digests=None, dyndep_missing=None):
    return compute_action_key(target, workspace_dir, dep_output_digests=dep_output_digests, dyndep_digests=dyndep_digests, dyndep_missing=dyndep_missing)
