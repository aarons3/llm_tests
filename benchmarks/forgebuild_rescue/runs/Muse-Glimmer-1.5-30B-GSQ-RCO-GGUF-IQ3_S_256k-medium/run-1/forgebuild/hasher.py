"""Action and source input hashing (content-based, O(V+E))."""
from __future__ import annotations
import glob, hashlib, json, os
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
            try:
                if p.is_file() and p not in seen:
                    seen.add(p); found.append(p)
            except OSError:
                pass
    # deterministic by relative path
    def key(p: Path):
        try: return str(p.relative_to(workspace_dir))
        except Exception: return str(p)
    found.sort(key=key)
    return found

def _rel(workspace_dir: Path, p: Path) -> str:
    try: return str(p.relative_to(workspace_dir)).replace("\\", "/")
    except Exception: return str(p).replace("\\", "/")

def compute_action_key(target, workspace_dir, dep_output_digests=None, all_targets=None, extra=None):
    h = hashlib.sha256()
    def upd(x: str): h.update(x.encode("utf-8")); h.update(b"\x00")
    upd(target.name); upd(target.action)
    src_files = resolve_sources(workspace_dir, target.sources)
    src_meta: dict[str, str] = {}
    for p in src_files:
        digest = sha256_file(p)
        rel = _rel(workspace_dir, p)
        upd(rel); upd(digest)
        src_meta[rel] = digest
    # deps: names + their output digests (no recursive walk)
    dep_digests: dict[str, Any] = {}
    for d in sorted(target.deps):
        upd("dep:"+d)
        dmap = (dep_output_digests or {}).get(d, {}) if dep_output_digests else {}
        for rel in sorted(dmap):
            upd(rel); upd(dmap[rel])
        dep_digests[d] = dict(dmap)
    for out in sorted(target.outputs): upd("out:"+out)
    upd("env:"+json.dumps(dict(sorted(target.env.items())), sort_keys=True))
    upd("params:"+json.dumps(target.params, sort_keys=True, default=str))
    upd("toolchain:"+target.toolchain)
    if extra:
        upd("extra:"+json.dumps(extra, sort_keys=True, default=str))
    details = {"sources": src_meta, "deps": list(target.deps), "dep_digests": dep_digests,
               "env": dict(target.env), "toolchain": target.toolchain, "action": target.action,
               "params": dict(target.params), "outputs": list(target.outputs)}
    return h.hexdigest(), details

def sha256_bytes(data: bytes) -> str: return hashlib.sha256(data).hexdigest()
def sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as fh:
        while True:
            chunk = fh.read(65536)
            if not chunk: break
            h.update(chunk)
    return h.hexdigest()
