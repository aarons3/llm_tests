"""Atomic lockfile generation/verification."""
from __future__ import annotations
import json, os, uuid
from pathlib import Path
from typing import Any
from .errors import LockfileError

def _atomic(path: Path, data: bytes):
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp=path.parent/f".{path.name}.tmp-{uuid.uuid4().hex}"
    with open(tmp,"wb") as fh: fh.write(data); fh.flush(); os.fsync(fh.fileno())
    os.replace(tmp,path)

class LockfileManager:
    def __init__(self, lock_path: Path): self.lock_path=Path(lock_path)
    def write(self, entries: dict[str, Any]) -> None:
        _atomic(self.lock_path, json.dumps({"version":1,"targets":entries}, indent=2, sort_keys=True).encode("utf-8"))
    def read(self):
        if not self.lock_path.is_file(): return None
        try: data=json.loads(self.lock_path.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError) as exc: raise LockfileError(f"Corrupt lockfile {self.lock_path}: {exc}") from exc
        if not isinstance(data,dict) or not isinstance(data.get("targets"),dict): raise LockfileError(f"Invalid lockfile structure in {self.lock_path}")
        return data
    def pinned_digests(self) -> set[str]:
        try: data=self.read()
        except LockfileError: return set()
        if not data: return set()
        out=set()
        for e in data["targets"].values():
            for d in (e.get("outputs") or {}).values(): out.add(d)
            for d in (e.get("output_digests") or {}).values(): out.add(d)
        return out
    def verify(self, current_entries, has_blob=None):
        data=self.read()
        if data is None: raise LockfileError(f"Lockfile not found: {self.lock_path}")
        locked=data["targets"]
        added=sorted(set(current_entries)-set(locked)); removed=sorted(set(locked)-set(current_entries))
        changed=[]
        for name in sorted(set(current_entries)&set(locked)):
            if current_entries[name]!=locked[name]: changed.append(name)
        missing=[]
        if has_blob:
            seen=set()
            for name,e in locked.items():
                digs=list((e.get("outputs") or {}).values())+list((e.get("output_digests") or {}).values())
                for d in digs:
                    if d not in seen:
                        seen.add(d)
                        try:
                            if not has_blob(d): missing.append(d)
                        except Exception: missing.append(d)
        missing=sorted(set(missing))
        return {"ok": not added and not removed and not changed and not missing, "added":added,"removed":removed,"changed":changed,"missing_blobs":missing}
