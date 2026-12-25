"""Lockfile generation & verification."""
from __future__ import annotations
import json, os, threading
from pathlib import Path
from typing import Any
from .errors import LockfileError

def _atomic(path: Path, data: bytes):
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp=path.with_name(f".{path.name}.tmp.{os.getpid()}.{threading.get_ident()}")
    with tmp.open("wb") as fh:
        fh.write(data); fh.flush(); os.fsync(fh.fileno())
    os.replace(tmp, path)

class LockfileManager:
    def __init__(self, lock_path: Path): self.lock_path=Path(lock_path)
    def write(self, entries):
        _atomic(self.lock_path, json.dumps({"version":1,"targets":entries}, indent=2, sort_keys=True).encode("utf-8"))
    def read(self):
        if not self.lock_path.is_file(): return None
        try: data=json.loads(self.lock_path.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError) as exc: raise LockfileError(f"Corrupt lockfile {self.lock_path}: {exc}") from exc
        if not isinstance(data, dict) or not isinstance(data.get("targets"), dict):
            raise LockfileError(f"Invalid lockfile structure in {self.lock_path}")
        return data
    def pinned_digests(self):
        try: data=self.read()
        except LockfileError: return set()
        if not data: return set()
        out=set()
        for entry in data["targets"].values():
            if isinstance(entry, dict):
                for d in (entry.get("output_digests") or {}).values(): out.add(d)
                for d in (entry.get("outputs") or {}).values():
                    if isinstance(d, str): out.add(d)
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
            for name, entry in locked.items():
                if isinstance(entry, dict):
                    for d in (entry.get("output_digests") or {}).values():
                        try:
                            if not has_blob(d) and d not in missing: missing.append(d)
                        except Exception: pass
        missing=sorted(set(missing))
        return {"ok": not added and not removed and not changed and not missing,
                "added": added, "removed": removed, "changed": changed, "missing_blobs": missing}
