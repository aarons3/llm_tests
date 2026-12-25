"""Remote/shared CAS backend (directory-backed), atomic + verified."""
from __future__ import annotations
import json, os, threading
from pathlib import Path
from typing import Any
from .errors import RemoteCacheError
from .hasher import sha256_bytes, sha256_file

def _atomic(path: Path, data: bytes):
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp=path.with_name(path.name+f".tmp.{os.getpid()}.{threading.get_ident()}")
    with open(tmp,"wb") as fh: fh.write(data); fh.flush(); os.fsync(fh.fileno())
    os.replace(tmp, path)

class RemoteCache:
    def __init__(self, remote_dir, offline=False):
        self.remote_dir=Path(remote_dir); self.offline=offline
        self.blobs_dir=self.remote_dir/"blobs"; self.actions_dir=self.remote_dir/"actions"
        if not offline:
            self.blobs_dir.mkdir(parents=True, exist_ok=True); self.actions_dir.mkdir(parents=True, exist_ok=True)
    def _check_online(self):
        if self.offline: raise RemoteCacheError("Remote cache is offline")
    def get_action(self, action_key):
        self._check_online(); p=self.actions_dir/f"{action_key}.json"
        if not p.is_file(): return None
        try: return json.loads(p.read_text(encoding="utf-8"))
        except Exception as exc: raise RemoteCacheError(f"Corrupt remote action {action_key}: {exc}") from exc
    def put_action(self, action_key, record):
        self._check_online(); _atomic(self.actions_dir/f"{action_key}.json", json.dumps(record, indent=2).encode("utf-8"))
    def get_blob(self, digest):
        self._check_online(); p=self.blobs_dir/digest[:2]/digest
        if not p.is_file(): raise RemoteCacheError(f"Remote blob missing: {digest}")
        try: data=p.read_bytes()
        except OSError as exc: raise RemoteCacheError(str(exc)) from exc
        if sha256_bytes(data)!=digest: raise RemoteCacheError(f"Corrupt remote blob: {digest}")
        return data
    def put_blob(self, digest, data):
        self._check_online()
        if sha256_bytes(data)!=digest: raise RemoteCacheError("Blob data does not match digest")
        p=self.blobs_dir/digest[:2]/digest
        if p.is_file():
            try:
                if sha256_file(p)==digest: return
            except OSError: pass
        _atomic(p, data)
    def list_action_keys(self):
        self._check_online()
        if not self.actions_dir.is_dir(): return []
        return sorted(p.stem for p in self.actions_dir.glob("*.json"))
