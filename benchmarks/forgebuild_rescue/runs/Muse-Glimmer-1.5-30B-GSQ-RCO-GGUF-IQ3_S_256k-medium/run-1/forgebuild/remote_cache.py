"""Verified remote CAS backed by shared directory."""
from __future__ import annotations
import json, os, uuid
from pathlib import Path
from typing import Any
from .errors import RemoteCacheError
from .hasher import sha256_bytes

def _atomic(path: Path, data: bytes):
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.parent / f".{path.name}.tmp-{uuid.uuid4().hex}"
    with open(tmp, "wb") as fh: fh.write(data); fh.flush(); os.fsync(fh.fileno())
    os.replace(tmp, path)

class RemoteCache:
    def __init__(self, remote_dir: Path, offline: bool = False) -> None:
        self.remote_dir = Path(remote_dir); self.offline = offline
        self.blobs_dir = self.remote_dir / "blobs"; self.actions_dir = self.remote_dir / "actions"
        if not offline:
            self.blobs_dir.mkdir(parents=True, exist_ok=True); self.actions_dir.mkdir(parents=True, exist_ok=True)
    def _check_online(self):
        if self.offline: raise RemoteCacheError("Remote cache is offline")
    def get_action(self, action_key: str):
        self._check_online()
        p = self.actions_dir / f"{action_key}.json"
        if not p.is_file(): return None
        try: data = json.loads(p.read_text(encoding="utf-8"))
        except Exception as exc: raise RemoteCacheError(f"Corrupt remote action {action_key}: {exc}") from exc
        if not isinstance(data, dict): raise RemoteCacheError(f"Invalid remote action {action_key}")
        return data
    def put_action(self, action_key: str, record: dict) -> None:
        self._check_online(); self.actions_dir.mkdir(parents=True, exist_ok=True)
        _atomic(self.actions_dir / f"{action_key}.json", json.dumps(record, indent=2).encode("utf-8"))
    def get_blob(self, digest: str) -> bytes:
        self._check_online()
        p = self.blobs_dir / digest[:2] / digest
        if not p.is_file(): raise RemoteCacheError(f"Remote blob missing: {digest}")
        data = p.read_bytes()
        if sha256_bytes(data) != digest: raise RemoteCacheError(f"Corrupt remote blob: {digest}")
        return data
    def put_blob(self, digest: str, data: bytes) -> None:
        self._check_online()
        if sha256_bytes(data) != digest: raise RemoteCacheError(f"Blob digest mismatch for {digest}")
        p = self.blobs_dir / digest[:2] / digest
        if p.is_file():
            try:
                if sha256_bytes(p.read_bytes()) == digest: return
            except OSError: pass
        _atomic(p, data)
    def list_action_keys(self) -> list[str]:
        self._check_online()
        if not self.actions_dir.is_dir(): return []
        return sorted(p.stem for p in self.actions_dir.glob("*.json"))
    def has_blob(self, digest: str) -> bool:
        self._check_online(); return (self.blobs_dir / digest[:2] / digest).is_file()
