"""Shared/remote CAS cache backend (directory-backed).

All reads verify integrity (blob SHA-256, JSON well-formed); all writes
are atomic (temp file in target directory + os.replace) and guarded by
a per-remote-dir lock. ``offline=True`` simulates outages.
"""

from __future__ import annotations

import json
import os
import threading
import uuid
from pathlib import Path
from typing import Any

from .errors import RemoteCacheError
from .hasher import sha256_bytes


def _atomic_write(path: Path, data: bytes) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.parent / f".{path.name}.tmp.{os.getpid()}.{threading.get_ident()}.{uuid.uuid4().hex}"
    try:
        with tmp.open("wb") as fh:
            fh.write(data)
            fh.flush()
            try:
                os.fsync(fh.fileno())
            except OSError:
                pass
        os.replace(tmp, path)
    finally:
        try:
            if tmp.exists():
                tmp.unlink()
        except OSError:
            pass


_registry_lock = threading.Lock()
_locks: dict[str, threading.RLock] = {}


def _lock_for(key: str) -> threading.RLock:
    with _registry_lock:
        lock = _locks.get(key)
        if lock is None:
            lock = threading.RLock()
            _locks[key] = lock
        return lock


class RemoteCache:
    def __init__(self, remote_dir: Path, offline: bool = False) -> None:
        self.remote_dir = Path(remote_dir)
        self.offline = offline
        self.blobs_dir = self.remote_dir / "blobs"
        self.actions_dir = self.remote_dir / "actions"
        self._lock = _lock_for(str(self.remote_dir.resolve()))
        if not offline:
            self.blobs_dir.mkdir(parents=True, exist_ok=True)
            self.actions_dir.mkdir(parents=True, exist_ok=True)

    def _check_online(self) -> None:
        if self.offline:
            raise RemoteCacheError("Remote cache is offline")

    def has_action(self, action_key: str) -> bool:
        with self._lock:
            self._check_online()
            return (self.actions_dir / f"{action_key}.json").is_file()

    def has_blob(self, digest: str) -> bool:
        with self._lock:
            self._check_online()
            return (self.blobs_dir / digest[:2] / digest).is_file()

    def get_action(self, action_key: str) -> dict[str, Any] | None:
        with self._lock:
            self._check_online()
            p = self.actions_dir / f"{action_key}.json"
            if not p.is_file():
                return None
            try:
                data = json.loads(p.read_text(encoding="utf-8"))
            except (OSError, json.JSONDecodeError) as exc:
                raise RemoteCacheError(f"Corrupt remote action {action_key}: {exc}") from exc
            if not isinstance(data, dict):
                raise RemoteCacheError(f"Corrupt remote action {action_key}: not an object")
            return data

    def put_action(self, action_key: str, record: dict[str, Any]) -> None:
        with self._lock:
            self._check_online()
            self.actions_dir.mkdir(parents=True, exist_ok=True)
            _atomic_write(
                self.actions_dir / f"{action_key}.json",
                json.dumps(record, indent=2, sort_keys=True).encode("utf-8"),
            )

    def get_blob(self, digest: str) -> bytes:
        with self._lock:
            self._check_online()
            p = self.blobs_dir / digest[:2] / digest
            if not p.is_file():
                raise RemoteCacheError(f"Remote blob missing: {digest}")
            try:
                data = p.read_bytes()
            except OSError as exc:
                raise RemoteCacheError(f"Remote blob unreadable {digest}: {exc}") from exc
            if sha256_bytes(data) != digest:
                raise RemoteCacheError(f"Corrupt remote blob: {digest}")
            return data

    def put_blob(self, digest: str, data: bytes) -> None:
        with self._lock:
            self._check_online()
            if sha256_bytes(data) != digest:
                raise RemoteCacheError(f"Digest mismatch for remote blob {digest}")
            p = self.blobs_dir / digest[:2] / digest
            if p.is_file():
                try:
                    if p.read_bytes() == data:
                        return
                except OSError:
                    pass
            _atomic_write(p, data)

    def list_action_keys(self) -> list[str]:
        with self._lock:
            self._check_online()
            if not self.actions_dir.is_dir():
                return []
            return sorted(p.stem for p in self.actions_dir.glob("*.json"))
