"""Shared/remote CAS cache backend (directory-backed).

All reads verify SHA-256 integrity; all writes are atomic (temp file in
the destination directory + ``os.replace``) and thread-safe.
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


class RemoteCache:
    """Simulated remote CAS backed by a shared directory.

    Tests can toggle `offline = True` to simulate network outages, or corrupt files
    under `remote_dir` to test integrity verification.
    """

    def __init__(self, remote_dir: Path, offline: bool = False) -> None:
        self.remote_dir = Path(remote_dir)
        self.offline = offline
        self.blobs_dir = self.remote_dir / "blobs"
        self.actions_dir = self.remote_dir / "actions"
        self._lock = threading.RLock()
        if not offline:
            self.blobs_dir.mkdir(parents=True, exist_ok=True)
            self.actions_dir.mkdir(parents=True, exist_ok=True)

    def _check_online(self) -> None:
        if self.offline:
            raise RemoteCacheError("Remote cache is offline")

    def _atomic_write_bytes(self, dest: Path, data: bytes) -> None:
        dest.parent.mkdir(parents=True, exist_ok=True)
        tmp = dest.parent / f".tmp.{os.getpid()}.{threading.get_ident()}.{uuid.uuid4().hex}"
        try:
            with tmp.open("wb") as fh:
                fh.write(data)
                fh.flush()
                try:
                    os.fsync(fh.fileno())
                except OSError:
                    pass
            os.replace(tmp, dest)
        finally:
            try:
                if tmp.exists():
                    tmp.unlink()
            except OSError:
                pass

    def get_action(self, action_key: str) -> dict[str, Any] | None:
        self._check_online()
        with self._lock:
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
        self._check_online()
        with self._lock:
            self.actions_dir.mkdir(parents=True, exist_ok=True)
            self._atomic_write_bytes(
                self.actions_dir / f"{action_key}.json",
                json.dumps(record, indent=2, sort_keys=True).encode("utf-8"),
            )

    def get_blob(self, digest: str) -> bytes:
        self._check_online()
        with self._lock:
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
        self._check_online()
        if sha256_bytes(data) != digest:
            raise RemoteCacheError(f"Digest mismatch for blob {digest}")
        with self._lock:
            p = self.blobs_dir / digest[:2] / digest
            p.parent.mkdir(parents=True, exist_ok=True)
            # Skip if already present and verified
            if p.is_file():
                try:
                    if p.read_bytes() == data:
                        return
                except OSError:
                    pass
            self._atomic_write_bytes(p, data)

    def has_blob(self, digest: str) -> bool:
        self._check_online()
        return (self.blobs_dir / digest[:2] / digest).is_file()

    def list_action_keys(self) -> list[str]:
        self._check_online()
        with self._lock:
            if not self.actions_dir.is_dir():
                return []
            return sorted(p.stem for p in self.actions_dir.glob("*.json"))
