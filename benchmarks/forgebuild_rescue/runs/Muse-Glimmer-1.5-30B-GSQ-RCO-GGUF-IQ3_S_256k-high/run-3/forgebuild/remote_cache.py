"""Shared/remote CAS cache backend (directory-backed, verified + atomic)."""

from __future__ import annotations

import hashlib
import json
import os
import threading
from pathlib import Path
from typing import Any

from .errors import RemoteCacheError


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

    def _atomic_write(self, p: Path, data: bytes) -> None:
        p.parent.mkdir(parents=True, exist_ok=True)
        tmp = p.with_name(f".{p.name}.{os.getpid()}.{threading.get_ident()}.tmp")
        try:
            tmp.write_bytes(data)
            os.replace(tmp, p)
        except BaseException:
            try:
                if tmp.exists():
                    tmp.unlink()
            except OSError:
                pass
            raise

    def get_action(self, action_key: str) -> dict[str, Any] | None:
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
        self._check_online()
        with self._lock:
            self.actions_dir.mkdir(parents=True, exist_ok=True)
            p = self.actions_dir / f"{action_key}.json"
            self._atomic_write(p, json.dumps(record, indent=2, sort_keys=True).encode("utf-8"))

    def get_blob(self, digest: str) -> bytes:
        self._check_online()
        p = self.blobs_dir / digest[:2] / digest
        if not p.is_file():
            raise RemoteCacheError(f"Remote blob missing: {digest}")
        try:
            data = p.read_bytes()
        except OSError as exc:
            raise RemoteCacheError(f"Cannot read remote blob {digest}: {exc}") from exc
        if hashlib.sha256(data).hexdigest() != digest:
            raise RemoteCacheError(f"Corrupt remote blob: {digest}")
        return data

    def put_blob(self, digest: str, data: bytes) -> None:
        self._check_online()
        if hashlib.sha256(data).hexdigest() != digest:
            raise RemoteCacheError(f"Blob digest mismatch for {digest}")
        with self._lock:
            p = self.blobs_dir / digest[:2] / digest
            if p.is_file():
                try:
                    if hashlib.sha256(p.read_bytes()).hexdigest() == digest:
                        return
                except OSError:
                    pass
            self._atomic_write(p, data)

    def list_action_keys(self) -> list[str]:
        self._check_online()
        if not self.actions_dir.is_dir():
            return []
        return sorted(p.stem for p in self.actions_dir.glob("*.json") if p.is_file())
