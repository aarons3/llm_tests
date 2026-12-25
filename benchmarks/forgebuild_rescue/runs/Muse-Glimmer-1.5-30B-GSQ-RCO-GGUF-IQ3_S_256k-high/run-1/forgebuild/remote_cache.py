"""Shared/remote CAS cache backend (directory-backed, integrity-checked).

All writes are atomic (temp file in the destination dir + ``os.replace``).
Blob reads verify SHA-256; action reads reject corrupt JSON.
"""

from __future__ import annotations

import hashlib
import json
import os
import random
import threading
from pathlib import Path
from typing import Any

from .errors import RemoteCacheError


def _atomic_write_bytes(dest: Path, data: bytes) -> None:
    dest.parent.mkdir(parents=True, exist_ok=True)
    tmp = dest.parent / f".{dest.name}.tmp.{os.getpid()}.{threading.get_ident()}.{random.randint(0, 1 << 30)}"
    try:
        with tmp.open("wb") as fh:
            fh.write(data)
            fh.flush()
            try:
                os.fsync(fh.fileno())
            except OSError:
                pass
        os.replace(tmp, dest)
    except BaseException:
        try:
            tmp.unlink(missing_ok=True)
        except OSError:
            pass
        raise


class RemoteCache:
    """Simulated remote CAS backed by a shared directory."""

    def __init__(self, remote_dir: Path, offline: bool = False) -> None:
        self.remote_dir = Path(remote_dir)
        self.offline = offline
        self.blobs_dir = self.remote_dir / "blobs"
        self.actions_dir = self.remote_dir / "actions"
        if not offline:
            self.blobs_dir.mkdir(parents=True, exist_ok=True)
            self.actions_dir.mkdir(parents=True, exist_ok=True)

    def _check_online(self) -> None:
        if self.offline:
            raise RemoteCacheError("Remote cache is offline")

    def blob_path(self, digest: str) -> Path:
        return self.blobs_dir / digest[:2] / digest

    def has_blob(self, digest: str) -> bool:
        self._check_online()
        return self.blob_path(digest).is_file()

    def get_action(self, action_key: str) -> dict[str, Any] | None:
        self._check_online()
        p = self.actions_dir / f"{action_key}.json"
        if not p.is_file():
            return None
        try:
            data = json.loads(p.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError) as exc:
            raise RemoteCacheError(f"Corrupt remote action record {action_key}: {exc}") from exc
        if not isinstance(data, dict):
            raise RemoteCacheError(f"Invalid remote action record {action_key}")
        return data

    def put_action(self, action_key: str, record: dict[str, Any]) -> None:
        self._check_online()
        _atomic_write_bytes(
            self.actions_dir / f"{action_key}.json",
            json.dumps(record, indent=2, sort_keys=True).encode("utf-8"),
        )

    def get_blob(self, digest: str) -> bytes:
        self._check_online()
        p = self.blob_path(digest)
        if not p.is_file():
            raise RemoteCacheError(f"Remote blob missing: {digest}")
        try:
            data = p.read_bytes()
        except OSError as exc:
            raise RemoteCacheError(f"Cannot read remote blob {digest}: {exc}") from exc
        if hashlib.sha256(data).hexdigest() != digest:
            raise RemoteCacheError(f"Corrupt remote blob (hash mismatch): {digest}")
        return data

    def put_blob(self, digest: str, data: bytes) -> None:
        self._check_online()
        if hashlib.sha256(data).hexdigest() != digest:
            raise RemoteCacheError(
                f"Refusing to store blob under wrong digest {digest}"
            )
        _atomic_write_bytes(self.blob_path(digest), data)

    def list_action_keys(self) -> list[str]:
        self._check_online()
        if not self.actions_dir.is_dir():
            return []
        return sorted(p.stem for p in self.actions_dir.glob("*.json"))
