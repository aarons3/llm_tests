"""Shared/remote CAS cache backend (directory-backed, verified).

Ticket #5: every blob read verifies its SHA-256 digest; malformed action JSON
raises RemoteCacheError instead of crashing the caller; writes are atomic so
concurrent builders never observe torn records.
"""

from __future__ import annotations

import json
import os
import time
import uuid
from pathlib import Path
from typing import Any

from .errors import RemoteCacheError
from .hasher import sha256_bytes


def _atomic_replace(tmp: Path, dest: Path) -> None:
    for attempt in range(20):
        try:
            os.replace(str(tmp), str(dest))
            return
        except (PermissionError, OSError):
            time.sleep(0.01 * (attempt + 1))
    raise RemoteCacheError(f"Failed to publish {dest}")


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
        if not offline:
            self.blobs_dir.mkdir(parents=True, exist_ok=True)
            self.actions_dir.mkdir(parents=True, exist_ok=True)

    def _check_online(self) -> None:
        if self.offline:
            raise RemoteCacheError("Remote cache is offline")

    def get_action(self, action_key: str) -> dict[str, Any] | None:
        self._check_online()
        p = self.actions_dir / f"{action_key}.json"
        if not p.is_file():
            return None
        try:
            data = json.loads(p.read_text(encoding="utf-8"))
        except (OSError, ValueError) as exc:
            raise RemoteCacheError(f"Corrupt remote action record {action_key}: {exc}") from exc
        if not isinstance(data, dict):
            raise RemoteCacheError(f"Invalid remote action record {action_key}")
        return data

    def put_action(self, action_key: str, record: dict[str, Any]) -> None:
        self._check_online()
        self.actions_dir.mkdir(parents=True, exist_ok=True)
        dest = self.actions_dir / f"{action_key}.json"
        tmp = dest.with_name(f".tmp-{uuid.uuid4().hex}")
        try:
            tmp.write_text(json.dumps(record, indent=2, sort_keys=True), encoding="utf-8")
            _atomic_replace(tmp, dest)
        finally:
            if tmp.exists():
                try:
                    tmp.unlink()
                except OSError:
                    pass

    def get_blob(self, digest: str) -> bytes:
        """Fetch a blob and verify it hashes to `digest` before returning it."""
        self._check_online()
        p = self.blobs_dir / digest[:2] / digest
        if not p.is_file():
            raise RemoteCacheError(f"Remote blob missing: {digest}")
        try:
            data = p.read_bytes()
        except OSError as exc:
            raise RemoteCacheError(f"Remote blob unreadable {digest}: {exc}") from exc
        if sha256_bytes(data) != digest:
            raise RemoteCacheError(f"Remote blob corrupt (digest mismatch): {digest}")
        return data

    def put_blob(self, digest: str, data: bytes) -> None:
        self._check_online()
        if sha256_bytes(data) != digest:
            raise RemoteCacheError(f"Refusing to push blob whose bytes do not hash to {digest}")
        p = self.blobs_dir / digest[:2] / digest
        if p.is_file():
            return
        p.parent.mkdir(parents=True, exist_ok=True)
        tmp = p.with_name(f".tmp-{uuid.uuid4().hex}")
        try:
            tmp.write_bytes(data)
            _atomic_replace(tmp, p)
        finally:
            if tmp.exists():
                try:
                    tmp.unlink()
                except OSError:
                    pass

    def list_action_keys(self) -> list[str]:
        self._check_online()
        if not self.actions_dir.is_dir():
            return []
        return sorted(p.stem for p in self.actions_dir.glob("*.json") if not p.name.startswith(".tmp-"))
