"""Directory-backed remote CAS with verified, atomic operations."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

from ._atomic import atomic_write_bytes, atomic_write_text
from .errors import RemoteCacheError
from .hasher import sha256_bytes, sha256_file


class RemoteCache:
    """A shared directory used as a simulated remote cache backend.

    Setting ``offline`` simulates an unavailable network.  Every blob read is
    verified against its content-addressed name, and every write uses an atomic
    rename so readers never observe partial JSON or blob data.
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

    @staticmethod
    def _valid_digest(digest: Any) -> bool:
        return (
            isinstance(digest, str)
            and len(digest) == 64
            and all(char in "0123456789abcdef" for char in digest)
        )

    def _blob_path(self, digest: str) -> Path:
        if not self._valid_digest(digest):
            raise RemoteCacheError(f"Invalid remote CAS digest: {digest!r}")
        return self.blobs_dir / digest[:2] / digest

    def get_action(self, action_key: str) -> dict[str, Any] | None:
        self._check_online()
        path = self.actions_dir / f"{action_key}.json"
        if not path.is_file():
            return None
        try:
            data = json.loads(path.read_text(encoding="utf-8"))
        except (OSError, UnicodeError, json.JSONDecodeError) as exc:
            raise RemoteCacheError(f"Corrupt remote action record {action_key}: {exc}") from exc
        if not isinstance(data, dict):
            raise RemoteCacheError(f"Invalid remote action record {action_key}")
        return data

    def put_action(self, action_key: str, record: dict[str, Any]) -> None:
        self._check_online()
        self.actions_dir.mkdir(parents=True, exist_ok=True)
        try:
            atomic_write_text(
                self.actions_dir / f"{action_key}.json",
                json.dumps(record, indent=2, sort_keys=True, default=str),
            )
        except OSError as exc:
            raise RemoteCacheError(f"Unable to write remote action {action_key}: {exc}") from exc

    def get_blob(self, digest: str) -> bytes:
        self._check_online()
        path = self._blob_path(digest)
        if not path.is_file():
            raise RemoteCacheError(f"Remote blob missing: {digest}")
        try:
            data = path.read_bytes()
        except OSError as exc:
            raise RemoteCacheError(f"Unable to read remote blob {digest}: {exc}") from exc
        if sha256_bytes(data) != digest:
            raise RemoteCacheError(f"Corrupt remote blob: {digest}")
        return data

    def put_blob(self, digest: str, data: bytes) -> None:
        self._check_online()
        if sha256_bytes(data) != digest:
            raise RemoteCacheError(f"Refusing to publish mismatched remote blob: {digest}")
        path = self._blob_path(digest)
        try:
            path.parent.mkdir(parents=True, exist_ok=True)
            if not path.is_file() or sha256_file(path) != digest:
                atomic_write_bytes(path, data)
        except OSError as exc:
            raise RemoteCacheError(f"Unable to write remote blob {digest}: {exc}") from exc

    def list_action_keys(self) -> list[str]:
        self._check_online()
        if not self.actions_dir.is_dir():
            return []
        try:
            return sorted(path.stem for path in self.actions_dir.glob("*.json") if path.is_file())
        except OSError as exc:
            raise RemoteCacheError(f"Unable to list remote actions: {exc}") from exc
