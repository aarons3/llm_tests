"""Directory-backed remote CAS with verified, atomic publications."""

from __future__ import annotations

import json
import re
from pathlib import Path
from typing import Any

from ._util import FileLock, atomic_write_json, atomic_write_bytes
from .errors import RemoteCacheError
from .hasher import sha256_bytes, sha256_file

_DIGEST_RE = re.compile(r"^[0-9a-f]{64}$")


class RemoteCache:
    """A simulated remote backed by a directory.

    Setting ``offline = True`` simulates an outage.  All network-like failures
    are reported as ``RemoteCacheError`` so callers can fall back safely.
    """

    def __init__(self, remote_dir: Path, offline: bool = False) -> None:
        self.remote_dir = Path(remote_dir)
        self.offline = offline
        self.blobs_dir = self.remote_dir / "blobs"
        self.actions_dir = self.remote_dir / "actions"
        self._lock_path = self.remote_dir / "remote.lock"
        if not offline:
            self.blobs_dir.mkdir(parents=True, exist_ok=True)
            self.actions_dir.mkdir(parents=True, exist_ok=True)

    def _check_online(self) -> None:
        if self.offline:
            raise RemoteCacheError("Remote cache is offline")

    def _prepare(self) -> None:
        self._check_online()
        self.blobs_dir.mkdir(parents=True, exist_ok=True)
        self.actions_dir.mkdir(parents=True, exist_ok=True)

    def get_action(self, action_key: str) -> dict[str, Any] | None:
        self._check_online()
        path = self.actions_dir / f"{action_key}.json"
        if not path.is_file():
            return None
        try:
            record = json.loads(path.read_text(encoding="utf-8"))
        except (OSError, ValueError) as exc:
            raise RemoteCacheError(f"Corrupt remote action record {action_key}: {exc}") from exc
        if not isinstance(record, dict):
            raise RemoteCacheError(f"Invalid remote action record {action_key}")
        return record

    def put_action(self, action_key: str, record: dict[str, Any]) -> None:
        """Publish an action record atomically.

        Engine code uses ``push_record`` so blobs are uploaded first.  This
        lower-level method remains available for backwards-compatible callers.
        """
        self._prepare()
        try:
            with FileLock(self._lock_path):
                atomic_write_json(self.actions_dir / f"{action_key}.json", record)
        except OSError as exc:
            raise RemoteCacheError(f"Could not publish remote action {action_key}: {exc}") from exc

    def get_blob(self, digest: str) -> bytes:
        self._check_online()
        if not isinstance(digest, str) or not _DIGEST_RE.fullmatch(digest):
            raise RemoteCacheError(f"Invalid remote blob digest: {digest!r}")
        path = self.blobs_dir / digest[:2] / digest
        try:
            data = path.read_bytes()
        except OSError as exc:
            raise RemoteCacheError(f"Remote blob missing or unreadable: {digest}: {exc}") from exc
        if sha256_bytes(data) != digest:
            raise RemoteCacheError(f"Remote blob SHA-256 mismatch: {digest}")
        return data

    def put_blob(self, digest: str, data: bytes) -> None:
        if not isinstance(digest, str) or not _DIGEST_RE.fullmatch(digest):
            raise RemoteCacheError(f"Invalid remote blob digest: {digest!r}")
        if sha256_bytes(data) != digest:
            raise RemoteCacheError(f"Refusing to upload blob with mismatched digest: {digest}")
        self._prepare()
        path = self.blobs_dir / digest[:2] / digest
        try:
            with FileLock(self._lock_path):
                if path.is_file():
                    try:
                        if sha256_file(path) == digest:
                            return
                    except OSError:
                        pass
                atomic_write_bytes(path, data)
        except OSError as exc:
            raise RemoteCacheError(f"Could not upload remote blob {digest}: {exc}") from exc

    def push_record(
        self,
        action_key: str,
        record: dict[str, Any],
        blobs: dict[str, bytes],
    ) -> None:
        """Upload and verify all blobs before publishing the action record."""
        self._prepare()
        if record.get("action_key") not in (None, action_key):
            raise RemoteCacheError(f"Remote action key mismatch for {action_key}")
        outputs = record.get("outputs")
        if not isinstance(outputs, dict) or not outputs:
            raise RemoteCacheError(f"Remote action {action_key} has no valid outputs map")
        for rel, digest in outputs.items():
            if not isinstance(rel, str) or not isinstance(digest, str) or not _DIGEST_RE.fullmatch(digest):
                raise RemoteCacheError(f"Remote action {action_key} has an invalid output entry")
            data = blobs.get(rel)
            if data is None or sha256_bytes(data) != digest:
                raise RemoteCacheError(f"Cannot publish {action_key}: missing/mismatched blob for {rel}")
            self.put_blob(digest, data)
        self.put_action(action_key, record)

    def list_action_keys(self) -> list[str]:
        self._check_online()
        if not self.actions_dir.is_dir():
            return []
        return sorted(path.stem for path in self.actions_dir.glob("*.json"))
