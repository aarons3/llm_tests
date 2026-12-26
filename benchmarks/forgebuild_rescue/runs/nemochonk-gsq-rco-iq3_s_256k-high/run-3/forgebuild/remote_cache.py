"""Directory-backed remote CAS with integrity checks and atomic publication."""

from __future__ import annotations

import json
import os
import tempfile
from pathlib import Path
from typing import Any

from .errors import RemoteCacheError
from .hasher import sha256_bytes


class RemoteCache:
    """Simulated remote CAS backed by a shared directory.

    ``offline`` can be toggled by tests or applications to simulate an outage.
    Blob reads and action reads always verify their contents; action records are
    published only after all referenced blobs have been uploaded and verified.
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
    def _validate_digest(digest: str) -> None:
        if not isinstance(digest, str) or len(digest) != 64:
            raise RemoteCacheError(f"Invalid remote digest: {digest!r}")
        try:
            int(digest, 16)
        except ValueError as exc:
            raise RemoteCacheError(f"Invalid remote digest: {digest!r}") from exc

    def _atomic_write(self, path: Path, data: bytes) -> None:
        temp_name: str | None = None
        try:
            path.parent.mkdir(parents=True, exist_ok=True)
            with tempfile.NamedTemporaryFile(dir=path.parent, prefix=".remote-", delete=False) as handle:
                temp_name = handle.name
                handle.write(data)
                handle.flush()
                os.fsync(handle.fileno())
            os.replace(temp_name, path)
            temp_name = None
        except OSError as exc:
            raise RemoteCacheError(f"Could not write remote cache file {path}: {exc}") from exc
        finally:
            if temp_name is not None:
                try:
                    Path(temp_name).unlink()
                except OSError:
                    pass

    def get_action(self, action_key: str) -> dict[str, Any] | None:
        self._check_online()
        path = self.actions_dir / f"{action_key}.json"
        if not path.is_file():
            return None
        try:
            record = json.loads(path.read_text(encoding="utf-8"))
        except (OSError, UnicodeError, json.JSONDecodeError) as exc:
            raise RemoteCacheError(f"Corrupt remote action record {action_key}: {exc}") from exc
        if not isinstance(record, dict):
            raise RemoteCacheError(f"Invalid remote action record {action_key}")
        if record.get("action_key") not in (None, action_key):
            raise RemoteCacheError(f"Remote action key mismatch for {action_key}")
        return record

    def put_action(self, action_key: str, record: dict[str, Any]) -> None:
        self._check_online()
        if not isinstance(record, dict):
            raise RemoteCacheError("Remote action record must be an object")
        if record.get("action_key") not in (None, action_key):
            raise RemoteCacheError(f"Remote action key mismatch for {action_key}")
        outputs = record.get("outputs", {})
        if not isinstance(outputs, dict):
            raise RemoteCacheError(f"Invalid outputs in remote action {action_key}")
        dynamic = record.get("dynamic_deps", [])
        stored = record.get("dynamic_dep_digests", {})
        if (
            not isinstance(dynamic, list)
            or any(not isinstance(item, str) for item in dynamic)
            or not isinstance(stored, dict)
            or any(value is not None and not isinstance(value, str) for value in stored.values())
        ):
            raise RemoteCacheError(f"Invalid dynamic metadata in remote action {action_key}")
        # Publishing an action before its blobs would create dangling records.
        # Verify every referenced blob before the atomic action write.
        for digest in outputs.values():
            self.get_blob(digest)
        try:
            data = (
                json.dumps(record, indent=2, sort_keys=True, ensure_ascii=False, default=str) + "\n"
            ).encode("utf-8")
        except (UnicodeError, TypeError, ValueError) as exc:
            raise RemoteCacheError(f"Could not serialize remote action {action_key}: {exc}") from exc
        self._atomic_write(self.actions_dir / f"{action_key}.json", data)

    def get_blob(self, digest: str) -> bytes:
        self._check_online()
        self._validate_digest(digest)
        path = self.blobs_dir / digest[:2] / digest
        if not path.is_file():
            raise RemoteCacheError(f"Remote blob missing: {digest}")
        try:
            data = path.read_bytes()
        except OSError as exc:
            raise RemoteCacheError(f"Remote blob unreadable: {digest}: {exc}") from exc
        if sha256_bytes(data) != digest:
            raise RemoteCacheError(f"Remote blob SHA-256 mismatch: {digest}")
        return data

    def put_blob(self, digest: str, data: bytes) -> None:
        self._check_online()
        self._validate_digest(digest)
        if sha256_bytes(data) != digest:
            raise RemoteCacheError(f"Refusing to upload blob with wrong digest: {digest}")
        path = self.blobs_dir / digest[:2] / digest
        if path.is_file():
            try:
                if sha256_bytes(path.read_bytes()) == digest:
                    return
            except OSError:
                pass
        self._atomic_write(path, data)

    def list_action_keys(self) -> list[str]:
        self._check_online()
        if not self.actions_dir.is_dir():
            return []
        try:
            return sorted(path.stem for path in self.actions_dir.glob("*.json"))
        except OSError as exc:
            raise RemoteCacheError(f"Could not list remote actions: {exc}") from exc
