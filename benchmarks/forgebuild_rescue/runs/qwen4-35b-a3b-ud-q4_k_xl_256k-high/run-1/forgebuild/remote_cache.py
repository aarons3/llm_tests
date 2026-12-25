"""Shared/remote CAS cache backend (directory-backed, integrity-verified).

Safety properties required for production use:

* Every blob served by :meth:`get_blob` is SHA-256 verified against its
  digest; corrupt blobs are quarantined and a :class:`RemoteCacheError` is
  raised (callers degrade to local execution).
* :meth:`put_blob` writes atomically and verifies the uploaded bytes by
  reading them back, so action records are only published after their blobs
  are confirmed present and intact (no dangling remote action records).
* Corrupt action-record JSON is quarantined and reported as an error rather
  than crashing callers.
"""

from __future__ import annotations

import json
import os
import uuid
from pathlib import Path
from typing import Any

from .errors import RemoteCacheError
from .hasher import sha256_bytes


class RemoteCache:
    """Simulated remote CAS backed by a shared directory.

    Tests can toggle ``offline = True`` to simulate network outages, or
    corrupt files under ``remote_dir`` to test integrity verification.
    """

    def __init__(self, remote_dir: Path, offline: bool = False) -> None:
        self.remote_dir = Path(remote_dir)
        self.offline = offline
        self.blobs_dir = self.remote_dir / "blobs"
        self.actions_dir = self.remote_dir / "actions"
        self.corrupt_dir = self.remote_dir / "corrupt"
        if not offline:
            self.blobs_dir.mkdir(parents=True, exist_ok=True)
            self.actions_dir.mkdir(parents=True, exist_ok=True)

    def _check_online(self) -> None:
        if self.offline:
            raise RemoteCacheError("Remote cache is offline")

    def _quarantine(self, path: Path, suffix: str) -> None:
        try:
            self.corrupt_dir.mkdir(parents=True, exist_ok=True)
            dest = self.corrupt_dir / f"{path.name}.{suffix}-{uuid.uuid4().hex[:8]}"
            os.replace(path, dest)
        except OSError:
            try:
                path.unlink()
            except OSError:
                pass

    @staticmethod
    def _atomic_write_text(path: Path, text: str) -> None:
        path.parent.mkdir(parents=True, exist_ok=True)
        tmp = path.with_name(f"{path.name}.tmp-{os.getpid()}-{uuid.uuid4().hex}")
        try:
            tmp.write_text(text, encoding="utf-8")
            os.replace(tmp, path)
        finally:
            if tmp.exists():
                try:
                    tmp.unlink()
                except OSError:
                    pass

    # ------------------------------------------------------------------ #
    # Action records
    # ------------------------------------------------------------------ #

    def get_action(self, action_key: str) -> dict[str, Any] | None:
        self._check_online()
        p = self.actions_dir / f"{action_key}.json"
        if not p.is_file():
            return None
        try:
            data = json.loads(p.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError) as exc:
            self._quarantine(p, "badjson")
            raise RemoteCacheError(f"Remote action record for {action_key} is corrupt: {exc}") from exc
        if not isinstance(data, dict):
            self._quarantine(p, "badstruct")
            raise RemoteCacheError(f"Remote action record for {action_key} has invalid structure")
        return data

    def put_action(self, action_key: str, record: dict[str, Any]) -> None:
        """Publish an action record.

        Callers MUST push (and verify) all referenced blobs *before* calling
        this so remote readers never observe dangling action records.
        """
        self._check_online()
        self._atomic_write_text(
            self.actions_dir / f"{action_key}.json",
            json.dumps(record, indent=2, sort_keys=True),
        )

    def has_action(self, action_key: str) -> bool:
        return (self.actions_dir / f"{action_key}.json").is_file()

    # ------------------------------------------------------------------ #
    # Blobs
    # ------------------------------------------------------------------ #

    def get_blob(self, digest: str) -> bytes:
        self._check_online()
        p = self.blobs_dir / digest[:2] / digest
        if not p.is_file():
            raise RemoteCacheError(f"Remote blob missing: {digest}")
        try:
            data = p.read_bytes()
        except OSError as exc:
            raise RemoteCacheError(f"Remote blob unreadable: {digest}: {exc}") from exc
        if sha256_bytes(data) != digest:
            self._quarantine(p, f"corrupt-{digest[:12]}")
            raise RemoteCacheError(f"Remote blob failed SHA-256 integrity check: {digest}")
        return data

    def put_blob(self, digest: str, data: bytes) -> None:
        """Upload a blob atomically and verify it reads back intact."""
        self._check_online()
        if sha256_bytes(data) != digest:
            raise RemoteCacheError(f"Refusing to upload corrupt blob data for {digest}")
        p = self.blobs_dir / digest[:2] / digest
        p.parent.mkdir(parents=True, exist_ok=True)
        tmp = p.with_name(f"{p.name}.tmp-{os.getpid()}-{uuid.uuid4().hex}")
        try:
            tmp.write_bytes(data)
            os.replace(tmp, p)
        finally:
            if tmp.exists():
                try:
                    tmp.unlink()
                except OSError:
                    pass
        # Verify-after-write: never report success unless the bytes on the
        # "remote" really hash to the requested digest.
        try:
            readback = p.read_bytes()
        except OSError as exc:
            raise RemoteCacheError(f"Remote blob verify failed for {digest}: {exc}") from exc
        if sha256_bytes(readback) != digest:
            self._quarantine(p, f"verifyfail-{digest[:12]}")
            raise RemoteCacheError(f"Remote blob failed post-upload verification: {digest}")

    def has_blob(self, digest: str) -> bool:
        return (self.blobs_dir / digest[:2] / digest).is_file()

    # ------------------------------------------------------------------ #
    # Introspection
    # ------------------------------------------------------------------ #

    def list_action_keys(self) -> list[str]:
        self._check_online()
        if not self.actions_dir.is_dir():
            return []
        return sorted(p.stem for p in self.actions_dir.glob("*.json"))
