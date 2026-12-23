"""Prototype shared/remote CAS cache backend (directory-backed)."""

from __future__ import annotations

import json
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
        return json.loads(p.read_text(encoding="utf-8"))

    def put_action(self, action_key: str, record: dict[str, Any]) -> None:
        self._check_online()
        self.actions_dir.mkdir(parents=True, exist_ok=True)
        (self.actions_dir / f"{action_key}.json").write_text(
            json.dumps(record, indent=2), encoding="utf-8"
        )

    def get_blob(self, digest: str) -> bytes:
        self._check_online()
        p = self.blobs_dir / digest[:2] / digest
        if not p.is_file():
            raise RemoteCacheError(f"Remote blob missing: {digest}")
        return p.read_bytes()

    def put_blob(self, digest: str, data: bytes) -> None:
        self._check_online()
        p = self.blobs_dir / digest[:2] / digest
        p.parent.mkdir(parents=True, exist_ok=True)
        p.write_bytes(data)

    def list_action_keys(self) -> list[str]:
        self._check_online()
        if not self.actions_dir.is_dir():
            return []
        return sorted(p.stem for p in self.actions_dir.glob("*.json"))
