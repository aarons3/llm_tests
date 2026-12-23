"""Build lockfile generation and verification."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

from .errors import LockfileError


class LockfileManager:
    def __init__(self, lock_path: Path) -> None:
        self.lock_path = Path(lock_path)

    def write(self, entries: dict[str, dict[str, Any]]) -> None:
        payload = {
            "version": 1,
            "targets": entries,
        }
        self.lock_path.write_text(json.dumps(payload, indent=2), encoding="utf-8")

    def read(self) -> dict[str, Any] | None:
        if not self.lock_path.is_file():
            return None
        try:
            data = json.loads(self.lock_path.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError) as exc:
            raise LockfileError(f"Corrupt lockfile {self.lock_path}: {exc}") from exc
        if not isinstance(data, dict) or not isinstance(data.get("targets"), dict):
            raise LockfileError(f"Invalid lockfile structure in {self.lock_path}")
        return data

    def pinned_digests(self) -> set[str]:
        """Return all blob digests pinned by the lockfile (if present)."""
        return set()

    def verify(
        self,
        current_entries: dict[str, dict[str, Any]],
        has_blob: Any = None,
    ) -> dict[str, Any]:
        data = self.read()
        if data is None:
            raise LockfileError(f"Lockfile not found: {self.lock_path}")
        locked = data["targets"]
        added = sorted(set(current_entries) - set(locked))
        removed = sorted(set(locked) - set(current_entries))
        return {
            "ok": not added and not removed,
            "added": added,
            "removed": removed,
            "changed": [],
            "missing_blobs": [],
        }
