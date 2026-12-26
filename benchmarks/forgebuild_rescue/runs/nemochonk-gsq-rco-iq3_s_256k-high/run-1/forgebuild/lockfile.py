"""Atomic lockfile generation and drift verification."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

from ._util import atomic_write_json
from .errors import LockfileError


class LockfileManager:
    def __init__(self, lock_path: Path) -> None:
        self.lock_path = Path(lock_path)

    def write(self, entries: dict[str, dict[str, Any]]) -> None:
        payload = {"version": 2, "targets": entries}
        atomic_write_json(self.lock_path, payload)

    def read(self) -> dict[str, Any] | None:
        if not self.lock_path.is_file():
            return None
        try:
            data = json.loads(self.lock_path.read_text(encoding="utf-8"))
        except (OSError, ValueError) as exc:
            raise LockfileError(f"Corrupt lockfile {self.lock_path}: {exc}") from exc
        if not isinstance(data, dict) or not isinstance(data.get("targets"), dict):
            raise LockfileError(f"Invalid lockfile structure in {self.lock_path}")
        if any(not isinstance(name, str) or not isinstance(entry, dict) for name, entry in data["targets"].items()):
            raise LockfileError(f"Invalid target entries in {self.lock_path}")
        return data

    def pinned_digests(self) -> set[str]:
        """Return every output blob digest pinned by the active lockfile."""
        data = self.read()
        if data is None:
            return set()
        pinned: set[str] = set()
        for entry in data["targets"].values():
            for field in ("outputs", "output_digests"):
                outputs = entry.get(field)
                if isinstance(outputs, dict):
                    pinned.update(value for value in outputs.values() if isinstance(value, str))
        return pinned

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
        changed: list[str] = []
        changed_details: dict[str, Any] = {}
        for name in sorted(set(current_entries) & set(locked)):
            if current_entries[name] != locked[name]:
                changed.append(name)
                changed_details[name] = {
                    "locked": locked[name],
                    "current": current_entries[name],
                }
        missing_blobs: set[str] = set()
        if has_blob is not None:
            for name, entry in locked.items():
                outputs = entry.get("outputs") or entry.get("output_digests") or {}
                if isinstance(outputs, dict):
                    for digest in outputs.values():
                        if isinstance(digest, str) and not has_blob(digest):
                            missing_blobs.add(digest)
        return {
            "ok": not added and not removed and not changed and not missing_blobs,
            "added": added,
            "removed": removed,
            "changed": changed,
            "changed_details": changed_details,
            "missing_blobs": sorted(missing_blobs),
        }
