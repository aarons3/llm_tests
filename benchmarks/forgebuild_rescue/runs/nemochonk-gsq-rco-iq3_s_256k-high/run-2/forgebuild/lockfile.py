"""Atomic lockfile generation, pinning, and drift verification."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any, Callable

from ._atomic import atomic_write_text
from .errors import LockfileError


class LockfileManager:
    def __init__(self, lock_path: Path) -> None:
        self.lock_path = Path(lock_path)

    def write(self, entries: dict[str, dict[str, Any]], profile: str | None = None) -> None:
        payload: dict[str, Any] = {
            "version": 2,
            "targets": entries,
        }
        if profile is not None:
            payload["profile"] = profile
        atomic_write_text(
            self.lock_path,
            json.dumps(payload, indent=2, sort_keys=True, default=str),
        )

    def read(self) -> dict[str, Any] | None:
        if not self.lock_path.is_file():
            return None
        try:
            data = json.loads(self.lock_path.read_text(encoding="utf-8"))
        except (OSError, UnicodeError, json.JSONDecodeError) as exc:
            raise LockfileError(f"Corrupt lockfile {self.lock_path}: {exc}") from exc
        if not isinstance(data, dict) or not isinstance(data.get("targets"), dict):
            raise LockfileError(f"Invalid lockfile structure in {self.lock_path}")
        if any(not isinstance(value, dict) for value in data["targets"].values()):
            raise LockfileError(f"Invalid target entry in {self.lock_path}")
        return data

    @staticmethod
    def _entry_digests(entry: dict[str, Any]) -> set[str]:
        digests: set[str] = set()
        for field in ("outputs", "output_digests"):
            outputs = entry.get(field, {})
            if isinstance(outputs, dict):
                digests.update(value for value in outputs.values() if isinstance(value, str))
        return digests

    def pinned_digests(self) -> set[str]:
        """Return every blob digest pinned by the active lockfile."""
        data = self.read()
        if data is None:
            return set()
        result: set[str] = set()
        for entry in data["targets"].values():
            result.update(self._entry_digests(entry))
        return result

    def verify(
        self,
        current_entries: dict[str, dict[str, Any]],
        has_blob: Callable[[str], bool] | None = None,
        profile: str | None = None,
    ) -> dict[str, Any]:
        data = self.read()
        if data is None:
            raise LockfileError(f"Lockfile not found: {self.lock_path}")
        locked = data["targets"]
        added = sorted(set(current_entries) - set(locked))
        removed = sorted(set(locked) - set(current_entries))
        changed = sorted(
            name for name in set(current_entries) & set(locked)
            if current_entries[name] != locked[name]
        )
        profile_changed = profile is not None and data.get("profile") != profile
        if profile_changed:
            # A profile mismatch is drift even when two profiles happen to have
            # identical effective settings.
            changed = sorted(set(changed) | (set(current_entries) & set(locked)))

        pins = set()
        for entry in locked.values():
            pins.update(self._entry_digests(entry))
        for entry in current_entries.values():
            pins.update(self._entry_digests(entry))
        missing: set[str] = set()
        if has_blob is not None:
            for digest in pins:
                try:
                    if not has_blob(digest):
                        missing.add(digest)
                except Exception:
                    missing.add(digest)
        return {
            "ok": not added and not removed and not changed and not missing and not profile_changed,
            "added": added,
            "removed": removed,
            "changed": changed,
            "missing_blobs": sorted(missing),
            "profile_changed": profile_changed,
        }
