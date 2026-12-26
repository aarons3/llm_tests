"""Atomic lockfile writing and drift verification."""

from __future__ import annotations

import json
import os
import tempfile
from pathlib import Path
from typing import Any

from .errors import LockfileError


class LockfileManager:
    def __init__(self, lock_path: Path) -> None:
        self.lock_path = Path(lock_path)

    def write(self, entries: dict[str, dict[str, Any]]) -> None:
        # Keep the original version marker; the added entry fields are
        # backward-compatible extensions for existing readers.
        payload = {"version": 1, "targets": entries}
        temp_name: str | None = None
        try:
            self.lock_path.parent.mkdir(parents=True, exist_ok=True)
            with tempfile.NamedTemporaryFile(
                mode="w",
                encoding="utf-8",
                dir=self.lock_path.parent,
                prefix=".forge-lock-",
                suffix=".tmp",
                delete=False,
            ) as handle:
                temp_name = handle.name
                json.dump(payload, handle, indent=2, sort_keys=True, ensure_ascii=False, default=str)
                handle.write("\n")
                handle.flush()
                os.fsync(handle.fileno())
            os.replace(temp_name, self.lock_path)
            temp_name = None
        except (OSError, TypeError, ValueError) as exc:
            raise LockfileError(f"Could not write lockfile {self.lock_path}: {exc}") from exc
        finally:
            if temp_name is not None:
                try:
                    Path(temp_name).unlink()
                except OSError:
                    pass

    def read(self) -> dict[str, Any] | None:
        if not self.lock_path.is_file():
            return None
        try:
            data = json.loads(self.lock_path.read_text(encoding="utf-8"))
        except (OSError, UnicodeError, json.JSONDecodeError) as exc:
            raise LockfileError(f"Corrupt lockfile {self.lock_path}: {exc}") from exc
        if not isinstance(data, dict) or not isinstance(data.get("targets"), dict):
            raise LockfileError(f"Invalid lockfile structure in {self.lock_path}")
        return data

    def pinned_digests(self) -> set[str]:
        """Return all blob digests pinned by the active lockfile."""
        data = self.read()
        if data is None:
            return set()
        pinned: set[str] = set()
        for entry in data["targets"].values():
            if not isinstance(entry, dict):
                continue
            for field in ("outputs", "output_digests", "verified_output_digests"):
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
        changes: dict[str, dict[str, Any]] = {}
        for name in sorted(set(current_entries) & set(locked)):
            old = locked[name]
            new = current_entries[name]
            if not isinstance(old, dict) or not isinstance(new, dict) or old != new:
                changed.append(name)
                if isinstance(old, dict) and isinstance(new, dict):
                    fields = sorted(set(old) | set(new))
                    changes[name] = {
                        field: {"locked": old.get(field), "current": new.get(field)}
                        for field in fields
                        if old.get(field) != new.get(field)
                    }
                else:
                    changes[name] = {"entry": {"locked": old, "current": new}}
        missing: set[str] = set()
        if has_blob is not None:
            # Use the same snapshot that was just read, rather than re-reading
            # the lockfile while an atomic replacement could be in flight.
            pinned: set[str] = set()
            for entry in locked.values():
                if not isinstance(entry, dict):
                    continue
                for field in ("outputs", "output_digests", "verified_output_digests"):
                    outputs = entry.get(field)
                    if isinstance(outputs, dict):
                        pinned.update(value for value in outputs.values() if isinstance(value, str))
            for digest in pinned:
                try:
                    if not has_blob(digest):
                        missing.add(digest)
                except Exception:
                    missing.add(digest)
        return {
            "ok": not added and not removed and not changed and not missing,
            "added": added,
            "removed": removed,
            "changed": changed,
            "missing_blobs": sorted(missing),
            "changes": changes,
        }
