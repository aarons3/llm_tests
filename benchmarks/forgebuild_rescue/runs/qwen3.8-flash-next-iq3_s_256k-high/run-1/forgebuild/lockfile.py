"""Build lockfile generation and verification (Ticket #6).

Version 2 lockfiles record, per target, the exact action key, toolchain,
effective env, declared deps, dynamic deps and output blob digests. Writes are
atomic (temp file + os.replace) and `pinned_digests()` lets `gc()` keep every
blob the active lockfile depends on.
"""

from __future__ import annotations

import json
import os
import time
import uuid
from pathlib import Path
from typing import Any

from .errors import LockfileError


class LockfileManager:
    def __init__(self, lock_path: Path) -> None:
        self.lock_path = Path(lock_path)

    def write(self, entries: dict[str, dict[str, Any]], profile: str | None = None) -> None:
        payload = {
            "version": 2,
            "profile": profile,
            "targets": entries,
        }
        dest = self.lock_path
        dest.parent.mkdir(parents=True, exist_ok=True)
        tmp = dest.with_name(f".tmp-{uuid.uuid4().hex}")
        try:
            tmp.write_text(json.dumps(payload, indent=2, sort_keys=True), encoding="utf-8")
            for attempt in range(20):
                try:
                    os.replace(str(tmp), str(dest))
                    break
                except (PermissionError, OSError):
                    time.sleep(0.01 * (attempt + 1))
            else:
                raise LockfileError(f"Failed to publish lockfile {dest}")
        finally:
            if tmp.exists():
                try:
                    tmp.unlink()
                except OSError:
                    pass

    def read(self) -> dict[str, Any] | None:
        if not self.lock_path.is_file():
            return None
        try:
            data = json.loads(self.lock_path.read_text(encoding="utf-8"))
        except (OSError, ValueError) as exc:
            raise LockfileError(f"Corrupt lockfile {self.lock_path}: {exc}") from exc
        if not isinstance(data, dict) or not isinstance(data.get("targets"), dict):
            raise LockfileError(f"Invalid lockfile structure in {self.lock_path}")
        return data

    def pinned_digests(self) -> set[str]:
        """Return all CAS blob digests pinned by the lockfile (if present)."""
        data = self.read()
        if data is None:
            return set()
        pinned: set[str] = set()
        for entry in data["targets"].values():
            if not isinstance(entry, dict):
                continue
            outputs = entry.get("outputs")
            if isinstance(outputs, dict):
                pinned.update(d for d in outputs.values() if isinstance(d, str))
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
        changes: dict[str, list[str]] = {}
        for name in sorted(set(locked) & set(current_entries)):
            old, new = locked[name], current_entries[name]
            if old == new:
                continue
            fields = sorted(k for k in set(old) | set(new) if old.get(k) != new.get(k))
            changed.append(name)
            changes[name] = fields
        missing_blobs: list[str] = []
        if has_blob is not None:
            for name in sorted(locked):
                entry = locked[name]
                outputs = entry.get("outputs") if isinstance(entry, dict) else None
                if isinstance(outputs, dict):
                    for rel, digest in sorted(outputs.items()):
                        if isinstance(digest, str) and not has_blob(digest):
                            missing_blobs.append(f"{name}:{rel}")
        ok = not added and not removed and not changed and not missing_blobs
        return {
            "ok": ok,
            "added": added,
            "removed": removed,
            "changed": changed,
            "changes": changes,
            "missing_blobs": missing_blobs,
            "profile": data.get("profile"),
        }
