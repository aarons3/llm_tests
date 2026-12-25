"""Build lockfile generation and verification (atomic writes)."""

from __future__ import annotations

import json
import os
import random
import threading
from pathlib import Path
from typing import Any

from .errors import LockfileError


class LockfileManager:
    def __init__(self, lock_path: Path) -> None:
        self.lock_path = Path(lock_path)

    def write(self, entries: dict[str, dict[str, Any]], profile: str | None = None) -> None:
        payload: dict[str, Any] = {"version": 1, "targets": entries}
        if profile is not None:
            payload["profile"] = profile
        data = json.dumps(payload, indent=2, sort_keys=True).encode("utf-8")
        self.lock_path.parent.mkdir(parents=True, exist_ok=True)
        tmp = self.lock_path.parent / f".{self.lock_path.name}.tmp.{os.getpid()}.{threading.get_ident()}.{random.randint(0, 1 << 30)}"
        try:
            with tmp.open("wb") as fh:
                fh.write(data)
                fh.flush()
                try:
                    os.fsync(fh.fileno())
                except OSError:
                    pass
            os.replace(tmp, self.lock_path)
        except BaseException:
            try:
                tmp.unlink(missing_ok=True)
            except OSError:
                pass
            raise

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
        """Return all blob digests pinned by the lockfile (if present/valid)."""
        try:
            data = self.read()
        except LockfileError:
            return set()
        if data is None:
            return set()
        pinned: set[str] = set()
        for entry in data.get("targets", {}).values():
            if isinstance(entry, dict):
                outs = entry.get("outputs")
                if isinstance(outs, dict):
                    pinned.update(v for v in outs.values() if isinstance(v, str))
        return pinned

    def verify(self, current_entries: dict[str, dict[str, Any]], has_blob: Any = None) -> dict[str, Any]:
        data = self.read()
        if data is None:
            raise LockfileError(f"Lockfile not found: {self.lock_path}")
        locked = data["targets"]
        added = sorted(set(current_entries) - set(locked))
        removed = sorted(set(locked) - set(current_entries))
        changed: list[str] = []
        for name in sorted(set(locked) & set(current_entries)):
            if locked[name] != current_entries[name]:
                changed.append(name)
        missing_blobs: list[str] = []
        if has_blob is not None:
            seen: set[str] = set()
            for name in sorted(locked):
                entry = locked[name]
                if isinstance(entry, dict) and isinstance(entry.get("outputs"), dict):
                    for dig in entry["outputs"].values():
                        if dig in seen:
                            continue
                        seen.add(dig)
                        try:
                            present = bool(has_blob(dig))
                        except Exception:
                            present = False
                        if not present:
                            missing_blobs.append(dig)
        missing_blobs.sort()
        return {
            "ok": not added and not removed and not changed and not missing_blobs,
            "added": added,
            "removed": removed,
            "changed": changed,
            "missing_blobs": missing_blobs,
        }
