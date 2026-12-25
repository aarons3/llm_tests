"""Build lockfile generation and verification (atomic writes)."""

from __future__ import annotations

import json
import os
import threading
import uuid
from pathlib import Path
from typing import Any

from .errors import LockfileError


def _atomic_write(path: Path, data: bytes) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.parent / f".{path.name}.tmp.{os.getpid()}.{threading.get_ident()}.{uuid.uuid4().hex}"
    try:
        with tmp.open("wb") as fh:
            fh.write(data)
            fh.flush()
            try:
                os.fsync(fh.fileno())
            except OSError:
                pass
        os.replace(tmp, path)
    finally:
        try:
            if tmp.exists():
                tmp.unlink()
        except OSError:
            pass


class LockfileManager:
    def __init__(self, lock_path: Path) -> None:
        self.lock_path = Path(lock_path)

    def write(self, entries: dict[str, dict[str, Any]], profile: str | None = None) -> None:
        payload: dict[str, Any] = {"version": 1, "targets": entries}
        if profile is not None:
            payload["profile"] = profile
        _atomic_write(
            self.lock_path,
            json.dumps(payload, indent=2, sort_keys=True).encode("utf-8"),
        )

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
        try:
            data = self.read()
        except Exception:
            return set()
        if data is None:
            return set()
        out: set[str] = set()
        for entry in data.get("targets", {}).values():
            if not isinstance(entry, dict):
                continue
            for key in ("outputs", "output_digests"):
                val = entry.get(key)
                if isinstance(val, dict):
                    for v in val.values():
                        if isinstance(v, str):
                            out.add(v)
                elif isinstance(val, list):
                    for v in val:
                        if isinstance(v, str):
                            out.add(v)
            digests = entry.get("digests")
            if isinstance(digests, list):
                for v in digests:
                    if isinstance(v, str):
                        out.add(v)
        return out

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
        for name in sorted(set(locked) & set(current_entries)):
            if self._entry_differs(locked[name], current_entries[name]):
                changed.append(name)
        missing_blobs: list[str] = []
        if has_blob is not None:
            seen: set[str] = set()
            for entry in locked.values():
                if not isinstance(entry, dict):
                    continue
                digests: list[str] = []
                for key in ("outputs", "output_digests"):
                    val = entry.get(key)
                    if isinstance(val, dict):
                        digests.extend(v for v in val.values() if isinstance(v, str))
                for d in digests:
                    if d not in seen:
                        seen.add(d)
                        try:
                            if not has_blob(d):
                                missing_blobs.append(d)
                        except Exception:
                            missing_blobs.append(d)
            missing_blobs = sorted(set(missing_blobs))
        return {
            "ok": not added and not removed and not changed and not missing_blobs,
            "added": added,
            "removed": removed,
            "changed": changed,
            "missing_blobs": missing_blobs,
        }

    @staticmethod
    def _entry_differs(locked: Any, current: Any) -> bool:
        if not isinstance(locked, dict) or not isinstance(current, dict):
            return locked != current
        for key in ("action", "toolchain", "action_key"):
            if key in locked and key in current and locked[key] != current[key]:
                return True
        if "deps" in locked and "deps" in current:
            if sorted(locked["deps"]) != sorted(current["deps"]):
                return True
        for key in ("env", "params"):
            if key in locked and key in current and locked[key] != current[key]:
                return True
        # Output digests: only compare when both sides have a non-empty dict,
        # so a lockfile written before a build (unknown digests) does not
        # spuriously report drift solely for acquiring digests.
        for key in ("outputs", "output_digests"):
            if key in locked and key in current:
                lv, cv = locked[key], current[key]
                if isinstance(lv, dict) and isinstance(cv, dict) and lv and cv and lv != cv:
                    return True
        return False
