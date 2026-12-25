"""Build lockfile generation and verification."""

from __future__ import annotations

import json
import os
import uuid
from pathlib import Path
from typing import Any, Callable

from .errors import LockfileError


def _entry_digests(entry: Any) -> list[str]:
    digests: list[str] = []
    if isinstance(entry, dict):
        for key in ("outputs", "output_digests"):
            vals = entry.get(key)
            if isinstance(vals, dict):
                digests.extend(str(v) for v in vals.values())
            elif isinstance(vals, list):
                digests.extend(str(v) for v in vals)
        extra = entry.get("digests")
        if isinstance(extra, list):
            digests.extend(str(v) for v in extra)
    return digests


def _normalized(entry: dict[str, Any]) -> dict[str, Any]:
    keys = ("action", "action_key", "toolchain", "env", "params", "deps", "outputs", "output_digests")
    return {k: entry.get(k) for k in keys if k in entry}


class LockfileManager:
    def __init__(self, lock_path: Path) -> None:
        self.lock_path = Path(lock_path)

    def write(self, entries: dict[str, dict[str, Any]], profile: str | None = None) -> None:
        payload: dict[str, Any] = {"version": 1, "targets": entries}
        if profile is not None:
            payload["profile"] = profile
        self.lock_path.parent.mkdir(parents=True, exist_ok=True)
        tmp = self.lock_path.parent / f".forge.lock.tmp.{os.getpid()}.{uuid.uuid4().hex}"
        try:
            with tmp.open("w", encoding="utf-8") as fh:
                json.dump(payload, fh, indent=2, sort_keys=True)
                fh.flush()
                try:
                    os.fsync(fh.fileno())
                except OSError:
                    pass
            os.replace(tmp, self.lock_path)
        finally:
            try:
                if tmp.exists():
                    tmp.unlink()
            except OSError:
                pass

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
        except LockfileError:
            return set()
        if data is None:
            return set()
        out: set[str] = set()
        for entry in data.get("targets", {}).values():
            out.update(_entry_digests(entry))
        return out

    def verify(
        self,
        current_entries: dict[str, dict[str, Any]],
        has_blob: Callable[[str], bool] | None = None,
    ) -> dict[str, Any]:
        data = self.read()
        if data is None:
            raise LockfileError(f"Lockfile not found: {self.lock_path}")
        locked = data["targets"]
        added = sorted(set(current_entries) - set(locked))
        removed = sorted(set(locked) - set(current_entries))
        changed: list[str] = []
        for name in sorted(set(current_entries) & set(locked)):
            if _normalized(current_entries[name]) != _normalized(locked[name]):
                changed.append(name)
        missing_blobs: list[str] = []
        if has_blob is not None:
            seen: set[str] = set()
            for entry in locked.values():
                for dig in _entry_digests(entry):
                    if dig in seen:
                        continue
                    seen.add(dig)
                    try:
                        if not has_blob(dig):
                            missing_blobs.append(dig)
                    except Exception:
                        missing_blobs.append(dig)
        missing_blobs.sort()
        ok = not added and not removed and not changed and not missing_blobs
        return {
            "ok": ok,
            "added": added,
            "removed": removed,
            "changed": changed,
            "missing_blobs": missing_blobs,
        }
