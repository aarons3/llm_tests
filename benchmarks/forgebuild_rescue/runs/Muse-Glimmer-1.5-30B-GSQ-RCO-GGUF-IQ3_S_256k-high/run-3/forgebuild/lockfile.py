"""Build lockfile generation and verification (atomic writes)."""

from __future__ import annotations

import json
import os
import threading
from pathlib import Path
from typing import Any, Callable

from .errors import LockfileError


class LockfileManager:
    def __init__(self, lock_path: Path) -> None:
        self.lock_path = Path(lock_path)

    def write(self, entries: dict[str, dict[str, Any]]) -> None:
        payload = {"version": 1, "targets": entries}
        self.lock_path.parent.mkdir(parents=True, exist_ok=True)
        tmp = self.lock_path.with_name(
            f".{self.lock_path.name}.{os.getpid()}.{threading.get_ident()}.tmp"
        )
        try:
            tmp.write_text(json.dumps(payload, indent=2, sort_keys=True), encoding="utf-8")
            os.replace(tmp, self.lock_path)
        except BaseException:
            try:
                if tmp.exists():
                    tmp.unlink()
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
        """Return all blob digests pinned by the lockfile (if present)."""
        try:
            data = self.read()
        except (LockfileError, OSError):
            return set()
        if not data:
            return set()
        out: set[str] = set()

        def collect(obj: Any) -> None:
            if isinstance(obj, dict):
                for v in obj.values():
                    collect(v)
            elif isinstance(obj, str):
                if len(obj) == 64 and all(c in "0123456789abcdef" for c in obj.lower()):
                    out.add(obj)

        collect(data.get("targets", {}))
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
        changed = sorted(
            name for name in set(locked) & set(current_entries)
            if locked.get(name) != current_entries.get(name)
        )
        missing_blobs: list[str] = []
        if has_blob is not None:
            seen: set[str] = set()
            for entry in locked.values():
                if not isinstance(entry, dict):
                    continue
                outputs = entry.get("outputs")
                if isinstance(outputs, dict):
                    for digest in outputs.values():
                        if isinstance(digest, str) and digest not in seen:
                            seen.add(digest)
                            try:
                                if not has_blob(digest):
                                    missing_blobs.append(digest)
                            except Exception:
                                missing_blobs.append(digest)
            missing_blobs = sorted(set(missing_blobs))
        return {
            "ok": not added and not removed and not changed and not missing_blobs,
            "added": added,
            "removed": removed,
            "changed": changed,
            "missing_blobs": missing_blobs,
        }
