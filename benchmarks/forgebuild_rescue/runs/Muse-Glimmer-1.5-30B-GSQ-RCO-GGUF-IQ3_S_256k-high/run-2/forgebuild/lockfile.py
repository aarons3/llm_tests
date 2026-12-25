"""Build lockfile generation and verification (atomic writes)."""
from __future__ import annotations

import json
import os
import time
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
        tmp = self.lock_path.parent / f".{self.lock_path.name}.tmp-{os.getpid()}-{time.time_ns()}"
        try:
            with tmp.open("wb") as fh:
                fh.write(data); fh.flush()
                try: os.fsync(fh.fileno())
                except OSError: pass
            os.replace(tmp, self.lock_path)
        finally:
            try:
                if tmp.exists(): tmp.unlink()
            except OSError: pass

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
        try:
            data = self.read()
        except Exception:
            return set()
        if not data:
            return set()
        out: set[str] = set()
        for entry in data.get("targets", {}).values():
            if isinstance(entry, dict):
                outs = entry.get("outputs") or entry.get("output_digests") or {}
                if isinstance(outs, dict):
                    out.update(v for v in outs.values() if isinstance(v, str))
                elif isinstance(outs, list):
                    out.update(v for v in outs if isinstance(v, str))
        return out

    def verify(self, current_entries: dict[str, dict[str, Any]], has_blob: Any = None) -> dict[str, Any]:
        data = self.read()
        if data is None:
            raise LockfileError(f"Lockfile not found: {self.lock_path}")
        locked = data["targets"]
        added = sorted(set(current_entries) - set(locked))
        removed = sorted(set(locked) - set(current_entries))
        changed: list[str] = []
        for name in sorted(set(locked) & set(current_entries)):
            if _entry_differs(locked[name], current_entries[name]):
                changed.append(name)
        missing_blobs: list[str] = []
        if has_blob is not None:
            digests: set[str] = set()
            for entry in locked.values():
                if isinstance(entry, dict):
                    outs = entry.get("outputs") or entry.get("output_digests") or {}
                    if isinstance(outs, dict):
                        digests.update(v for v in outs.values() if isinstance(v, str))
            for d in sorted(digests):
                try:
                    if not has_blob(d):
                        missing_blobs.append(d)
                except Exception:
                    missing_blobs.append(d)
        ok = not added and not removed and not changed and not missing_blobs
        return {"ok": ok, "added": added, "removed": removed, "changed": changed, "missing_blobs": missing_blobs}


def _entry_differs(a: Any, b: Any) -> bool:
    if not isinstance(a, dict) or not isinstance(b, dict):
        return a != b
    for key in ("action", "toolchain", "deps", "env", "params", "action_key"):
        if key in a or key in b:
            if a.get(key) != b.get(key):
                return True
    # Outputs: compare only when at least one side has non-empty digests.
    ao = a.get("outputs") or a.get("output_digests") or {}
    bo = b.get("outputs") or b.get("output_digests") or {}
    if ao and bo and ao != bo:
        return True
    return False
