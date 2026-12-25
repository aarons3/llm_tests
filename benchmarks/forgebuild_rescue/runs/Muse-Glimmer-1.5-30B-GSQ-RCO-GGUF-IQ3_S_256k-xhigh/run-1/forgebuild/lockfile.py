"""Build lockfile generation and verification."""

from __future__ import annotations

import json
import os
import threading
import time
from pathlib import Path
from typing import Any

from .errors import LockfileError


def _atomic_write_text(dest: Path, text: str) -> None:
    dest.parent.mkdir(parents=True, exist_ok=True)
    tmp = dest.parent / f".{dest.name}.tmp-{os.getpid()}-{threading.get_ident()}-{time.time_ns()}"
    try:
        with tmp.open("w", encoding="utf-8", newline="") as fh:
            fh.write(text)
            fh.flush()
            try:
                os.fsync(fh.fileno())
            except OSError:
                pass
        os.replace(tmp, dest)
    except BaseException:
        try:
            if tmp.exists():
                tmp.unlink()
        except OSError:
            pass
        raise


class LockfileManager:
    def __init__(self, lock_path: Path) -> None:
        self.lock_path = Path(lock_path)

    def write(self, entries: dict[str, dict[str, Any]]) -> None:
        payload = {
            "version": 1,
            "targets": entries,
        }
        _atomic_write_text(self.lock_path, json.dumps(payload, indent=2, sort_keys=True))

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
        result: set[str] = set()
        for entry in data.get("targets", {}).values():
            if not isinstance(entry, dict):
                continue
            for field in ("outputs", "output_digests", "digests"):
                v = entry.get(field)
                if isinstance(v, dict):
                    for val in v.values():
                        if isinstance(val, str):
                            result.add(val)
                elif isinstance(v, list):
                    for val in v:
                        if isinstance(val, str):
                            result.add(val)
        return result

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
        missing_blobs: set[str] = set()

        def _norm(entry: dict[str, Any]) -> dict[str, Any]:
            # Outputs are cache-dependent; only treat them as drift when
            # both sides have non-empty output maps.
            e = dict(entry)
            return e

        for name in sorted(set(locked) & set(current_entries)):
            locked_e = locked[name]
            cur_e = current_entries[name]
            if not isinstance(locked_e, dict) or not isinstance(cur_e, dict):
                if locked_e != cur_e:
                    changed.append(name)
                continue
            # Compare everything except outputs, then handle outputs specially
            locked_cmp = {k: v for k, v in locked_e.items() if k not in ("outputs", "output_digests")}
            cur_cmp = {k: v for k, v in cur_e.items() if k not in ("outputs", "output_digests")}
            if locked_cmp != cur_cmp:
                changed.append(name)
                continue
            # If both have non-empty output maps and they differ -> changed
            lo = locked_e.get("outputs") or locked_e.get("output_digests")
            co = cur_e.get("outputs") or cur_e.get("output_digests")
            if isinstance(lo, dict) and isinstance(co, dict) and lo and co and lo != co:
                changed.append(name)

        if has_blob is not None:
            for entry in locked.values():
                if not isinstance(entry, dict):
                    continue
                for field in ("outputs", "output_digests"):
                    outs = entry.get(field)
                    if isinstance(outs, dict):
                        for digest in outs.values():
                            if isinstance(digest, str):
                                try:
                                    if not has_blob(digest):
                                        missing_blobs.add(digest)
                                except Exception:
                                    missing_blobs.add(digest)

        return {
            "ok": not added and not removed and not changed and not missing_blobs,
            "added": added,
            "removed": removed,
            "changed": sorted(changed),
            "missing_blobs": sorted(missing_blobs),
        }
