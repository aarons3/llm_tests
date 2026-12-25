"""Build lockfile generation and verification.

``forge.lock`` records, per target, the exact action key, output digests,
toolchain, action name, declared deps, env and source fingerprint.  The file
is written atomically (temp file + ``os.replace`` in the target directory) so
readers never see a partial lockfile.  :meth:`LockfileManager.verify` reports
precise drift (``added`` / ``removed`` / ``changed`` targets and
``missing_blobs``), and :meth:`LockfileManager.pinned_digests` feeds CAS
garbage collection so pinned artifacts are never collected.
"""

from __future__ import annotations

import json
import os
import uuid
from pathlib import Path
from typing import Any, Callable

from .errors import LockfileError

LOCKFILE_VERSION = 2


class LockfileManager:
    def __init__(self, lock_path: Path) -> None:
        self.lock_path = Path(lock_path)

    # ------------------------------------------------------------------ #

    def _atomic_write(self, text: str) -> None:
        self.lock_path.parent.mkdir(parents=True, exist_ok=True)
        tmp = self.lock_path.with_name(
            f"{self.lock_path.name}.tmp-{os.getpid()}-{uuid.uuid4().hex}"
        )
        try:
            tmp.write_text(text, encoding="utf-8")
            os.replace(tmp, self.lock_path)
        finally:
            if tmp.exists():
                try:
                    tmp.unlink()
                except OSError:
                    pass

    def write(self, entries: dict[str, dict[str, Any]]) -> None:
        payload = {
            "version": LOCKFILE_VERSION,
            "targets": entries,
        }
        self._atomic_write(json.dumps(payload, indent=2, sort_keys=True))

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
        data = self.read()
        if data is None:
            return set()
        pinned: set[str] = set()
        for entry in data["targets"].values():
            if not isinstance(entry, dict):
                continue
            outputs = entry.get("outputs")
            if isinstance(outputs, dict):
                for digest in outputs.values():
                    if isinstance(digest, str):
                        pinned.add(digest)
        return pinned

    # ------------------------------------------------------------------ #

    @staticmethod
    def _diff_entry(locked: dict[str, Any], current: dict[str, Any]) -> list[str]:
        changed_fields: list[str] = []
        for field in ("action_key", "action", "toolchain", "deps", "outputs", "env", "sources", "dyndeps"):
            if locked.get(field) != current.get(field):
                changed_fields.append(field)
        return changed_fields

    def verify(
        self,
        current_entries: dict[str, dict[str, Any]],
        has_blob: Callable[[str], bool] | None = None,
    ) -> dict[str, Any]:
        data = self.read()
        if data is None:
            raise LockfileError(f"Lockfile not found: {self.lock_path}")
        locked: dict[str, Any] = data["targets"]

        added = sorted(set(current_entries) - set(locked))
        removed = sorted(set(locked) - set(current_entries))

        changed: list[str] = []
        changed_details: dict[str, list[str]] = {}
        for name in sorted(set(current_entries) & set(locked)):
            locked_entry = locked[name]
            current_entry = current_entries[name]
            if not isinstance(locked_entry, dict):
                changed.append(name)
                changed_details[name] = ["<invalid lock entry>"]
                continue
            fields = self._diff_entry(locked_entry, current_entry)
            if fields:
                changed.append(name)
                changed_details[name] = fields

        missing_blobs: list[dict[str, str]] = []
        if has_blob is not None:
            for name in sorted(locked):
                entry = locked[name]
                if not isinstance(entry, dict):
                    continue
                outputs = entry.get("outputs")
                if not isinstance(outputs, dict):
                    continue
                for rel, digest in sorted(outputs.items()):
                    if not isinstance(digest, str) or not digest:
                        continue
                    try:
                        present = has_blob(digest)
                    except Exception:
                        present = False
                    if not present:
                        missing_blobs.append({"target": name, "output": str(rel), "digest": digest})

        return {
            "ok": not added and not removed and not changed and not missing_blobs,
            "added": added,
            "removed": removed,
            "changed": changed,
            "changed_details": changed_details,
            "missing_blobs": missing_blobs,
        }
