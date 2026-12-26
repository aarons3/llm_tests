"""Atomic, verified local content-addressed storage and action index."""

from __future__ import annotations

import copy
import json
import os
import re
import threading
from pathlib import Path
from typing import Any

from ._util import FileLock, atomic_write_json, atomic_write_bytes
from .errors import CacheError
from .hasher import sha256_bytes, sha256_file

_DIGEST_RE = re.compile(r"^[0-9a-f]{64}$")


class LocalCAS:
    def __init__(self, cache_dir: Path) -> None:
        self.cache_dir = Path(cache_dir)
        self.blobs_dir = self.cache_dir / "blobs"
        self.index_path = self.cache_dir / "action_cache.json"
        self._lock_path = self.cache_dir / "cas.lock"
        self.blobs_dir.mkdir(parents=True, exist_ok=True)
        self.cache_dir.mkdir(parents=True, exist_ok=True)
        self._actions: dict[str, dict[str, Any]] = {}
        self._index_signature: tuple[int, int, int] | None = None
        self._mutex = threading.RLock()
        self.warnings: list[str] = []
        self._load_index()

    @staticmethod
    def _signature(path: Path) -> tuple[int, int, int] | None:
        try:
            st = path.stat()
            return (st.st_mtime_ns, st.st_size, st.st_ino)
        except OSError:
            return None

    def _quarantine_index(self, exc: Exception) -> None:
        quarantine = self.index_path.with_name(self.index_path.name + ".corrupt")
        try:
            if self.index_path.exists():
                os.replace(self.index_path, quarantine)
            self.warnings.append(f"Quarantined corrupt action cache index: {exc}")
        except OSError as quarantine_exc:
            self.warnings.append(f"Could not quarantine action cache index: {quarantine_exc}")

    def _read_index(self, quarantine: bool = True) -> dict[str, dict[str, Any]]:
        if not self.index_path.is_file():
            return {}
        try:
            data = json.loads(self.index_path.read_text(encoding="utf-8"))
            if not isinstance(data, dict) or any(not isinstance(k, str) or not isinstance(v, dict) for k, v in data.items()):
                raise ValueError("action cache index must be an object of records")
            return data
        except (OSError, json.JSONDecodeError, ValueError) as exc:
            if quarantine:
                self._quarantine_index(exc)
                return {}
            return {}

    def _load_index(self) -> None:
        with self._mutex:
            self._actions = self._read_index()
            self._index_signature = self._signature(self.index_path)

    def _refresh(self, force: bool = False) -> None:
        signature = self._signature(self.index_path)
        if force or signature != self._index_signature:
            self._actions = self._read_index()
            self._index_signature = self._signature(self.index_path)

    def _save_index_locked(self) -> None:
        atomic_write_json(self.index_path, self._actions)
        self._index_signature = self._signature(self.index_path)

    def blob_path(self, digest: str) -> Path:
        if not isinstance(digest, str) or not _DIGEST_RE.fullmatch(digest):
            raise CacheError(f"Invalid CAS digest: {digest!r}")
        return self.blobs_dir / digest[:2] / digest

    def has_blob(self, digest: str) -> bool:
        try:
            path = self.blob_path(digest)
            return path.is_file() and sha256_file(path) == digest
        except (CacheError, OSError):
            return False

    def put_blob(self, data: bytes) -> str:
        digest = sha256_bytes(data)
        path = self.blob_path(digest)
        # Serialize mutation with GC and index publication across engine instances.
        with self._mutex, FileLock(self._lock_path):
            if path.is_file():
                try:
                    if sha256_file(path) == digest:
                        return digest
                except OSError:
                    pass
            atomic_write_bytes(path, data)
        return digest

    def put_file(self, src_path: Path) -> str:
        return self.put_blob(Path(src_path).read_bytes())

    def get_blob(self, digest: str) -> bytes:
        path = self.blob_path(digest)
        try:
            data = path.read_bytes()
        except OSError as exc:
            raise CacheError(f"Missing or unreadable CAS blob: {digest}: {exc}") from exc
        if sha256_bytes(data) != digest:
            raise CacheError(f"Corrupt CAS blob (SHA-256 mismatch): {digest}")
        return data

    def get_action(self, action_key: str) -> dict[str, Any] | None:
        with self._mutex:
            self._refresh()
            record = self._actions.get(action_key)
            return copy.deepcopy(record) if record is not None else None

    @staticmethod
    def _revision(record: dict[str, Any]) -> int:
        try:
            return int(record.get("revision", 0))
        except (TypeError, ValueError):
            return 0

    def _next_revision_locked(self) -> int:
        return max((self._revision(v) for v in self._actions.values()), default=0) + 1

    def put_action(self, action_key: str, record: dict[str, Any]) -> None:
        with self._mutex, FileLock(self._lock_path):
            self._refresh(force=True)
            stored = copy.deepcopy(record)
            stored["revision"] = self._next_revision_locked()
            self._actions[action_key] = stored
            self._save_index_locked()

    def put_actions(self, records: dict[str, dict[str, Any]]) -> None:
        """Merge and persist a batch without dropping sibling-engine entries."""
        if not records:
            return
        with self._mutex, FileLock(self._lock_path):
            self._refresh(force=True)
            revision = self._next_revision_locked()
            for action_key, record in records.items():
                stored = copy.deepcopy(record)
                stored["revision"] = revision
                revision += 1
                self._actions[action_key] = stored
            self._save_index_locked()

    def delete_action(self, action_key: str, expected: dict[str, Any] | None = None) -> None:
        with self._mutex, FileLock(self._lock_path):
            self._refresh(force=True)
            current = self._actions.get(action_key)
            if current is None:
                return
            if expected is not None and current.get("revision") != expected.get("revision"):
                return
            del self._actions[action_key]
            self._save_index_locked()

    def all_actions(self) -> dict[str, dict[str, Any]]:
        with self._mutex:
            # Snapshots used by GC/sync/watch/inspection must never depend on a
            # possibly stale stat signature from a sibling engine.
            self._refresh(force=True)
            return copy.deepcopy(self._actions)

    def latest_action(self, target_name: str, profile: str | None = None) -> dict[str, Any] | None:
        """Return the most recently published record for a target/profile."""
        records = self.all_actions()
        candidates = [
            record for record in records.values()
            if record.get("target") == target_name and (record.get("profile") or None) == profile
        ]
        if not candidates:
            return None
        return max(candidates, key=lambda r: (self._revision(r), str(r.get("action_key", ""))))

    def gc(self, keep_digests: set[str] | None = None) -> dict[str, int]:
        """Collect unreferenced blobs while preserving every action reference."""
        with self._mutex, FileLock(self._lock_path):
            self._refresh(force=True)
            keep = {d for d in (keep_digests or set()) if isinstance(d, str)}
            for record in self._actions.values():
                for field in ("outputs", "output_digests"):
                    outputs = record.get(field)
                    if isinstance(outputs, dict):
                        keep.update(d for d in outputs.values() if isinstance(d, str) and _DIGEST_RE.fullmatch(d))
            removed_blobs = 0
            freed_bytes = 0
            for path in list(self.blobs_dir.rglob("*")):
                if not path.is_file() or path.name in keep:
                    continue
                try:
                    freed_bytes += path.stat().st_size
                    path.unlink()
                    removed_blobs += 1
                except OSError:
                    pass
            return {"removed_blobs": removed_blobs, "freed_bytes": freed_bytes}

    def stats(self) -> dict[str, int]:
        """Read current disk state without writing, GC, or refreshing the index."""
        blob_count = 0
        total_bytes = 0
        try:
            paths = list(self.blobs_dir.rglob("*"))
        except OSError:
            paths = []
        for path in paths:
            try:
                if path.is_file():
                    blob_count += 1
                    total_bytes += path.stat().st_size
            except OSError:
                continue
        # Deliberately do not call _load_index/_quarantine_index here: stats is
        # read-only even when the index is damaged.
        actions = self._read_index(quarantine=False)
        return {"blobs": blob_count, "bytes": total_bytes, "actions": len(actions)}
