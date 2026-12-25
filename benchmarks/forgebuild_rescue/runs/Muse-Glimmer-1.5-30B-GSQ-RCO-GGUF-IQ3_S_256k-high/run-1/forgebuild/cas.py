"""Local Content-Addressed Store (CAS) and action cache index.

Safety properties:
- Blob writes are atomic (temp file in the destination directory +
  ``os.replace``) and verified on read.
- ``action_cache.json`` writes are atomic, reload-merged under a
  process-wide threading lock plus a portable mkdir-based file lock, so
  multiple ``LocalCAS`` / ``BuildEngine`` instances sharing a cache dir
  never clobber each other's entries.
- A corrupt/truncated index is quarantined (renamed aside) instead of
  crashing startup.
- ``put_action`` can be batched (``begin_batch``/``end_batch``) so a
  build of N targets rewrites the index once, not N times.
"""

from __future__ import annotations

import hashlib
import json
import os
import random
import threading
import time
from pathlib import Path
from typing import Any

from .errors import CacheError
from .hasher import sha256_bytes, sha256_file

_LOCKS_REGISTRY: dict[str, threading.Lock] = {}
_REGISTRY_LOCK = threading.Lock()


def _global_lock(cache_dir: Path) -> threading.Lock:
    key = str(Path(cache_dir).resolve())
    with _REGISTRY_LOCK:
        lock = _LOCKS_REGISTRY.get(key)
        if lock is None:
            lock = threading.Lock()
            _LOCKS_REGISTRY[key] = lock
        return lock


def _atomic_write_bytes(dest: Path, data: bytes) -> None:
    dest.parent.mkdir(parents=True, exist_ok=True)
    tmp = dest.parent / f".{dest.name}.tmp.{os.getpid()}.{threading.get_ident()}.{random.randint(0, 1 << 30)}"
    try:
        with tmp.open("wb") as fh:
            fh.write(data)
            fh.flush()
            try:
                os.fsync(fh.fileno())
            except OSError:
                pass
        os.replace(tmp, dest)
    except BaseException:
        try:
            tmp.unlink(missing_ok=True)
        except OSError:
            pass
        raise


class _FileLock:
    """Portable mkdir-based mutex (works on POSIX and Windows)."""

    def __init__(self, lock_dir: Path) -> None:
        self.lock_dir = lock_dir

    def __enter__(self) -> None:
        deadline = time.monotonic() + 30.0
        while True:
            try:
                os.mkdir(self.lock_dir)
                return
            except FileExistsError:
                if time.monotonic() > deadline:
                    raise CacheError(f"Timed out acquiring CAS lock: {self.lock_dir}")
                time.sleep(0.005)
            except OSError as exc:
                raise CacheError(f"Cannot acquire CAS lock {self.lock_dir}: {exc}") from exc

    def __exit__(self, *exc: Any) -> None:
        try:
            os.rmdir(self.lock_dir)
        except OSError:
            pass


class LocalCAS:
    def __init__(self, cache_dir: Path) -> None:
        self.cache_dir = Path(cache_dir)
        self.blobs_dir = self.cache_dir / "blobs"
        self.index_path = self.cache_dir / "action_cache.json"
        self.blobs_dir.mkdir(parents=True, exist_ok=True)
        self._actions: dict[str, dict[str, Any]] = {}
        self._pending: dict[str, dict[str, Any]] = {}
        self._batch_depth = 0
        self._index_stamp: tuple[int, int] | None = None
        self._target_index: dict[str, str] = {}
        self._lock = _global_lock(self.cache_dir)
        self._refresh(force=True)

    # ---- index loading / refresh ----
    def _load_disk(self) -> dict[str, Any]:
        if not self.index_path.is_file():
            return {}
        try:
            data = json.loads(self.index_path.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError):
            self._quarantine_index()
            return {}
        if not isinstance(data, dict):
            self._quarantine_index()
            return {}
        return data

    def _quarantine_index(self) -> None:
        base = self.index_path.with_suffix(".json.corrupt")
        dest = base
        n = 1
        while dest.exists():
            dest = self.cache_dir / f"action_cache.json.corrupt-{n}"
            n += 1
        try:
            os.replace(self.index_path, dest)
        except OSError:
            pass

    def _stamp(self) -> tuple[int, int] | None:
        try:
            st = self.index_path.stat()
        except OSError:
            return None
        return (st.st_mtime_ns, st.st_size)

    def _refresh(self, force: bool = False) -> None:
        if not force and self._stamp() == self._index_stamp:
            return
        data = self._load_disk()
        if self._batch_depth > 0 and self._pending:
            for k, v in self._pending.items():
                data[k] = dict(v)
        self._actions = data
        self._index_stamp = self._stamp()
        self._rebuild_target_index()

    def _rebuild_target_index(self) -> None:
        idx: dict[str, str] = {}
        for key, rec in self._actions.items():
            if isinstance(rec, dict) and isinstance(rec.get("target"), str):
                idx[rec["target"]] = key  # later entries win (insertion order)
        self._target_index = idx

    def _save_index_locked(self) -> None:
        # Caller must hold _lock and _FileLock.
        data = json.dumps(self._actions, indent=2, sort_keys=True).encode("utf-8")
        _atomic_write_bytes(self.index_path, data)
        self._index_stamp = self._stamp()
        self._rebuild_target_index()

    def _index_lock(self):
        return self._lock

    # ---- batching ----
    def begin_batch(self) -> None:
        with self._lock:
            self._batch_depth += 1

    def end_batch(self) -> None:
        with self._lock:
            self._batch_depth = max(0, self._batch_depth - 1)
            if self._batch_depth == 0 and self._pending:
                self._flush_pending_locked()
            elif self._batch_depth == 0:
                self._pending.clear()

    def flush(self) -> None:
        with self._lock:
            if self._batch_depth > 0:
                return
            if self._pending:
                self._flush_pending_locked()

    def _flush_pending_locked(self) -> None:
        pending = dict(self._pending)
        self._pending.clear()
        with _FileLock(self.cache_dir / ".action_cache.lock"):
            disk = self._load_disk()
            for k, v in pending.items():
                disk[k] = dict(v)
            self._actions = disk
            self._save_index_locked()

    # ---- blobs ----
    def blob_path(self, digest: str) -> Path:
        return self.blobs_dir / digest[:2] / digest

    def has_blob(self, digest: str) -> bool:
        return self.blob_path(digest).is_file()

    def verify_blob(self, digest: str) -> bool:
        p = self.blob_path(digest)
        if not p.is_file():
            return False
        try:
            return sha256_file(p) == digest
        except OSError:
            return False

    def put_blob(self, data: bytes) -> str:
        digest = sha256_bytes(data)
        p = self.blob_path(digest)
        if p.is_file():
            # Heal a corrupt existing blob, otherwise keep it.
            try:
                if sha256_file(p) == digest:
                    return digest
            except OSError:
                pass
        _atomic_write_bytes(p, data)
        return digest

    def put_file(self, src_path: Path) -> str:
        return self.put_blob(Path(src_path).read_bytes())

    def get_blob(self, digest: str) -> bytes:
        p = self.blob_path(digest)
        if not p.is_file():
            raise CacheError(f"Missing CAS blob: {digest}")
        try:
            data = p.read_bytes()
        except OSError as exc:
            raise CacheError(f"Cannot read CAS blob {digest}: {exc}") from exc
        if sha256_bytes(data) != digest:
            raise CacheError(f"Corrupt CAS blob (hash mismatch): {digest}")
        return data

    # ---- actions ----
    def get_action(self, action_key: str) -> dict[str, Any] | None:
        if self._batch_depth > 0 and action_key in self._pending:
            return dict(self._pending[action_key])
        self._refresh()
        rec = self._actions.get(action_key)
        return dict(rec) if rec is not None else None

    def get_action_by_target(self, target_name: str) -> dict[str, Any] | None:
        if self._batch_depth > 0:
            # Pending entries take precedence (most recent).
            for key in reversed(list(self._pending.keys())):
                rec = self._pending[key]
                if isinstance(rec, dict) and rec.get("target") == target_name:
                    return dict(rec)
            self._refresh()
        else:
            self._refresh()
        key = self._target_index.get(target_name)
        if key is None:
            # Fallback scan (index built from _actions already; keep safe).
            for k, rec in self._actions.items():
                if isinstance(rec, dict) and rec.get("target") == target_name:
                    key = k
            if key is None:
                return None
        rec = self._actions.get(key)
        return dict(rec) if rec is not None else None

    def put_action(self, action_key: str, record: dict[str, Any]) -> None:
        if self._batch_depth > 0:
            with self._lock:
                self._pending[action_key] = dict(record)
                self._actions[action_key] = dict(record)
                if isinstance(record, dict) and isinstance(record.get("target"), str):
                    self._target_index[record["target"]] = action_key
            return
        with self._lock:
            with _FileLock(self.cache_dir / ".action_cache.lock"):
                self._actions = self._load_disk()
                self._actions[action_key] = dict(record)
                self._save_index_locked()

    def delete_action(self, action_key: str) -> None:
        if self._batch_depth > 0:
            with self._lock:
                self._pending.pop(action_key, None)
                self._actions.pop(action_key, None)
            return
        with self._lock:
            with _FileLock(self.cache_dir / ".action_cache.lock"):
                self._actions = self._load_disk()
                if action_key in self._actions:
                    del self._actions[action_key]
                    self._save_index_locked()

    def all_actions(self) -> dict[str, dict[str, Any]]:
        self._refresh()
        return {k: dict(v) for k, v in self._actions.items()}

    def gc(self, keep_digests: set[str] | None = None) -> dict[str, int]:
        keep = set(keep_digests or set())
        self._refresh()
        for rec in self._actions.values():
            if isinstance(rec, dict):
                outs = rec.get("outputs")
                if isinstance(outs, dict):
                    keep.update(outs.values())
        removed_blobs = 0
        freed_bytes = 0
        if not self.blobs_dir.is_dir():
            return {"removed_blobs": 0, "freed_bytes": 0}
        for p in list(self.blobs_dir.rglob("*")):
            if p.is_file() and p.name not in keep:
                try:
                    freed_bytes += p.stat().st_size
                    p.unlink()
                    removed_blobs += 1
                except OSError:
                    pass
        return {"removed_blobs": removed_blobs, "freed_bytes": freed_bytes}

    def stats(self) -> dict[str, int]:
        # Read-only: no writes, no index mutation beyond a stamp check.
        self._refresh()
        blob_count = 0
        total_bytes = 0
        if self.blobs_dir.is_dir():
            for p in self.blobs_dir.rglob("*"):
                if p.is_file():
                    blob_count += 1
                    try:
                        total_bytes += p.stat().st_size
                    except OSError:
                        pass
        return {
            "blobs": blob_count,
            "bytes": total_bytes,
            "actions": len(self._actions),
        }
