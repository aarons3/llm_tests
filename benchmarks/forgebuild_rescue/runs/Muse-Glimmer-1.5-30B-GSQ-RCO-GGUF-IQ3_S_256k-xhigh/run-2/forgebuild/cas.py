"""Local Content-Addressed Store (CAS) and action cache index.

Safety properties:
- Blob reads verify SHA-256; corrupt/missing blobs raise CacheError.
- Blob / index writes are atomic (temp file in the target directory +
  os.replace) and guarded by a per-cache-dir lock shared by all
  LocalCAS instances in this process.
- Index mutations reload-and-merge from disk first, so two BuildEngine
  instances sharing one cache_dir never clobber each other's entries.
- Corrupt action_cache.json / dynamic_deps.json are quarantined, not fatal.
- put_action batches index rewrites (flush every 32 dirty entries, plus
  explicit flush()) to avoid O(N^2) full-file rewrites on large builds.
"""

from __future__ import annotations

import json
import os
import threading
import uuid
from pathlib import Path
from typing import Any

from .errors import CacheError
from .hasher import sha256_bytes, sha256_file

_FLUSH_THRESHOLD = 32

_registry_lock = threading.Lock()
_locks: dict[str, threading.RLock] = {}


def _lock_for(key: str) -> threading.RLock:
    with _registry_lock:
        lock = _locks.get(key)
        if lock is None:
            lock = threading.RLock()
            _locks[key] = lock
        return lock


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


def _fingerprint(path: Path) -> tuple[int, int, int] | None:
    try:
        st = path.stat()
        return (st.st_size, st.st_mtime_ns, getattr(st, "st_ino", 0))
    except OSError:
        return None


class LocalCAS:
    def __init__(self, cache_dir: Path) -> None:
        self.cache_dir = Path(cache_dir)
        self.blobs_dir = self.cache_dir / "blobs"
        self.index_path = self.cache_dir / "action_cache.json"
        self.dynamic_path = self.cache_dir / "dynamic_deps.json"
        self.blobs_dir.mkdir(parents=True, exist_ok=True)
        self._lock = _lock_for(str(self.cache_dir.resolve()))
        self._actions: dict[str, dict[str, Any]] = {}
        self._dynamic: dict[str, dict[str, str]] = {}
        self._index_fp: tuple[int, int, int] | None = None
        self._dynamic_fp: tuple[int, int, int] | None = None
        self._dirty_actions: set[str] = set()
        self._dirty_dynamic: set[str] = set()
        self._deleted_actions: set[str] = set()
        self._deleted_dynamic: set[str] = set()
        with self._lock:
            self._refresh_index_locked()
            self._refresh_dynamic_locked()

    # -- internal refresh / quarantine ---------------------------------
    def _quarantine(self, path: Path) -> None:
        candidate = path.with_name(path.name + ".corrupt")
        i = 1
        while candidate.exists():
            candidate = path.with_name(f"{path.name}.corrupt.{i}")
            i += 1
        try:
            os.replace(path, candidate)
        except OSError:
            try:
                path.unlink()
            except OSError:
                pass

    def _refresh_index_locked(self) -> None:
        fp = _fingerprint(self.index_path)
        if fp is not None and fp == self._index_fp:
            # File unchanged since last load/flush; dirty entries live in memory.
            return
        if fp is None:
            if not self._dirty_actions and not self._deleted_actions:
                self._actions = {}
            self._index_fp = None
            return
        try:
            data = json.loads(self.index_path.read_text(encoding="utf-8"))
            if not isinstance(data, dict):
                raise ValueError("index is not an object")
        except (OSError, json.JSONDecodeError, ValueError):
            self._quarantine(self.index_path)
            loaded: dict[str, Any] = {}
            fp = None
        else:
            loaded = data
        merged: dict[str, dict[str, Any]] = {}
        for k, v in loaded.items():
            if isinstance(v, dict):
                merged[k] = dict(v)
        for k in self._dirty_actions:
            if k in self._actions:
                merged[k] = dict(self._actions[k])
        for k in self._deleted_actions:
            merged.pop(k, None)
        self._actions = merged
        self._index_fp = fp

    def _refresh_dynamic_locked(self) -> None:
        fp = _fingerprint(self.dynamic_path)
        if fp is not None and fp == self._dynamic_fp:
            return
        if fp is None:
            if not self._dirty_dynamic and not self._deleted_dynamic:
                self._dynamic = {}
            self._dynamic_fp = None
            return
        try:
            data = json.loads(self.dynamic_path.read_text(encoding="utf-8"))
            if not isinstance(data, dict):
                raise ValueError("dynamic index is not an object")
        except (OSError, json.JSONDecodeError, ValueError):
            self._quarantine(self.dynamic_path)
            loaded: dict[str, Any] = {}
            fp = None
        else:
            loaded = data
        merged: dict[str, dict[str, str]] = {}
        for k, v in loaded.items():
            if isinstance(v, dict):
                merged[k] = {str(a): str(b) for a, b in v.items()}
        for k in self._dirty_dynamic:
            if k in self._dynamic:
                merged[k] = dict(self._dynamic[k])
        for k in self._deleted_dynamic:
            merged.pop(k, None)
        self._dynamic = merged
        self._dynamic_fp = fp

    def _save_index_locked(self) -> None:
        payload = json.dumps(self._actions, indent=2, sort_keys=True).encode("utf-8")
        _atomic_write(self.index_path, payload)
        self._index_fp = _fingerprint(self.index_path)
        self._dirty_actions.clear()
        self._deleted_actions.clear()

    def _save_dynamic_locked(self) -> None:
        payload = json.dumps(self._dynamic, indent=2, sort_keys=True).encode("utf-8")
        _atomic_write(self.dynamic_path, payload)
        self._dynamic_fp = _fingerprint(self.dynamic_path)
        self._dirty_dynamic.clear()
        self._deleted_dynamic.clear()

    def flush(self) -> None:
        with self._lock:
            if self._dirty_actions or self._deleted_actions:
                self._save_index_locked()
            if self._dirty_dynamic or self._deleted_dynamic:
                self._save_dynamic_locked()

    # -- blobs ----------------------------------------------------------
    def blob_path(self, digest: str) -> Path:
        return self.blobs_dir / digest[:2] / digest

    def has_blob(self, digest: str) -> bool:
        return self.blob_path(digest).is_file()

    def put_blob(self, data: bytes) -> str:
        digest = sha256_bytes(data)
        p = self.blob_path(digest)
        with self._lock:
            if p.is_file():
                try:
                    if sha256_file(p) == digest:
                        return digest
                except OSError:
                    pass
            _atomic_write(p, data)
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
            raise CacheError(f"Unreadable CAS blob {digest}: {exc}") from exc
        if sha256_bytes(data) != digest:
            raise CacheError(f"Corrupt CAS blob: {digest}")
        return data

    # -- action index ---------------------------------------------------
    def get_action(self, action_key: str) -> dict[str, Any] | None:
        with self._lock:
            self._refresh_index_locked()
            rec = self._actions.get(action_key)
            return dict(rec) if rec is not None else None

    def put_action(self, action_key: str, record: dict[str, Any]) -> None:
        with self._lock:
            self._refresh_index_locked()
            self._actions[action_key] = dict(record)
            self._dirty_actions.add(action_key)
            self._deleted_actions.discard(action_key)
            if len(self._dirty_actions) >= _FLUSH_THRESHOLD:
                self._save_index_locked()

    def delete_action(self, action_key: str) -> None:
        with self._lock:
            self._refresh_index_locked()
            self._actions.pop(action_key, None)
            self._dirty_actions.discard(action_key)
            self._deleted_actions.add(action_key)
            self._save_index_locked()

    def all_actions(self) -> dict[str, dict[str, Any]]:
        with self._lock:
            self._refresh_index_locked()
            return {k: dict(v) for k, v in self._actions.items()}

    # -- dynamic deps ---------------------------------------------------
    def get_dynamic_deps(self, target_name: str) -> dict[str, str]:
        with self._lock:
            self._refresh_dynamic_locked()
            return dict(self._dynamic.get(target_name, {}))

    def put_dynamic_deps(self, target_name: str, mapping: dict[str, str]) -> None:
        with self._lock:
            self._refresh_dynamic_locked()
            self._dynamic[target_name] = dict(mapping)
            self._dirty_dynamic.add(target_name)
            self._deleted_dynamic.discard(target_name)
            if len(self._dirty_dynamic) >= _FLUSH_THRESHOLD:
                self._save_dynamic_locked()

    def all_dynamic_deps(self) -> dict[str, dict[str, str]]:
        with self._lock:
            self._refresh_dynamic_locked()
            return {k: dict(v) for k, v in self._dynamic.items()}

    # -- gc / stats -----------------------------------------------------
    def gc(self, keep_digests: set[str] | None = None) -> dict[str, int]:
        """Remove blobs not referenced by any action-cache entry or caller."""
        with self._lock:
            self.flush()
            self._refresh_index_locked()
            keep = set(keep_digests or set())
            for rec in self._actions.values():
                outs = rec.get("outputs") if isinstance(rec, dict) else None
                if isinstance(outs, dict):
                    for v in outs.values():
                        if isinstance(v, str):
                            keep.add(v)
            removed_blobs = 0
            freed_bytes = 0
            if self.blobs_dir.is_dir():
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
        with self._lock:
            self._refresh_index_locked()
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
