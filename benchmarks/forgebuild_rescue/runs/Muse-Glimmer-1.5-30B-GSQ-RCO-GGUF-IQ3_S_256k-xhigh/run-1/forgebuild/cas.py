"""Local Content-Addressed Store (CAS) and action cache index.

Safety properties:
- Atomic blob/index writes (temp file in same dir + fsync + os.replace).
- Blob reads verify SHA-256; corrupt/missing raises CacheError.
- Corrupt action_cache.json is quarantined (renamed aside) instead of
  crashing startup.
- Multi-engine safety: every mutation re-reads the index from disk
  under a per-cache_dir process-wide lock and merges, so two
  BuildEngine instances sharing a cache_dir never clobber each
  other. A batch mode coalesces many put_action calls into one
  disk write (used by BuildEngine.build) while preserving the
  merge-on-flush semantics.
- GC preserves blobs referenced by any action-cache entry plus any
  explicitly pinned digests.
"""

from __future__ import annotations

import json
import os
import threading
import time
from pathlib import Path
from typing import Any

from .errors import CacheError
from .hasher import sha256_bytes, sha256_file

# Process-wide locks keyed by absolute cache_dir
_locks_guard = threading.Lock()
_locks_by_dir: dict[str, threading.RLock] = {}


def _lock_for(cache_dir: Path) -> threading.RLock:
    key = str(Path(cache_dir).resolve())
    with _locks_guard:
        lock = _locks_by_dir.get(key)
        if lock is None:
            lock = threading.RLock()
            _locks_by_dir[key] = lock
        return lock


def _atomic_write_bytes(dest: Path, data: bytes) -> None:
    dest.parent.mkdir(parents=True, exist_ok=True)
    tmp = dest.parent / f".{dest.name}.tmp-{os.getpid()}-{threading.get_ident()}-{time.time_ns()}"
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
            if tmp.exists():
                tmp.unlink()
        except OSError:
            pass
        raise


def _atomic_write_text(dest: Path, text: str) -> None:
    _atomic_write_bytes(dest, text.encode("utf-8"))


class LocalCAS:
    def __init__(self, cache_dir: Path) -> None:
        self.cache_dir = Path(cache_dir)
        self.blobs_dir = self.cache_dir / "blobs"
        self.index_path = self.cache_dir / "action_cache.json"
        self.blobs_dir.mkdir(parents=True, exist_ok=True)
        self._lock = _lock_for(self.cache_dir)
        self._actions: dict[str, dict[str, Any]] = {}
        self._stamp: tuple[int, int] | None = None  # (mtime_ns, size)
        self._batch_depth = 0
        self._batch_changes: dict[str, dict[str, Any] | None] = {}
        self._load_index()

    # ----- index loading / saving -----

    def _stat_stamp(self) -> tuple[int, int] | None:
        try:
            st = self.index_path.stat()
            return (st.st_mtime_ns, st.st_size)
        except OSError:
            return None

    def _quarantine(self) -> None:
        try:
            dest = self.index_path.parent / f"action_cache.json.corrupt-{time.time_ns()}"
            os.replace(self.index_path, dest)
        except OSError:
            pass

    def _read_index_disk(self) -> dict[str, Any]:
        """Read index from disk; quarantine corrupt files, return {} on error."""
        if not self.index_path.is_file():
            self._stamp = None
            return {}
        try:
            data = json.loads(self.index_path.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError):
            self._quarantine()
            self._stamp = None
            return {}
        if not isinstance(data, dict):
            self._quarantine()
            self._stamp = None
            return {}
        # Drop malformed entries rather than crashing on them
        cleaned = {k: v for k, v in data.items() if isinstance(v, dict)}
        self._stamp = self._stat_stamp()
        return cleaned

    def _load_index(self) -> None:
        with self._lock:
            self._actions = self._read_index_disk()

    def _refresh_if_stale(self) -> None:
        """Reload from disk if stamp changed (another engine wrote)."""
        if self._batch_depth > 0:
            return
        with self._lock:
            cur = self._stat_stamp()
            if cur != self._stamp:
                self._actions = self._read_index_disk()

    def _save_index_locked(self, actions: dict[str, Any]) -> None:
        """Write given actions atomically. Caller must hold self._lock."""
        text = json.dumps(actions, indent=2, sort_keys=True)
        _atomic_write_text(self.index_path, text)
        self._stamp = self._stat_stamp()
        self._actions = {k: dict(v) for k, v in actions.items()}

    def _save_index(self) -> None:
        with self._lock:
            self._save_index_locked(self._actions)

    # ----- batching -----

    def begin_batch(self) -> None:
        with self._lock:
            self._batch_depth += 1

    def end_batch(self) -> None:
        with self._lock:
            if self._batch_depth <= 0:
                return
            self._batch_depth -= 1
            if self._batch_depth > 0:
                return
            if not self._batch_changes:
                return
            changes = self._batch_changes
            self._batch_changes = {}
            # Merge with fresh disk state under lock
            fresh = self._read_index_disk()
            for k, v in changes.items():
                if v is None:
                    fresh.pop(k, None)
                else:
                    fresh[k] = dict(v)
            self._save_index_locked(fresh)

    # ----- blobs -----

    def blob_path(self, digest: str) -> Path:
        return self.blobs_dir / digest[:2] / digest

    def has_blob(self, digest: str) -> bool:
        return self.blob_path(digest).is_file()

    def put_blob(self, data: bytes) -> str:
        digest = sha256_bytes(data)
        p = self.blob_path(digest)
        with self._lock:
            if p.is_file():
                # If existing blob is corrupt, rewrite it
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
            raise CacheError(f"Failed to read CAS blob {digest}: {exc}") from exc
        if sha256_bytes(data) != digest:
            raise CacheError(f"Corrupt CAS blob: {digest}")
        return data

    def verify_blob(self, digest: str) -> bool:
        try:
            self.get_blob(digest)
            return True
        except CacheError:
            return False

    # ----- actions -----

    def get_action(self, action_key: str) -> dict[str, Any] | None:
        self._refresh_if_stale()
        rec = self._actions.get(action_key)
        return dict(rec) if isinstance(rec, dict) else None

    def put_action(self, action_key: str, record: dict[str, Any]) -> None:
        if self._batch_depth > 0:
            with self._lock:
                self._actions[action_key] = dict(record)
                self._batch_changes[action_key] = dict(record)
            return
        with self._lock:
            # Reload fresh if another engine wrote since our load
            cur = self._stat_stamp()
            if cur != self._stamp:
                self._actions = self._read_index_disk()
            self._actions[action_key] = dict(record)
            self._save_index_locked(self._actions)

    def delete_action(self, action_key: str) -> None:
        if self._batch_depth > 0:
            with self._lock:
                self._actions.pop(action_key, None)
                self._batch_changes[action_key] = None
            return
        with self._lock:
            cur = self._stat_stamp()
            if cur != self._stamp:
                self._actions = self._read_index_disk()
            if action_key in self._actions:
                del self._actions[action_key]
                self._save_index_locked(self._actions)

    def all_actions(self) -> dict[str, dict[str, Any]]:
        self._refresh_if_stale()
        return {k: dict(v) for k, v in self._actions.items() if isinstance(v, dict)}

    def _referenced_digests(self, actions: dict[str, Any]) -> set[str]:
        refs: set[str] = set()
        for rec in actions.values():
            if not isinstance(rec, dict):
                continue
            for field in ("outputs", "output_digests"):
                outs = rec.get(field)
                if isinstance(outs, dict):
                    for v in outs.values():
                        if isinstance(v, str):
                            refs.add(v)
                elif isinstance(outs, list):
                    for v in outs:
                        if isinstance(v, str):
                            refs.add(v)
        return refs

    def gc(self, keep_digests: set[str] | None = None) -> dict[str, int]:
        """Remove unreferenced blobs from CAS."""
        with self._lock:
            # Refresh actions from disk so we don't delete blobs
            # referenced by another engine's recent writes
            fresh = self._read_index_disk()
            self._actions = fresh
            keep = set(keep_digests or set())
            keep |= self._referenced_digests(fresh)
            removed_blobs = 0
            freed_bytes = 0
            if not self.blobs_dir.is_dir():
                return {"removed_blobs": 0, "freed_bytes": 0}
            for p in list(self.blobs_dir.rglob("*")):
                if p.is_file() and p.name not in keep:
                    # Skip temp files / hidden files too (they are unreferenced)
                    try:
                        freed_bytes += p.stat().st_size
                        p.unlink()
                        removed_blobs += 1
                    except OSError:
                        pass
            # Clean empty subdirs (best effort)
            for d in sorted(self.blobs_dir.rglob("*"), reverse=True):
                if d.is_dir():
                    try:
                        d.rmdir()
                    except OSError:
                        pass
            return {"removed_blobs": removed_blobs, "freed_bytes": freed_bytes}

    def stats(self) -> dict[str, int]:
        self._refresh_if_stale()
        blob_count = 0
        total_bytes = 0
        if self.blobs_dir.is_dir():
            for p in self.blobs_dir.rglob("*"):
                if p.is_file() and not p.name.startswith("."):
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
