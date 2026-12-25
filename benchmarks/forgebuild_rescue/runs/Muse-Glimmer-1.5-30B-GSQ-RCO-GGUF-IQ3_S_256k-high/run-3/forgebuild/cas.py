"""Local Content-Addressed Store (CAS) and action cache index.

Thread-safe and multi-engine safe: every write reloads the on-disk index
first (preserving entries written by other BuildEngine instances),
writes atomically via a temp file in the same directory + os.replace,
and verifies blob integrity on read.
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

# Shared locks keyed by resolved cache dir (same process, multiple engines/threads)
_LOCKS: dict[str, threading.RLock] = {}
_LOCKS_GUARD = threading.Lock()


def _lock_for(cache_dir: Path) -> threading.RLock:
    key = str(Path(cache_dir).resolve())
    with _LOCKS_GUARD:
        lock = _LOCKS.get(key)
        if lock is None:
            lock = threading.RLock()
            _LOCKS[key] = lock
        return lock


class LocalCAS:
    def __init__(self, cache_dir: Path) -> None:
        self.cache_dir = Path(cache_dir)
        self.blobs_dir = self.cache_dir / "blobs"
        self.index_path = self.cache_dir / "action_cache.json"
        self.blobs_dir.mkdir(parents=True, exist_ok=True)
        self._lock = _lock_for(self.cache_dir)
        self._actions: dict[str, dict[str, Any]] = {}
        self._staged: set[str] = set()  # keys staged but not yet flushed
        self._index_stamp: tuple[int, int] | None = None
        self._load_index()

    # ---- index load / refresh ----
    def _stamp(self) -> tuple[int, int] | None:
        try:
            st = self.index_path.stat()
            return (st.st_mtime_ns, st.st_size)
        except OSError:
            return None

    def _load_index(self) -> None:
        self._actions = {}
        self._staged = set()
        self._index_stamp = None
        if not self.index_path.is_file():
            return
        try:
            data = json.loads(self.index_path.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError, ValueError):
            # Quarantine corrupt index, recover cleanly
            try:
                bad = self.index_path.with_name(
                    f"action_cache.json.corrupt-{int(time.time())}"
                )
                # avoid clobbering an existing quarantine file
                if bad.exists():
                    bad = self.index_path.with_name(
                        f"action_cache.json.corrupt-{int(time.time())}-{os.getpid()}"
                    )
                os.replace(self.index_path, bad)
            except OSError:
                pass
            self._actions = {}
            return
        if not isinstance(data, dict):
            try:
                bad = self.index_path.with_name(f"action_cache.json.corrupt-{int(time.time())}")
                if not bad.exists():
                    os.replace(self.index_path, bad)
            except OSError:
                pass
            self._actions = {}
            return
        self._actions = {str(k): dict(v) for k, v in data.items() if isinstance(v, dict)}
        self._index_stamp = self._stamp()

    def _maybe_refresh(self) -> None:
        """Reload index only if file changed on disk (cheap stat check)."""
        stamp = self._stamp()
        if stamp == self._index_stamp:
            return
        self._index_stamp = stamp
        if stamp is None:
            # File disappeared (e.g. quarantined) - keep in-memory (incl. staged)
            return
        try:
            data = json.loads(self.index_path.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError, ValueError):
            # Corrupt on disk: keep in-memory state, quarantine handled on load;
            # do not crash callers
            return
        if not isinstance(data, dict):
            return
        for k, v in data.items():
            if isinstance(v, dict) and k not in self._staged:
                self._actions[str(k)] = dict(v)
            elif isinstance(v, dict) and k not in self._actions:
                self._actions[str(k)] = dict(v)
        # Note: staged keys keep in-memory (newer) values.

    def _write_index_locked(self) -> None:
        """Write index atomically. Caller must hold self._lock."""
        self.cache_dir.mkdir(parents=True, exist_ok=True)
        tmp = self.index_path.with_name(
            f".action_cache.json.{os.getpid()}.{threading.get_ident()}.tmp"
        )
        try:
            tmp.write_text(json.dumps(self._actions, indent=2, sort_keys=True), encoding="utf-8")
            os.replace(tmp, self.index_path)
        except BaseException:
            try:
                if tmp.exists():
                    tmp.unlink()
            except OSError:
                pass
            raise
        self._staged.clear()
        self._index_stamp = self._stamp()

    def _save_index(self) -> None:
        with self._lock:
            self._maybe_refresh()
            self._write_index_locked()

    def flush(self) -> None:
        """Persist any staged action entries (merging disk state first)."""
        with self._lock:
            if not self._staged and self._index_stamp == self._stamp():
                return
            self._maybe_refresh()
            self._write_index_locked()

    # ---- blobs ----
    def blob_path(self, digest: str) -> Path:
        return self.blobs_dir / digest[:2] / digest

    def has_blob(self, digest: str) -> bool:
        return self.blob_path(digest).is_file()

    def _write_blob_atomic(self, p: Path, data: bytes) -> None:
        p.parent.mkdir(parents=True, exist_ok=True)
        tmp = p.with_name(f".{p.name}.{os.getpid()}.{threading.get_ident()}.tmp")
        try:
            tmp.write_bytes(data)
            os.replace(tmp, p)
        except BaseException:
            try:
                if tmp.exists():
                    tmp.unlink()
            except OSError:
                pass
            raise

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
            self._write_blob_atomic(p, data)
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
            raise CacheError(f"Corrupt CAS blob: {digest}")
        return data

    # ---- actions ----
    def get_action(self, action_key: str) -> dict[str, Any] | None:
        with self._lock:
            self._maybe_refresh()
            rec = self._actions.get(action_key)
            return dict(rec) if rec is not None else None

    def get_by_target(self, name: str) -> list[dict[str, Any]]:
        with self._lock:
            self._maybe_refresh()
            return [dict(v) for v in self._actions.values() if isinstance(v, dict) and v.get("target") == name]

    def put_action(self, action_key: str, record: dict[str, Any], flush: bool = True) -> None:
        with self._lock:
            self._maybe_refresh()
            self._actions[action_key] = dict(record)
            if flush:
                self._write_index_locked()
            else:
                self._staged.add(action_key)

    def delete_action(self, action_key: str) -> None:
        with self._lock:
            self._maybe_refresh()
            if action_key in self._actions:
                del self._actions[action_key]
                self._staged.discard(action_key)
                self._write_index_locked()

    def all_actions(self) -> dict[str, dict[str, Any]]:
        with self._lock:
            self._maybe_refresh()
            return {k: dict(v) for k, v in self._actions.items()}

    def _collect_digests(self, obj: Any, out: set[str]) -> None:
        if isinstance(obj, dict):
            for v in obj.values():
                self._collect_digests(v, out)
        elif isinstance(obj, str):
            if len(obj) == 64 and all(c in "0123456789abcdef" for c in obj.lower()):
                out.add(obj)

    def gc(self, keep_digests: set[str] | None = None) -> dict[str, int]:
        with self._lock:
            self._maybe_refresh()
            keep = set(keep_digests or set())
            for rec in self._actions.values():
                self._collect_digests(rec, keep)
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
        with self._lock:
            self._maybe_refresh()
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
