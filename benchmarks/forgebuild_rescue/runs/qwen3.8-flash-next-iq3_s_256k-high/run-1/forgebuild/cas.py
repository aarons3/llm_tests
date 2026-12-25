"""Local Content-Addressed Store (CAS) and action cache index.

Ticket #2/#3/#9 fixes:
- Blobs are written atomically (temp file in the target directory + os.replace).
- Blob reads verify SHA-256 integrity.
- The action index is merged with on-disk state under a cross-process lock file,
  so two BuildEngine instances sharing one cache_dir never clobber each other.
- A truncated/malformed action_cache.json is quarantined, not fatal.
- Writes can be batched (stage_action + flush) so a 2,000-target cold build
  writes the index once instead of once per target.
"""

from __future__ import annotations

import json
import os
import threading
import time
import uuid
from pathlib import Path
from typing import Any

from .errors import CacheError
from .hasher import sha256_bytes, sha256_file


class _IndexLock:
    """Coarse cross-process advisory lock (O_EXCL based, portable)."""

    def __init__(self, lock_path: Path, timeout: float = 20.0, poll: float = 0.002) -> None:
        self.lock_path = Path(lock_path)
        self.timeout = timeout
        self.poll = poll
        self._acquired = False

    def __enter__(self) -> "_IndexLock":
        deadline = time.monotonic() + self.timeout
        while True:
            try:
                fd = os.open(str(self.lock_path), os.O_CREAT | os.O_EXCL | os.O_WRONLY)
            except FileExistsError:
                # Steal locks left behind by dead processes.
                try:
                    age = time.time() - self.lock_path.stat().st_mtime
                    if age > 60.0:
                        self.lock_path.unlink()
                        continue
                except OSError:
                    pass
                if time.monotonic() > deadline:
                    raise CacheError(f"Timed out acquiring CAS lock {self.lock_path}")
                time.sleep(self.poll)
                continue
            except PermissionError:
                if time.monotonic() > deadline:
                    raise CacheError(f"Timed out acquiring CAS lock {self.lock_path}")
                time.sleep(self.poll)
                continue
            try:
                os.write(fd, str(os.getpid()).encode("ascii"))
            finally:
                os.close(fd)
            self._acquired = True
            return self

    def __exit__(self, *exc: Any) -> None:
        if self._acquired:
            try:
                self.lock_path.unlink()
            except OSError:
                pass
            self._acquired = False


class LocalCAS:
    def __init__(self, cache_dir: Path) -> None:
        self.cache_dir = Path(cache_dir)
        self.blobs_dir = self.cache_dir / "blobs"
        self.index_path = self.cache_dir / "action_cache.json"
        self.blobs_dir.mkdir(parents=True, exist_ok=True)
        self._mem_lock = threading.RLock()
        self._actions: dict[str, dict[str, Any]] = {}
        self._dirty = False
        self._index_mtime: int | None = None
        self._load_index()

    # ------------------------------------------------------------------ index

    def _read_index_file(self) -> dict[str, dict[str, Any]] | None:
        """Return parsed index, or None when it is missing/unreadable/corrupt."""
        try:
            raw = self.index_path.read_text(encoding="utf-8")
        except FileNotFoundError:
            return {}
        except OSError:
            return None
        try:
            data = json.loads(raw)
        except (ValueError, UnicodeDecodeError):
            return None
        if not isinstance(data, dict) or any(
            not isinstance(k, str) or not isinstance(v, dict) for k, v in data.items()
        ):
            return None
        return data

    def _quarantine_index(self) -> None:
        bad = self.index_path
        dest = bad.with_name(f"{bad.name}.corrupt-{time.time_ns()}")
        try:
            bad.replace(dest)
        except OSError:
            try:
                bad.unlink()
            except OSError:
                pass

    def _load_index(self) -> None:
        data = self._read_index_file()
        if data is None:
            # Corrupt/truncated index: quarantine it and start empty (self-heal).
            self._quarantine_index()
            self._actions = {}
            self._dirty = True
        else:
            self._actions = data
            self._dirty = False
        self._index_mtime = self._stat_index_mtime()

    def _stat_index_mtime(self) -> int | None:
        try:
            return self.index_path.stat().st_mtime_ns
        except OSError:
            return None

    def _maybe_reload(self) -> None:
        """Refresh in-memory view when another process/engine updated the index."""
        mtime = self._stat_index_mtime()
        if mtime != self._index_mtime:
            data = self._read_index_file()
            if data is not None:
                for k, v in data.items():
                    self._actions.setdefault(k, v)
            self._index_mtime = mtime

    def _merge_disk(self) -> None:
        data = self._read_index_file()
        if data is not None:
            for k, v in data.items():
                self._actions.setdefault(k, v)

    def _write_index_locked(self) -> None:
        payload = json.dumps(self._actions, indent=2, sort_keys=True)
        tmp = self.index_path.with_name(f".tmp-{uuid.uuid4().hex}")
        try:
            with tmp.open("w", encoding="utf-8") as fh:
                fh.write(payload)
            for attempt in range(20):
                try:
                    os.replace(str(tmp), str(self.index_path))
                    break
                except (PermissionError, OSError):
                    # Windows: another reader may briefly hold the target open.
                    time.sleep(0.01 * (attempt + 1))
            else:
                raise CacheError(f"Failed to publish CAS index {self.index_path}")
        finally:
            if tmp.exists():
                try:
                    tmp.unlink()
                except OSError:
                    pass
        self._index_mtime = self._stat_index_mtime()

    def _flush_locked(self) -> None:
        with _IndexLock(self.index_path.with_name("action_cache.lock")):
            self._merge_disk()
            self._write_index_locked()
        self._dirty = False

    def flush(self) -> None:
        """Persist any staged action records (merged with concurrent writers)."""
        with self._mem_lock:
            if self._dirty:
                self._flush_locked()

    # ------------------------------------------------------------------ blobs

    def blob_path(self, digest: str) -> Path:
        return self.blobs_dir / digest[:2] / digest

    def has_blob(self, digest: str) -> bool:
        return self.blob_path(digest).is_file()

    def put_blob(self, data: bytes) -> str:
        digest = sha256_bytes(data)
        self.put_verified_blob(digest, data)
        return digest

    def put_verified_blob(self, digest: str, data: bytes) -> None:
        """Store `data` under `digest`, verifying content matches, atomically."""
        if digest != sha256_bytes(data):
            raise CacheError(f"Blob digest mismatch: data does not hash to {digest}")
        p = self.blob_path(digest)
        if p.exists():
            return
        p.parent.mkdir(parents=True, exist_ok=True)
        tmp = p.with_name(f".tmp-{uuid.uuid4().hex}")
        try:
            with tmp.open("wb") as fh:
                fh.write(data)
            for attempt in range(20):
                try:
                    os.replace(str(tmp), str(p))
                    break
                except (PermissionError, OSError):
                    time.sleep(0.01 * (attempt + 1))
            else:
                raise CacheError(f"Failed to publish CAS blob {digest}")
        finally:
            if tmp.exists():
                try:
                    tmp.unlink()
                except OSError:
                    pass

    def put_file(self, src_path: Path) -> str:
        digest = sha256_file(src_path)
        if not self.has_blob(digest):
            src = Path(src_path)
            with src.open("rb") as fh:
                data = fh.read()
            self.put_verified_blob(digest, data)
        return digest

    def get_blob(self, digest: str) -> bytes:
        """Read a blob, verifying SHA-256 integrity. Raises CacheError on corruption."""
        p = self.blob_path(digest)
        try:
            with p.open("rb") as fh:
                data = fh.read()
        except FileNotFoundError:
            raise CacheError(f"Missing CAS blob: {digest}") from None
        except OSError as exc:
            raise CacheError(f"Unreadable CAS blob {digest}: {exc}") from exc
        if sha256_bytes(data) != digest:
            raise CacheError(f"CAS blob corrupt (digest mismatch): {digest}")
        return data

    def evict_blob(self, digest: str) -> None:
        """Remove a blob suspected of corruption (self-healing)."""
        try:
            self.blob_path(digest).unlink()
        except FileNotFoundError:
            pass
        except OSError:
            pass

    # ----------------------------------------------------------- action cache

    def get_action(self, action_key: str) -> dict[str, Any] | None:
        with self._mem_lock:
            self._maybe_reload()
            rec = self._actions.get(action_key)
            return dict(rec) if rec is not None else None

    def put_action(self, action_key: str, record: dict[str, Any]) -> None:
        with self._mem_lock:
            self._merge_disk()
            self._actions[action_key] = dict(record)
            self._flush_locked()

    def stage_action(self, action_key: str, record: dict[str, Any]) -> None:
        """Buffer an action record; persisted by the next flush() (batched)."""
        with self._mem_lock:
            self._actions[action_key] = dict(record)
            self._dirty = True

    def delete_action(self, action_key: str) -> None:
        with self._mem_lock:
            self._merge_disk()
            if action_key in self._actions:
                del self._actions[action_key]
                self._flush_locked()

    def all_actions(self) -> dict[str, dict[str, Any]]:
        with self._mem_lock:
            self._maybe_reload()
            return {k: dict(v) for k, v in self._actions.items()}

    def latest_action_for_target(self, target_name: str) -> dict[str, Any] | None:
        best: dict[str, Any] | None = None
        for rec in self.all_actions().values():
            if rec.get("target") != target_name:
                continue
            if best is None or int(rec.get("updated_at") or 0) > int(best.get("updated_at") or 0):
                best = rec
        return best

    # --------------------------------------------------------------------- gc

    def gc(self, keep_digests: set[str] | None = None) -> dict[str, int]:
        """Remove unreferenced blobs. Blobs referenced by `keep_digests` are safe."""
        keep = set(keep_digests or set())
        # Everything referenced by any live action-cache entry is always kept.
        for rec in self.all_actions().values():
            outputs = rec.get("outputs")
            if isinstance(outputs, dict):
                keep.update(d for d in outputs.values() if isinstance(d, str))
        removed_blobs = 0
        freed_bytes = 0
        now = time.time()
        for p in list(self.blobs_dir.rglob("*")):
            try:
                if not p.is_file():
                    continue
                if p.name.startswith(".tmp-"):
                    if now - p.stat().st_mtime < 60.0:
                        continue
                elif p.name in keep:
                    continue
                freed_bytes += p.stat().st_size
                p.unlink()
                removed_blobs += 1
            except OSError:
                pass
        return {"removed_blobs": removed_blobs, "freed_bytes": freed_bytes}

    def stats(self) -> dict[str, int]:
        blob_count = 0
        total_bytes = 0
        for p in self.blobs_dir.rglob("*"):
            try:
                if p.is_file() and not p.name.startswith(".tmp-"):
                    blob_count += 1
                    total_bytes += p.stat().st_size
            except OSError:
                pass
        with self._mem_lock:
            self._maybe_reload()
            actions = len(self._actions)
        return {
            "blobs": blob_count,
            "bytes": total_bytes,
            "actions": actions,
        }
