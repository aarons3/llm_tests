"""Local content-addressed storage with atomic, shared-cache updates."""

from __future__ import annotations

import json
import os
import tempfile
import threading
import time
from contextlib import contextmanager
from pathlib import Path
from typing import Any, Iterator

from .errors import CacheError
from .hasher import sha256_bytes


class LocalCAS:
    """A CAS plus a JSON action index.

    Instances in one process share a per-cache lock.  An OS file lock also
    serializes writers across processes.  Index replacement is atomic, and a
    writer re-reads and merges the latest index before publishing its changes;
    consequently one engine cannot overwrite another engine's entries.
    """

    _registry_guard = threading.Lock()
    _registry: dict[str, threading.RLock] = {}
    _generation_guard = threading.Lock()
    _generations: dict[str, int] = {}

    def __init__(self, cache_dir: Path) -> None:
        self.cache_dir = Path(cache_dir).resolve()
        self.blobs_dir = self.cache_dir / "blobs"
        self.index_path = self.cache_dir / "action_cache.json"
        self.lock_path = self.cache_dir / "action_cache.lock"
        self.blobs_dir.mkdir(parents=True, exist_ok=True)
        key = str(self.cache_dir)
        self._cache_key = key
        with self._registry_guard:
            self._thread_lock = self._registry.setdefault(key, threading.RLock())
        with self._generation_guard:
            self._generation = self._generations.get(key, 0)
        self._actions: dict[str, dict[str, Any]] = {}
        # Deferred records let an engine flush a whole build with one index write.
        self._pending: dict[str, dict[str, Any] | None] = {}
        self._index_signature: tuple[int, int, int] | None = None
        self._load_index()

    @classmethod
    def _current_generation(cls, key: str) -> int:
        with cls._generation_guard:
            return cls._generations.get(key, 0)

    def _mark_index_changed(self) -> None:
        with self._generation_guard:
            self._generations[self._cache_key] = self._generations.get(self._cache_key, 0) + 1
            self._generation = self._generations[self._cache_key]

    @staticmethod
    def _os_lock(handle: Any) -> None:
        try:
            import fcntl
        except ImportError:  # Windows
            try:
                import msvcrt
            except ImportError:
                return
            handle.seek(0, os.SEEK_END)
            if handle.tell() == 0:
                handle.write(b"\0")
                handle.flush()
            handle.seek(0)
            msvcrt.locking(handle.fileno(), msvcrt.LK_LOCK, 1)
        else:
            fcntl.flock(handle.fileno(), fcntl.LOCK_EX)

    @staticmethod
    def _os_unlock(handle: Any) -> None:
        try:
            import fcntl
        except ImportError:
            try:
                import msvcrt
            except ImportError:
                return
            handle.seek(0)
            msvcrt.locking(handle.fileno(), msvcrt.LK_UNLCK, 1)
        else:
            fcntl.flock(handle.fileno(), fcntl.LOCK_UN)

    @contextmanager
    def _index_lock(self) -> Iterator[None]:
        with self._thread_lock:
            self.cache_dir.mkdir(parents=True, exist_ok=True)
            with self.lock_path.open("a+b") as handle:
                self._os_lock(handle)
                try:
                    yield
                finally:
                    self._os_unlock(handle)

    @staticmethod
    def _validate_digest(digest: str) -> None:
        if not isinstance(digest, str) or len(digest) != 64:
            raise CacheError(f"Invalid CAS digest: {digest!r}")
        try:
            int(digest, 16)
        except ValueError as exc:
            raise CacheError(f"Invalid CAS digest: {digest!r}") from exc

    def _read_index(self) -> dict[str, dict[str, Any]]:
        if not self.index_path.is_file():
            return {}
        try:
            data = json.loads(self.index_path.read_text(encoding="utf-8"))
        except (OSError, UnicodeError, json.JSONDecodeError) as exc:
            raise CacheError(f"Corrupt action cache index {self.index_path}: {exc}") from exc
        if not isinstance(data, dict) or any(not isinstance(k, str) or not isinstance(v, dict) for k, v in data.items()):
            raise CacheError(f"Invalid action cache index structure: {self.index_path}")
        return data

    def _quarantine_index(self) -> None:
        if not self.index_path.exists():
            return
        stamp = f"{time.time_ns()}-{os.getpid()}-{threading.get_ident()}"
        destination = self.cache_dir / f"action_cache.json.corrupt-{stamp}"
        try:
            self.index_path.replace(destination)
            self._mark_index_changed()
        except OSError:
            # A later atomic index write can still recover the cache.  Keeping
            # startup non-fatal is more useful than failing on a read-only FS.
            pass

    def _signature(self) -> tuple[int, int, int] | None:
        try:
            stat = self.index_path.stat()
        except OSError:
            return None
        return (stat.st_mtime_ns, stat.st_size, stat.st_ino)

    def _write_index_unlocked(self, data: dict[str, dict[str, Any]]) -> None:
        temp_name: str | None = None
        try:
            with tempfile.NamedTemporaryFile(
                mode="w",
                encoding="utf-8",
                dir=self.cache_dir,
                prefix=".action_cache-",
                suffix=".tmp",
                delete=False,
            ) as handle:
                temp_name = handle.name
                json.dump(data, handle, indent=2, sort_keys=True, ensure_ascii=False, default=str)
                handle.write("\n")
                handle.flush()
                os.fsync(handle.fileno())
            os.replace(temp_name, self.index_path)
            temp_name = None
            self._mark_index_changed()
        except (OSError, UnicodeError, TypeError, ValueError) as exc:
            raise CacheError(f"Could not write action cache index: {exc}") from exc
        finally:
            if temp_name is not None:
                try:
                    Path(temp_name).unlink()
                except OSError:
                    pass
        self._index_signature = self._signature()

    def _load_index(self) -> None:
        with self._index_lock():
            try:
                self._actions = self._read_index()
            except CacheError:
                self._quarantine_index()
                self._actions = {}
                # Publish a valid empty index so subsequent readers do not see
                # the same malformed file repeatedly.
                self._write_index_unlocked(self._actions)
            self._index_signature = self._signature()
            self._generation = self._current_generation(self._cache_key)

    def _refresh_locked(self) -> None:
        """Refresh when the atomically replaced index or shared generation changed."""
        signature = self._signature()
        generation = self._current_generation(self._cache_key)
        if signature == self._index_signature and generation == self._generation:
            return
        try:
            self._actions = self._read_index()
        except CacheError:
            # Do not mutate anything during a read-only stats/get operation.
            # A subsequent writer will quarantine and replace it.
            self._actions = {}
        self._index_signature = signature
        self._generation = generation

    def _merged_actions_locked(self) -> dict[str, dict[str, Any]]:
        self._refresh_locked()
        result = dict(self._actions)
        for key, record in self._pending.items():
            if record is None:
                result.pop(key, None)
            else:
                result[key] = record
        return result

    def blob_path(self, digest: str) -> Path:
        self._validate_digest(digest)
        return self.blobs_dir / digest[:2] / digest

    def has_blob(self, digest: str) -> bool:
        try:
            self.get_blob(digest)
        except (CacheError, OSError):
            return False
        return True

    def put_blob(self, data: bytes) -> str:
        digest = sha256_bytes(data)
        path = self.blob_path(digest)
        with self._thread_lock:
            path.parent.mkdir(parents=True, exist_ok=True)
            if path.is_file():
                try:
                    if sha256_bytes(path.read_bytes()) == digest:
                        return digest
                except OSError:
                    pass
            temp_name: str | None = None
            try:
                with tempfile.NamedTemporaryFile(dir=path.parent, prefix=".blob-", delete=False) as handle:
                    temp_name = handle.name
                    handle.write(data)
                    handle.flush()
                    os.fsync(handle.fileno())
                os.replace(temp_name, path)
                temp_name = None
            except OSError as exc:
                raise CacheError(f"Could not write CAS blob {digest}: {exc}") from exc
            finally:
                if temp_name is not None:
                    try:
                        Path(temp_name).unlink()
                    except OSError:
                        pass
        return digest

    def put_file(self, src_path: Path) -> str:
        return self.put_blob(Path(src_path).read_bytes())

    def get_blob(self, digest: str) -> bytes:
        path = self.blob_path(digest)
        try:
            data = path.read_bytes()
        except OSError as exc:
            raise CacheError(f"Missing or unreadable CAS blob: {digest}") from exc
        if sha256_bytes(data) != digest:
            raise CacheError(f"Corrupt CAS blob (SHA-256 mismatch): {digest}")
        return data

    def get_action(self, action_key: str) -> dict[str, Any] | None:
        with self._thread_lock:
            self._refresh_locked()
            if action_key in self._pending:
                record = self._pending[action_key]
                return dict(record) if record is not None else None
            record = self._actions.get(action_key)
            return dict(record) if record is not None else None

    def put_action(self, action_key: str, record: dict[str, Any], *, persist: bool = True) -> None:
        record = dict(record)
        if not persist:
            with self._thread_lock:
                self._pending[action_key] = record
                self._actions[action_key] = record
            return
        with self._index_lock():
            try:
                data = self._read_index()
            except CacheError:
                self._quarantine_index()
                data = {}
            data[action_key] = record
            self._pending.pop(action_key, None)
            self._write_index_unlocked(data)
            self._actions = data

    def delete_action(self, action_key: str, *, persist: bool = True) -> None:
        if not persist:
            with self._thread_lock:
                self._pending[action_key] = None
                self._actions.pop(action_key, None)
            return
        with self._index_lock():
            try:
                data = self._read_index()
            except CacheError:
                self._quarantine_index()
                data = {}
            data.pop(action_key, None)
            self._pending.pop(action_key, None)
            self._write_index_unlocked(data)
            self._actions = data

    def flush_actions(self) -> None:
        """Publish all deferred action records with one merged atomic write."""
        with self._index_lock():
            if not self._pending:
                self._refresh_locked()
                return
            try:
                data = self._read_index()
            except CacheError:
                self._quarantine_index()
                data = {}
            for key, record in self._pending.items():
                if record is None:
                    data.pop(key, None)
                else:
                    data[key] = record
            self._write_index_unlocked(data)
            self._pending.clear()
            self._actions = data

    def all_actions(self) -> dict[str, dict[str, Any]]:
        with self._thread_lock:
            return {key: dict(value) for key, value in self._merged_actions_locked().items()}

    def gc(self, keep_digests: set[str] | None = None) -> dict[str, int]:
        """Collect blobs not referenced by actions, callers, or the lockfile."""
        self.flush_actions()
        keep = set(keep_digests or set())
        with self._index_lock():
            try:
                actions = self._read_index()
            except CacheError:
                self._quarantine_index()
                actions = {}
            for record in actions.values():
                outputs = record.get("outputs")
                if isinstance(outputs, dict):
                    for digest in outputs.values():
                        if isinstance(digest, str):
                            keep.add(digest)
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
            for directory in sorted((p for p in self.blobs_dir.rglob("*") if p.is_dir()), reverse=True):
                try:
                    directory.rmdir()
                except OSError:
                    pass
        return {"removed_blobs": removed_blobs, "freed_bytes": freed_bytes}

    def stats(self) -> dict[str, int]:
        # Read a snapshot without refreshing or assigning the in-memory index.
        # Thus stats() is read-only even with respect to the object's state.
        with self._thread_lock:
            try:
                actions = self._read_index()
            except CacheError:
                actions = {}
            for key, record in self._pending.items():
                if record is None:
                    actions.pop(key, None)
                else:
                    actions[key] = record
        blob_count = 0
        total_bytes = 0
        for path in self.blobs_dir.rglob("*"):
            if path.is_file():
                try:
                    blob_count += 1
                    total_bytes += path.stat().st_size
                except OSError:
                    pass
        return {"blobs": blob_count, "bytes": total_bytes, "actions": len(actions)}
