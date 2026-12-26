"""Local content-addressed store with atomic, shared-index updates."""

from __future__ import annotations

import json
import os
import threading
import time
import uuid
from copy import deepcopy
from pathlib import Path
from typing import Any

from ._atomic import atomic_write_text
from .errors import CacheError
from .hasher import sha256_bytes, sha256_file

try:  # pragma: no cover - selected by the host platform
    import fcntl
except ImportError:  # Windows
    fcntl = None
try:  # pragma: no cover - selected by the host platform
    import msvcrt
except ImportError:  # POSIX
    msvcrt = None


_LOCK_GUARD = threading.Lock()
_CACHE_STATES: dict[str, "_CacheState"] = {}


class _CacheLock:
    """Reentrant thread lock plus an OS lock shared by cache processes."""

    def __init__(self, cache_dir: Path) -> None:
        self.thread_lock = threading.RLock()
        self.lock_path = cache_dir.resolve() / ".action_cache.lock"
        self._depth = 0
        self._fd: int | None = None

    def _acquire_os(self) -> None:
        if fcntl is None and msvcrt is None:
            return
        self.lock_path.parent.mkdir(parents=True, exist_ok=True)
        flags = os.O_RDWR | os.O_CREAT | getattr(os, "O_BINARY", 0)
        fd = os.open(str(self.lock_path), flags, 0o600)
        self._fd = fd
        try:
            if msvcrt is not None:
                if os.fstat(fd).st_size == 0:
                    os.write(fd, b"\0")
                os.lseek(fd, 0, os.SEEK_SET)
                deadline = time.monotonic() + 30.0
                while True:
                    try:
                        msvcrt.locking(fd, msvcrt.LK_NBLCK, 1)
                        break
                    except OSError:
                        if time.monotonic() >= deadline:
                            raise CacheError(f"Timed out locking CAS index: {self.lock_path}")
                        time.sleep(0.001)
            else:
                fcntl.flock(fd, fcntl.LOCK_EX)
        except Exception:
            os.close(fd)
            self._fd = None
            raise

    def _release_os(self) -> None:
        fd = self._fd
        self._fd = None
        if fd is None:
            return
        try:
            if msvcrt is not None:
                os.lseek(fd, 0, os.SEEK_SET)
                msvcrt.locking(fd, msvcrt.LK_UNLCK, 1)
            elif fcntl is not None:
                fcntl.flock(fd, fcntl.LOCK_UN)
        finally:
            os.close(fd)

    def __enter__(self) -> "_CacheLock":
        self.thread_lock.acquire()
        try:
            if self._depth == 0:
                self._acquire_os()
            self._depth += 1
            return self
        except Exception:
            self.thread_lock.release()
            raise

    def __exit__(self, exc_type, exc_value, traceback) -> None:
        try:
            self._depth -= 1
            if self._depth == 0:
                self._release_os()
        finally:
            self.thread_lock.release()


class _CacheState:
    def __init__(self, cache_dir: Path) -> None:
        self.lock = _CacheLock(cache_dir)
        self.actions: dict[str, dict[str, Any]] = {}
        self.signature: tuple[int, int] | None = None
        self.loaded = False


def _state_for(cache_dir: Path) -> _CacheState:
    key = str(cache_dir.resolve())
    with _LOCK_GUARD:
        state = _CACHE_STATES.get(key)
        if state is None:
            state = _CacheState(cache_dir)
            _CACHE_STATES[key] = state
        return state


def _is_digest(value: Any) -> bool:
    return (
        isinstance(value, str)
        and len(value) == 64
        and all(char in "0123456789abcdef" for char in value)
    )


class LocalCAS:
    def __init__(self, cache_dir: Path) -> None:
        self.cache_dir = Path(cache_dir)
        self.blobs_dir = self.cache_dir / "blobs"
        self.index_path = self.cache_dir / "action_cache.json"
        self.blobs_dir.mkdir(parents=True, exist_ok=True)
        self._state = _state_for(self.cache_dir)
        # Kept as a compatibility attribute; all operations use the shared state.
        self._actions: dict[str, dict[str, Any]] = {}
        with self._state.lock:
            self._refresh_locked()
            self._actions = self._state.actions

    def _file_signature(self) -> tuple[int, int] | None:
        try:
            stat = self.index_path.stat()
        except FileNotFoundError:
            return None
        except OSError:
            return None
        return (stat.st_mtime_ns, stat.st_size)

    def _quarantine_index_locked(self) -> None:
        if not self.index_path.exists():
            return
        quarantine = self.index_path.with_name(
            f"action_cache.corrupt.{uuid.uuid4().hex}.json"
        )
        try:
            os.replace(str(self.index_path), str(quarantine))
        except OSError:
            # A later atomic index write can still replace a malformed file.  Do
            # not make an otherwise recoverable build fail because quarantine is
            # not permitted on this filesystem.
            pass

    def _read_index_locked(self, recover: bool) -> dict[str, dict[str, Any]]:
        try:
            raw = self.index_path.read_text(encoding="utf-8")
            data = json.loads(raw)
            if not isinstance(data, dict) or any(not isinstance(value, dict) for value in data.values()):
                raise ValueError("action cache index must contain objects")
            return data
        except FileNotFoundError:
            return {}
        except (OSError, UnicodeError, json.JSONDecodeError, ValueError):
            if recover:
                self._quarantine_index_locked()
                return {}
            return {}

    def _refresh_locked(self) -> dict[str, dict[str, Any]]:
        """Refresh only when the index changed on disk.

        Engines in this process share the state and lock.  The stat check also
        notices writes from another process without paying an O(index size) read
        for every target in a warm build.
        """
        signature = self._file_signature()
        if not self._state.loaded or signature != self._state.signature:
            self._state.actions = self._read_index_locked(recover=True)
            self._state.signature = self._file_signature()
            self._state.loaded = True
        self._actions = self._state.actions
        return self._state.actions

    def _save_index_locked(self) -> None:
        atomic_write_text(
            self.index_path,
            json.dumps(self._state.actions, indent=2, sort_keys=True, default=str),
        )
        self._state.signature = self._file_signature()

    def blob_path(self, digest: str) -> Path:
        if not _is_digest(digest):
            raise CacheError(f"Invalid CAS digest: {digest!r}")
        return self.blobs_dir / digest[:2] / digest

    def has_blob(self, digest: str) -> bool:
        try:
            path = self.blob_path(digest)
            with self._state.lock:
                if not path.is_file():
                    return False
                return sha256_file(path) == digest
        except (CacheError, OSError):
            return False

    def put_blob(self, data: bytes) -> str:
        digest = sha256_bytes(data)
        with self._state.lock:
            path = self.blob_path(digest)
            try:
                if path.is_file() and sha256_file(path) == digest:
                    return digest
                path.parent.mkdir(parents=True, exist_ok=True)
                # Use the same atomic helper as the index, but for bytes.
                from ._atomic import atomic_write_bytes

                atomic_write_bytes(path, data)
            except OSError as exc:
                raise CacheError(f"Unable to write CAS blob {digest}: {exc}") from exc
            return digest

    def put_file(self, src_path: Path) -> str:
        return self.put_blob(Path(src_path).read_bytes())

    def get_blob(self, digest: str) -> bytes:
        with self._state.lock:
            path = self.blob_path(digest)
            try:
                data = path.read_bytes()
            except FileNotFoundError as exc:
                raise CacheError(f"Missing CAS blob: {digest}") from exc
            except OSError as exc:
                raise CacheError(f"Unable to read CAS blob {digest}: {exc}") from exc
            if sha256_bytes(data) != digest:
                raise CacheError(f"Corrupt CAS blob: {digest}")
            return data

    def evict_blob(self, digest: str) -> None:
        try:
            with self._state.lock:
                self.blob_path(digest).unlink(missing_ok=True)
        except (OSError, CacheError):
            pass

    def get_action(self, action_key: str) -> dict[str, Any] | None:
        with self._state.lock:
            actions = self._refresh_locked()
            record = actions.get(action_key)
            return deepcopy(record) if record is not None else None

    def put_action(self, action_key: str, record: dict[str, Any]) -> None:
        with self._state.lock:
            self._refresh_locked()
            self._state.actions[action_key] = deepcopy(record)
            self._save_index_locked()
            self._actions = self._state.actions

    def put_actions(self, records: dict[str, dict[str, Any]]) -> None:
        """Merge a batch of action records with one atomic index write."""
        if not records:
            return
        with self._state.lock:
            self._refresh_locked()
            required_digests: set[str] = set()
            for record in records.values():
                outputs = record.get("outputs")
                if not isinstance(outputs, dict):
                    raise CacheError("Action record outputs must be an object")
                for digest in outputs.values():
                    if not isinstance(digest, str):
                        raise CacheError("Action output digests must be strings")
                    required_digests.add(digest)
            for digest in required_digests:
                if not self.has_blob(digest):
                    raise CacheError(f"Refusing to publish action with missing blob: {digest}")
            for action_key, record in records.items():
                self._state.actions[action_key] = deepcopy(record)
            self._save_index_locked()
            self._actions = self._state.actions

    def put_blobs_and_action(
        self,
        action_key: str,
        record: dict[str, Any],
        blobs: dict[str, bytes],
    ) -> None:
        """Publish blobs and their action record as one CAS-locked operation.

        This closes the GC gap between uploading/writing a blob and publishing
        the record which references it.
        """
        with self._state.lock:
            self._refresh_locked()
            outputs = record.get("outputs")
            if not isinstance(outputs, dict) or set(blobs) != set(outputs):
                raise CacheError("Action blobs and outputs must match exactly")
            for rel, data in blobs.items():
                expected = outputs.get(rel)
                if not isinstance(expected, str):
                    raise CacheError(f"Invalid output digest for '{rel}'")
                digest = self.put_blob(data)
                if expected != digest:
                    raise CacheError(f"Blob digest mismatch for output '{rel}'")
            self._state.actions[action_key] = deepcopy(record)
            self._save_index_locked()
            self._actions = self._state.actions

    def delete_action(self, action_key: str, expected: dict[str, Any] | None = None) -> bool:
        with self._state.lock:
            actions = self._refresh_locked()
            current = actions.get(action_key)
            if current is None:
                return False
            if expected is not None and current != expected:
                return False
            del actions[action_key]
            self._save_index_locked()
            self._actions = actions
            return True

    def all_actions(self) -> dict[str, dict[str, Any]]:
        with self._state.lock:
            return deepcopy(self._refresh_locked())

    def _blob_files(self) -> list[Path]:
        result: list[Path] = []
        if not self.blobs_dir.is_dir():
            return result
        for path in self.blobs_dir.rglob("*"):
            if path.is_file() and _is_digest(path.name) and path == self.blob_path(path.name):
                result.append(path)
        return result

    def gc(self, keep_digests: set[str] | None = None) -> dict[str, int]:
        """Collect only blobs unreachable from every action record and pins."""
        with self._state.lock:
            actions = self._refresh_locked()
            keep = {digest for digest in (keep_digests or set()) if _is_digest(digest)}
            for record in actions.values():
                outputs = record.get("outputs", {})
                if isinstance(outputs, dict):
                    keep.update(digest for digest in outputs.values() if _is_digest(digest))
                output_digests = record.get("output_digests", {})
                if isinstance(output_digests, dict):
                    keep.update(digest for digest in output_digests.values() if _is_digest(digest))
            removed = 0
            freed = 0
            for path in self._blob_files():
                if path.name in keep:
                    continue
                try:
                    freed += path.stat().st_size
                    path.unlink()
                    removed += 1
                except OSError:
                    pass
            return {"removed_blobs": removed, "freed_bytes": freed}

    def stats(self) -> dict[str, int]:
        """Inspect disk state without recovering, writing, or mutating caches."""
        with self._state.lock.thread_lock:
            # Deliberately do not call _refresh_locked or write anything: stats()
            # is read-only with respect to both cache contents and metadata.
            try:
                data = json.loads(self.index_path.read_text(encoding="utf-8"))
                actions = data if isinstance(data, dict) else {}
                if any(not isinstance(value, dict) for value in actions.values()):
                    actions = {}
            except (OSError, UnicodeError, json.JSONDecodeError):
                actions = {}
            blob_count = 0
            total_bytes = 0
            for path in self._blob_files():
                try:
                    blob_count += 1
                    total_bytes += path.stat().st_size
                except OSError:
                    pass
            return {
                "blobs": blob_count,
                "bytes": total_bytes,
                "actions": len(actions),
            }
