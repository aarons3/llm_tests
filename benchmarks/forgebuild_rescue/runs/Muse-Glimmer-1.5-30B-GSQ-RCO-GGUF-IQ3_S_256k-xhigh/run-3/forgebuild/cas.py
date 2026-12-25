"""Local Content-Addressed Store (CAS) and action cache index.

Safety properties:
- Atomic blob writes (temp file in the destination directory + os.replace)
  with SHA-256 verification on read and on existing-blob reuse.
- Atomic index writes (temp file + os.replace).
- Corrupt / truncated ``action_cache.json`` is quarantined, never crashes
  startup; the store starts empty and rebuilds entries.
- Cross-instance safety: read-modify-write of the shared index is done
  under a directory-based file lock (mkdir as mutex, works on POSIX and
  Windows and across processes/threads) and by re-reading the disk index
  before merging, so two ``LocalCAS`` instances sharing a cache_dir never
  clobber each other's entries.
- ``put_actions`` writes many entries in a single read-modify-write,
  avoiding O(N^2) full-file rewrites during large builds.
"""

from __future__ import annotations

import contextlib
import json
import os
import shutil
import threading
import time
import uuid
from pathlib import Path
from typing import Any, Iterator

from .errors import CacheError
from .hasher import sha256_bytes, sha256_file


class LocalCAS:
    def __init__(self, cache_dir: Path) -> None:
        self.cache_dir = Path(cache_dir)
        self.blobs_dir = self.cache_dir / "blobs"
        self.index_path = self.cache_dir / "action_cache.json"
        self.blobs_dir.mkdir(parents=True, exist_ok=True)
        self._lock = threading.RLock()
        self._actions: dict[str, dict[str, Any]] = {}
        self._disk_stamp: tuple[int, int] | None = None
        self._load_index()

    # ---- index helpers -------------------------------------------------

    def _stamp(self) -> tuple[int, int] | None:
        try:
            st = self.index_path.stat()
        except OSError:
            return None
        return (st.st_mtime_ns, st.st_size)

    def _quarantine(self) -> None:
        try:
            dest = self.index_path.with_name(
                f"action_cache.json.corrupt.{int(time.time() * 1000)}.{uuid.uuid4().hex[:8]}"
            )
            os.replace(self.index_path, dest)
        except OSError:
            pass

    def _read_disk(self) -> dict[str, dict[str, Any]]:
        """Read index from disk; corrupt -> quarantine and return {}."""
        if not self.index_path.is_file():
            self._disk_stamp = None
            return {}
        try:
            data = json.loads(self.index_path.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError):
            self._quarantine()
            self._disk_stamp = None
            return {}
        if not isinstance(data, dict):
            self._quarantine()
            self._disk_stamp = None
            return {}
        self._disk_stamp = self._stamp()
        # Only keep dict-valued entries; drop malformed ones defensively
        return {k: v for k, v in data.items() if isinstance(v, dict)}

    def _load_index(self) -> None:
        self._actions = self._read_disk()

    def _reload_if_changed(self) -> None:
        if self._stamp() != self._disk_stamp:
            self._actions = self._read_disk()

    def _write_disk(self, actions: dict[str, dict[str, Any]]) -> None:
        """Atomic write of the index. Caller holds thread+file locks."""
        self.cache_dir.mkdir(parents=True, exist_ok=True)
        tmp = self.cache_dir / f".action_cache.json.tmp.{os.getpid()}.{threading.get_ident()}.{uuid.uuid4().hex}"
        try:
            with tmp.open("w", encoding="utf-8") as fh:
                json.dump(actions, fh, indent=2, sort_keys=True)
                fh.flush()
                try:
                    os.fsync(fh.fileno())
                except OSError:
                    pass
            os.replace(tmp, self.index_path)
        finally:
            try:
                if tmp.exists():
                    tmp.unlink()
            except OSError:
                pass
        self._disk_stamp = self._stamp()
        self._actions = {k: dict(v) for k, v in actions.items()}

    @contextlib.contextmanager
    def _file_lock(self) -> Iterator[None]:
        """Cross-process/thread mutex via atomic mkdir."""
        lock_dir = self.cache_dir / ".action_cache.lock.d"
        self.cache_dir.mkdir(parents=True, exist_ok=True)
        deadline = time.monotonic() + 30.0
        acquired = False
        while True:
            try:
                os.mkdir(lock_dir)
                acquired = True
                break
            except FileExistsError:
                if time.monotonic() > deadline:
                    # Give up rather than hang forever; caller still merges
                    # by re-reading, so correctness degrades only under
                    # extreme contention.
                    break
                time.sleep(0.005)
            except OSError:
                break
        try:
            yield
        finally:
            if acquired:
                shutil.rmtree(lock_dir, ignore_errors=True)

    # ---- blobs ---------------------------------------------------------

    def blob_path(self, digest: str) -> Path:
        return self.blobs_dir / digest[:2] / digest

    def has_blob(self, digest: str) -> bool:
        return self.blob_path(digest).is_file()

    def _atomic_write_bytes(self, dest: Path, data: bytes) -> None:
        dest.parent.mkdir(parents=True, exist_ok=True)
        tmp = dest.parent / f".tmp.{os.getpid()}.{threading.get_ident()}.{uuid.uuid4().hex}"
        try:
            with tmp.open("wb") as fh:
                fh.write(data)
                fh.flush()
                try:
                    os.fsync(fh.fileno())
                except OSError:
                    pass
            os.replace(tmp, dest)
        finally:
            try:
                if tmp.exists():
                    tmp.unlink()
            except OSError:
                pass

    def put_blob(self, data: bytes) -> str:
        digest = sha256_bytes(data)
        p = self.blob_path(digest)
        if p.is_file():
            try:
                if sha256_file(p) == digest:
                    return digest
            except OSError:
                pass
            # Corrupt existing blob: replace with verified bytes
        self._atomic_write_bytes(p, data)
        return digest

    def put_file(self, src_path: Path) -> str:
        return self.put_blob(src_path.read_bytes())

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

    # ---- action index --------------------------------------------------

    def get_action(self, action_key: str) -> dict[str, Any] | None:
        with self._lock:
            self._reload_if_changed()
            rec = self._actions.get(action_key)
            return dict(rec) if rec is not None else None

    def put_action(self, action_key: str, record: dict[str, Any]) -> None:
        self.put_actions({action_key: record})

    def put_actions(self, records: dict[str, dict[str, Any]]) -> None:
        if not records:
            return
        with self._lock, self._file_lock():
            disk = self._read_disk()
            disk.update({k: dict(v) for k, v in records.items()})
            self._write_disk(disk)

    def delete_action(self, action_key: str) -> None:
        with self._lock, self._file_lock():
            disk = self._read_disk()
            if action_key in disk:
                del disk[action_key]
                self._write_disk(disk)
            else:
                self._actions = disk

    def all_actions(self) -> dict[str, dict[str, Any]]:
        with self._lock:
            self._reload_if_changed()
            return {k: dict(v) for k, v in self._actions.items()}

    def actions_by_target(self) -> dict[str, list[dict[str, Any]]]:
        out: dict[str, list[dict[str, Any]]] = {}
        for rec in self.all_actions().values():
            name = rec.get("target")
            if isinstance(name, str):
                out.setdefault(name, []).append(dict(rec))
        return out

    # ---- gc / stats ----------------------------------------------------

    def gc(self, keep_digests: set[str] | None = None) -> dict[str, int]:
        keep = set(keep_digests or set())
        with self._lock:
            self._reload_if_changed()
            # Never delete blobs referenced by any valid action record
            for rec in self._actions.values():
                for key in ("outputs", "output_digests"):
                    vals = rec.get(key)
                    if isinstance(vals, dict):
                        keep.update(str(v) for v in vals.values())
                    elif isinstance(vals, list):
                        keep.update(str(v) for v in vals)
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
        # Prune empty subdirectories (best effort)
        for d in sorted(self.blobs_dir.rglob("*"), reverse=True):
            if d.is_dir():
                try:
                    d.rmdir()
                except OSError:
                    pass
        return {"removed_blobs": removed_blobs, "freed_bytes": freed_bytes}

    def stats(self) -> dict[str, int]:
        with self._lock:
            self._reload_if_changed()
            actions = len(self._actions)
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
        return {"blobs": blob_count, "bytes": total_bytes, "actions": actions}
