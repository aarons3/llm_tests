"""Local Content-Addressed Store (CAS) + action-cache index.

Safety properties:
* Blobs are written atomically (temp file in destination dir + os.replace)
  and verified by SHA-256 on read.
* The action-cache index is shared safely between multiple LocalCAS /
  BuildEngine instances in the same process: a per-cache_dir process-wide
  lock, reload-on-external-change (stat fingerprint), merge-on-flush,
  and deferred batched flushing (one write per ~256 puts, plus an explicit
  flush at end of a build) to avoid O(N^2) whole-file rewrites.
* A corrupt/truncated index is quarantined, never crashes startup.
* gc() always preserves blobs referenced by action-cache entries.
"""
from __future__ import annotations

import json
import os
import threading
import time
from pathlib import Path
from typing import Any

from .errors import CacheError
from .hasher import sha256_bytes

_LOCKS: dict[str, threading.RLock] = {}
_LOCKS_GUARD = threading.Lock()


def _lock_for(cache_dir: Path) -> threading.RLock:
    key = str(Path(cache_dir).resolve())
    with _LOCKS_GUARD:
        if key not in _LOCKS:
            _LOCKS[key] = threading.RLock()
        return _LOCKS[key]


def _atomic_write_bytes(path: Path, data: bytes) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.parent / f".{path.name}.tmp-{os.getpid()}-{time.time_ns()}"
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


def _atomic_write_text(path: Path, text: str) -> None:
    _atomic_write_bytes(path, text.encode("utf-8"))


class LocalCAS:
    def __init__(self, cache_dir: Path) -> None:
        self.cache_dir = Path(cache_dir)
        self.blobs_dir = self.cache_dir / "blobs"
        self.index_path = self.cache_dir / "action_cache.json"
        self.dyndeps_path = self.cache_dir / "dyndeps.json"
        self.blobs_dir.mkdir(parents=True, exist_ok=True)
        self._lock = _lock_for(self.cache_dir)
        self._actions: dict[str, dict[str, Any]] = {}
        self._pending: dict[str, dict[str, Any]] = {}
        self._deleted: set[str] = set()
        self._disk_sig: tuple[int, int] | None = None
        self._dyndeps: dict[str, dict[str, Any]] = {}
        self._dyn_pending: dict[str, dict[str, Any]] = {}
        self._dyn_disk_sig: tuple[int, int] | None = None
        self._load_index()
        self._load_dyndeps()

    # ---- index IO ----
    def _file_sig(self, p: Path) -> tuple[int, int] | None:
        try:
            st = p.stat()
            return (st.st_mtime_ns, st.st_size)
        except OSError:
            return None

    def _quarantine(self, path: Path) -> None:
        try:
            dest = path.parent / f"{path.name}.corrupt-{time.time_ns()}"
            os.replace(path, dest)
        except OSError:
            pass

    def _read_disk_json(self, path: Path) -> dict[str, Any]:
        if not path.is_file():
            return {}
        try:
            data = json.loads(path.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError):
            self._quarantine(path)
            return {}
        if not isinstance(data, dict):
            self._quarantine(path)
            return {}
        return data

    def _load_index(self) -> None:
        with self._lock:
            self._disk_sig = self._file_sig(self.index_path)
            self._actions = self._read_disk_json(self.index_path) if self.index_path.is_file() else {}
            self._disk_sig = self._file_sig(self.index_path)
            self._pending = {}
            self._deleted = set()

    def _refresh_index(self) -> None:
        sig = self._file_sig(self.index_path)
        if sig == self._disk_sig:
            return
        with self._lock:
            # Re-check under lock.
            sig2 = self._file_sig(self.index_path)
            if sig2 == self._disk_sig:
                return
            disk = self._read_disk_json(self.index_path) if self.index_path.is_file() else {}
            merged = dict(disk)
            for k, v in self._pending.items():
                merged[k] = v
            # Keep pending entries even if they were flushed? _pending cleared on flush.
            # Also preserve in-memory entries that were loaded earlier but
            # somehow not on disk? No: disk is authoritative for flushed data.
            # However if this instance had unflushed writes, they are in _pending.
            # Entries loaded at startup that were deleted externally should drop.
            for k in self._deleted:
                merged.pop(k, None)
            # If we never flushed and disk changed externally, _actions should
            # become disk+pending. But if _actions had entries from a prior
            # load that are now missing on disk due to external delete, dropping
            # them is correct.
            self._actions = merged
            self._disk_sig = self._file_sig(self.index_path)

    def _load_dyndeps(self) -> None:
        with self._lock:
            self._dyn_disk_sig = self._file_sig(self.dyndeps_path)
            self._dyndeps = self._read_disk_json(self.dyndeps_path) if self.dyndeps_path.is_file() else {}
            self._dyn_disk_sig = self._file_sig(self.dyndeps_path)
            self._dyn_pending = {}

    def _refresh_dyndeps(self) -> None:
        sig = self._file_sig(self.dyndeps_path)
        if sig == self._dyn_disk_sig:
            return
        with self._lock:
            if self._file_sig(self.dyndeps_path) == self._dyn_disk_sig:
                return
            disk = self._read_disk_json(self.dyndeps_path) if self.dyndeps_path.is_file() else {}
            merged = dict(disk)
            merged.update(self._dyn_pending)
            self._dyndeps = merged
            self._dyn_disk_sig = self._file_sig(self.dyndeps_path)

    def _save_index_locked(self) -> None:
        # Caller holds _lock. Re-read disk, overlay pending, drop deleted.
        disk = self._read_disk_json(self.index_path) if self.index_path.is_file() else {}
        merged = dict(disk)
        merged.update(self._pending)
        for k in self._deleted:
            merged.pop(k, None)
        # _actions should equal merged for future reads.
        self._actions = merged
        self.cache_dir.mkdir(parents=True, exist_ok=True)
        _atomic_write_text(self.index_path, json.dumps(merged, indent=2, sort_keys=True))
        self._disk_sig = self._file_sig(self.index_path)
        self._pending = {}
        self._deleted = set()

    def flush(self) -> None:
        """Persist pending action + dyndeps writes (merge with disk first)."""
        with self._lock:
            if self._pending or self._deleted:
                self._save_index_locked()
            if self._dyn_pending:
                self._save_dyndeps_locked()

    def _save_dyndeps_locked(self) -> None:
        disk = self._read_disk_json(self.dyndeps_path) if self.dyndeps_path.is_file() else {}
        merged = dict(disk)
        merged.update(self._dyn_pending)
        self._dyndeps = merged
        self.cache_dir.mkdir(parents=True, exist_ok=True)
        _atomic_write_text(self.dyndeps_path, json.dumps(merged, indent=2, sort_keys=True))
        self._dyn_disk_sig = self._file_sig(self.dyndeps_path)
        self._dyn_pending = {}

    # ---- blobs ----
    def blob_path(self, digest: str) -> Path:
        return self.blobs_dir / digest[:2] / digest

    def has_blob(self, digest: str) -> bool:
        return self.blob_path(digest).is_file()

    def put_blob(self, data: bytes) -> str:
        digest = sha256_bytes(data)
        p = self.blob_path(digest)
        if p.is_file():
            try:
                if sha256_bytes(p.read_bytes()) == digest:
                    return digest
            except OSError:
                pass
        with self._lock:
            # Re-check inside lock; another thread may have written it.
            if p.is_file():
                try:
                    if sha256_bytes(p.read_bytes()) == digest:
                        return digest
                except OSError:
                    pass
            _atomic_write_bytes(p, data)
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

    # ---- actions ----
    def get_action(self, action_key: str) -> dict[str, Any] | None:
        self._refresh_index()
        rec = self._actions.get(action_key)
        return dict(rec) if rec is not None else None

    def put_action(self, action_key: str, record: dict[str, Any]) -> None:
        self._refresh_index()
        with self._lock:
            self._actions[action_key] = dict(record)
            self._pending[action_key] = dict(record)
            self._deleted.discard(action_key)
            if len(self._pending) >= 256:
                self._save_index_locked()

    def delete_action(self, action_key: str) -> None:
        self._refresh_index()
        with self._lock:
            if action_key in self._actions:
                del self._actions[action_key]
            self._pending.pop(action_key, None)
            self._deleted.add(action_key)
            # Deletions (corruption eviction) must be durable promptly.
            self._save_index_locked()

    def all_actions(self) -> dict[str, dict[str, Any]]:
        self._refresh_index()
        with self._lock:
            return {k: dict(v) for k, v in self._actions.items()}

    def latest_record_for_target(self, target_name: str) -> dict[str, Any] | None:
        self._refresh_index()
        best: dict[str, Any] | None = None
        best_seq = -1
        with self._lock:
            for rec in self._actions.values():
                if rec.get("target") == target_name:
                    seq = rec.get("seq", 0)
                    try:
                        seq = int(seq)
                    except Exception:
                        seq = 0
                    if seq >= best_seq:
                        best_seq = seq
                        best = rec
            return dict(best) if best is not None else None

    # ---- dyndeps ----
    def get_dyndeps(self, target_name: str) -> dict[str, Any] | None:
        self._refresh_dyndeps()
        rec = self._dyndeps.get(target_name)
        return dict(rec) if rec is not None else None

    def put_dyndeps(self, target_name: str, deps: list[str], hashes: dict[str, Any]) -> None:
        self._refresh_dyndeps()
        rec = {"deps": sorted(deps), "hashes": dict(hashes)}
        with self._lock:
            self._dyndeps[target_name] = rec
            self._dyn_pending[target_name] = rec
            if len(self._dyn_pending) >= 256:
                self._save_dyndeps_locked()

    def all_dyndeps(self) -> dict[str, dict[str, Any]]:
        self._refresh_dyndeps()
        with self._lock:
            return {k: dict(v) for k, v in self._dyndeps.items()}

    # ---- gc / stats ----
    def gc(self, keep_digests: set[str] | None = None) -> dict[str, int]:
        self._refresh_index()
        keep = set(keep_digests or set())
        with self._lock:
            for rec in self._actions.values():
                outs = rec.get("outputs") if isinstance(rec, dict) else None
                if isinstance(outs, dict):
                    keep.update(v for v in outs.values() if isinstance(v, str))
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
        # Read-only: refresh in-memory view from disk if externally changed,
        # but never write any file.
        self._refresh_index()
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
        with self._lock:
            actions = len(self._actions)
        return {"blobs": blob_count, "bytes": total_bytes, "actions": actions}
