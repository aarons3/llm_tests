"""Local Content-Addressed Store (CAS) and action cache index.

Design notes
------------
* **Integrity**: every blob read back from disk is SHA-256 verified against
  its digest.  Corrupt blobs are quarantined (moved aside, never silently
  served) and a :class:`CacheError` is raised so callers can rebuild and
  self-heal the store.
* **Atomicity**: all writes (blobs, index, quarantine moves) go through a
  temp file in the *target directory* followed by ``os.replace`` so readers
  never observe partial content and concurrent writers cannot interleave.
* **Resilience**: a truncated/malformed ``action_cache.json`` is quarantined
  at load time instead of crashing engine startup.
* **Multi-engine safety**: several :class:`LocalCAS` instances may share one
  ``cache_dir``.  Action records are buffered in memory and merged onto the
  on-disk index at :meth:`flush` time under a per-index-path lock, so no
  engine ever clobbers entries written by a sibling engine.  Cache misses
  transparently reload the on-disk index when it changed underneath us.
"""

from __future__ import annotations

import json
import os
import threading
import time
import uuid
from pathlib import Path
from typing import Any, ClassVar

from .errors import CacheError
from .hasher import sha256_bytes


class LocalCAS:
    # Per-index-path write locks shared by every LocalCAS instance in this
    # process, so concurrent flushes from sibling engines merge atomically.
    _WRITE_LOCKS: ClassVar[dict[str, threading.Lock]] = {}
    _WRITE_LOCKS_GUARD = threading.Lock()

    def __init__(self, cache_dir: Path) -> None:
        self.cache_dir = Path(cache_dir)
        self.blobs_dir = self.cache_dir / "blobs"
        self.corrupt_dir = self.cache_dir / "corrupt"
        self.index_path = self.cache_dir / "action_cache.json"
        self.blobs_dir.mkdir(parents=True, exist_ok=True)
        self._actions: dict[str, dict[str, Any]] = {}
        self._dirty = False
        self._deleted: set[str] = set()
        # Message describing a quarantined corrupt index (if any) from load.
        self.index_quarantine: str | None = None
        self._index_stat: tuple[int, int] | None = None
        self._load_index()

    # ------------------------------------------------------------------ #
    # Index handling
    # ------------------------------------------------------------------ #

    @classmethod
    def _lock_for(cls, path: Path) -> threading.Lock:
        key = str(Path(path).resolve())
        with cls._WRITE_LOCKS_GUARD:
            lock = cls._WRITE_LOCKS.get(key)
            if lock is None:
                lock = threading.Lock()
                cls._WRITE_LOCKS[key] = lock
            return lock

    def _atomic_write_text(self, path: Path, text: str) -> None:
        path.parent.mkdir(parents=True, exist_ok=True)
        tmp = path.with_name(f"{path.name}.tmp-{os.getpid()}-{uuid.uuid4().hex}")
        try:
            tmp.write_text(text, encoding="utf-8")
            os.replace(tmp, path)
        finally:
            if tmp.exists():
                try:
                    tmp.unlink()
                except OSError:
                    pass

    def _quarantine(self, path: Path, suffix: str = "corrupt") -> Path:
        """Move a corrupt file aside; returns the quarantine path."""
        self.corrupt_dir.mkdir(parents=True, exist_ok=True)
        dest = self.corrupt_dir / f"{path.name}.{suffix}-{int(time.time() * 1000)}-{uuid.uuid4().hex[:8]}"
        try:
            os.replace(path, dest)
        except OSError:
            try:
                path.unlink()
            except OSError:
                pass
        return dest

    def _parse_index(self, raw: str) -> dict[str, dict[str, Any]]:
        data = json.loads(raw)
        if not isinstance(data, dict):
            raise ValueError("action cache index must be a JSON object")
        clean: dict[str, dict[str, Any]] = {}
        for key, rec in data.items():
            if isinstance(key, str) and isinstance(rec, dict):
                clean[key] = rec
        return clean

    def _index_stat_now(self) -> tuple[int, int] | None:
        try:
            st = self.index_path.stat()
        except OSError:
            return None
        return (st.st_mtime_ns, st.st_size)

    def _load_index(self) -> None:
        self._index_stat = None
        if not self.index_path.is_file():
            self._actions = {}
            return
        try:
            raw = self.index_path.read_text(encoding="utf-8")
            self._actions = self._parse_index(raw)
            self._index_stat = self._index_stat_now()
        except (OSError, ValueError) as exc:
            # Malformed/truncated index: quarantine it and start clean so
            # builds keep working instead of crashing startup.
            self._quarantine(self.index_path)
            self.index_quarantine = f"Quarantined corrupt action cache index: {exc}"
            self._actions = {}

    def _reload_if_changed(self) -> None:
        """Pick up index writes made by sibling engine processes/threads."""
        stat = self._index_stat_now()
        if stat == self._index_stat:
            return
        self._index_stat = stat
        if not self.index_path.is_file():
            # Index vanished (or was quarantined); keep our in-memory view.
            return
        try:
            raw = self.index_path.read_text(encoding="utf-8")
            disk = self._parse_index(raw)
        except (OSError, ValueError):
            return
        merged = dict(disk)
        merged.update(self._actions)  # our newer in-memory records win
        for key in self._deleted:
            merged.pop(key, None)
        self._actions = merged

    def flush(self) -> bool:
        """Persist buffered action-index changes, merging with on-disk state.

        Safe for multiple engines sharing one ``cache_dir``: the on-disk index
        is re-read under a lock and merged before a single atomic rewrite.
        Returns True if a write happened.
        """
        if not self._dirty:
            return False
        with self._lock_for(self.index_path):
            disk: dict[str, dict[str, Any]] = {}
            if self.index_path.is_file():
                try:
                    disk = self._parse_index(self.index_path.read_text(encoding="utf-8"))
                except (OSError, ValueError):
                    self._quarantine(self.index_path)
                    disk = {}
            merged = dict(disk)
            merged.update(self._actions)
            for key in self._deleted:
                merged.pop(key, None)
            self._atomic_write_text(self.index_path, json.dumps(merged, indent=2, sort_keys=True))
            self._actions = merged
            self._deleted.clear()
            self._dirty = False
            self._index_stat = self._index_stat_now()
        return True

    def _save_index(self) -> None:
        # Backwards-compatible immediate persist (used by legacy callers).
        self.flush()

    # ------------------------------------------------------------------ #
    # Blobs
    # ------------------------------------------------------------------ #

    def blob_path(self, digest: str) -> Path:
        return self.blobs_dir / digest[:2] / digest

    def has_blob(self, digest: str) -> bool:
        return self.blob_path(digest).is_file()

    def _atomic_write_bytes(self, path: Path, data: bytes) -> None:
        path.parent.mkdir(parents=True, exist_ok=True)
        tmp = path.with_name(f"{path.name}.tmp-{os.getpid()}-{uuid.uuid4().hex}")
        try:
            tmp.write_bytes(data)
            os.replace(tmp, path)
        finally:
            if tmp.exists():
                try:
                    tmp.unlink()
                except OSError:
                    pass

    def put_blob(self, data: bytes) -> str:
        digest = sha256_bytes(data)
        # Always write (atomically): a pre-existing file at this path may be
        # corrupt, and content-addressed writes are idempotent.
        self._atomic_write_bytes(self.blob_path(digest), data)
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
            # Includes the race where a concurrent reader quarantined the
            # corrupt blob out from under us.
            raise CacheError(f"Unreadable CAS blob: {digest}: {exc}") from exc
        if sha256_bytes(data) != digest:
            # Bit-rotted blob: quarantine it and force a rebuild + re-put so
            # the store self-heals.  Never serve corrupt content.
            self._quarantine(p, suffix=f"blob-{digest[:12]}")
            raise CacheError(f"CAS blob failed SHA-256 integrity check: {digest}")
        return data

    def verify_blob(self, digest: str) -> bool:
        """Read-only integrity check (does not quarantine)."""
        p = self.blob_path(digest)
        if not p.is_file():
            return False
        try:
            return sha256_bytes(p.read_bytes()) == digest
        except OSError:
            return False

    # ------------------------------------------------------------------ #
    # Action records
    # ------------------------------------------------------------------ #

    def get_action(self, action_key: str) -> dict[str, Any] | None:
        rec = self._actions.get(action_key)
        if rec is None:
            # Possibly written by a sibling engine sharing this cache_dir.
            self._reload_if_changed()
            rec = self._actions.get(action_key)
        return dict(rec) if rec is not None else None

    def put_action(self, action_key: str, record: dict[str, Any]) -> None:
        self._actions[action_key] = dict(record)
        self._deleted.discard(action_key)
        self._dirty = True

    def delete_action(self, action_key: str) -> None:
        if action_key in self._actions:
            del self._actions[action_key]
        self._deleted.add(action_key)
        self._dirty = True

    def all_actions(self) -> dict[str, dict[str, Any]]:
        return {k: dict(v) for k, v in self._actions.items()}

    def referenced_digests(self) -> set[str]:
        """All blob digests referenced by action-cache records."""
        keep: set[str] = set()
        for rec in self._actions.values():
            outputs = rec.get("outputs")
            if isinstance(outputs, dict):
                for digest in outputs.values():
                    if isinstance(digest, str):
                        keep.add(digest)
        return keep

    # ------------------------------------------------------------------ #
    # Garbage collection
    # ------------------------------------------------------------------ #

    def gc(self, keep_digests: set[str] | None = None) -> dict[str, int]:
        """Remove unreferenced blobs from CAS.

        Blobs referenced by *any* action-cache record are always preserved,
        in addition to caller-supplied pins (e.g. lockfile-pinned digests).
        """
        self.flush()
        keep = set(keep_digests or set())
        keep |= self.referenced_digests()
        removed_blobs = 0
        freed_bytes = 0
        touched_shards: set[Path] = set()
        for p in list(self.blobs_dir.rglob("*")):
            if not p.is_file():
                continue
            if p.name in keep:
                continue
            touched_shards.add(p.parent)
            try:
                freed_bytes += p.stat().st_size
                p.unlink()
                removed_blobs += 1
            except OSError:
                pass
        # Prune shard directories left empty by collection.
        for shard in sorted(touched_shards):
            try:
                if shard.is_dir() and not any(shard.iterdir()):
                    shard.rmdir()
            except OSError:
                pass
        return {"removed_blobs": removed_blobs, "freed_bytes": freed_bytes}

    def stats(self) -> dict[str, int]:
        blob_count = 0
        total_bytes = 0
        for p in self.blobs_dir.rglob("*"):
            if p.is_file():
                try:
                    blob_count += 1
                    total_bytes += p.stat().st_size
                except OSError:
                    continue
        return {
            "blobs": blob_count,
            "bytes": total_bytes,
            "actions": len(self._actions),
        }
