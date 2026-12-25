"""Local CAS with verified blobs, atomic index, multi-engine safety, deferred flush."""
from __future__ import annotations
import json, os, threading, time, uuid
from pathlib import Path
from typing import Any
from .errors import CacheError
from .hasher import sha256_bytes

_LOCKS: dict[str, threading.Lock] = {}
_LOCKS_GUARD = threading.Lock()
def _lock_for(path: str) -> threading.Lock:
    with _LOCKS_GUARD:
        return _LOCKS.setdefault(path, threading.Lock())

def _atomic_write(path: Path, data: bytes) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.parent / f".{path.name}.tmp-{uuid.uuid4().hex}"
    with open(tmp, "wb") as fh:
        fh.write(data); fh.flush(); os.fsync(fh.fileno())
    os.replace(tmp, path)

class LocalCAS:
    def __init__(self, cache_dir: Path) -> None:
        self.cache_dir = Path(cache_dir)
        self.blobs_dir = self.cache_dir / "blobs"
        self.index_path = self.cache_dir / "action_cache.json"
        self.blobs_dir.mkdir(parents=True, exist_ok=True)
        self._lock = _lock_for(str(self.index_path.resolve()))
        self._actions: dict[str, dict[str, Any]] = {}
        self._dirty: set[str] = set()
        self._deleted: set[str] = set()
        self._load_index()

    def _read_disk(self) -> dict[str, Any] | None:
        if not self.index_path.is_file(): return None
        try:
            data = json.loads(self.index_path.read_text(encoding="utf-8"))
            if not isinstance(data, dict): raise ValueError("index not a dict")
            return data
        except Exception:
            return None  # caller handles quarantine on init only

    def _load_index(self) -> None:
        with self._lock:
            if self.index_path.is_file():
                try:
                    data = json.loads(self.index_path.read_text(encoding="utf-8"))
                    if not isinstance(data, dict): raise ValueError("not dict")
                    self._actions = data
                except Exception:
                    # quarantine corrupt index
                    try:
                        q = self.cache_dir / f"action_cache.corrupt-{int(time.time()*1000)}-{uuid.uuid4().hex[:8]}.json"
                        os.replace(self.index_path, q)
                    except OSError: pass
                    self._actions = {}
            else:
                self._actions = {}

    def _merge_disk(self) -> dict[str, Any]:
        disk = self._read_disk() or {}
        merged = dict(disk)
        for k in self._deleted: merged.pop(k, None)
        for k in self._dirty:
            if k in self._actions: merged[k] = self._actions[k]
        return merged

    def flush(self) -> None:
        with self._lock:
            if not self._dirty and not self._deleted: 
                # still merge? no need
                return
            merged = self._merge_disk()
            _atomic_write(self.index_path, json.dumps(merged, indent=2).encode("utf-8"))
            self._actions = merged
            self._dirty.clear(); self._deleted.clear()

    def _save_index(self) -> None: self.flush()

    def blob_path(self, digest: str) -> Path: return self.blobs_dir / digest[:2] / digest
    def has_blob(self, digest: str) -> bool: return self.blob_path(digest).is_file()
    def put_blob(self, data: bytes) -> str:
        digest = sha256_bytes(data)
        p = self.blob_path(digest)
        if p.is_file():
            # verify existing; if corrupt replace
            try:
                if sha256_bytes(p.read_bytes()) == digest: return digest
            except OSError: pass
        _atomic_write(p, data)
        return digest
    def put_file(self, src_path: Path) -> str: return self.put_blob(src_path.read_bytes())
    def get_blob(self, digest: str) -> bytes:
        p = self.blob_path(digest)
        if not p.is_file(): raise CacheError(f"Missing CAS blob: {digest}")
        data = p.read_bytes()
        if sha256_bytes(data) != digest: raise CacheError(f"Corrupt CAS blob: {digest}")
        return data
    def get_action(self, action_key: str) -> dict[str, Any] | None:
        if action_key in self._actions and action_key not in self._deleted:
            return dict(self._actions[action_key])
        # refresh from disk (other engines)
        with self._lock:
            disk = self._read_disk()
            if disk:
                for k, v in disk.items():
                    if k not in self._dirty and k not in self._deleted:
                        self._actions[k] = v
        rec = self._actions.get(action_key)
        if action_key in self._deleted: return None
        return dict(rec) if rec is not None else None
    def put_action(self, action_key: str, record: dict[str, Any]) -> None:
        self._actions[action_key] = dict(record)
        self._dirty.add(action_key); self._deleted.discard(action_key)
        # Deferred write: flushed at build end / explicit flush. But for direct CAS users, flush immediately if not batching? 
        # Heuristic: flush immediately when called outside engine build? Engine sets _defer flag.
        if not getattr(self, "_defer", False):
            self.flush()
    def begin_batch(self): self._defer = True
    def end_batch(self): self._defer = False; self.flush()
    def delete_action(self, action_key: str) -> None:
        self._actions.pop(action_key, None); self._dirty.discard(action_key); self._deleted.add(action_key)
        if not getattr(self, "_defer", False): self.flush()
    def all_actions(self) -> dict[str, dict[str, Any]]:
        with self._lock:
            disk = self._read_disk() or {}
            merged = dict(disk)
            for k in self._deleted: merged.pop(k, None)
            for k in self._dirty:
                if k in self._actions: merged[k] = self._actions[k]
            # also include non-dirty in-memory (should be from disk)
            for k, v in self._actions.items():
                if k not in merged and k not in self._deleted: merged[k] = v
            return {k: dict(v) for k, v in merged.items()}
    def gc(self, keep_digests: set[str] | None = None) -> dict[str, int]:
        self.flush()
        keep = set(keep_digests or set())
        # preserve all action-referenced blobs
        for rec in self.all_actions().values():
            for d in (rec.get("outputs") or {}).values(): keep.add(d)
        removed = 0; freed = 0
        for p in list(self.blobs_dir.rglob("*")):
            if p.is_file() and p.name not in keep:
                try: freed += p.stat().st_size; p.unlink(); removed += 1
                except OSError: pass
        return {"removed_blobs": removed, "freed_bytes": freed}
    def stats(self) -> dict[str, int]:
        # read-only: count blobs on disk, actions from disk + pending (no mutation)
        blob_count = 0; total = 0
        for p in self.blobs_dir.rglob("*"):
            if p.is_file() and not p.name.startswith("."): blob_count += 1; total += p.stat().st_size
        disk = self._read_disk() or {}
        actions = set(disk.keys()) | self._dirty - self._deleted
        return {"blobs": blob_count, "bytes": total, "actions": len(actions)}
