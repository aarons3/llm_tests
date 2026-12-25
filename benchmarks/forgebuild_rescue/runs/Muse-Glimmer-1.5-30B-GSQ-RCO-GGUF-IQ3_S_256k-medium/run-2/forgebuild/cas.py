"""Local CAS: verified blobs, thread-safe merged action index, dyndep store."""
from __future__ import annotations
import json, os, threading, time
from pathlib import Path
from typing import Any
from .errors import CacheError
from .hasher import sha256_bytes

_PATH_LOCKS={}; _PATH_LOCKS_GUARD=threading.Lock()

def _path_lock(path):
    with _PATH_LOCKS_GUARD:
        return _PATH_LOCKS.setdefault(str(path), threading.RLock())

def _atomic_write(path: Path, data: bytes) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(f".{path.name}.tmp.{os.getpid()}.{threading.get_ident()}")
    with tmp.open("wb") as fh:
        fh.write(data)
        fh.flush()
        os.fsync(fh.fileno())
    os.replace(tmp, path)

class LocalCAS:
    def __init__(self, cache_dir: Path) -> None:
        self.cache_dir = Path(cache_dir)
        self.blobs_dir = self.cache_dir / "blobs"
        self.index_path = self.cache_dir / "action_cache.json"
        self.dyndeps_path = self.cache_dir / "dyndeps.json"
        self.blobs_dir.mkdir(parents=True, exist_ok=True)
        self._lock = threading.RLock()
        self._actions: dict[str, dict[str, Any]] = {}
        self._dyndeps: dict[str, dict[str, str]] = {}
        self._index_stamp: tuple[int, int] | None = None
        self._dyn_stamp: tuple[int, int] | None = None
        self._dirty = 0
        self._load_index(force=True)
        self._load_dyndeps(force=True)

    def _stamp(self, p: Path):
        try:
            st = p.stat()
            return (st.st_mtime_ns, st.st_size)
        except OSError:
            return None

    def _load_index(self, force=False) -> None:
        stamp = self._stamp(self.index_path)
        if not force and stamp == self._index_stamp:
            return
        self._index_stamp = stamp
        if not self.index_path.is_file():
            if force: self._actions = {}
            return
        try:
            data = json.loads(self.index_path.read_text(encoding="utf-8"))
            if not isinstance(data, dict):
                raise ValueError("index not a dict")
            self._actions = data
        except Exception:
            # Quarantine corrupt index, recover empty
            try:
                q = self.index_path.with_name(f"action_cache.corrupt.{int(time.time())}.json")
                os.replace(self.index_path, q)
            except OSError:
                pass
            self._actions = {}
            self._index_stamp = None

    def _load_dyndeps(self, force=False) -> None:
        stamp = self._stamp(self.dyndeps_path)
        if not force and stamp == self._dyn_stamp:
            return
        self._dyn_stamp = stamp
        if not self.dyndeps_path.is_file():
            if force: self._dyndeps = {}
            return
        try:
            data = json.loads(self.dyndeps_path.read_text(encoding="utf-8"))
            if not isinstance(data, dict): raise ValueError("not dict")
            self._dyndeps = {str(k): dict(v) for k, v in data.items() if isinstance(v, dict)}
        except Exception:
            try:
                q = self.dyndeps_path.with_name(f"dyndeps.corrupt.{int(time.time())}.json")
                os.replace(self.dyndeps_path, q)
            except OSError: pass
            self._dyndeps = {}; self._dyn_stamp = None

    def flush(self) -> None:
        with _path_lock(self.index_path):
         with self._lock:
            if self._dirty == 0:
                return
            # Reload disk first to merge other engines' writes, preserving ours
            disk = {}
            if self.index_path.is_file():
                try: disk = json.loads(self.index_path.read_text(encoding="utf-8"))
                except Exception: disk = {}
            merged = dict(disk) if isinstance(disk, dict) else {}
            merged.update(self._actions)
            self._actions = merged
            _atomic_write(self.index_path, json.dumps(merged, indent=2).encode("utf-8"))
            self._index_stamp = self._stamp(self.index_path)
            self._dirty = 0
    def _save_index(self) -> None:
        # called under lock, batched
        self._dirty += 1
        if self._dirty >= 50:
            self.flush()
    def _save_dyndeps(self) -> None:
        with _path_lock(self.dyndeps_path):
         with self._lock:
            # merge disk
            disk = {}
            if self.dyndeps_path.is_file():
                try: disk = json.loads(self.dyndeps_path.read_text(encoding="utf-8"))
                except Exception: disk = {}
            if isinstance(disk, dict): disk.update(self._dyndeps)
            else: disk = dict(self._dyndeps)
            self._dyndeps = disk
            _atomic_write(self.dyndeps_path, json.dumps(disk, indent=2).encode("utf-8"))
            self._dyn_stamp = self._stamp(self.dyndeps_path)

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
                    if sha256_bytes(p.read_bytes()) == digest:
                        return digest
                except OSError: pass
            _atomic_write(p, data)
        return digest
    def put_file(self, src_path: Path) -> str:
        return self.put_blob(src_path.read_bytes())
    def get_blob(self, digest: str) -> bytes:
        p = self.blob_path(digest)
        if not p.is_file():
            raise CacheError(f"Missing CAS blob: {digest}")
        try: data = p.read_bytes()
        except OSError as e: raise CacheError(f"Unreadable CAS blob {digest}: {e}") from e
        if sha256_bytes(data) != digest:
            raise CacheError(f"Corrupt CAS blob: {digest}")
        return data
    def get_action(self, action_key: str):
        with self._lock:
            self._load_index()
            rec = self._actions.get(action_key)
            return dict(rec) if rec is not None else None
    def put_action(self, action_key: str, record):
        with self._lock:
            self._load_index()
            # merge: preserve other engines entries loaded, overwrite ours
            self._actions[action_key] = dict(record)
            self._save_index()
    def delete_action(self, action_key: str) -> None:
        with self._lock:
            self._load_index()
            if action_key in self._actions:
                del self._actions[action_key]
                self._dirty += 1; self.flush()
    def all_actions(self):
        with self._lock:
            self._load_index()
            return {k: dict(v) for k, v in self._actions.items()}
    def get_dyndeps(self, target_name: str) -> dict[str, str]:
        with self._lock:
            self._load_dyndeps()
            return dict(self._dyndeps.get(target_name, {}))
    def put_dyndeps(self, target_name: str, dyndeps: dict[str, str]) -> None:
        with self._lock:
            self._load_dyndeps()
            self._dyndeps[target_name] = dict(dyndeps)
            self._save_dyndeps()
    def gc(self, keep_digests=None) -> dict[str, int]:
        with self._lock:
            self._load_index()
            keep = set(keep_digests or set())
            for rec in self._actions.values():
                for d in (rec.get("outputs") or {}).values(): keep.add(d)
            removed = 0; freed = 0
            if not self.blobs_dir.is_dir(): return {"removed_blobs":0,"freed_bytes":0}
            for p in list(self.blobs_dir.rglob("*")):
                if p.is_file() and p.name not in keep:
                    try:
                        freed += p.stat().st_size; p.unlink(); removed += 1
                    except OSError: pass
            return {"removed_blobs": removed, "freed_bytes": freed}
    def stats(self):
        with self._lock:
            self._load_index()
            cnt=0; total=0
            if self.blobs_dir.is_dir():
                for p in self.blobs_dir.rglob("*"):
                    if p.is_file():
                        try: cnt+=1; total+=p.stat().st_size
                        except OSError: pass
            return {"blobs": cnt, "bytes": total, "actions": len(self._actions)}
