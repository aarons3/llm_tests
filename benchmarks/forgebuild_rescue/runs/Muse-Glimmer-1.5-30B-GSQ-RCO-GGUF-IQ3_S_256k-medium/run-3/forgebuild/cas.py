"""Local CAS: atomic blobs, verified reads, merge-on-write index, deferred flush."""
from __future__ import annotations
import json, os, threading
from pathlib import Path
from typing import Any
from .errors import CacheError
from .hasher import sha256_bytes, sha256_file

def _atomic_write(path: Path, data: bytes):
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(path.name + f".tmp.{os.getpid()}.{threading.get_ident()}")
    # unique-ish; if collision overwrite
    with open(tmp, "wb") as fh:
        fh.write(data); fh.flush(); os.fsync(fh.fileno())
    os.replace(tmp, path)

class LocalCAS:
    _global_lock = threading.Lock()
    def __init__(self, cache_dir):
        self.cache_dir=Path(cache_dir); self.blobs_dir=self.cache_dir/"blobs"; self.index_path=self.cache_dir/"action_cache.json"
        self.blobs_dir.mkdir(parents=True, exist_ok=True)
        self._lock=threading.RLock(); self._actions: dict[str, dict[str, Any]]={}
        self._dirty=False; self._file_sig=None
        self._load_index()

    def _file_sig_now(self):
        try:
            st=self.index_path.stat(); return (st.st_mtime_ns, st.st_size)
        except OSError: return None

    def _load_index(self):
        with self._lock:
            self._actions={}
            if self.index_path.is_file():
                try:
                    data=json.loads(self.index_path.read_text(encoding="utf-8"))
                    if isinstance(data, dict): self._actions={k:v for k,v in data.items() if isinstance(v,dict)}
                    else: self._actions={}
                except Exception:
                    # quarantine corrupt index
                    try:
                        bad=self.index_path.with_name("action_cache.json.corrupt")
                        if self.index_path.exists(): os.replace(self.index_path, bad)
                    except OSError: pass
                    self._actions={}
            self._file_sig=self._file_sig_now(); self._dirty=False

    def _refresh_locked(self):
        sig=self._file_sig_now()
        if sig!=self._file_sig and not self._dirty:
            # reload from disk (another engine may have flushed)
            try:
                data=json.loads(self.index_path.read_text(encoding="utf-8"))
                if isinstance(data, dict): self._actions={k:v for k,v in data.items() if isinstance(v,dict)}
            except Exception:
                pass
            self._file_sig=sig
        elif sig!=self._file_sig and self._dirty:
            # merge disk entries not in memory (don't clobber local dirty)
            try:
                data=json.loads(self.index_path.read_text(encoding="utf-8"))
                if isinstance(data, dict):
                    for k,v in data.items():
                        if k not in self._actions and isinstance(v,dict): self._actions[k]=v
            except Exception: pass
            self._file_sig=sig

    def _save_index_locked(self):
        if not self._dirty: return
        with LocalCAS._global_lock:
            try:
                disk=json.loads(self.index_path.read_text(encoding="utf-8"))
                if isinstance(disk, dict):
                    for k,v in disk.items():
                        if k not in self._actions: self._actions[k]=v
            except Exception: pass
            _atomic_write(self.index_path, json.dumps(self._actions, indent=2).encode("utf-8"))
            self._dirty=False; self._file_sig=self._file_sig_now()

    def flush(self):
        with self._lock: self._save_index_locked()

    def blob_path(self, digest): return self.blobs_dir/digest[:2]/digest
    def has_blob(self, digest):
        with self._lock: self._refresh_locked()
        return self.blob_path(digest).is_file()
    def put_blob(self, data: bytes) -> str:
        digest=sha256_bytes(data); p=self.blob_path(digest)
        if p.is_file():
            try:
                if sha256_file(p)==digest: return digest
            except OSError: pass
        _atomic_write(p, data); return digest
    def put_file(self, src_path): return self.put_blob(Path(src_path).read_bytes())
    def get_blob(self, digest):
        p=self.blob_path(digest)
        if not p.is_file(): raise CacheError(f"Missing CAS blob: {digest}")
        data=p.read_bytes()
        if sha256_bytes(data)!=digest: raise CacheError(f"Corrupt CAS blob: {digest}")
        return data
    def get_action(self, action_key):
        with self._lock:
            self._refresh_locked()
            rec=self._actions.get(action_key); return dict(rec) if rec is not None else None
    def put_action(self, action_key, record):
        with self._lock:
            self._refresh_locked()
            self._actions[action_key]=dict(record); self._dirty=True
            # deferred write: flushed by engine / explicit flush
    def delete_action(self, action_key):
        with self._lock:
            self._refresh_locked()
            if action_key in self._actions: del self._actions[action_key]; self._dirty=True
    def all_actions(self):
        with self._lock:
            self._refresh_locked(); return {k:dict(v) for k,v in self._actions.items()}
    def gc(self, keep_digests=None):
        with self._lock:
            self._save_index_locked()
            keep=set(keep_digests or set())
            # referenced by all action entries
            for rec in self._actions.values():
                for dig in rec.get("outputs",{}).values(): keep.add(dig)
            removed=0; freed=0
            if self.blobs_dir.is_dir():
                for p in list(self.blobs_dir.rglob("*")):
                    if p.is_file() and p.name not in keep:
                        # only remove files whose name looks like digest (64 hex) to avoid deleting stray
                        if len(p.name)==64:
                            try: freed+=p.stat().st_size; p.unlink(); removed+=1
                            except OSError: pass
            return {"removed_blobs":removed, "freed_bytes":freed}
    def stats(self):
        with self._lock: self._refresh_locked()
        cnt=0; total=0
        if self.blobs_dir.is_dir():
            for p in self.blobs_dir.rglob("*"):
                if p.is_file(): cnt+=1; total+=p.stat().st_size
        return {"blobs":cnt, "bytes":total, "actions":len(self._actions)}
