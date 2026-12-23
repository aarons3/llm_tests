"""Local Content-Addressed Store (CAS) and action cache index."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

from .errors import CacheError
from .hasher import sha256_bytes


class LocalCAS:
    def __init__(self, cache_dir: Path) -> None:
        self.cache_dir = Path(cache_dir)
        self.blobs_dir = self.cache_dir / "blobs"
        self.index_path = self.cache_dir / "action_cache.json"
        self.blobs_dir.mkdir(parents=True, exist_ok=True)
        self._actions: dict[str, dict[str, Any]] = {}
        self._load_index()

    def _load_index(self) -> None:
        if self.index_path.is_file():
            self._actions = json.loads(self.index_path.read_text(encoding="utf-8"))
        else:
            self._actions = {}

    def _save_index(self) -> None:
        self.index_path.write_text(json.dumps(self._actions, indent=2), encoding="utf-8")

    def blob_path(self, digest: str) -> Path:
        return self.blobs_dir / digest[:2] / digest

    def has_blob(self, digest: str) -> bool:
        return self.blob_path(digest).is_file()

    def put_blob(self, data: bytes) -> str:
        digest = sha256_bytes(data)
        p = self.blob_path(digest)
        p.parent.mkdir(parents=True, exist_ok=True)
        if not p.exists():
            p.write_bytes(data)
        return digest

    def put_file(self, src_path: Path) -> str:
        return self.put_blob(src_path.read_bytes())

    def get_blob(self, digest: str) -> bytes:
        p = self.blob_path(digest)
        if not p.is_file():
            raise CacheError(f"Missing CAS blob: {digest}")
        return p.read_bytes()

    def get_action(self, action_key: str) -> dict[str, Any] | None:
        rec = self._actions.get(action_key)
        return dict(rec) if rec is not None else None

    def put_action(self, action_key: str, record: dict[str, Any]) -> None:
        self._actions[action_key] = dict(record)
        self._save_index()

    def delete_action(self, action_key: str) -> None:
        if action_key in self._actions:
            del self._actions[action_key]
            self._save_index()

    def all_actions(self) -> dict[str, dict[str, Any]]:
        return {k: dict(v) for k, v in self._actions.items()}

    def gc(self, keep_digests: set[str] | None = None) -> dict[str, int]:
        """Remove unreferenced blobs from CAS."""
        keep = set(keep_digests or set())
        removed_blobs = 0
        freed_bytes = 0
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
        blob_count = 0
        total_bytes = 0
        for p in self.blobs_dir.rglob("*"):
            if p.is_file():
                blob_count += 1
                total_bytes += p.stat().st_size
        return {
            "blobs": blob_count,
            "bytes": total_bytes,
            "actions": len(self._actions),
        }
