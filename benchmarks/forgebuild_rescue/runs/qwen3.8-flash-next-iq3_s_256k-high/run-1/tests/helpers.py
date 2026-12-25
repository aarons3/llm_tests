"""Shared helpers for ForgeBuild tests (stdlib only, fast temp workspaces)."""

from __future__ import annotations

import shutil
import tempfile
import unittest
from pathlib import Path
from typing import Any

from forgebuild import BuildEngine


class FbTestCase(unittest.TestCase):
    """Base case with an auto-cleaned temp root under tempfile.mkdtemp()."""

    def setUp(self) -> None:
        self.tmp = Path(tempfile.mkdtemp(prefix="fbtest_"))
        self.addCleanup(shutil.rmtree, self.tmp, True)

    def ws(self, name: str = "ws") -> Path:
        p = self.tmp / name
        p.mkdir(parents=True, exist_ok=True)
        return p

    def sub(self, name: str) -> Path:
        p = self.tmp / name
        p.mkdir(parents=True, exist_ok=True)
        return p

    def write_file(self, root: Path, rel: str, content: str | bytes) -> Path:
        p = root / rel
        p.parent.mkdir(parents=True, exist_ok=True)
        if isinstance(content, bytes):
            p.write_bytes(content)
        else:
            p.write_text(content, encoding="utf-8")
        return p

    def engine(self, workspace: Path, manifest: dict[str, Any], **kw: Any) -> BuildEngine:
        return BuildEngine(workspace, manifest=manifest, **kw)


def chain_manifest(n: int, prefix: str = "t") -> dict[str, Any]:
    """Linear chain manifest of n targets: t0 <- t1 <- ... <- t(n-1)."""
    targets = []
    for i in range(n):
        entry: dict[str, Any] = {
            "name": f"{prefix}{i}",
            "action": "concat",
            "sources": [f"src{i}.txt"],
            "outputs": [f"out{i}.txt"],
        }
        if i:
            entry["deps"] = [f"{prefix}{i - 1}"]
        targets.append(entry)
    return {"targets": targets}


def write_chain_sources(ws: Path, n: int) -> None:
    for i in range(n):
        (ws / f"src{i}.txt").write_text(f"source-{i}\n", encoding="utf-8")
