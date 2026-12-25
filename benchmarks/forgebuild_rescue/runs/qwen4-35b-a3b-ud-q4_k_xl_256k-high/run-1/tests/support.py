"""Shared helpers for the ForgeBuild test suite (stdlib only)."""

from __future__ import annotations

import os
import shutil
import tempfile
import unittest
from pathlib import Path


class ForgeTestCase(unittest.TestCase):
    """Base test case providing an isolated temporary workspace.

    Every temp directory created (workspace, extra cache/remote dirs) is
    tracked and removed in ``tearDown`` so no files leak between tests.
    """

    def setUp(self) -> None:
        self._tmp_dirs: list[Path] = []
        self.tmp = self._new_tmp("fb_ws_")

    def _new_tmp(self, prefix: str) -> Path:
        p = Path(tempfile.mkdtemp(prefix=prefix))
        self._tmp_dirs.append(p)
        return p

    def temp_dir(self, prefix: str = "fb_extra_") -> Path:
        return self._new_tmp(prefix)

    def write_file(self, rel: str, content: str | bytes) -> Path:
        p = self.tmp / rel
        p.parent.mkdir(parents=True, exist_ok=True)
        if isinstance(content, bytes):
            p.write_bytes(content)
        else:
            p.write_text(content, encoding="utf-8")
        return p

    def set_mtime(self, path: Path, mtime_ns: int) -> None:
        st = path.stat()
        os.utime(path, ns=(st.st_atime_ns, mtime_ns))

    def tearDown(self) -> None:
        for d in self._tmp_dirs:
            shutil.rmtree(d, ignore_errors=True)
        self._tmp_dirs.clear()
