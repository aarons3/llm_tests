"""Core domain models for ForgeBuild."""

from __future__ import annotations

from dataclasses import dataclass, field
from enum import Enum
from pathlib import Path, PureWindowsPath
from typing import Any


class TargetStatus(str, Enum):
    BUILT = "BUILT"
    CACHE_HIT = "CACHE_HIT"
    REMOTE_HIT = "REMOTE_HIT"
    FAILED = "FAILED"
    SKIPPED = "SKIPPED"


@dataclass
class Target:
    name: str
    action: str
    sources: list[str] = field(default_factory=list)
    deps: list[str] = field(default_factory=list)
    outputs: list[str] = field(default_factory=list)
    env: dict[str, str] = field(default_factory=dict)
    params: dict[str, Any] = field(default_factory=dict)
    toolchain: str = "default"


@dataclass
class ActionContext:
    target: Target
    workspace_dir: Path
    output_dir: Path
    input_files: list[Path]
    dep_outputs: dict[str, dict[str, Path]]
    env: dict[str, str]
    params: dict[str, Any]
    discovered_deps: list[str] = field(default_factory=list)

    def record_dep(self, rel_path: str) -> None:
        """Record a workspace-relative file dynamically read by this action.

        Dynamic dependencies are deliberately stored as portable, workspace-relative
        paths.  The engine hashes their contents later; no filesystem metadata is
        used as a cache validity signal.
        """
        norm = str(rel_path).replace("\\", "/")
        path = Path(norm)
        if (
            not norm
            or path.is_absolute()
            or PureWindowsPath(norm).is_absolute()
            or ".." in path.parts
        ):
            raise ValueError(f"Dynamic dependency must be workspace-relative: {rel_path!r}")
        norm = path.as_posix()
        if norm not in self.discovered_deps:
            self.discovered_deps.append(norm)


@dataclass
class TargetOutcome:
    name: str
    status: TargetStatus
    action_key: str = ""
    output_digests: dict[str, str] = field(default_factory=dict)
    duration_ms: float = 0.0
    error: str | None = None
    reason: str = ""
    # Structured, JSON-friendly explanation of the decision.  The original
    # ``reason`` field remains a string for backwards compatibility.
    details: dict[str, Any] = field(default_factory=dict)


@dataclass
class BuildResult:
    ok: bool
    outcomes: dict[str, TargetOutcome] = field(default_factory=dict)
    reasons: dict[str, str] = field(default_factory=dict)
    warnings: list[str] = field(default_factory=list)
    duration_ms: float = 0.0

    def status_of(self, target_name: str) -> TargetStatus:
        return self.outcomes[target_name].status
