"""Exception hierarchy for ForgeBuild."""

from __future__ import annotations


class ForgeError(Exception):
    """Base exception for all ForgeBuild errors."""


class ManifestError(ForgeError):
    """Invalid build manifest or target specification."""


class GraphError(ForgeError):
    """Invalid dependency graph (cycle, missing target, etc.)."""


class CacheError(ForgeError):
    """Local CAS corruption or cache I/O failure."""


class RemoteCacheError(CacheError):
    """Remote CAS connectivity, corruption, or sync failure."""


class ExecutionError(ForgeError):
    """Target action execution failure."""


class LockfileError(ForgeError):
    """Lockfile parsing, generation, or verification error."""
