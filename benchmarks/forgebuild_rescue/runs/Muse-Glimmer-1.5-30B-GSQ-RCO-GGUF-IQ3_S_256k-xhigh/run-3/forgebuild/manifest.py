"""Manifest loading and target validation."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

from .errors import ManifestError
from .models import Target


def parse_profiles(data: dict[str, Any]) -> dict[str, dict[str, Any]]:
    """Parse and validate the optional top-level ``profiles`` dict."""
    if not isinstance(data, dict):
        raise ManifestError("Manifest must be a JSON object")
    raw = data.get("profiles")
    if raw is None:
        return {}
    if not isinstance(raw, dict):
        raise ManifestError("'profiles' must be an object")
    profiles: dict[str, dict[str, Any]] = {}
    for name, prof in raw.items():
        if not isinstance(name, str) or not name.strip():
            raise ManifestError("Profile name must be a non-empty string")
        if not isinstance(prof, dict):
            raise ManifestError(f"Profile '{name}' must be an object")
        env = prof.get("env", {})
        if env is not None and not isinstance(env, dict):
            raise ManifestError(f"Profile '{name}': 'env' must be an object")
        toolchain = prof.get("toolchain")
        if toolchain is not None and not isinstance(toolchain, str):
            raise ManifestError(f"Profile '{name}': 'toolchain' must be a string")
        profiles[name] = {
            "env": {str(k): str(v) for k, v in (env or {}).items()},
            "toolchain": str(toolchain) if toolchain is not None else None,
        }
    return profiles


def parse_manifest(data: dict[str, Any]) -> dict[str, Target]:
    if not isinstance(data, dict):
        raise ManifestError("Manifest must be a JSON object")
    # Validate profiles eagerly so malformed profiles fail at load time
    parse_profiles(data)
    raw_targets = data.get("targets")
    if not isinstance(raw_targets, list) or not raw_targets:
        raise ManifestError("Manifest must define a non-empty 'targets' list")

    targets: dict[str, Target] = {}
    for entry in raw_targets:
        if not isinstance(entry, dict):
            raise ManifestError("Each target entry must be a dict")
        name = entry.get("name")
        action = entry.get("action")
        if not isinstance(name, str) or not name.strip():
            raise ManifestError("Target missing valid 'name'")
        if name in targets:
            raise ManifestError(f"Duplicate target name: {name}")
        if not isinstance(action, str) or not action.strip():
            raise ManifestError(f"Target '{name}' missing valid 'action'")

        sources = list(entry.get("sources") or [])
        deps = list(entry.get("deps") or [])
        outputs = list(entry.get("outputs") or [])
        env = dict(entry.get("env") or {})
        params = dict(entry.get("params") or {})
        toolchain = str(entry.get("toolchain") or "default")

        if not outputs:
            raise ManifestError(f"Target '{name}' must declare at least one output")
        for out in outputs:
            if not isinstance(out, str) or not out or Path(out).is_absolute() or ".." in Path(out).parts:
                raise ManifestError(f"Target '{name}' has unsafe output path: {out!r}")

        targets[name] = Target(
            name=name,
            action=action,
            sources=sources,
            deps=deps,
            outputs=outputs,
            env={str(k): str(v) for k, v in env.items()},
            params=params,
            toolchain=toolchain,
        )

    return targets


def load_manifest_file(path: Path) -> dict[str, Target]:
    if not path.is_file():
        raise ManifestError(f"Manifest file not found: {path}")
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as exc:
        raise ManifestError(f"Failed to load manifest {path}: {exc}") from exc
    return parse_manifest(data)


def load_manifest_data(path: Path) -> dict[str, Any]:
    """Load raw manifest JSON (used by BuildEngine to also get profiles)."""
    if not path.is_file():
        raise ManifestError(f"Manifest file not found: {path}")
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as exc:
        raise ManifestError(f"Failed to load manifest {path}: {exc}") from exc
    if not isinstance(data, dict):
        raise ManifestError("Manifest must be a JSON object")
    return data
