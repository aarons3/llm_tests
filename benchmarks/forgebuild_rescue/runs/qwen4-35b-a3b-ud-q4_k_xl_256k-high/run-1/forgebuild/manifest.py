"""Manifest loading and target validation."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

from .errors import ManifestError
from .models import Target


def _parse_profiles(data: dict[str, Any]) -> dict[str, dict[str, Any]]:
    """Validate and normalize the optional top-level ``profiles`` dict."""
    raw = data.get("profiles")
    if raw is None:
        return {}
    if not isinstance(raw, dict):
        raise ManifestError("Manifest 'profiles' must be a JSON object")
    profiles: dict[str, dict[str, Any]] = {}
    for name, entry in raw.items():
        if not isinstance(name, str) or not name.strip():
            raise ManifestError("Profile name must be a non-empty string")
        if not isinstance(entry, dict):
            raise ManifestError(f"Profile '{name}' must be a JSON object")
        env = entry.get("env") or {}
        if not isinstance(env, dict):
            raise ManifestError(f"Profile '{name}' env must be a JSON object")
        profile: dict[str, Any] = {"env": {str(k): str(v) for k, v in env.items()}}
        if "toolchain" in entry:
            tc = entry["toolchain"]
            if not isinstance(tc, str) or not tc.strip():
                raise ManifestError(f"Profile '{name}' toolchain must be a non-empty string")
            profile["toolchain"] = tc
        profiles[name] = profile
    return profiles


def parse_manifest_with_profiles(data: dict[str, Any]) -> tuple[dict[str, Target], dict[str, dict[str, Any]]]:
    """Parse a manifest into ``(targets, profiles)``."""
    targets = parse_manifest(data)
    profiles = _parse_profiles(data)
    return targets, profiles


def parse_manifest(data: dict[str, Any]) -> dict[str, Target]:
    if not isinstance(data, dict):
        raise ManifestError("Manifest must be a JSON object")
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


def load_manifest_file_with_profiles(
    path: Path,
) -> tuple[dict[str, Target], dict[str, dict[str, Any]]]:
    """Load a manifest file into ``(targets, profiles)``."""
    if not path.is_file():
        raise ManifestError(f"Manifest file not found: {path}")
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as exc:
        raise ManifestError(f"Failed to load manifest {path}: {exc}") from exc
    return parse_manifest_with_profiles(data)


def load_manifest_file(path: Path) -> dict[str, Target]:
    if not path.is_file():
        raise ManifestError(f"Manifest file not found: {path}")
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as exc:
        raise ManifestError(f"Failed to load manifest {path}: {exc}") from exc
    return parse_manifest(data)
