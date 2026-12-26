"""Manifest loading, validation, and profile metadata."""

from __future__ import annotations

import json
from pathlib import Path, PureWindowsPath
from typing import Any

from .errors import ManifestError
from .models import Target


def _string_list(value: Any, field_name: str, target_name: str) -> list[str]:
    if value is None:
        return []
    if not isinstance(value, list) or any(not isinstance(item, str) for item in value):
        raise ManifestError(f"Target '{target_name}' field '{field_name}' must be a list of strings")
    return list(value)


def _safe_relative(value: str) -> bool:
    path = Path(value)
    windows_path = PureWindowsPath(value)
    return not path.is_absolute() and not windows_path.is_absolute() and ".." not in path.parts and ".." not in windows_path.parts


def parse_manifest_document(data: dict[str, Any]) -> tuple[dict[str, Target], dict[str, dict[str, Any]]]:
    """Parse targets and the optional top-level profile declarations."""
    if not isinstance(data, dict):
        raise ManifestError("Manifest must be a JSON object")
    raw_targets = data.get("targets")
    if not isinstance(raw_targets, list) or not raw_targets:
        raise ManifestError("Manifest must define a non-empty 'targets' list")

    raw_profiles = data.get("profiles", {})
    if raw_profiles is None:
        raw_profiles = {}
    if not isinstance(raw_profiles, dict):
        raise ManifestError("Manifest 'profiles' must be an object")
    profiles: dict[str, dict[str, Any]] = {}
    for profile_name, settings in raw_profiles.items():
        if not isinstance(profile_name, str) or not profile_name:
            raise ManifestError("Profile names must be non-empty strings")
        if not isinstance(settings, dict):
            raise ManifestError(f"Profile '{profile_name}' must be an object")
        unknown = set(settings) - {"env", "toolchain"}
        if unknown:
            raise ManifestError(f"Profile '{profile_name}' has unsupported fields: {sorted(unknown)}")
        env = settings.get("env", {})
        if env is None:
            env = {}
        if not isinstance(env, dict):
            raise ManifestError(f"Profile '{profile_name}' env must be an object")
        toolchain = settings.get("toolchain", "default")
        if not isinstance(toolchain, str) or not toolchain:
            raise ManifestError(f"Profile '{profile_name}' toolchain must be a non-empty string")
        profiles[profile_name] = {
            "env": {str(key): str(value) for key, value in env.items()},
            "toolchain": toolchain,
        }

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

        sources = [item.replace("\\", "/") for item in _string_list(entry.get("sources"), "sources", name)]
        deps = _string_list(entry.get("deps"), "deps", name)
        outputs = [item.replace("\\", "/") for item in _string_list(entry.get("outputs"), "outputs", name)]
        env = entry.get("env", {})
        params = entry.get("params", {})
        if env is None:
            env = {}
        if params is None:
            params = {}
        if not isinstance(env, dict):
            raise ManifestError(f"Target '{name}' env must be an object")
        if not isinstance(params, dict):
            raise ManifestError(f"Target '{name}' params must be an object")
        toolchain = str(entry.get("toolchain") or "default")

        if not outputs:
            raise ManifestError(f"Target '{name}' must declare at least one output")
        for out in outputs:
            if not out or not _safe_relative(out):
                raise ManifestError(f"Target '{name}' has unsafe output path: {out!r}")
        for source in sources:
            if not source or not _safe_relative(source):
                raise ManifestError(f"Target '{name}' has unsafe source path/pattern: {source!r}")

        targets[name] = Target(
            name=name,
            action=action,
            sources=sources,
            deps=deps,
            outputs=outputs,
            env={str(key): str(value) for key, value in env.items()},
            params=dict(params),
            toolchain=toolchain,
        )
    return targets, profiles


def parse_manifest(data: dict[str, Any]) -> dict[str, Target]:
    """Backwards-compatible target-only manifest parser."""
    return parse_manifest_document(data)[0]


def read_manifest_file(path: Path) -> dict[str, Any]:
    if not path.is_file():
        raise ManifestError(f"Manifest file not found: {path}")
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as exc:
        raise ManifestError(f"Failed to load manifest {path}: {exc}") from exc
    if not isinstance(data, dict):
        raise ManifestError("Manifest must be a JSON object")
    return data


def load_manifest_file(path: Path) -> dict[str, Target]:
    return parse_manifest(read_manifest_file(path))
