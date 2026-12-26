"""Manifest loading, validation, and build-profile parsing."""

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


def _parse_targets(data: dict[str, Any]) -> dict[str, Target]:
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

        sources = _string_list(entry.get("sources"), "sources", name)
        for source in sources:
            source_path = Path(source)
            if (
                not source
                or source_path.is_absolute()
                or PureWindowsPath(source).is_absolute()
                or ".." in source_path.parts
            ):
                raise ManifestError(f"Target '{name}' has unsafe source path/glob: {source!r}")
        deps = _string_list(entry.get("deps"), "deps", name)
        outputs = _string_list(entry.get("outputs"), "outputs", name)
        raw_env = entry.get("env") or {}
        raw_params = entry.get("params") or {}
        if not isinstance(raw_env, dict) or not isinstance(raw_params, dict):
            raise ManifestError(f"Target '{name}' env and params must be objects")
        if not outputs:
            raise ManifestError(f"Target '{name}' must declare at least one output")
        for out in outputs:
            path = Path(out)
            if (
                not out
                or path.is_absolute()
                or PureWindowsPath(out).is_absolute()
                or ".." in path.parts
            ):
                raise ManifestError(f"Target '{name}' has unsafe output path: {out!r}")
        toolchain = entry.get("toolchain") or "default"
        if not isinstance(toolchain, str):
            raise ManifestError(f"Target '{name}' toolchain must be a string")

        targets[name] = Target(
            name=name,
            action=action,
            sources=sources,
            deps=deps,
            outputs=outputs,
            env={str(k): str(v) for k, v in raw_env.items()},
            params=dict(raw_params),
            toolchain=toolchain,
        )
    return targets


def _parse_profiles(data: dict[str, Any]) -> dict[str, dict[str, Any]]:
    raw_profiles = data.get("profiles") or {}
    if not isinstance(raw_profiles, dict):
        raise ManifestError("Manifest 'profiles' must be an object")
    profiles: dict[str, dict[str, Any]] = {}
    for name, raw in raw_profiles.items():
        if not isinstance(name, str) or not name or not isinstance(raw, dict):
            raise ManifestError(f"Invalid build profile: {name!r}")
        env = raw.get("env") or {}
        if not isinstance(env, dict):
            raise ManifestError(f"Profile '{name}' env must be an object")
        toolchain = raw.get("toolchain")
        if toolchain is not None and not isinstance(toolchain, str):
            raise ManifestError(f"Profile '{name}' toolchain must be a string")
        profiles[name] = {
            "env": {str(k): str(v) for k, v in env.items()},
            "toolchain": toolchain,
        }
    return profiles


def parse_manifest_document(data: dict[str, Any]) -> tuple[dict[str, Target], dict[str, dict[str, Any]]]:
    """Parse targets and optional profiles without discarding profile metadata."""
    return _parse_targets(data), _parse_profiles(data)


def parse_manifest(data: dict[str, Any]) -> dict[str, Target]:
    """Compatibility wrapper returning only the target mapping."""
    return _parse_targets(data)


def load_manifest_document(path: Path) -> tuple[dict[str, Target], dict[str, dict[str, Any]]]:
    if not path.is_file():
        raise ManifestError(f"Manifest file not found: {path}")
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, UnicodeError, json.JSONDecodeError) as exc:
        raise ManifestError(f"Failed to load manifest {path}: {exc}") from exc
    return parse_manifest_document(data)


def load_manifest_file(path: Path) -> dict[str, Target]:
    """Compatibility wrapper returning only targets."""
    targets, _ = load_manifest_document(path)
    return targets
