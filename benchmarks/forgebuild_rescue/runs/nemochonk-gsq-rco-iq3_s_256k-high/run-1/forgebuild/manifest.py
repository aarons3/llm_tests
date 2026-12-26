"""Manifest loading, validation, and optional build profiles."""

from __future__ import annotations

import json
from pathlib import Path, PurePosixPath, PureWindowsPath
from typing import Any

from .errors import ManifestError
from .models import Target


def _string_list(value: Any, field: str, name: str) -> list[str]:
    if value is None:
        return []
    if not isinstance(value, list) or any(not isinstance(item, str) for item in value):
        raise ManifestError(f"Target '{name}' field '{field}' must be a list of strings")
    return list(value)


def _string_dict(value: Any, field: str, name: str) -> dict[str, str]:
    if value is None:
        return {}
    if not isinstance(value, dict):
        raise ManifestError(f"Target '{name}' field '{field}' must be an object")
    return {str(k): str(v) for k, v in value.items()}


def parse_manifest_document(data: dict[str, Any]) -> tuple[dict[str, Target], dict[str, dict[str, Any]]]:
    if not isinstance(data, dict):
        raise ManifestError("Manifest must be a JSON object")
    raw_targets = data.get("targets")
    if not isinstance(raw_targets, list) or not raw_targets:
        raise ManifestError("Manifest must define a non-empty 'targets' list")

    raw_profiles = data.get("profiles")
    if raw_profiles is None:
        raw_profiles = {}
    if not isinstance(raw_profiles, dict):
        raise ManifestError("Manifest 'profiles' must be an object")
    profiles: dict[str, dict[str, Any]] = {}
    for profile_name, profile in raw_profiles.items():
        if not isinstance(profile_name, str) or not profile_name or not isinstance(profile, dict):
            raise ManifestError(f"Invalid build profile: {profile_name!r}")
        env = profile.get("env")
        if env is None:
            env = {}
        if not isinstance(env, dict):
            raise ManifestError(f"Profile '{profile_name}' env must be an object")
        toolchain = profile.get("toolchain")
        if toolchain is not None and not isinstance(toolchain, str):
            raise ManifestError(f"Profile '{profile_name}' toolchain must be a string")
        profiles[profile_name] = {
            "env": {str(k): str(v) for k, v in env.items()},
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
        name_posix = PurePosixPath(name.replace("\\", "/"))
        name_windows = PureWindowsPath(name)
        if (
            Path(name).is_absolute() or name in (".", "..")
            or name_windows.is_absolute() or bool(name_windows.drive)
            or ".." in name_posix.parts or ".." in name_windows.parts
        ):
            raise ManifestError(f"Target '{name}' has an unsafe name")
        if not isinstance(action, str) or not action.strip():
            raise ManifestError(f"Target '{name}' missing valid 'action'")

        sources = _string_list(entry.get("sources"), "sources", name)
        deps = _string_list(entry.get("deps"), "deps", name)
        outputs = _string_list(entry.get("outputs"), "outputs", name)
        env = _string_dict(entry.get("env"), "env", name)
        params = entry.get("params")
        if params is None:
            params = {}
        if not isinstance(params, dict):
            raise ManifestError(f"Target '{name}' field 'params' must be an object")
        toolchain = str(entry.get("toolchain") or "default")

        if not outputs:
            raise ManifestError(f"Target '{name}' must declare at least one output")
        for out in outputs:
            posix = PurePosixPath(out.replace("\\", "/"))
            windows = PureWindowsPath(out)
            if (
                not out or posix.is_absolute() or windows.is_absolute() or bool(windows.drive)
                or ".." in posix.parts or ".." in windows.parts
            ):
                raise ManifestError(f"Target '{name}' has unsafe output path: {out!r}")

        targets[name] = Target(
            name=name,
            action=action,
            sources=sources,
            deps=deps,
            outputs=outputs,
            env=env,
            params=dict(params),
            toolchain=toolchain,
        )
    return targets, profiles


def parse_manifest(data: dict[str, Any]) -> dict[str, Target]:
    """Backwards-compatible target-only manifest parser."""
    return parse_manifest_document(data)[0]


def load_manifest_document(path: Path) -> tuple[dict[str, Target], dict[str, dict[str, Any]]]:
    if not path.is_file():
        raise ManifestError(f"Manifest file not found: {path}")
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError) as exc:
        raise ManifestError(f"Failed to load manifest {path}: {exc}") from exc
    return parse_manifest_document(data)


def load_manifest_file(path: Path) -> dict[str, Target]:
    """Backwards-compatible target-only manifest loader."""
    return load_manifest_document(path)[0]


def targets_for_profile(
    targets: dict[str, Target], profiles: dict[str, dict[str, Any]], profile: str | None
) -> dict[str, Target]:
    """Apply profile defaults without mutating the manifest targets."""
    if profile is None:
        return {
            name: Target(
                name=t.name, action=t.action, sources=list(t.sources), deps=list(t.deps),
                outputs=list(t.outputs), env=dict(t.env), params=dict(t.params),
                toolchain=t.toolchain,
            )
            for name, t in targets.items()
        }
    if profile not in profiles:
        raise ManifestError(f"Unknown build profile: {profile}")
    settings = profiles[profile]
    profile_env = settings.get("env", {})
    profile_toolchain = settings.get("toolchain")
    result: dict[str, Target] = {}
    for name, original in targets.items():
        # Profile env is a default layer: target-declared values win.
        env = {**profile_env, **original.env}
        toolchain = original.toolchain
        if toolchain == "default" and profile_toolchain is not None:
            toolchain = profile_toolchain
        result[name] = Target(
            name=original.name,
            action=original.action,
            sources=list(original.sources),
            deps=list(original.deps),
            outputs=list(original.outputs),
            env=env,
            params=dict(original.params),
            toolchain=toolchain,
        )
    return result
