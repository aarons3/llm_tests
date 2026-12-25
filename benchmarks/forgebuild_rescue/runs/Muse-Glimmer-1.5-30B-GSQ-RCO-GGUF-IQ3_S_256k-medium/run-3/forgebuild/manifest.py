"""Manifest loading, validation, profiles."""
from __future__ import annotations
import json
from pathlib import Path
from typing import Any
from .errors import ManifestError
from .models import Target

def parse_profiles(data):
    profiles=data.get("profiles") or {}
    if not isinstance(profiles, dict): raise ManifestError("'profiles' must be a dict")
    out={}
    for name, spec in profiles.items():
        if not isinstance(name,str) or not name.strip(): raise ManifestError("Profile name invalid")
        if not isinstance(spec, dict): raise ManifestError(f"Profile '{name}' must be a dict")
        env=spec.get("env") or {}
        if not isinstance(env, dict): raise ManifestError(f"Profile '{name}' env must be a dict")
        toolchain=spec.get("toolchain")
        if toolchain is not None and not isinstance(toolchain,str): raise ManifestError(f"Profile '{name}' toolchain must be str")
        out[name]={"env":{str(k):str(v) for k,v in env.items()}, "toolchain": toolchain}
    return out

def parse_manifest(data):
    targets,_=parse_manifest_full(data); return targets

def parse_manifest_full(data):
    if not isinstance(data, dict): raise ManifestError("Manifest must be a JSON object")
    profiles=parse_profiles(data)
    raw=data.get("targets")
    if not isinstance(raw,list) or not raw: raise ManifestError("Manifest must define a non-empty 'targets' list")
    targets={}
    for entry in raw:
        if not isinstance(entry,dict): raise ManifestError("Each target entry must be a dict")
        name=entry.get("name"); action=entry.get("action")
        if not isinstance(name,str) or not name.strip(): raise ManifestError("Target missing valid 'name'")
        if name in targets: raise ManifestError(f"Duplicate target name: {name}")
        if not isinstance(action,str) or not action.strip(): raise ManifestError(f"Target '{name}' missing valid 'action'")
        sources=list(entry.get("sources") or []); deps=list(entry.get("deps") or []); outputs=list(entry.get("outputs") or [])
        env=dict(entry.get("env") or {}); params=dict(entry.get("params") or {})
        toolchain=str(entry.get("toolchain") or "default")
        if not outputs: raise ManifestError(f"Target '{name}' must declare at least one output")
        for out in outputs:
            if not isinstance(out,str) or not out or Path(out).is_absolute() or ".." in Path(out).parts:
                raise ManifestError(f"Target '{name}' has unsafe output path: {out!r}")
        targets[name]=Target(name=name, action=action, sources=sources, deps=deps, outputs=outputs,
            env={str(k):str(v) for k,v in env.items()}, params=params, toolchain=toolchain)
    return targets, profiles

def load_manifest_file(path):
    targets,_=load_manifest_file_full(Path(path)); return targets

def load_manifest_file_full(path):
    if not Path(path).is_file(): raise ManifestError(f"Manifest file not found: {path}")
    try: data=json.loads(Path(path).read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as exc: raise ManifestError(f"Failed to load manifest {path}: {exc}") from exc
    return parse_manifest_full(data)
