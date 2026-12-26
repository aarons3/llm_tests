"""Action execution environment and output staging."""

from __future__ import annotations

import json
import shutil
import time
from pathlib import Path
from typing import Any, Callable

from .errors import ExecutionError
from .models import ActionContext, Target

ActionHandler = Callable[[ActionContext], None]


def _builtin_concat(ctx: ActionContext) -> None:
    """Concatenate input sources and upstream dependency outputs into the first declared output."""
    parts: list[bytes] = []
    header = ctx.params.get("header")
    if header:
        parts.append(str(header).encode("utf-8"))
    for p in ctx.input_files:
        parts.append(p.read_bytes())
    for dep_name in sorted(ctx.dep_outputs):
        for out_rel in sorted(ctx.dep_outputs[dep_name]):
            parts.append(ctx.dep_outputs[dep_name][out_rel].read_bytes())
    sep = str(ctx.params.get("sep", "\n")).encode("utf-8")
    out_path = ctx.output_dir / ctx.target.outputs[0]
    out_path.parent.mkdir(parents=True, exist_ok=True)
    out_path.write_bytes(sep.join(parts))


def _builtin_upper(ctx: ActionContext) -> None:
    """Uppercase concatenated sources + dep outputs into the first declared output."""
    chunks: list[str] = []
    for p in ctx.input_files:
        chunks.append(p.read_text(encoding="utf-8").upper())
    for dep_name in sorted(ctx.dep_outputs):
        for out_rel in sorted(ctx.dep_outputs[dep_name]):
            chunks.append(ctx.dep_outputs[dep_name][out_rel].read_text(encoding="utf-8").upper())
    out_path = ctx.output_dir / ctx.target.outputs[0]
    out_path.parent.mkdir(parents=True, exist_ok=True)
    out_path.write_text("\n".join(chunks), encoding="utf-8")


def _builtin_template(ctx: ActionContext) -> None:
    """Render a template using declared env vars, params, and upstream dep contents."""
    tpl = str(ctx.params.get("template", ""))
    mapping: dict[str, Any] = dict(ctx.env)
    mapping["toolchain"] = ctx.target.toolchain
    for k, v in ctx.params.items():
        if k != "template":
            mapping[k] = v
    dep_blobs: list[str] = []
    for dep_name in sorted(ctx.dep_outputs):
        for out_rel in sorted(ctx.dep_outputs[dep_name]):
            dep_blobs.append(ctx.dep_outputs[dep_name][out_rel].read_text(encoding="utf-8"))
    mapping["deps_text"] = "|".join(dep_blobs)
    rendered = tpl.format_map(mapping)
    out_path = ctx.output_dir / ctx.target.outputs[0]
    out_path.parent.mkdir(parents=True, exist_ok=True)
    out_path.write_text(rendered, encoding="utf-8")


def _builtin_copy(ctx: ActionContext) -> None:
    """Copy first source file (or first dep output) to each declared output."""
    src_bytes = b""
    if ctx.input_files:
        src_bytes = ctx.input_files[0].read_bytes()
    elif ctx.dep_outputs:
        first_dep = sorted(ctx.dep_outputs)[0]
        first_out = sorted(ctx.dep_outputs[first_dep])[0]
        src_bytes = ctx.dep_outputs[first_dep][first_out].read_bytes()
    for out_rel in ctx.target.outputs:
        out_path = ctx.output_dir / out_rel
        out_path.parent.mkdir(parents=True, exist_ok=True)
        out_path.write_bytes(src_bytes)


def _builtin_json_summary(ctx: ActionContext) -> None:
    """Write a deterministic JSON summary of inputs, dep outputs, env, and toolchain."""
    summary = {
        "target": ctx.target.name,
        "toolchain": ctx.target.toolchain,
        "env": dict(sorted(ctx.env.items())),
        "inputs": [p.name for p in ctx.input_files],
        "deps": {
            dn: {r: ctx.dep_outputs[dn][r].read_text(encoding="utf-8") for r in sorted(ctx.dep_outputs[dn])}
            for dn in sorted(ctx.dep_outputs)
        },
        "params": ctx.params,
    }
    out_path = ctx.output_dir / ctx.target.outputs[0]
    out_path.parent.mkdir(parents=True, exist_ok=True)
    out_path.write_text(json.dumps(summary, sort_keys=True), encoding="utf-8")


def _builtin_fail(ctx: ActionContext) -> None:
    msg = str(ctx.params.get("message", f"Intentional failure in {ctx.target.name}"))
    raise ExecutionError(msg)


def _builtin_sleep_write(ctx: ActionContext) -> None:
    delay = float(ctx.params.get("delay_sec", 0.02))
    time.sleep(delay)
    _builtin_concat(ctx)


BUILTIN_ACTIONS: dict[str, ActionHandler] = {
    "concat": _builtin_concat,
    "upper": _builtin_upper,
    "template": _builtin_template,
    "copy": _builtin_copy,
    "json_summary": _builtin_json_summary,
    "fail": _builtin_fail,
    "sleep_write": _builtin_sleep_write,
}


class SandboxRunner:
    def __init__(
        self,
        workspace_dir: Path,
        build_dir: Path,
        custom_actions: dict[str, ActionHandler] | None = None,
    ) -> None:
        self.workspace_dir = Path(workspace_dir)
        self.build_dir = Path(build_dir)
        self.actions: dict[str, ActionHandler] = dict(BUILTIN_ACTIONS)
        if custom_actions:
            self.actions.update(custom_actions)

    def register_action(self, name: str, handler: ActionHandler) -> None:
        self.actions[name] = handler

    def target_output_dir(self, target_name: str) -> Path:
        return self.build_dir / target_name

    def _fresh_output_dir(self, target_name: str) -> Path:
        out_dir = self.target_output_dir(target_name)
        if out_dir.is_symlink() or (out_dir.exists() and not out_dir.is_dir()):
            out_dir.unlink()
        elif out_dir.exists():
            shutil.rmtree(out_dir)
        out_dir.mkdir(parents=True, exist_ok=True)
        return out_dir

    def run_with_context(
        self,
        target: Target,
        input_files: list[Path],
        dep_outputs: dict[str, dict[str, Path]],
    ) -> tuple[dict[str, Path], ActionContext]:
        """Execute an action and return its discovered dependency context."""
        handler = self.actions.get(target.action)
        if handler is None:
            raise ExecutionError(f"Unknown action '{target.action}' for target '{target.name}'")

        # A fresh directory is essential: stale files from an earlier action must
        # never become inputs or silently survive a rebuild.
        out_dir = self._fresh_output_dir(target.name)
        ctx = ActionContext(
            target=target,
            workspace_dir=self.workspace_dir,
            output_dir=out_dir,
            input_files=list(input_files),
            dep_outputs=dep_outputs,
            # Deliberately do not inherit os.environ.  Only declared environment
            # values (including profile values) are visible to the action.
            env=dict(target.env),
            params=dict(target.params),
        )
        try:
            handler(ctx)
        except ExecutionError:
            raise
        except Exception as exc:
            raise ExecutionError(f"Action '{target.action}' failed on '{target.name}': {exc}") from exc

        # Only declared outputs are part of the artifact.  Remove any auxiliary
        # files the action left behind so the output directory has a stable,
        # exact shape for tamper detection and downstream consumers.
        declared = set(target.outputs)
        for path in list(out_dir.rglob("*")):
            rel = path.relative_to(out_dir).as_posix()
            if rel not in declared and (path.is_symlink() or path.is_file()):
                path.unlink()
        produced: dict[str, Path] = {}
        for rel in target.outputs:
            path = out_dir / rel
            if path.is_symlink() or not path.is_file():
                raise ExecutionError(f"Target '{target.name}' did not produce declared output '{rel}'")
            produced[rel] = path
        return produced, ctx

    def run(
        self,
        target: Target,
        input_files: list[Path],
        dep_outputs: dict[str, dict[str, Path]],
    ) -> dict[str, Path]:
        """Compatibility wrapper returning only produced paths."""
        produced, _ = self.run_with_context(target, input_files, dep_outputs)
        return produced

    def materialize_from_bytes(self, target: Target, blobs: dict[str, bytes]) -> dict[str, Path]:
        out_dir = self._fresh_output_dir(target.name)
        produced: dict[str, Path] = {}
        for rel in target.outputs:
            path = out_dir / rel
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_bytes(blobs[rel])
            produced[rel] = path
        return produced
