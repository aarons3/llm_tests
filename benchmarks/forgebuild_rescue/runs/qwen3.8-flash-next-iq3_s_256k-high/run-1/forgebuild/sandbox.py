"""Action execution environment and output staging (Ticket #1 hermeticity fixes).

- Actions see ONLY their declared `env` (no host `os.environ` leakage).
- The materialized output directory is wiped before every execution, so stale
  files from previous runs can never linger or be read as outputs.
- `run()` optionally hands back the ActionContext (via `ctx_out`) so the engine
  can persist dynamically discovered dependencies recorded by `ctx.record_dep`.
"""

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
    try:
        rendered = tpl.format_map(mapping)
    except KeyError as exc:
        raise ExecutionError(
            f"Template for '{ctx.target.name}' references undeclared key {exc}"
        ) from exc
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

    def run(
        self,
        target: Target,
        input_files: list[Path],
        dep_outputs: dict[str, dict[str, Path]],
        ctx_out: list[ActionContext] | None = None,
    ) -> dict[str, Path]:
        handler = self.actions.get(target.action)
        if handler is None:
            raise ExecutionError(f"Unknown action '{target.action}' for target '{target.name}'")

        out_dir = self.target_output_dir(target.name)
        if out_dir.exists():
            # Hermetic rebuild: previous runs must not leak files into outputs.
            shutil.rmtree(out_dir)
        out_dir.mkdir(parents=True, exist_ok=True)

        ctx = ActionContext(
            target=target,
            workspace_dir=self.workspace_dir,
            output_dir=out_dir,
            input_files=list(input_files),
            dep_outputs=dep_outputs,
            env=dict(target.env),
            params=dict(target.params),
        )
        if ctx_out is not None:
            ctx_out.append(ctx)
        try:
            handler(ctx)
        except ExecutionError:
            raise
        except Exception as exc:
            raise ExecutionError(f"Action '{target.action}' failed on '{target.name}': {exc}") from exc

        produced: dict[str, Path] = {}
        for rel in target.outputs:
            p = out_dir / rel
            if not p.is_file():
                raise ExecutionError(f"Target '{target.name}' did not produce declared output '{rel}'")
            produced[rel] = p
        return produced

    def materialize_from_bytes(self, target: Target, blobs: dict[str, bytes]) -> dict[str, Path]:
        out_dir = self.target_output_dir(target.name)
        if out_dir.exists():
            shutil.rmtree(out_dir)
        out_dir.mkdir(parents=True, exist_ok=True)
        produced: dict[str, Path] = {}
        for rel in target.outputs:
            p = out_dir / rel
            p.parent.mkdir(parents=True, exist_ok=True)
            p.write_bytes(blobs[rel])
            produced[rel] = p
        return produced
