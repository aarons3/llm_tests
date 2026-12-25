"""CLI entry point for ForgeBuild."""

from __future__ import annotations

import argparse
import json
from pathlib import Path

from .engine import BuildEngine


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="forgebuild", description="ForgeBuild incremental build tool")
    parser.add_argument("--workspace", default=".", help="Workspace directory")
    sub = parser.add_subparsers(dest="cmd", required=True)

    p_build = sub.add_parser("build", help="Build targets")
    p_build.add_argument("targets", nargs="*")
    p_build.add_argument("--workers", type=int, default=1)
    p_build.add_argument("--keep-going", action="store_true")
    p_build.add_argument("--profile", default=None)
    p_build.add_argument("--push-remote", action="store_true")

    p_exp = sub.add_parser("explain", help="Explain why a target rebuilds")
    p_exp.add_argument("target")
    p_exp.add_argument("--profile", default=None)

    sub.add_parser("gc", help="Garbage collect CAS")
    sub.add_parser("stats", help="Print engine statistics")

    p_lock = sub.add_parser("lock", help="Write forge.lock")
    p_lock.add_argument("--profile", default=None)
    p_verify = sub.add_parser("verify-lock", help="Verify forge.lock")
    p_verify.add_argument("--profile", default=None)

    p_sync = sub.add_parser("sync", help="Synchronize with the remote cache")
    p_sync.add_argument("--direction", choices=("push", "pull", "both"), default="both")

    p_plan = sub.add_parser("plan-affected", help="List targets affected by changed files")
    p_plan.add_argument("files", nargs="*")

    args = parser.parse_args(argv)
    eng = BuildEngine(Path(args.workspace))

    if args.cmd == "build":
        res = eng.build(
            targets=args.targets or None,
            workers=args.workers,
            keep_going=args.keep_going,
            profile=args.profile,
            push_remote=args.push_remote,
        )
        print(json.dumps({"ok": res.ok, "outcomes": {k: v.status.value for k, v in res.outcomes.items()}}, indent=2))
        return 0 if res.ok else 1
    if args.cmd == "explain":
        print(json.dumps(eng.explain(args.target, profile=args.profile), indent=2))
        return 0
    if args.cmd == "gc":
        print(json.dumps(eng.gc(), indent=2))
        return 0
    if args.cmd == "stats":
        print(json.dumps(eng.stats(), indent=2))
        return 0
    if args.cmd == "lock":
        p = eng.write_lockfile(profile=args.profile)
        print(f"Wrote {p}")
        return 0
    if args.cmd == "verify-lock":
        rep = eng.verify_lockfile(profile=args.profile)
        print(json.dumps(rep, indent=2))
        return 0 if rep.get("ok") else 1
    if args.cmd == "sync":
        print(json.dumps(eng.sync_remote(direction=args.direction), indent=2))
        return 0
    if args.cmd == "plan-affected":
        print(json.dumps(eng.plan_affected(args.files), indent=2))
        return 0
    return 1


if __name__ == "__main__":
    raise SystemExit(main())
