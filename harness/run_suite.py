#!/usr/bin/env python3
"""One-command sequential runner for the full v2 3-benchmark suite.

Runs ivm_engine -> raft_sim -> forgebuild_rescue sequentially against the
currently loaded Strata model, auto-naming runs from Strata's model_alias + n_ctx,
and refreshes all per-benchmark and suite-wide Markdown/HTML reports after each benchmark.

Examples:
    python harness/run_suite.py --levels high xhigh --runs 1 2 3
    python harness/run_suite.py --levels high --runs 1 --expect-model-substr muse
    python harness/run_suite.py --benchmarks ivm_engine raft_sim --levels medium high --runs 1 2
"""

from __future__ import annotations

import argparse
import os
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
HARNESS = ROOT / "harness"
BENCHMARKS_DIR = ROOT / "benchmarks"

BENCH_SPECS = {
    "ivm_engine": {
        "title": "IVM Engine Benchmark (v2)",
        "prompt": BENCHMARKS_DIR / "ivm_engine" / "prompt.md",
        "grader": BENCHMARKS_DIR / "ivm_engine" / "grader.py",
        "seed_dir": None,
        "runs_dir": BENCHMARKS_DIR / "ivm_engine" / "runs",
        "max_turns": 150,
    },
    "raft_sim": {
        "title": "Deterministic Raft Sim Benchmark (v2)",
        "prompt": BENCHMARKS_DIR / "raft_sim" / "prompt.md",
        "grader": BENCHMARKS_DIR / "raft_sim" / "grader.py",
        "seed_dir": BENCHMARKS_DIR / "raft_sim" / "starter",
        "runs_dir": BENCHMARKS_DIR / "raft_sim" / "runs",
        "max_turns": 160,
    },
    "forgebuild_rescue": {
        "title": "ForgeBuild Rescue & Evolution Benchmark (v2)",
        "prompt": BENCHMARKS_DIR / "forgebuild_rescue" / "prompt.md",
        "grader": BENCHMARKS_DIR / "forgebuild_rescue" / "grader.py",
        "seed_dir": BENCHMARKS_DIR / "forgebuild_rescue" / "starter",
        "runs_dir": BENCHMARKS_DIR / "forgebuild_rescue" / "runs",
        "max_turns": 160,
    },
}


def _rebuild_reports(bench_names: list[str]) -> None:
    for name in bench_names:
        spec = BENCH_SPECS[name]
        runs_dir = spec["runs_dir"]
        if runs_dir.is_dir() and list(runs_dir.glob("results_*.json")):
            subprocess.run(
                [
                    sys.executable,
                    str(HARNESS / "build_report.py"),
                    "--runs-dir",
                    str(runs_dir),
                    "--title",
                    spec["title"],
                ],
                check=False,
            )
    subprocess.run(
        [
            sys.executable,
            str(HARNESS / "build_suite_report.py"),
            "--benchmarks-dir",
            str(BENCHMARKS_DIR),
            "--out-dir",
            str(ROOT),
            "--title",
            "Local LLM Coding Benchmark Suite v2",
        ],
        check=False,
    )


def main() -> int:
    parser = argparse.ArgumentParser(
        description="Run the full v2 benchmark suite sequentially against Strata and rebuild all reports."
    )
    parser.add_argument(
        "--benchmarks",
        nargs="+",
        default=list(BENCH_SPECS.keys()),
        choices=list(BENCH_SPECS.keys()),
        help="Benchmarks to run in order (default: all 3).",
    )
    parser.add_argument(
        "--levels",
        nargs="+",
        default=["high", "xhigh"],
        choices=["low", "medium", "high", "xhigh", "max"],
        help="Thinking levels to evaluate (default: high xhigh).",
    )
    parser.add_argument(
        "--runs",
        nargs="+",
        type=int,
        default=[1, 2, 3],
        help="Run numbers per thinking level (default: 1 2 3).",
    )
    parser.add_argument(
        "--prefix",
        default="auto",
        help="Model prefix override (default: 'auto' -> Strata model_alias + n_ctx).",
    )
    parser.add_argument(
        "--expect-model-substr",
        default="",
        help="Optional safety guard: abort if Strata's loaded model alias/path lacks this substring.",
    )
    parser.add_argument("--timeout", type=int, default=5400, help="Per-run wall timeout in seconds (default: 5400).")
    parser.add_argument("--stall-timeout-sec", type=int, default=1200, help="Stall watchdog timeout in seconds (default: 1200).")
    parser.add_argument("--max-child-ram-mb", type=int, default=8192, help="Child RAM cap in MB (default: 8192).")
    parser.add_argument(
        "--engine-url",
        "--url",
        "--strata-url",
        dest="engine_url",
        default=os.environ.get("ENGINE_URL") or os.environ.get("STRATA_URL") or "http://127.0.0.1:9931",
        help="Inference server base URL (default: ENGINE_URL env var or http://127.0.0.1:9931).",
    )
    parser.add_argument(
        "--pi-launcher",
        default="auto",
        help="Path to Pi launcher/executable or command name (default: 'auto').",
    )
    parser.add_argument("--force", action="store_true", help="Re-run even if matching runs already exist.")
    parser.add_argument("--skip-reports", action="store_true", help="Do not rebuild Markdown/HTML reports.")
    args = parser.parse_args()

    overall_rc = 0
    for name in args.benchmarks:
        spec = BENCH_SPECS[name]
        print(f"\n==================== [{name}] ====================", flush=True)
        cmd = [
            sys.executable,
            str(HARNESS / "run_benchmark.py"),
            "--prompt",
            str(spec["prompt"]),
            "--grader",
            str(spec["grader"]),
            "--runs-dir",
            str(spec["runs_dir"]),
            "--prefix",
            args.prefix,
            "--levels",
            *args.levels,
            "--runs",
            *(str(r) for r in args.runs),
            "--timeout",
            str(args.timeout),
            "--max-turns",
            str(spec["max_turns"]),
            "--stall-timeout-sec",
            str(args.stall_timeout_sec),
            "--max-child-ram-mb",
            str(args.max_child_ram_mb),
            "--engine-url",
            args.engine_url,
            "--pi-launcher",
            args.pi_launcher,
        ]
        if spec["seed_dir"] is not None:
            cmd.extend(["--seed-dir", str(spec["seed_dir"])])
        if args.expect_model_substr:
            cmd.extend(["--expect-model-substr", args.expect_model_substr])
        if args.force:
            cmd.append("--force")

        proc = subprocess.run(cmd)
        if proc.returncode != 0:
            print(f"[SUITE] {name} exited with code {proc.returncode}; stopping suite.", file=sys.stderr, flush=True)
            overall_rc = proc.returncode
            break

        if not args.skip_reports:
            _rebuild_reports(list(BENCH_SPECS.keys()))

    print("\n[SUITE] Finished.", flush=True)
    return overall_rc


if __name__ == "__main__":
    raise SystemExit(main())
