#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
cd "$SCRIPT_DIR"

exec python3 harness/run_suite.py --engine-url http://127.0.0.1:9931 --levels medium high xhigh --runs 1 2 3 "$@"
