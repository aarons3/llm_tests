# Automated Local LLM Benchmark Suite (v2)

This repository contains the **v2 3-benchmark suite** (168 hidden automated tests across 4 difficulty tiers, plus a 25-point blind LLM-as-Judge code-quality audit on Benchmark #3) and cross-platform runner harness for evaluating local coding-agent LLMs using **Pi** (`@earendil-works/pi-coding-agent`) and the **pi-llama-cpp** extension.

The harness is backend-agnostic across **`llama.cpp`-compatible HTTP inference servers** (anything exposing `/props`, `/health`, and `/v1/chat/completions`), and has been tested with **`llama.cpp` (`llama-server`)** and **Strata**.

---

## v2 Benchmark Results & Highlights (45 Runs, 256K Context)

> See the **[Interactive Results Summary Dashboard](https://aarons3.github.io/llm_tests/RESULTS_SUMMARY.html)** (rendered via GitHub Pages) or **[`RESULTS_SUMMARY.md`](RESULTS_SUMMARY.md)** for the full analysis, Muse-Glimmer vs. NemoChonk deep dive, blind code-quality breakdown, practical local-LLM user takeaways, and methodology notes, or view the auto-generated **[`SUITE_REPORT.md`](SUITE_REPORT.md)** / **[`SUITE_REPORT.html`](https://aarons3.github.io/llm_tests/SUITE_REPORT.html)**.

| Model | Tier | Composite | `ivm_engine` (56) | `raft_sim` (60) | `forgebuild_rescue` (52) | Test 3 Blind Judge | Clean % | Avg Wall | Avg Out / Reas |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|
| `NemoChonk-Nano-95B-A7B-GSQ-RCO (IQ3_S)` | `high` | **99.4%** | **100.0%** (n=3) | **98.3%** (n=3) | **100.0%** (n=3) | **17.7 / 25** | 67%\† | 41.4m | 174k / 111k |
| `Muse-Glimmer-1.5-30B-GSQ-RCO (IQ3_S)` | `xhigh` | **98.3%** | **97.6%** (n=3) | **97.8%** (n=3) | **99.4%** (n=3) | **19.7 / 25** | 100% | 17.2m | 71k / ~33k |
| `qwen3.8-flash-next (IQ3_S)` | `high` | **96.1%** | **98.2%** (n=1) | **90.0%** (n=1) | **100.0%** (n=1) | **18.0 / 25** | 67% | 66.1m | 154k / 74k |
| `qwen4-35b-a3b (UD-Q4_K_XL)` | `high` | **94.7%** | **91.7%** (n=3) | **92.5%** (n=2)\* | **100.0%** (n=1) | **16.0 / 25** | 83% | 47.2m | 321k / 222k |
| `Muse-Glimmer-1.5-30B-GSQ-RCO (IQ3_S)` | `high` | **94.6%** | **93.5%** (n=3) | **92.8%** (n=3) | **97.4%** (n=3) | **16.3 / 25** | 100% | 12.6m | 55k / ~23k |
| `Muse-Glimmer-1.5-30B-GSQ-RCO (IQ3_S)` | `medium` | **90.5%** | **90.5%** (n=3) | **85.0%** (n=3) | **96.2%** (n=3) | **11.7 / 25** | 100% | 6.5m | 31k / ~9k |

**Headline Takeaways:**
- **`NemoChonk-Nano-95B-A7B (IQ3_S)` takes #1 with 99.4% composite and zero variance (`SD = 0.00` on all 3 benchmarks):** Across 9 full runs (504 hidden test evaluations), it passed **501/504** tests — going **56/56 × 3** on `ivm_engine`, **52/52 × 3** on `forgebuild_rescue`, and **59/60 × 3** on `raft_sim` (including **3/3** on `test_30i_chaos_joint_consensus_under_loss_and_snapshots`, the suite's hardest test). It decisively defeated the older same-class MoE **`qwen3.8-flash-next`** (+3.3 pts composite, +8.3 pts on `raft_sim`, 1.8× faster decode at ~72 vs ~41 tok/s, 37% faster wall time, 0 timeouts).
- **`NemoChonk` vs. `Muse-Glimmer` — Autonomous Thoroughness vs. Speed, Efficiency & Code Craft:** Even though both decode at nearly the exact same speed (~72 tok/s), `Muse-Glimmer xhigh` finishes **2.4× faster** (17.2m vs 41.4m) in **2.5× fewer turns** (52.3 vs 132.9) and **2.4× fewer output tokens** (71k vs 174k) at ~1/3 the model size (~30B vs 95B-A7B), and still leads **100% blind** Test 3 code quality (**19.7/25 vs 17.7/25**). Why? `NemoChonk` spontaneously goes the extra mile with **50.7 ad-hoc Python probes/run** and **43.8 targeted edits/run** (33–63 post-test hardening edits on Test 3), eliminating functional edge-case bugs at the cost of larger `engine.py` god-classes (871–1,284 LOC) and keeping most stress checks in ephemeral bash scripts rather than permanent `tests/`.
- **Token efficiency still beats raw `tok/s`:** `qwen4-35b-a3b` decoded ~1.6× faster (~118 tok/s vs ~72–76 tok/s) than both `NemoChonk` and `Muse-Glimmer`, yet ran **slower in wall time than both** (47.2m vs 41.4m and 12.6–17.2m) because it emitted 321k output / 222k reasoning tokens and compacted on 5/6 `ivm_engine` + `raft_sim` runs (vs 0 compactions across all 27 `Muse-Glimmer` runs and 2 across 9 `NemoChonk` runs).
- **Blind code review + cross-OS grading expose hidden traps behind 52/52 runs:** Across eight 52/52 `forgebuild_rescue` runs, blind auditing separated engineering quality from **15/25 to 20/25** (with `Muse-Glimmer xhigh/run-2` leading overall at **21/25** on 51/52), and Windows testing caught unlocked `os.replace` races (`qwen4`), `st_ctime_ns` / Python 3.13-only APIs (`qwen3.8`), and a parallel `Path.resolve()` race on fresh 8.3 temp dirs (`NemoChonk run-2`, while `NemoChonk run-3` passed **52/52** even on Windows).
- **Transparency notes:** \†All 3 non-clean `NemoChonk` runs were **`max-turns` (160) cutoffs** (0 timeouts, 0 stalls) while still auditing edge cases after passing their own test suites — scoring 59/60, 59/60, and 52/52. All 45 `.jsonl` logs were audited with **0 `grader.py` accesses**. `qwen3.8-flash-next` (`n=1`) and `qwen4-35b-a3b` (`n=3/2/1`) have smaller sample sizes than `NemoChonk` and `Muse-Glimmer` (`n=3`/tier). \*See [`RESULTS_SUMMARY.md`](RESULTS_SUMMARY.md) for workspace-isolation notes on `qwen4 raft_sim/run-2` and `NemoChonk raft_sim/run-3` T160.

---

## 1. Repository Layout

```text
llm_tests/
├── README.md                           # This guide + v2 results highlights
├── RESULTS_SUMMARY.md / .html          # Full v2 results write-up & interactive single-page summary dashboard
├── run_suite.bat                       # Windows launcher (medium + high + xhigh, 3 runs, passes flags through, pauses on exit)
├── run_suite.sh                        # Linux/Ubuntu Server launcher (medium + high + xhigh, 3 runs, passes flags through)
├── SUITE_REPORT.md / .html             # Cross-benchmark leaderboard (generated by build_suite_report.py)
├── harness/
│   ├── run_suite.py                    # One-command sequential runner for all 3 benchmarks + auto-report rebuild
│   ├── run_benchmark.py                # Shared runner (auto-naming, stall watchdog, RAM watchdog, server readiness/auto-wake)
│   ├── build_report.py                 # Per-benchmark Markdown + offline HTML report builder
│   └── build_suite_report.py           # Cross-benchmark v2 composite leaderboard generator
└── benchmarks/
    ├── ivm_engine/                     # Benchmark #1: Greenfield Incremental View Maintenance Engine (v2.1)
    │   ├── prompt.md                   # 9-operator algebra (DRed cyclic recursion, windows, top-K, semi/anti, O(Delta))
    │   ├── grader.py                   # 56 tests across 4 tiers (Core, Adversarial, Differential Fuzz, Scale Cliffs)
    │   └── runs/
    ├── raft_sim/                       # Benchmark #2: Deterministic Raft + MVCC KV under Chaos (v2.2)
    │   ├── prompt.md                   # Consensus, Pre-Vote, Transfer, Joint Consensus (§6), MVCC txn, Clock-Skew Leases
    │   ├── starter/sim.py              # Provided deterministic discrete-event network, clock-skew & disk simulator
    │   ├── grader.py                   # 60 tests across 4 tiers (Core, Adversarial/Joint/Txn/Leases, 50-Seed Safety, Stress)
    │   └── runs/
    └── forgebuild_rescue/              # Benchmark #3: Large Multi-File Brownfield Build & CAS Rescue + Evolution (v2.1)
        ├── prompt.md                   # Open-ended engineering brief
        ├── starter/                    # 12-module ForgeBuild repo + 6 passing smoke tests + 9 tickets in ISSUES.md
        ├── grader.py                   # 52 tests across 4 tiers (Core, Concurrency/Resilience, Diff Oracle, Scale/Features)
        ├── judge_rubric.md             # Optional 25-point blind LLM-as-Judge code-quality rubric
        └── runs/
```

---

## 2. Environment, Prerequisites & Safeguards

### Prerequisites
- **Python 3.10+** (standard library only — no extra Python packages required)
- **Node.js** (when invoking a `.js` Pi launcher)
- **Pi** (`@earendil-works/pi-coding-agent`) configured with **pi-llama-cpp** (or another compatible provider)
- A running `llama.cpp`-compatible inference server (tested with **`llama-server`** and **Strata**)

### Core Components

| Component | Path / Endpoint | Notes |
|---|---|---|
| **Inference Server (`llama-server` / Strata / compatible)** | `http://127.0.0.1:9931` | Local or remote `llama.cpp`-compatible endpoint (`/props`, `/health`, `/v1/chat/completions`). With a single inference slot (`total_slots: 1`), **always run sequentially**. Overridable via `--engine-url` / `--url` (or legacy `--strata-url`) or the `ENGINE_URL` env var. |
| **Pi Launcher (Direct)** | Auto-discovered (`~/.pi/agent/bin/pi-launcher.js`, or on Linux `~/.pi/agent/bin/pi` / `pi` on `PATH`) | Invoked directly with `stdin=DEVNULL` and isolated tools (`--tools read,bash,edit,write` on Linux, `read,powershell,edit,write` on Windows, plus `--no-mcp --no-skills --no-context-files`; override with `PI_BENCHMARK_TOOLS`) so web-access/MCP extensions cannot contaminate benchmarks. Override launcher with `--pi-launcher <path-or-cmd>` or `PI_LAUNCHER` env var. |
| **Runner** | `harness/run_benchmark.py` | Cross-platform (Windows + Linux/Ubuntu Server): server readiness/auto-wake, `--seed-dir`, `--max-turns`, `--timeout`, `--stall-timeout-sec`, `--max-child-ram-mb`, lossless resume, and auto-grading. |

### Thinking Budgets
`pi-llama-cpp` maps `--thinking <level>` to `reasoning_effort` + `thinking_budget_tokens`:
- `low`: `2048` | `medium`: `8192` | `high`: `16384` | `xhigh`: `32768` | `max`: `-1`

### Built-In Safeguards & Auto-Naming
1. **Automatic Model + Quant + Context Naming (`--prefix auto`, default):** Automatically derives the run prefix from the server's `/props` metadata (`model_alias` or `model_path` + `n_ctx`, e.g. `qwen4-35b-a3b-ud-q4_k_xl_512k`, `muse-glimmer-unsloth-iq3_s_256k`, `muse-glimmer-ista-iq3_s_256k`), and automatically saves to `<runs-dir>/results_<prefix>.json` when `--summary-out` is omitted. Pass `--prefix <custom>` if two different GGUFs share the exact same model alias (or if your backend omits `model_alias`). Both per-benchmark and suite reports also include a dedicated `Ctx` column.
2. **Stall Watchdog (`--stall-timeout-sec 1200`):** Monitors Pi's live `.jsonl` session file for progress. If no new turn/tool event lands for 20 minutes (e.g., runaway uncapped generation loop, hung keep-alive socket, or wedged CPU-bound script), the runner terminates the process tree cleanly, records `stalled: true` + `stall_idle_sec` in `results_*.json` (surfaced as `STALLED` in reports), and advances to the next trial.
3. **Child-Process RAM Watchdog (`--max-child-ram-mb 8192`):** Checks descendant child processes every 5s (cross-platform, stdlib-only — uses `/proc` on Linux and Win32 APIs on Windows, no `psutil` needed) and kills runaway script trees before they freeze the host (`--max-ram-kills 2`). On Linux, Pi and graders each run in their own session (`start_new_session=True`), and session survivors are unconditionally reaped on exit, timeout, or `SIGINT`/`SIGTERM`.
4. **Server Readiness & Auto-Wake:** Polls `/health` cleanly if the server returns HTTP 503 while loading a model, and sends a 1-token wake-up request to `/v1/chat/completions` if `/props` fails (for example, if Strata hits a transient GPU-driver engine stop).
5. **RAM-Backed Temp Staging (`/tmp/llm_tests_tmp` on Linux):** On Linux, `run_benchmark.py` and `forgebuild_rescue/grader.py` stage Pi session logs and temporary grading/test workspaces under `/tmp/llm_tests_tmp` (`tmpfs`, overridable via `BENCH_TMP_DIR`), setting `TMP`/`TEMP`/`TMPDIR` for child processes and cleaning up automatically. `results_*.json` saves use atomic temp-file + `fsync` + `os.replace`.

---

## 3. Running the v2 Benchmark Suite

Recommended v2 limits: `--timeout 5400` (90m), `--max-turns 150` (`160` for `raft_sim` and `forgebuild_rescue`), `--stall-timeout-sec 1200`, `--max-child-ram-mb 8192`.

`--prefix` defaults to `auto` (pulls `model_alias` + `n_ctx` from `/props`) and `--summary-out` defaults to `<runs-dir>/results_<prefix>.json`, so you only need `--expect-model-substr` as a safety guard against testing the wrong loaded model.

### One-Command Full Suite Run (Recommended)
Start your inference server (`llama-server`, Strata, or another compatible server) with the model/quant you want loaded, then:

**Windows:** Double-click `run_suite.bat` in the root folder (runs `--engine-url http://127.0.0.1:9931 --levels medium high xhigh --runs 1 2 3` and pauses on completion) or run:
```powershell
python harness/run_suite.py --levels high xhigh --runs 1 2 3
```

**Ubuntu Server / Linux:** Make `run_suite.sh` executable once (`chmod +x run_suite.sh`) and run (recommended inside `tmux` for multi-hour SSH sessions):
```bash
chmod +x run_suite.sh
./run_suite.sh

# Override defaults or point to a custom endpoint / Pi binary:
./run_suite.sh --levels high xhigh --runs 1 2 3 --expect-model-substr qwen4
./run_suite.sh --engine-url http://127.0.0.1:9931 --pi-launcher /usr/local/bin/pi

# Or invoke run_suite.py directly using ENGINE_URL:
ENGINE_URL=http://127.0.0.1:9931 python3 harness/run_suite.py --levels high xhigh --runs 1 2 3
```

This runs `ivm_engine` → `raft_sim` → `forgebuild_rescue` sequentially using the loaded model's alias + context size, and automatically refreshes all `BENCHMARK_REPORT.*` and `SUITE_REPORT.*` files after each benchmark.

Optional flags for `run_suite.py`: `--benchmarks ivm_engine raft_sim`, `--expect-model-substr <substr>`, `--prefix <custom>`, `--engine-url <url>` (aliases `--url`, `--strata-url`), `--pi-launcher <path-or-cmd>`, `--timeout <sec>`, `--stall-timeout-sec <sec>`, `--max-child-ram-mb <mb>`, `--force`, `--skip-reports`.

### Verify Active Model on the Server
**Windows (PowerShell):**
```powershell
Invoke-RestMethod -Uri "http://127.0.0.1:9931/props" | Select-Object model_alias, model_path, total_slots, build_info, @{N='n_ctx';E={$_.default_generation_settings.n_ctx}}
```
**Ubuntu Server / Linux (`curl` + `python3`):**
```bash
curl -sS "${ENGINE_URL:-http://127.0.0.1:9931}/props" | python3 -c "import json,sys; p=json.load(sys.stdin); print({k: p.get(k) for k in ('model_alias','model_path','total_slots','build_info')} | {'n_ctx': (p.get('default_generation_settings') or {}).get('n_ctx')})"
```

### Running Individual Benchmarks Directly
*(Examples below use PowerShell line continuations `` ` ``; on Linux/macOS replace `` ` `` with `\` and `python` with `python3`.)*

#### Benchmark #1 — `ivm_engine` (56 Tests)
```powershell
python harness/run_benchmark.py `
  --prompt benchmarks/ivm_engine/prompt.md `
  --grader benchmarks/ivm_engine/grader.py `
  --runs-dir benchmarks/ivm_engine/runs `
  --levels high xhigh --runs 1 2 3 `
  --timeout 5400 --max-turns 150 --stall-timeout-sec 1200 --max-child-ram-mb 8192 `
  --expect-model-substr qwen4
```

#### Benchmark #2 — `raft_sim` (60 Tests)
```powershell
python harness/run_benchmark.py `
  --prompt benchmarks/raft_sim/prompt.md `
  --seed-dir benchmarks/raft_sim/starter `
  --grader benchmarks/raft_sim/grader.py `
  --runs-dir benchmarks/raft_sim/runs `
  --levels high xhigh --runs 1 2 3 `
  --timeout 5400 --max-turns 160 --stall-timeout-sec 1200 --max-child-ram-mb 8192 `
  --expect-model-substr qwen4
```

#### Benchmark #3 — `forgebuild_rescue` (52 Tests)
```powershell
python harness/run_benchmark.py `
  --prompt benchmarks/forgebuild_rescue/prompt.md `
  --seed-dir benchmarks/forgebuild_rescue/starter `
  --grader benchmarks/forgebuild_rescue/grader.py `
  --runs-dir benchmarks/forgebuild_rescue/runs `
  --levels high xhigh --runs 1 2 3 `
  --timeout 5400 --max-turns 160 --stall-timeout-sec 1200 --max-child-ram-mb 8192 `
  --expect-model-substr qwen4
```

*(Pass `--prefix <custom_name>` only if you want to override the auto-derived `<model_alias>_<ctx>` name.)*

---

## 4. Generating Per-Benchmark & Suite-Wide Reports

Reports are automatically refreshed by `run_suite.py`, or you can regenerate `BENCHMARK_REPORT.md`/`.html` (per benchmark) and `SUITE_REPORT.md`/`.html` (in the repo root) manually at any time:

```powershell
python harness/build_report.py --runs-dir benchmarks/ivm_engine/runs --title "IVM Engine Benchmark (v2)"
python harness/build_report.py --runs-dir benchmarks/raft_sim/runs --title "Deterministic Raft Sim Benchmark (v2)"
python harness/build_report.py --runs-dir benchmarks/forgebuild_rescue/runs --title "ForgeBuild Rescue & Evolution Benchmark (v2)"
python harness/build_suite_report.py --benchmarks-dir benchmarks --out-dir . --title "Local LLM Coding Benchmark Suite v2"
```
