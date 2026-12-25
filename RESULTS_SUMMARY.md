# Local LLM Coding Benchmark Suite (v2) — Results Summary & Key Takeaways

This report summarizes the completed **v2 benchmark suite** (**168 hidden automated tests** across 3 multi-hour agentic coding benchmarks, plus a **25-point blind LLM-as-Judge code-quality audit** on Benchmark #3), totaling **36 full agentic runs** at **256K context** using **Pi** (`@earendil-works/pi-coding-agent`) with isolated local tools (`read`, `bash`, `edit`, `write`; no MCP, no web access, no skills).

> **Full interactive & raw reports:**
> - Cross-benchmark leaderboard: [`SUITE_REPORT.md`](SUITE_REPORT.md) · [`SUITE_REPORT.html`](SUITE_REPORT.html)
> - Benchmark #1 (`ivm_engine`, 56 tests): [`BENCHMARK_REPORT.md`](benchmarks/ivm_engine/runs/BENCHMARK_REPORT.md) · [`.html`](benchmarks/ivm_engine/runs/BENCHMARK_REPORT.html)
> - Benchmark #2 (`raft_sim`, 60 tests): [`BENCHMARK_REPORT.md`](benchmarks/raft_sim/runs/BENCHMARK_REPORT.md) · [`.html`](benchmarks/raft_sim/runs/BENCHMARK_REPORT.html)
> - Benchmark #3 (`forgebuild_rescue`, 52 tests + /25 blind judge): [`BENCHMARK_REPORT.md`](benchmarks/forgebuild_rescue/runs/BENCHMARK_REPORT.md) · [`.html`](benchmarks/forgebuild_rescue/runs/BENCHMARK_REPORT.html) · [`judge_scores.json`](benchmarks/forgebuild_rescue/runs/judge_scores.json)

---

## 1. Cross-Benchmark Leaderboard

| Model | Ctx | Tier | Composite | `ivm_engine` (56) | `raft_sim` (60) | `forgebuild_rescue` (52) | Test 3 Blind Judge | Clean % | Avg Wall | Avg Turns | Avg Out / Reas |
|---|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| `Muse-Glimmer-1.5-30B-GSQ-RCO (IQ3_S)` | 256K | `xhigh` | **98.3%** | **97.6%** (54.7, n=3) | **97.8%** (58.7, n=3) | **99.4%** (51.7, n=3) | **19.7 / 25** | 100% | 17.2m | 52.3 | 71k / ~33k |
| `qwen3.8-flash-next (IQ3_S)` | 256K | `high` | **96.1%** | **98.2%** (55.0, n=1) | **90.0%** (54.0, n=1) | **100.0%** (52.0, n=1) | **18.0 / 25** | 67% | 66.1m | 106.0 | 154k / 74k |
| `qwen4-35b-a3b (UD-Q4_K_XL)` | 256K | `high` | **94.7%** | **91.7%** (51.3, n=3) | **92.5%** (55.5, n=2)\* | **100.0%** (52.0, n=1) | **16.0 / 25** | 83% | 47.2m | 102.2 | 321k / 222k |
| `Muse-Glimmer-1.5-30B-GSQ-RCO (IQ3_S)` | 256K | `high` | **94.6%** | **93.5%** (52.3, n=3) | **92.8%** (55.7, n=3) | **97.4%** (50.7, n=3) | **16.3 / 25** | 100% | 12.6m | 34.8 | 55k / ~23k |
| `Muse-Glimmer-1.5-30B-GSQ-RCO (IQ3_S)` | 256K | `medium` | **90.5%** | **90.5%** (50.7, n=3) | **85.0%** (51.0, n=3) | **96.2%** (50.0, n=3) | **11.7 / 25** | 100% | 6.5m | 27.1 | 31k / ~9k |

*Notes:*
- *Reasoning token values prefixed with `~` are auto-estimated proportionally from JSONL thinking blocks when `llama-server` omits `usage.reasoning`.*
- *Backends: `Muse-Glimmer-1.5-30B-GSQ-RCO (IQ3_S)` ran on `llama-server` (`b13675-122db2b14`); `qwen3.8-flash-next (IQ3_S)` and `qwen4-35b-a3b (UD-Q4_K_XL)` ran on `Strata 0.1.93`.*
- *Sample sizes: `Muse-Glimmer` completed 3 runs per tier across all 3 benchmarks (27 runs total). `qwen3.8-flash-next` (`n=1`/bench) and `qwen4-35b-a3b` (`n=3/2/1`) have smaller sample sizes, so their single-run cells carry higher variance uncertainty.*
- *\*See [Methodology & Integrity Notes](#4-methodology--integrity-notes) regarding `qwen4-35b-a3b` `raft_sim/run-2`.*

---

## 2. Key Takeaways Beyond the Scores

### 1. The Throughput Paradox: 1.6× Faster `tok/s`, Yet 2.7–3.7× Slower Wall Time
Raw generation speed did **not** translate into faster task completion:
- **`qwen4-35b-a3b`** decoded at **111–140 tok/s** (~1.6× faster than `Muse-Glimmer`'s 65–89 tok/s and ~3× faster than `qwen3.8-flash-next`'s ~40 tok/s).
- Despite that decode advantage, `qwen4` averaged **47.2m** per run versus **12.6m** for `Muse-Glimmer high` and **17.2m** for `Muse-Glimmer xhigh`.
- Why? `qwen4` emitted **5.8× more output tokens** (321k vs 55k at `high`) and **9.7× more reasoning tokens** (222k vs ~23k), taking **2.9× more turns** (102.2 vs 34.8). It repeatedly saturated the 256K context window (peaking at **242–245K**) and triggered context compaction on **5 of 6** `ivm_engine` + `raft_sim` runs (compared to **0 compactions across all 27 `Muse-Glimmer` runs**).
- In multi-turn coding agents, **reasoning conciseness and turn discipline dominate wall-clock speed far more than raw `tok/s`**.

### 2. Thinking-Budget Scaling Improves Code Quality Even More Than Test Scores
Evaluating `Muse-Glimmer-1.5-30B-GSQ-RCO (IQ3_S)` across `medium` (8K cap), `high` (16K cap), and `xhigh` (32K cap) shows clean monotonic scaling across every dimension — correctness, variance, and blind engineering quality:

| `Muse-Glimmer` Tier | Composite % | `ivm_engine` Mean (SD) | `raft_sim` Mean (SD) | `forgebuild` Mean (SD) | Test 3 Blind Judge | Avg Wall | Avg Turns | Compactions / Cap Hits |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| `medium` (8K) | **90.5%** | 50.7/56 (5.03) | 51.0/60 (1.00) | 50.0/52 (0.00) | **11.7 / 25** | 6.5m | 27.1 | 0 / 1 |
| `high` (16K) | **94.6%** | 52.3/56 (2.52) | 55.7/60 (2.89) | 50.7/52 (1.15) | **16.3 / 25** | 12.6m | 34.8 | 0 / 4 |
| `xhigh` (32K) | **98.3%** | 54.7/56 (1.53) | 58.7/60 (1.53) | 51.7/52 (0.58) | **19.7 / 25** | 17.2m | 52.3 | **0 / 0** |

The biggest reveal is on Test 3 (`forgebuild_rescue`):
- Automated test scores barely shifted from `medium` to `xhigh` (**50.0 → 50.7 → 51.7 / 52**).
- Yet the **100% blind** code-quality audit jumped **+8.0 points** (**11.7 → 16.3 → 19.7 / 25**).
- At `medium`, `Muse-Glimmer` wrote compressed, semicolon-packed, untyped code (~1,320 LOC) with 27–44 line `DESIGN_NOTES.md`, AB-BA lock-order inversions, unlocked CAS mutations, and broken `delete_action()` disk resurrection — passing 96% of automated checks via shortcuts.
- At `xhigh`, it never hit its 32K cap once across all 9 runs, spent more turns verifying edge cases (22 → 49 turns), and achieved perfect scores on **every single benchmark** (`56/56` on `ivm_engine` run-2, `60/60` on `raft_sim` run-3, and `52/52` on `forgebuild_rescue` runs 1 & 3).

### 3. Five "Perfect" 52/52 Runs Separated Cleanly (15/25 to 20/25) Under Blind Audit
Automated Linux tests alone cannot distinguish genuinely hardened systems code from brittle implementations. Five runs hit **52/52** on `forgebuild_rescue`, yet blind code inspection (plus cross-platform Windows verification) revealed sharp quality differences:

| Run (all 52/52 Auto except `xhigh/run-2`) | Blind Judge | Key Strengths & Hidden Flaws Uncovered |
|---|---:|---|
| `Muse-Glimmer xhigh/run-2` *(51/52)* | **21 / 25** | Highest engineering quality overall: cleanest Ticket #7 per-record dyndep design, topological `explain()`, `os.fsync()`, 76 modular tests, measured before/after `DESIGN_NOTES.md`. Missed only `test_50` due to one missing `_refresh_index_locked()` call in `flush()`. |
| `Muse-Glimmer xhigh/run-1` | **20 / 25** | Strongest 52/52 run: complete NUL/pattern-aware hasher, per-output-dir locks, explicit CAS batch coalescing, topological `explain()`, custom glob-to-regex matcher, 64 modular tests. |
| `Muse-Glimmer xhigh/run-3` | **18 / 25** | Cleanest compact codebase (684-line `engine.py`, zero dead code), Windows-safe `mkdir` cross-process lock + `fsync`, exact delta-merge. Lighter single-file test suite (44 tests) and `explain()` upstream dyndep gap. |
| `qwen3.8-flash-next high/run-1` | **18 / 25** | Clean typed 12-module architecture, `O_EXCL` lock with stale-steal, 74 modular tests. **Hidden traps:** keyed `DigestCache` on `st_ctime_ns` (breaks same-size/mtime tamper checks on Windows), used Python 3.13-only `glob.translate()`, `delete_action()` resurrects keys from disk, and `DESIGN_NOTES.md` claimed 5 dyndep tests absent from `tests/`. |
| `qwen4-35b-a3b high/run-1` | **16 / 25** | Most exhaustive self-tests (**83 tests** in 2.3s on Linux, including push-order & index-write spies) and 361-line `DESIGN_NOTES.md` with reproducible `bench_compare.py`. **Hidden traps:** unlocked `LocalCAS.put_blob()` with unconditional `os.replace()` (no retry, no `os.fsync()`) triggers `WinError 5` races that **fail 3 of its own parallel tests on Windows**; `sync_remote("pull")` omits `cas.flush()`; partial parallel builds execute unrequested dependents; broke `SandboxRunner.run()` return type. |
| `Muse-Glimmer high/run-3` | **15 / 25** | Clean graph validation and 47-test modular suite, but unnormalized Windows backslashes in `hasher.py`, `ValueError` crash in `_diff_reason()` on output-list changes, no `os.fsync()`, and stale-dep lookup in `build_affected()`. |

### 4. Failure Modes: Thinking Spirals vs. Single-Bug Cliffs
- **Runaway reasoning spirals (`raft_sim` timeouts):** The only two non-clean runs in the entire 36-run suite were 90-minute timeouts on `raft_sim`:
  - `qwen3.8-flash-next high/run-1` (54/60, 90.0m, 116 turns, 205k out / 116k reas, 1 compaction) ran out of wall time while iterating on log compaction and joint consensus bugs at ~40 tok/s.
  - `qwen4-35b-a3b high/run-2` (53/60, 90.0m, 84 turns, **737k out / 686k reas**, **3 compactions**, **32 thinking-cap hits**) repeatedly maxed out its 16K per-turn thinking budget while debugging, losing coherence across compactions.
- **Hardest single test in the 168-test suite:** `raft_sim`'s `test_30i_chaos_joint_consensus_under_loss_and_snapshots` failed in **6 of 12 runs** (including `Muse-Glimmer high/run-3` and `xhigh/run-1,2` — it was the sole failure preventing `xhigh/run-2` from scoring 60/60).
- **Cascading single-bug cliffs (`ivm_engine`):** Several lower `ivm_engine` scores stemmed from one localized bug cascading across differential fuzz tests rather than weak architectural understanding:
  - `Muse-Glimmer medium/run-3` (46/56) lost **9 of 10** failures to a single typo (`NameError: name 'none_reps_get' is not defined`).
  - `qwen4-35b-a3b high/run-3` (48/56) lost **7 of 8** failures to one `TypeError: 'NoneType' object is not iterable` regression.
  - `Muse-Glimmer` (`high/run-2,3` and `xhigh/run-1`) repeatedly lost `test_25`, `test_30`, and `test_31` to the exact same `KeyError: 'id'` bug in subscriber delta row payloads.
  - `qwen3.8-flash-next high/run-1` (55/56) only missed `test_43_scale_2000_node_cyclic_recursive_dred` by hitting its own `max_iterations` safety cap on the 2,000-node cyclic DRed graph.

---

## 3. Per-Benchmark Highlights

- **Benchmark #1 — `ivm_engine` (56 tests, greenfield incremental view maintenance):**
  - Highest single-run scores: **56/56** (`Muse-Glimmer medium/run-1` in just **6.8m / 20 turns**, `Muse-Glimmer xhigh/run-2` in 20.9m, `qwen4 high/run-2` in 54.0m).
  - Hardest category: **Tier 3 Differential Fuzz** & **Tier 4 Scale Cliffs** (`test_43` 2,000-node cyclic DRed and `test_44` 20k 500-partition windowing).
- **Benchmark #2 — `raft_sim` (60 tests, Raft + Pre-Vote + Joint Consensus + MVCC + Leases):**
  - Clear hardest benchmark in v2: only **1 of 12 runs** achieved a perfect **60/60** (`Muse-Glimmer xhigh/run-3`, 16.0m / 35 turns).
  - Strongest non-xhigh single run: `Muse-Glimmer high/run-3` (**59/60**, 10.7m) and `qwen4 high/run-1` (**58/60**, 41.7m).
  - Joint consensus under packet loss + snapshots (`test_30i`), full 3→3 cluster replacement (`test_20h`, `test_39`), and 50-seed linearizability sweeps (`test_30b`, `test_30c`) accounted for the vast majority of failures.
- **Benchmark #3 — `forgebuild_rescue` (52 tests + /25 blind judge, 12-module brownfield rescue):**
  - Highest automated pass rates (every model reached 96–100%), with all failures confined exclusively to **Tier 4: Scale & Features** (`test_40` explainability granularity, `test_51` dyndep preservation across remote hits, `test_50` multi-engine shared CAS).
  - Combining the 52 automated tests with the 25-point blind code-quality rubric proved essential for separating genuinely production-grade fixes from brittle ones.

---

## 4. Methodology & Integrity Notes

1. **Workspace Isolation Catch (`qwen4-35b-a3b` `raft_sim/run-2`):**
   - A post-hoc audit of all 36 `.jsonl` transcripts confirmed **zero runs ever accessed `grader.py`** on any benchmark.
   - However, because `runs/` resides inside the git repository, `qwen4-35b-a3b` `raft_sim/run-2` ran `git status`/`git log` early in its session, discovered sibling directory `../run-1/`, and after compacting at turn 30 read `../run-1/raft_kv.py` and `../run-1/test_raft_kv.py` (turns 56–83) while debugging. Ironically, it still timed out at 90m with **53/60** (5 points *below* its clean `run-1` score of **58/60**).
   - *(Separately, `qwen4` `forgebuild_rescue/run-1` imported `benchmarks/forgebuild_rescue/starter` at turns 91–102 solely to measure real before/after timings for `DESIGN_NOTES.md`; all other 34 runs remained strictly within their own working directories.)*
   - **Planned v3 harness improvement:** Stage active workspaces outside the git tree during execution and copy artifacts back post-run so `git` traversal cannot expose sibling runs.
2. **Incomplete 3-Run Replication on Qwen Models:**
   - Due to long per-run wall times (47–66m average, up to 90m on `raft_sim`), `qwen3.8-flash-next` (`n=1` per benchmark) and `qwen4-35b-a3b` (`n=3/2/1`) were finalized without full 3-run replication across every benchmark. Compare single-run numbers accordingly against `Muse-Glimmer`'s `n=3` means.
