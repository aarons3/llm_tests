# Local LLM Coding Benchmark Suite (v2) — Results Summary & Key Takeaways

This report summarizes the **v2 benchmark suite** (**168 hidden automated tests** across 3 multi-hour agentic coding benchmarks, plus a **25-point blind LLM-as-Judge code-quality audit** on Benchmark #3), totaling **45 full agentic runs** across **4 local models** at **256K context** using **Pi** (`@earendil-works/pi-coding-agent`) with isolated local tools (`read`, `bash`, `edit`, `write`; no MCP, no web access, no skills).

> **Full interactive & raw reports:**
> - Interactive dashboard: [`RESULTS_SUMMARY.html`](RESULTS_SUMMARY.html)
> - Cross-benchmark leaderboard: [`SUITE_REPORT.md`](SUITE_REPORT.md) · [`SUITE_REPORT.html`](SUITE_REPORT.html)
> - Benchmark #1 (`ivm_engine`, 56 tests): [`BENCHMARK_REPORT.md`](benchmarks/ivm_engine/runs/BENCHMARK_REPORT.md) · [`.html`](benchmarks/ivm_engine/runs/BENCHMARK_REPORT.html)
> - Benchmark #2 (`raft_sim`, 60 tests): [`BENCHMARK_REPORT.md`](benchmarks/raft_sim/runs/BENCHMARK_REPORT.md) · [`.html`](benchmarks/raft_sim/runs/BENCHMARK_REPORT.html)
> - Benchmark #3 (`forgebuild_rescue`, 52 tests + /25 blind judge): [`BENCHMARK_REPORT.md`](benchmarks/forgebuild_rescue/runs/BENCHMARK_REPORT.md) · [`.html`](benchmarks/forgebuild_rescue/runs/BENCHMARK_REPORT.html) · [`judge_scores.json`](benchmarks/forgebuild_rescue/runs/judge_scores.json)

---

## 1. Cross-Benchmark Leaderboard

| Model | Ctx | Tier | Composite | `ivm_engine` (56) | `raft_sim` (60) | `forgebuild_rescue` (52) | Test 3 Blind Judge | Clean % | Avg Wall | Avg Turns | Avg Out / Reas | tok/s |
|---|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| `NemoChonk-Nano-95B-A7B-GSQ-RCO (IQ3_S)` | 256K | `high` | **99.4%** | **100.0%** (56.0, n=3) | **98.3%** (59.0, n=3) | **100.0%** (52.0, n=3) | **17.7 / 25** | 67%\† | 41.4m | 132.9 | 174k / 111k | 72.3 |
| `Muse-Glimmer-1.5-30B-GSQ-RCO (IQ3_S)` | 256K | `xhigh` | **98.3%** | **97.6%** (54.7, n=3) | **97.8%** (58.7, n=3) | **99.4%** (51.7, n=3) | **19.7 / 25** | 100% | 17.2m | 52.3 | 71k / ~33k | 72.0 |
| `qwen3.8-flash-next (IQ3_S)` | 256K | `high` | **96.1%** | **98.2%** (55.0, n=1) | **90.0%** (54.0, n=1) | **100.0%** (52.0, n=1) | **18.0 / 25** | 67% | 66.1m | 106.0 | 154k / 74k | 40.7 |
| `qwen4-35b-a3b (UD-Q4_K_XL)` | 256K | `high` | **94.7%** | **91.7%** (51.3, n=3) | **92.5%** (55.5, n=2)\* | **100.0%** (52.0, n=1) | **16.0 / 25** | 83% | 47.2m | 102.2 | 321k / 222k | 117.5 |
| `Muse-Glimmer-1.5-30B-GSQ-RCO (IQ3_S)` | 256K | `high` | **94.6%** | **93.5%** (52.3, n=3) | **92.8%** (55.7, n=3) | **97.4%** (50.7, n=3) | **16.3 / 25** | 100% | 12.6m | 34.8 | 55k / ~23k | 75.8 |
| `Muse-Glimmer-1.5-30B-GSQ-RCO (IQ3_S)` | 256K | `medium` | **90.5%** | **90.5%** (50.7, n=3) | **85.0%** (51.0, n=3) | **96.2%** (50.0, n=3) | **11.7 / 25** | 100% | 6.5m | 27.1 | 31k / ~9k | 82.7 |

*Notes:*
- *Reasoning token values prefixed with `~` are auto-estimated proportionally from JSONL thinking blocks when `llama-server` omits `usage.reasoning`.*
- *Backends: `Muse-Glimmer-1.5-30B-GSQ-RCO (IQ3_S)` ran on `llama-server` (`b13675-122db2b14`); `NemoChonk-Nano-95B-A7B-Preview-GSQ-RCO (IQ3_S)` ran on `Strata ncx-serve-0`; `qwen3.8-flash-next (IQ3_S)` and `qwen4-35b-a3b (UD-Q4_K_XL)` ran on `Strata 0.1.93`.*
- *Sample sizes: `NemoChonk` (9 runs) and `Muse-Glimmer` (27 runs, 9/tier) completed full 3-run replication across all 3 benchmarks. `qwen3.8-flash-next` (`n=1`/bench) and `qwen4-35b-a3b` (`n=3/2/1`) have smaller sample sizes, so their single-run cells carry higher variance uncertainty.*
- *\†All 3 non-clean `NemoChonk` runs were `max-turns` (160) cutoffs (`raft_sim/run-2,3` and `forgebuild_rescue/run-2`) — zero timeouts and zero stalls.*
- *\*See [Methodology & Integrity Notes](#7-methodology--integrity-notes) regarding `qwen4-35b-a3b` `raft_sim/run-2` and `NemoChonk` `raft_sim/run-3`.*

---

## 2. Deep Dive: `NemoChonk-Nano-95B-A7B` vs. `Muse-Glimmer-1.5-30B`

These two models define the current local-coding frontier in completely different ways: **`NemoChonk` is the reliability & autonomous-verification champion**, while **`Muse-Glimmer` is the speed, efficiency, and architectural-craft champion**.

| Dimension | `NemoChonk-Nano-95B-A7B` (`high`) | `Muse-Glimmer-1.5-30B` (`xhigh`) | `Muse-Glimmer-1.5-30B` (`high`) | Winner / Takeaway |
|---|---:|---:|---:|---|
| **Composite Pass Rate** | **99.4%** (501/504 tests) | 98.3% (495/504 tests) | 94.6% (476/504 tests) | **NemoChonk** (+1.1 pts vs `xhigh`, +4.8 pts vs `high`) |
| **Run-to-Run Variance (SD)** | **0.00 / 0.00 / 0.00** | 1.53 / 1.53 / 0.58 | 2.52 / 2.89 / 1.15 | **NemoChonk** (zero variance across all 9 runs!) |
| **Perfect Runs** | **6 / 9** (`ivm` 3/3, `forge` 3/3) | 4 / 9 (1 `ivm`, 1 `raft`, 2 `forge`) | 1 / 9 (1 `forge`) | **NemoChonk** (though `Muse xhigh` holds the sole 60/60 Raft) |
| **Test 3 Blind Judge (/25)** | 17.7 (18, 18, 17) | **19.7** (20, 21, 18) | 16.3 (17, 17, 15) | **Muse-Glimmer `xhigh`** (+2.0 pts); NemoChonk beats `high` |
| **Decode Speed (`tok/s`)** | **72.3** | 72.0 | **75.8** | **Tie** — 95B-A7B MoE matches 30B decode speed! |
| **Avg Wall Time** | 41.4m | **17.2m** | **12.6m** | **Muse-Glimmer** (**2.4× faster** at `xhigh`, **3.3×** at `high`) |
| **Avg Turns / Run** | 132.9 (3× hit 160 cap) | **52.3** (0 caps) | **34.8** (0 caps) | **Muse-Glimmer** (**2.5× fewer turns** at `xhigh`) |
| **Avg Output / Reasoning** | 174k / 111k | **71k / ~33k** | **55k / ~23k** | **Muse-Glimmer** (**2.4× less output, 3.4× less reasoning**) |
| **Ad-Hoc Python Probes / Run** | **50.7** (up to 78!) | 23.0 | 11.6 | **NemoChonk** (2.2× more spontaneous adversarial probing) |
| **Targeted `edit` Calls / Run** | **43.8** (up to 83!) | 9.0 | 7.6 | **NemoChonk** (4.9× more iterative hardening patches) |
| **Compactions / Cap Hits (9 runs)** | 2 / 12 | **0 / 0** | **0 / 4** | **Muse-Glimmer `xhigh`** (zero context pressure) |
| **Model Footprint (IQ3_S)** | ~95B total / 7B active (~42–45 GB) | **~30B** (~14–16 GB) | **~30B** (~14–16 GB) | **Muse-Glimmer** (~3× smaller RAM/VRAM requirement) |

### Why NemoChonk Won Raw Correctness (and Zero Variance)
Transcript analysis shows **exactly** what "going the extra mile on its own" looks like in practice:
- Across all 9 runs, NemoChonk got its own full test suite passing relatively early (**Turn 50–85**), and then **refused to stop**: it spent another **35–100 turns** writing ad-hoc `python3 - <<'PY'` fuzzers, randomized differential scripts (e.g., 300 trials × 40 mixed recursive batches on `ivm_engine`), and edge-case corner probes — averaging **50.7 ad-hoc Python probes** and **43.8 targeted `edit` calls per run** (versus 23.0 probes / 9.0 edits for `Muse-Glimmer xhigh`).
- That relentless self-audit completely eradicated the single-bug failure cliffs that hurt other models: NemoChonk scored **56/56 × 3** on `ivm_engine`, **52/52 × 3** on `forgebuild_rescue`, and **18/18 × 3** on `raft_sim` Tier 3 Chaos Linearizability — including **3/3** on `test_30i_chaos_joint_consensus_under_loss_and_snapshots` (which failed 6 of the previous 12 runs, including 2/3 of `Muse-Glimmer xhigh`).

### Why `Muse-Glimmer xhigh` Still Leads on Speed, Efficiency & Test 3 Blind Code Quality (19.7 vs. 17.7 / 25)
The blind Test 3 audit uncovered a fascinating paradox: **NemoChonk passed 52/52 on all 3 runs, yet scored 2.0 points *below* `Muse-Glimmer xhigh` on blind engineering quality (17.7 vs. 19.7 / 25).** Why?
1. **Ephemeral probing vs. permanent tests (`testing_rigor`: 3/5 across all 3 NemoChonk runs):** NemoChonk ran dozens of lethal edge-case tests as throwaway bash heredocs (`python3 - <<'PY'`) instead of promoting them into `tests/`. Its final test suites contained only **23–28 tests** (mostly packed into a single `test_forgebuild.py`), missing push-ordering spies, single-flush spies, and multi-round diamond stress — whereas `Muse-Glimmer xhigh` committed **44–76 modular tests** across up to 11 files.
2. **Incremental patch accumulation (`engine.py` bloat):** Making **33–63 post-test edits** on `forgebuild_rescue` caused NemoChonk to bolt edge-case fixes straight onto `engine.py`, ballooning it to **871, 1,284, and 1,179 lines** (42–45% of the entire package!) compared to `Muse-Glimmer xhigh`'s cleaner 684–896 lines.
3. **Perfectionist `max-turns` loops:** On 3 of 9 runs (`raft_sim/run-2,3` and `forgebuild_rescue/run-2`), NemoChonk burned all 160 turns still double-checking subtle contract details long after its implementation was already at 59/60 or 52/52. `Muse-Glimmer xhigh` knew when to stop — finishing 100% cleanly in 52 turns and 17.2 minutes with zero compactions.

---

## 3. Generational MoE Leap: `NemoChonk-Nano-95B-A7B` vs. `Qwen3.8-Flash-Next`

Both `NemoChonk-Nano-95B-A7B (IQ3_S)` and `Qwen3.8-Flash-Next (IQ3_S)` occupy the same ~80–100B-class MoE weight tier and were evaluated at the exact same `high` (16K) thinking budget on Strata. **NemoChonk decisively outperformed `Qwen3.8-Flash-Next` on every benchmark and operational metric:**

| Metric (`high` tier, `IQ3_S`, 256K) | `NemoChonk-Nano-95B-A7B` (n=9) | `Qwen3.8-Flash-Next` (n=3) | Delta |
|---|---:|---:|---:|
| **Composite Score** | **99.4%** (SD=0.00) | 96.1% | **+3.3 pts** |
| **`ivm_engine` (56)** | **100.0%** (56.0 × 3) | 98.2% (55.0) | **+1.8 pts** |
| **`raft_sim` (60)** | **98.3%** (59.0 × 3) | 90.0% (54.0, timeout) | **+8.3 pts** |
| **`forgebuild_rescue` (52)** | **100.0%** (52.0 × 3) | 100.0% (52.0) | Tie (3/3 vs 1/1) |
| **Test 3 Blind Judge (/25)** | 17.7 (18, 18, 17) | 18.0 (18) | ~Tie (-0.3) |
| **Decode Speed (`tok/s`)** | **72.3 tok/s** | 40.7 tok/s | **1.78× faster** |
| **Avg Wall Time** | **41.4m** | 66.1m | **37% faster** |
| **Timeouts (90m limit)** | **0 / 9** | 1 / 3 (`raft_sim`) | Eliminated |

Even while taking 25% more turns (132.9 vs 106.0) and running 2.2× more ad-hoc verification probes, NemoChonk finished **24.7 minutes faster per run on average** thanks to its **1.78× higher decode throughput** (72.3 vs 40.7 tok/s) — completely eliminating `Qwen3.8`'s 90-minute timeout on `raft_sim` while raising its Raft score from 54/60 to a rock-solid 59/60 × 3. On `forgebuild_rescue`, NemoChonk also avoided `Qwen3.8`'s `os.fsync()` omission, `delete_action()` disk resurrection, Windows `st_ctime_ns` bug, and Python 3.13-only `glob.translate()` call — with `NemoChonk run-3` passing **52/52 even on Windows**.

---

## 4. Key Takeaways Beyond the Scores

### 1. The Throughput Paradox Still Holds: Fastest `tok/s` ≠ Fastest Wall Time
- **`qwen4-35b-a3b`** decoded at **111–140 tok/s** (~1.6× faster than both `NemoChonk`'s ~72 tok/s and `Muse-Glimmer`'s ~72–83 tok/s, and ~2.9× faster than `qwen3.8`'s ~41 tok/s).
- Yet `qwen4` STILL averaged **47.2m** per run — **slower than NemoChonk (41.4m)** and **2.7–3.7× slower than `Muse-Glimmer` (12.6–17.2m)**!
- Why? `qwen4` emitted **321k output / 222k reasoning tokens** per run (1.8× more than NemoChonk, 4.5× more than `Muse-Glimmer xhigh`), triggering **7 compactions** and **44 thinking-cap hits** across 6 runs. In multi-turn coding agents, **turn and reasoning discipline beat raw `tok/s` every time**.

### 2. Thinking-Budget Scaling Improves Code Quality Even More Than Test Scores
Evaluating `Muse-Glimmer-1.5-30B-GSQ-RCO (IQ3_S)` across `medium` (8K), `high` (16K), and `xhigh` (32K) shows clean monotonic scaling across correctness, variance, and blind engineering quality:

| `Muse-Glimmer` Tier | Composite % | `ivm_engine` Mean (SD) | `raft_sim` Mean (SD) | `forgebuild` Mean (SD) | Test 3 Blind Judge | Avg Wall | Avg Turns | Compactions / Cap Hits |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| `medium` (8K) | **90.5%** | 50.7/56 (5.03) | 51.0/60 (1.00) | 50.0/52 (0.00) | **11.7 / 25** | 6.5m | 27.1 | 0 / 1 |
| `high` (16K) | **94.6%** | 52.3/56 (2.52) | 55.7/60 (2.89) | 50.7/52 (1.15) | **16.3 / 25** | 12.6m | 34.8 | 0 / 4 |
| `xhigh` (32K) | **98.3%** | 54.7/56 (1.53) | 58.7/60 (1.53) | 51.7/52 (0.58) | **19.7 / 25** | 17.2m | 52.3 | **0 / 0** |

On Test 3, automated scores barely shifted (`50.0 → 50.7 → 51.7 / 52`), yet **100% blind** code quality jumped **+8.0 points** (`11.7 → 16.3 → 19.7 / 25`) as `Muse-Glimmer` abandoned compressed, semicolon-minified shortcuts for clean, typed, `fsync`-hardened modules and modular test suites.

### 3. Eight "Perfect" 52/52 Test 3 Runs Separated Cleanly (15/25 to 20/25) Under Blind Audit & Windows Grading
Automated Linux tests alone miss cross-platform concurrency traps and architectural drift. Across all 14 `forgebuild_rescue` runs (including eight 52/52 Linux runs), blind code inspection (`sub_01`–`sub_14`) plus Windows grading exposed sharp differences:

| Run (all 52/52 Linux Auto except `xhigh/run-2`) | Blind Judge | Key Strengths & Hidden Flaws Uncovered |
|---|---:|---|
| `Muse-Glimmer xhigh/run-2` *(51/52)* | **21 / 25** | Highest engineering quality overall: cleanest Ticket #7 base-key dyndep design, topological `explain()`, `os.fsync()`, 76 modular tests, measured before/after `DESIGN_NOTES.md`. Missed only `test_50` due to one missing `_refresh_index_locked()` call in `flush()`. |
| `Muse-Glimmer xhigh/run-1` | **20 / 25** | Strongest 52/52 run: complete NUL/pattern-aware hasher, per-output-dir locks, explicit CAS batch coalescing, topological `explain()`, custom glob-to-regex matcher, 64 modular tests. |
| `Muse-Glimmer xhigh/run-3` | **18 / 25** | Cleanest compact codebase (684-line `engine.py`, zero dead code), Windows-safe `mkdir` cross-process lock + `fsync`, exact delta-merge. Lighter single-file test suite (44 tests) and `explain()` upstream dyndep gap. |
| `NemoChonk high/run-1` | **18 / 25** | Canonical JSON hashing, `mkstemp+fsync+replace` + `O_EXCL` lock, topological `explain()`, SHA-256 lockfile verification, honest 208-line `DESIGN_NOTES.md`. Passed 51/52 on Windows (only 23.7s vs 20s NTFS `fsync` timing on 1,200-chain). Flaws: parallel fail-fast omits `future.cancel()`, O(V²) executor scan, 24-test suite, 871-line `engine.py`. |
| `NemoChonk high/run-2` | **18 / 25** | **Only 5/5 Root-Cause score in the entire suite**: true O(V+E) parallel DAG scheduler, O(V) cycle extraction, `mkstemp+fsync+replace`, measured before/after benchmarks. **Hidden Windows trap:** `sandbox.py:140` (`path.resolve().relative_to(self.build_dir.resolve())`) hits a parallel 8.3/long-path resolution race on fresh Windows temp dirs, failing 9/52 parallel grader tests on Windows; 1,284-line `engine.py`; 28 tests. |
| `qwen3.8-flash-next high/run-1` | **18 / 25** | Clean typed 12-module architecture, `O_EXCL` lock with stale-steal, 74 modular tests. **Hidden traps:** `st_ctime_ns` cache key breaks same-size/mtime tamper checks on Windows, Python 3.13-only `glob.translate()`, `delete_action()` disk resurrection, unimplemented dyndep test claims in docs. |
| `NemoChonk high/run-3` | **17 / 25** | **52/52 even on Windows** (51.0s)! Strong `LocalCAS` with `fsync`, cross-process `fcntl`/`msvcrt` lock, tombstones, iterative glob NFA, and honest 189-line `DESIGN_NOTES.md`. Flaws: O(V²) executor scan without fail-fast `future.cancel()`, `explain()` upstream dyndep gap, `sort_keys=True` `candidates[-1]` pick, 23-test suite, 1,179-line `engine.py`. |
| `qwen4-35b-a3b high/run-1` | **16 / 25** | Most exhaustive self-tests (**83 tests** + spies) and 361-line `DESIGN_NOTES.md`. **Hidden traps:** unlocked `put_blob()` triggers Windows `WinError 5` races failing 3 of its own tests; no `os.fsync()`; `sync_remote("pull")` omits `flush()`; partial parallel builds execute unrequested dependents; broke `SandboxRunner.run()` return type. |
| `Muse-Glimmer high/run-3` | **15 / 25** | Clean graph validation and 47-test modular suite, but unnormalized Windows backslashes in `hasher.py`, `ValueError` crash in `_diff_reason()` on output-list changes, no `os.fsync()`, and stale-dep lookup in `build_affected()`. |

### 4. Failure Modes: Productive Perfectionism vs. Destructive Spirals vs. Compaction Amnesia
- **Productive `max-turns` vs. destructive timeouts:** Both `NemoChonk` and `Qwen3.8` had 67% Clean %, yet their non-clean runs were night and day:
  - `Qwen3.8` (`raft_sim/run-1`, 54/60) and `Qwen4` (`raft_sim/run-2`, 53/60, **32 cap hits / 686k reasoning tokens**) timed out at 90 minutes while stuck debugging broken implementations.
  - `NemoChonk` hit **0 timeouts** — its 3 non-clean runs hit the **160-turn ceiling** (`raft_sim/run-2,3` at 41.8–51.3m, `forgebuild_rescue/run-2` at 42.7m) while its code was **already scoring 59/60, 59/60, and 52/52**!
- **Compaction amnesia caught red-handed:** On `raft_sim/run-2` (compacted at T141) and `raft_sim/run-3` (compacted at T152), NemoChonk's post-compaction thoughts explicitly expressed uncertainty about exact contract details omitted from the compaction summary (`unknown_op` vs `unsupported_op`, exact `debug_state()` keys), triggering defensive re-reading loops until the 160-turn cap fired.
- **Hardest single test conquered:** `raft_sim`'s `test_30i_chaos_joint_consensus_under_loss_and_snapshots` failed in **6 of 12** prior runs (including 2/3 of `Muse-Glimmer xhigh`), yet `NemoChonk` passed it **3/3 times** (100% Tier 3 Chaos Linearizability across all 3 runs).

---

## 5. Practical Takeaways for Local LLM Users

1. **Pick the right model for your hardware & workflow — not just the #1 row:**
   - **Best Daily Driver / Interactive Coding / 16–24 GB VRAM:** **`Muse-Glimmer-1.5-30B-GSQ-RCO (IQ3_S)` at `xhigh`** (or `high` for quick edits). At ~1/3 the size of NemoChonk, it finishes complex multi-file tasks **2.4× faster** (17m vs 41m), never compacts on 256K context, writes cleaner modular code (`19.7/25` blind judge), and hits **98.3%** automated accuracy.
   - **Best Autonomous "Fire-and-Forget" Correctness / 48 GB+ Unified or Multi-GPU RAM:** **`NemoChonk-Nano-95B-A7B (IQ3_S)` at `high`**. If you want to hand an agent a hairy systems spec and walk away knowing it will stress-test its own edge cases until everything passes (`501/504` hidden tests, `SD = 0.00`), NemoChonk is unmatched — and its MoE 7B-active design still streams at a snappy **~72 tok/s**.
   - **Upgrade path from older 80–100B MoEs:** If you were running `Qwen3.8-Flash-Next (IQ3_S)`, `NemoChonk-Nano-95B-A7B (IQ3_S)` is a drop-in generational upgrade in the same memory footprint: **1.8× faster decode**, **37% faster wall time**, **+3.3 pts composite** (+8.3 pts on Raft), and zero timeouts.
2. **Don't benchmark local LLMs by `tok/s` alone:** `Qwen4-35B-A3B` generates **118 tok/s** (63% faster than NemoChonk and Muse-Glimmer), yet still loses in real wall-clock completion time (47.2m vs 41.4m and 17.2m) because verbose reasoning and compaction spirals erase raw decode speed. Measure **end-to-end wall time per solved task**.
3. **One prompt tweak unlocks even better code from NemoChonk:** Because NemoChonk naturally runs ~50 throwaway bash probes and ~44 incremental patches per task, adding two lines to your system/task prompt pays huge dividends:
   - *"Promote your key ad-hoc edge-case verification scripts into permanent unit tests in `tests/`."*
   - *"Before finishing, refactor accumulated helper logic out of large facade modules and stop once the full test suite passes cleanly."*
4. **Tune your agent harness for persistent models:**
   - **Raise `--max-turns` to 200+** for thorough models like NemoChonk so productive self-auditing finishes cleanly instead of aborting mid-verification.
   - **Pin the original user prompt / contract outside context compaction** — both `NemoChonk` and `Qwen4` lost exact API details after hitting 245K context compaction.
5. **Always verify on your target OS (especially Windows):** Even 100%-passing Linux runs hid real Windows-only defects (`WinError 5` unlocked `os.replace` in `Qwen4`, `st_ctime_ns` in `Qwen3.8`, parallel 8.3/long-path `Path.resolve()` race in `NemoChonk run-2`, and 5–10× NTFS `os.fsync()` overhead).

---

## 6. Per-Benchmark Highlights

- **Benchmark #1 — `ivm_engine` (56 tests, greenfield incremental view maintenance, 16 runs):**
  - **`NemoChonk` swept 3/3 perfect (`56/56`, `56/56`, `56/56`)** — the only model to achieve 100% across all runs (averaging 39.7m, 0 compactions).
  - Other 56/56 single runs: `Muse-Glimmer medium/run-1` (in just **6.8m / 20 turns**), `Muse-Glimmer xhigh/run-2` (20.9m), and `Qwen4 high/run-2` (54.0m).
  - Hardest categories for non-NemoChonk models: **Tier 3 Differential Fuzz** & **Tier 4 Scale Cliffs** (`test_43` 2,000-node cyclic DRed and `test_44` 20k 500-partition windowing).
- **Benchmark #2 — `raft_sim` (60 tests, Raft + Pre-Vote + Joint Consensus + MVCC + Leases, 15 runs):**
  - **`NemoChonk` led mean accuracy at `59.0/60` (`59, 59, 59`, SD=0.00)** with **100% (18/18 × 3)** on Tier 3 Chaos Linearizability, losing just 1 distinct edge case per run (`test_20d` transfer hint on run-1, `test_32` 6.78s vs 4.0s speed threshold on run-2, `test_41` concurrent txn/lease/transfer contention on run-3).
  - **`Muse-Glimmer xhigh/run-3`** remains the **only 60/60 run in the entire 15-run benchmark** (16.0m / 35 turns), lifting `Muse-Glimmer xhigh` to a close second at **58.7/60** (`57, 59, 60`).
- **Benchmark #3 — `forgebuild_rescue` (52 tests + /25 blind judge, 12-module brownfield rescue, 14 runs):**
  - **`NemoChonk` swept 3/3 perfect (`52/52` × 3)** with consistent **17.7/25** blind quality (`18, 18, 17`), while **`Muse-Glimmer xhigh`** led blind code quality at **19.7/25** (`20, 21, 18`) with 51.7/52 auto score in 2.6× less wall time (15.0m vs 39.3m).

---

## 7. Methodology & Integrity Notes

1. **Workspace Isolation Audit (All 45 `.jsonl` Transcripts):**
   - A full audit of all 45 `.jsonl` transcripts confirmed **zero runs across any model ever accessed `grader.py`**.
   - **`qwen4-35b-a3b` `raft_sim/run-2`:** Because `runs/` resides inside the parent git repo, `qwen4` ran `git status`/`git log` early, discovered sibling `../run-1/`, and after compacting at turn 30 read `../run-1/raft_kv.py` and `../run-1/test_raft_kv.py` (turns 56–83) while debugging — yet still timed out at 90m with **53/60** (5 points *below* its clean `run-1` score of **58/60**). *(Benign note: `qwen4` `forgebuild_rescue/run-1` also imported `starter/` at turns 91–102 solely to measure real before/after benchmarks for `DESIGN_NOTES.md`.)*
   - **`NemoChonk` `raft_sim/run-3` (Turn 160):** Completely clean through Turn 159. After compacting at Turn 152, it worried the compaction summary dropped `debug_state()` spec fields and ran `find /home/aaron/llm_tests -maxdepth 5 -type f \( -name '*raft*' -o -name 'README*' -o -name '*task*' \)` on Turn 160 (returning only two `README.md` paths) right before `max_turns=160` aborted Turn 161 — zero files read, zero sibling runs touched, zero edits made. All other 8 NemoChonk runs remained strictly inside their own workspaces (with only routine `git status`/`git diff` checks on local files in `forgebuild_rescue`).
   - **Planned v3 harness improvement:** Stage active workspaces outside `.git` during execution (e.g., `/tmp`) and copy artifacts back post-run so parent-directory traversal is impossible.
2. **Sample Size & Replication Notes:**
   - `NemoChonk-Nano-95B-A7B (IQ3_S)` (`high`, n=3/bench, 9 runs) and `Muse-Glimmer-1.5-30B (IQ3_S)` (`medium`/`high`/`xhigh`, n=3/bench, 27 runs) both have full 3-run replication across all 3 benchmarks.
   - Due to long per-run wall times (47–66m average, up to 90m on `raft_sim`), `qwen3.8-flash-next` (`n=1`/bench) and `qwen4-35b-a3b` (`n=3/2/1`) were finalized without full 3-run replication; compare single-run cells accordingly.
