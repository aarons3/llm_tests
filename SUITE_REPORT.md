# Local LLM Coding Benchmark Suite v2

Benchmarks included: `forgebuild_rescue` (52 tests), `ivm_engine` (56 tests), `raft_sim` (60 tests)

> *Note: Reasoning token values prefixed with `~` are auto-estimated from JSONL thinking blocks when the inference backend omits `usage.reasoning`.*

## Cross-Benchmark Leaderboard

| Model | Ctx | Tier | Coverage | Composite % | `forgebuild_rescue` | `ivm_engine` | `raft_sim` | Clean % | Stalls | Avg Wall | Avg Turns | Avg Out / Reas |
|---|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| `nemochonk-gsq-rco-iq3_s_256k` | 256K | `high` | 3/3 | **99.4%** | **100.0%** (52.0/52, n=3) | **100.0%** (56.0/56, n=3) | **98.3%** (59.0/60, n=3) | 67% | 0 | 41.4m | 132.9 | 174k / 111k |
| `Muse-Glimmer-1.5-30B-GSQ-RCO-GGUF-IQ3_S_256k` | 256K | `xhigh` | 3/3 | **98.3%** | **99.4%** (51.7/52, n=3) | **97.6%** (54.7/56, n=3) | **97.8%** (58.7/60, n=3) | 100% | 0 | 17.2m | 52.3 | 71k / ~33k |
| `qwen3.8-flash-next-iq3_s_256k` | 256K | `high` | 3/3 | **96.1%** | **100.0%** (52.0/52, n=1) | **98.2%** (55.0/56, n=1) | **90.0%** (54.0/60, n=1) | 67% | 0 | 66.1m | 106.0 | 154k / 74k |
| `qwen4-35b-a3b-ud-q4_k_xl_256k` | 256K | `high` | 3/3 | **94.7%** | **100.0%** (52.0/52, n=1) | **91.7%** (51.3/56, n=3) | **92.5%** (55.5/60, n=2) | 83% | 0 | 47.2m | 102.2 | 321k / 222k |
| `Muse-Glimmer-1.5-30B-GSQ-RCO-GGUF-IQ3_S_256k` | 256K | `high` | 3/3 | **94.6%** | **97.4%** (50.7/52, n=3) | **93.5%** (52.3/56, n=3) | **92.8%** (55.7/60, n=3) | 100% | 0 | 12.6m | 34.8 | 55k / ~23k |
| `Muse-Glimmer-1.5-30B-GSQ-RCO-GGUF-IQ3_S_256k` | 256K | `medium` | 3/3 | **90.5%** | **96.2%** (50.0/52, n=3) | **90.5%** (50.7/56, n=3) | **85.0%** (51.0/60, n=3) | 100% | 0 | 6.5m | 27.1 | 31k / ~9k |

## `forgebuild_rescue` Category Breakdown (52 tests)

| Model | Tier | n | Overall | Tier1: Core & Compat | Tier2: Concurrency & Resilience | Tier3: Differential Oracle | Tier4: Scale & Features |
|---|---|---:|---:|---:|---:|---:|---:|
| `Muse-Glimmer-1.5-30B-GSQ-RCO-GGUF-IQ3_S_256k` | `medium` | 3 | **50.0/52 (96.2%)** | 100% | 100% | 100% | 89% |
| `Muse-Glimmer-1.5-30B-GSQ-RCO-GGUF-IQ3_S_256k` | `high` | 3 | **50.7/52 (97.4%)** | 100% | 100% | 100% | 93% |
| `Muse-Glimmer-1.5-30B-GSQ-RCO-GGUF-IQ3_S_256k` | `xhigh` | 3 | **51.7/52 (99.4%)** | 100% | 100% | 100% | 98% |
| `nemochonk-gsq-rco-iq3_s_256k` | `high` | 3 | **52.0/52 (100.0%)** | 100% | 100% | 100% | 100% |
| `qwen3.8-flash-next-iq3_s_256k` | `high` | 1 | **52.0/52 (100.0%)** | 100% | 100% | 100% | 100% |
| `qwen4-35b-a3b-ud-q4_k_xl_256k` | `high` | 1 | **52.0/52 (100.0%)** | 100% | 100% | 100% | 100% |

## `ivm_engine` Category Breakdown (56 tests)

| Model | Tier | n | Overall | Tier1: Core | Tier2: Adversarial | Tier3: Differential Fuzz | Tier4: Scale Cliffs |
|---|---|---:|---:|---:|---:|---:|---:|
| `Muse-Glimmer-1.5-30B-GSQ-RCO-GGUF-IQ3_S_256k` | `medium` | 3 | **50.7/56 (90.5%)** | 92% | 98% | 79% | 91% |
| `Muse-Glimmer-1.5-30B-GSQ-RCO-GGUF-IQ3_S_256k` | `high` | 3 | **52.3/56 (93.5%)** | 95% | 98% | 81% | 100% |
| `Muse-Glimmer-1.5-30B-GSQ-RCO-GGUF-IQ3_S_256k` | `xhigh` | 3 | **54.7/56 (97.6%)** | 100% | 100% | 93% | 97% |
| `nemochonk-gsq-rco-iq3_s_256k` | `high` | 3 | **56.0/56 (100.0%)** | 100% | 100% | 100% | 100% |
| `qwen3.8-flash-next-iq3_s_256k` | `high` | 1 | **55.0/56 (98.2%)** | 100% | 100% | 100% | 91% |
| `qwen4-35b-a3b-ud-q4_k_xl_256k` | `high` | 3 | **51.3/56 (91.7%)** | 100% | 93% | 88% | 85% |

## `raft_sim` Category Breakdown (60 tests)

| Model | Tier | n | Overall | Tier1: Core Consensus & KV | Tier2: Adversarial Protocol | Tier3: Chaos Linearizability | Tier4: Scale & Stress |
|---|---|---:|---:|---:|---:|---:|---:|
| `Muse-Glimmer-1.5-30B-GSQ-RCO-GGUF-IQ3_S_256k` | `medium` | 3 | **51.0/60 (85.0%)** | 93% | 89% | 83% | 73% |
| `Muse-Glimmer-1.5-30B-GSQ-RCO-GGUF-IQ3_S_256k` | `high` | 3 | **55.7/60 (92.8%)** | 93% | 95% | 91% | 91% |
| `Muse-Glimmer-1.5-30B-GSQ-RCO-GGUF-IQ3_S_256k` | `xhigh` | 3 | **58.7/60 (97.8%)** | 100% | 100% | 94% | 97% |
| `nemochonk-gsq-rco-iq3_s_256k` | `high` | 3 | **59.0/60 (98.3%)** | 100% | 98% | 100% | 94% |
| `qwen3.8-flash-next-iq3_s_256k` | `high` | 1 | **54.0/60 (90.0%)** | 100% | 77% | 100% | 91% |
| `qwen4-35b-a3b-ud-q4_k_xl_256k` | `high` | 2 | **55.5/60 (92.5%)** | 94% | 91% | 97% | 86% |
