# Deterministic Raft Sim Benchmark (v2) (15 Runs)

> *Note: Reasoning token values prefixed with `~` are auto-estimated from JSONL thinking content blocks proportionally against exact output tokens (used when an inference backend such as `llama-server` omits `usage.reasoning`).*

## Tier Summary

| Model | Ctx | Tier | Cap | n | Real Scores | Mean | Perfect | Avg Wall | Avg Turns | Out / Reas | Peak Ctx | Compact | tok/s |
|---|---:|---|---:|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|
| `Muse-Glimmer-1.5-30B-GSQ-RCO-GGUF-IQ3_S_256k` | 256K | `medium` | 8K | 3 | 52, 50, 51 | **51.00/60** | 0/3 | 6.7m | 36.3 | 29k / ~10k | 61k | 0/3 | 73.9 |
| `Muse-Glimmer-1.5-30B-GSQ-RCO-GGUF-IQ3_S_256k` | 256K | `high` | 16K | 3 | 54, 54, 59 | **55.67/60** | 0/3 | 11.8m | 34.7 | 50k / ~24k | 75k | 0/3 | 71.9 |
| `Muse-Glimmer-1.5-30B-GSQ-RCO-GGUF-IQ3_S_256k` | 256K | `xhigh` | 32K | 3 | 57, 59, 60 | **58.67/60** | 1/3 | 17.1m | 57.3 | 68k / ~36k | 111k | 0/3 | 66.9 |
| `nemochonk-gsq-rco-iq3_s_256k` | 256K | `high` | 16K | 3 | 59, 59, 59 | **59.00/60** | 0/3 | 45.2m | 152.7 | 190k / 124k | 244k | 2/3 | 71.5 |
| `qwen3.8-flash-next-iq3_s_256k` | 256K | `high` | 16K | 1 | 54 | **54.00/60** | 0/1 | 90.0m | 116.0 | 206k / 117k | 245k | 1/1 | 39.8 |
| `qwen4-35b-a3b-ud-q4_k_xl_256k` | 256K | `high` | 16K | 2 | 58, 53 | **55.50/60** | 0/2 | 65.8m | 93.0 | 501k / 432k | 244k | 2/2 | 125.0 |

## All Runs

| Run | Real | Raw | Wall | Turns | Out / Reas | Peak Ctx | Comp | Caps | tok/s | Status |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---|
| `Muse-Glimmer-1.5-30B-GSQ-RCO-GGUF-IQ3_S_256k-medium/run-1` | **52/60** | 52 | 7.1m | 43 | 31k / ~11k | 65k | 0 | 0 | 74.6 | OK |
| `Muse-Glimmer-1.5-30B-GSQ-RCO-GGUF-IQ3_S_256k-medium/run-2` | **50/60** | 50 | 7.1m | 31 | 30k / ~10k | 55k | 0 | 0 | 72.5 | OK |
| `Muse-Glimmer-1.5-30B-GSQ-RCO-GGUF-IQ3_S_256k-medium/run-3` | **51/60** | 51 | 5.9m | 35 | 26k / ~8k | 62k | 0 | 0 | 74.5 | OK |
| `Muse-Glimmer-1.5-30B-GSQ-RCO-GGUF-IQ3_S_256k-high/run-1` | **54/60** | 54 | 10.5m | 35 | 45k / ~20k | 70k | 0 | 0 | 73.4 | OK |
| `Muse-Glimmer-1.5-30B-GSQ-RCO-GGUF-IQ3_S_256k-high/run-2` | **54/60** | 54 | 14.1m | 45 | 58k / ~29k | 86k | 0 | 1 | 69.7 | OK |
| `Muse-Glimmer-1.5-30B-GSQ-RCO-GGUF-IQ3_S_256k-high/run-3` | **59/60** | 59 | 10.7m | 24 | 45k / ~21k | 66k | 0 | 1 | 72.6 | OK |
| `Muse-Glimmer-1.5-30B-GSQ-RCO-GGUF-IQ3_S_256k-xhigh/run-1` | **57/60** | 57 | 16.8m | 60 | 68k / ~35k | 106k | 0 | 0 | 68.8 | OK |
| `Muse-Glimmer-1.5-30B-GSQ-RCO-GGUF-IQ3_S_256k-xhigh/run-2` | **59/60** | 59 | 18.7m | 77 | 73k / ~37k | 139k | 0 | 0 | 66.5 | OK |
| `Muse-Glimmer-1.5-30B-GSQ-RCO-GGUF-IQ3_S_256k-xhigh/run-3` | **60/60** | 60 | 16.0m | 35 | 62k / ~34k | 86k | 0 | 0 | 65.4 | OK |
| `nemochonk-gsq-rco-iq3_s_256k-high/run-1` | **59/60** | 59 | 42.6m | 136 | 182k / 114k | 240k | 0 | 2 | 71.9 | OK |
| `nemochonk-gsq-rco-iq3_s_256k-high/run-2` | **59/60** | 59 | 51.3m | 161 | 213k / 141k | 245k | 1 | 1 | 71.6 | max-turns |
| `nemochonk-gsq-rco-iq3_s_256k-high/run-3` | **59/60** | 59 | 41.8m | 161 | 172k / 115k | 245k | 1 | 1 | 71.0 | max-turns |
| `qwen3.8-flash-next-iq3_s_256k-high/run-1` | **54/60** | 54 | 90.0m | 116 | 205k / 116k | 244k | 1 | 1 | 39.8 | timeout |
| `qwen4-35b-a3b-ud-q4_k_xl_256k-high/run-1` | **58/60** | 58 | 41.7m | 102 | 263k / 177k | 243k | 1 | 2 | 109.9 | OK |
| `qwen4-35b-a3b-ud-q4_k_xl_256k-high/run-2` | **53/60** | 53 | 90.0m | 84 | 737k / 686k | 244k | 3 | 32 | 140.2 | timeout |
