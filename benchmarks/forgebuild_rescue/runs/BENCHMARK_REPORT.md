# ForgeBuild Rescue & Evolution Benchmark (v2) (14 Runs)

> *Note: Reasoning token values prefixed with `~` are auto-estimated from JSONL thinking content blocks proportionally against exact output tokens (used when an inference backend such as `llama-server` omits `usage.reasoning`).*

## Tier Summary

| Model | Ctx | Tier | Cap | n | Real Scores | Mean | Perfect | Avg Wall | Avg Turns | Out / Reas | Peak Ctx | Compact | tok/s | Judge (/25) |
|---|---:|---|---:|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| `Muse-Glimmer-1.5-30B-GSQ-RCO-GGUF-IQ3_S_256k` | 256K | `medium` | 8K | 3 | 50, 50, 50 | **50.00/52** | 0/3 | 5.6m | 21.7 | 28k / ~6k | 46k | 0/3 | 85.4 | 11.7/25 |
| `Muse-Glimmer-1.5-30B-GSQ-RCO-GGUF-IQ3_S_256k` | 256K | `high` | 16K | 3 | 50, 50, 52 | **50.67/52** | 1/3 | 12.7m | 30.3 | 55k / ~21k | 77k | 0/3 | 73.6 | 16.3/25 |
| `Muse-Glimmer-1.5-30B-GSQ-RCO-GGUF-IQ3_S_256k` | 256K | `xhigh` | 32K | 3 | 52, 51, 52 | **51.67/52** | 2/3 | 15.0m | 49.0 | 65k / ~24k | 91k | 0/3 | 75.4 | 19.7/25 |
| `nemochonk-gsq-rco-iq3_s_256k` | 256K | `high` | 16K | 3 | 52, 52, 52 | **52.00/52** | 3/3 | 39.3m | 139.3 | 166k / 107k | 214k | 0/3 | 72.3 | 17.7/25 |
| `qwen3.8-flash-next-iq3_s_256k` | 256K | `high` | 16K | 1 | 52 | **52.00/52** | 1/1 | 50.4m | 104.0 | 112k / 48k | 142k | 0/1 | 39.6 | 18.0/25 |
| `qwen4-35b-a3b-ud-q4_k_xl_256k` | 256K | `high` | 16K | 1 | 52 | **52.00/52** | 1/1 | 26.6m | 118.0 | 172k / 81k | 207k | 0/1 | 111.5 | 16.0/25 |

## All Runs

| Run | Real | Raw | Wall | Turns | Out / Reas | Peak Ctx | Comp | Caps | tok/s | Status | Judge |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---|---:|
| `Muse-Glimmer-1.5-30B-GSQ-RCO-GGUF-IQ3_S_256k-medium/run-1` | **50/52** | 50 | 5.2m | 17 | 25k / ~5k | 43k | 0 | 0 | 85.8 | OK | 12/25 |
| `Muse-Glimmer-1.5-30B-GSQ-RCO-GGUF-IQ3_S_256k-medium/run-2` | **50/52** | 50 | 6.0m | 27 | 29k / ~6k | 49k | 0 | 0 | 86.0 | OK | 12/25 |
| `Muse-Glimmer-1.5-30B-GSQ-RCO-GGUF-IQ3_S_256k-medium/run-3` | **50/52** | 50 | 5.7m | 21 | 27k / ~6k | 46k | 0 | 0 | 84.3 | OK | 11/25 |
| `Muse-Glimmer-1.5-30B-GSQ-RCO-GGUF-IQ3_S_256k-high/run-1` | **50/52** | 50 | 11.9m | 29 | 50k / ~19k | 70k | 0 | 0 | 73.7 | OK | 17/25 |
| `Muse-Glimmer-1.5-30B-GSQ-RCO-GGUF-IQ3_S_256k-high/run-2` | **50/52** | 50 | 14.1m | 31 | 61k / ~22k | 86k | 0 | 0 | 74.4 | OK | 17/25 |
| `Muse-Glimmer-1.5-30B-GSQ-RCO-GGUF-IQ3_S_256k-high/run-3` | **52/52** | 52 | 12.1m | 31 | 52k / ~20k | 74k | 0 | 0 | 72.7 | OK | 15/25 |
| `Muse-Glimmer-1.5-30B-GSQ-RCO-GGUF-IQ3_S_256k-xhigh/run-1` | **52/52** | 52 | 17.0m | 77 | 76k / ~27k | 110k | 0 | 0 | 76.1 | OK | 20/25 |
| `Muse-Glimmer-1.5-30B-GSQ-RCO-GGUF-IQ3_S_256k-xhigh/run-2` | **51/52** | 51 | 15.5m | 35 | 67k / ~24k | 86k | 0 | 0 | 77.2 | OK | 21/25 |
| `Muse-Glimmer-1.5-30B-GSQ-RCO-GGUF-IQ3_S_256k-xhigh/run-3` | **52/52** | 52 | 12.5m | 35 | 52k / ~20k | 75k | 0 | 0 | 72.9 | OK | 18/25 |
| `nemochonk-gsq-rco-iq3_s_256k-high/run-1` | **52/52** | 52 | 31.1m | 100 | 131k / 82k | 176k | 0 | 1 | 72.6 | OK | 18/25 |
| `nemochonk-gsq-rco-iq3_s_256k-high/run-2` | **52/52** | 52 | 42.7m | 161 | 180k / 111k | 227k | 0 | 1 | 72.2 | max-turns | 18/25 |
| `nemochonk-gsq-rco-iq3_s_256k-high/run-3` | **52/52** | 52 | 44.2m | 157 | 186k / 126k | 239k | 0 | 0 | 72.2 | OK | 17/25 |
| `qwen3.8-flash-next-iq3_s_256k-high/run-1` | **52/52** | 52 | 50.4m | 104 | 111k / 47k | 141k | 0 | 1 | 39.6 | OK | 18/25 |
| `qwen4-35b-a3b-ud-q4_k_xl_256k-high/run-1` | **52/52** | 52 | 26.6m | 118 | 171k / 81k | 207k | 0 | 1 | 111.5 | OK | 16/25 |
