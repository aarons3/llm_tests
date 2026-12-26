# IVM Engine Benchmark (v2) (16 Runs)

> *Note: Reasoning token values prefixed with `~` are auto-estimated from JSONL thinking content blocks proportionally against exact output tokens (used when an inference backend such as `llama-server` omits `usage.reasoning`).*

## Tier Summary

| Model | Ctx | Tier | Cap | n | Real Scores | Mean | Perfect | Avg Wall | Avg Turns | Out / Reas | Peak Ctx | Compact | tok/s |
|---|---:|---|---:|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|
| `Muse-Glimmer-1.5-30B-GSQ-RCO-GGUF-IQ3_S_256k` | 256K | `medium` | 8K | 3 | 56, 50, 46 | **50.67/56** | 1/3 | 7.1m | 23.3 | 35k / ~10k | 48k | 0/3 | 88.9 |
| `Muse-Glimmer-1.5-30B-GSQ-RCO-GGUF-IQ3_S_256k` | 256K | `high` | 16K | 3 | 55, 50, 52 | **52.33/56** | 0/3 | 13.2m | 39.3 | 61k / ~24k | 78k | 0/3 | 81.9 |
| `Muse-Glimmer-1.5-30B-GSQ-RCO-GGUF-IQ3_S_256k` | 256K | `xhigh` | 32K | 3 | 53, 56, 55 | **54.67/56** | 1/3 | 19.4m | 50.7 | 79k / ~39k | 97k | 0/3 | 73.6 |
| `nemochonk-gsq-rco-iq3_s_256k` | 256K | `high` | 16K | 3 | 56, 56, 56 | **56.00/56** | 3/3 | 39.7m | 106.7 | 166k / 101k | 194k | 0/3 | 73.0 |
| `qwen3.8-flash-next-iq3_s_256k` | 256K | `high` | 16K | 1 | 55 | **55.00/56** | 0/1 | 58.0m | 98.0 | 144k / 58k | 174k | 0/1 | 42.5 |
| `qwen4-35b-a3b-ud-q4_k_xl_256k` | 256K | `high` | 16K | 3 | 50, 56, 48 | **51.33/56** | 1/3 | 49.2m | 95.7 | 291k / 154k | 242k | 3/3 | 116.1 |

## All Runs

| Run | Real | Raw | Wall | Turns | Out / Reas | Peak Ctx | Comp | Caps | tok/s | Status |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---|
| `Muse-Glimmer-1.5-30B-GSQ-RCO-GGUF-IQ3_S_256k-medium/run-1` | **56/56** | 56 | 6.8m | 20 | 34k / ~10k | 45k | 0 | 1 | 87.2 | OK |
| `Muse-Glimmer-1.5-30B-GSQ-RCO-GGUF-IQ3_S_256k-medium/run-2` | **50/56** | 50 | 6.2m | 28 | 32k / ~8k | 44k | 0 | 0 | 88.6 | OK |
| `Muse-Glimmer-1.5-30B-GSQ-RCO-GGUF-IQ3_S_256k-medium/run-3` | **46/56** | 46 | 8.4m | 22 | 39k / ~10k | 53k | 0 | 0 | 91.0 | OK |
| `Muse-Glimmer-1.5-30B-GSQ-RCO-GGUF-IQ3_S_256k-high/run-1` | **55/56** | 55 | 13.4m | 39 | 60k / ~22k | 77k | 0 | 1 | 83.8 | OK |
| `Muse-Glimmer-1.5-30B-GSQ-RCO-GGUF-IQ3_S_256k-high/run-2` | **50/56** | 50 | 11.7m | 44 | 57k / ~20k | 76k | 0 | 0 | 84.5 | OK |
| `Muse-Glimmer-1.5-30B-GSQ-RCO-GGUF-IQ3_S_256k-high/run-3` | **52/56** | 52 | 14.7m | 35 | 65k / ~28k | 80k | 0 | 1 | 77.5 | OK |
| `Muse-Glimmer-1.5-30B-GSQ-RCO-GGUF-IQ3_S_256k-xhigh/run-1` | **53/56** | 53 | 17.9m | 42 | 80k / ~36k | 96k | 0 | 0 | 76.3 | OK |
| `Muse-Glimmer-1.5-30B-GSQ-RCO-GGUF-IQ3_S_256k-xhigh/run-2` | **56/56** | 56 | 20.9m | 55 | 78k / ~38k | 99k | 0 | 0 | 73.4 | OK |
| `Muse-Glimmer-1.5-30B-GSQ-RCO-GGUF-IQ3_S_256k-xhigh/run-3` | **55/56** | 55 | 19.4m | 55 | 78k / ~40k | 94k | 0 | 0 | 71.2 | OK |
| `nemochonk-gsq-rco-iq3_s_256k-high/run-1` | **56/56** | 56 | 39.3m | 111 | 158k / 92k | 191k | 0 | 2 | 72.9 | OK |
| `nemochonk-gsq-rco-iq3_s_256k-high/run-2` | **56/56** | 56 | 36.4m | 95 | 154k / 89k | 180k | 0 | 2 | 73.0 | OK |
| `nemochonk-gsq-rco-iq3_s_256k-high/run-3` | **56/56** | 56 | 43.3m | 114 | 184k / 122k | 209k | 0 | 2 | 73.2 | OK |
| `qwen3.8-flash-next-iq3_s_256k-high/run-1` | **55/56** | 55 | 58.0m | 98 | 144k / 58k | 173k | 0 | 1 | 42.5 | OK |
| `qwen4-35b-a3b-ud-q4_k_xl_256k-high/run-1` | **50/56** | 50 | 52.7m | 56 | 251k / 123k | 243k | 1 | 3 | 115.6 | OK |
| `qwen4-35b-a3b-ud-q4_k_xl_256k-high/run-2` | **56/56** | 56 | 54.0m | 102 | 357k / 187k | 245k | 1 | 4 | 117.3 | OK |
| `qwen4-35b-a3b-ud-q4_k_xl_256k-high/run-3` | **48/56** | 48 | 40.7m | 129 | 263k / 149k | 235k | 1 | 2 | 115.3 | OK |
