#!/usr/bin/env python3
"""Reusable Markdown + self-contained HTML benchmark report builder.

Works on any benchmark's runs directory containing `results_<prefix>.json` files,
and optionally merges `judge_scores.json` (LLM-as-judge rubric scores) if present.

Usage:
    python harness/build_report.py --runs-dir benchmarks/pulsequeue_rescue/runs --title "PulseQueue Rescue Benchmark"
"""

from __future__ import annotations

import argparse
import html
import json
import sys
from collections import defaultdict
from pathlib import Path
from typing import Any

# Allow importing shared reasoning telemetry helper from sibling run_benchmark.py
sys.path.insert(0, str(Path(__file__).resolve().parent))
from run_benchmark import extract_assistant_reasoning_tokens  # noqa: E402

CAPS = {"low": 2048, "medium": 8192, "high": 16384, "xhigh": 32768, "max": 10**9}
CAP_LABELS = {"low": "2K", "medium": "8K", "high": "16K", "xhigh": "32K", "max": "∞ (-1)"}
TIER_ORDER = ["low", "medium", "high", "xhigh", "max"]


def format_ctx_label(n_ctx: int | None) -> str:
    if not n_ctx or n_ctx <= 0:
        return "—"
    if n_ctx >= 1024:
        if n_ctx % 1024 == 0:
            return f"{n_ctx // 1024}K"
        if n_ctx % 1000 == 0:
            return f"{n_ctx // 1000}K"
        return f"{round(n_ctx / 1024)}K"
    return str(n_ctx)


def load_runs(runs_dir: Path) -> tuple[list[dict[str, Any]], dict[str, dict[str, Any]]]:
    judge_path = runs_dir / "judge_scores.json"
    judge_map: dict[str, Any] = {}
    if judge_path.is_file():
        judge_map = json.loads(judge_path.read_text(encoding="utf-8"))

    rows: list[dict[str, Any]] = []
    props_by_prefix: dict[str, dict[str, Any]] = {}

    for jf in sorted(runs_dir.glob("results_*.json")):
        data = json.loads(jf.read_text(encoding="utf-8"))
        prefix = data.get("prefix") or jf.stem.replace("results_", "", 1)
        sprops = data.get("strata_props") or {}
        props_by_prefix[prefix] = sprops
        n_ctx = data.get("n_ctx") or (sprops.get("default_generation_settings") or {}).get("n_ctx")
        ctx_label = data.get("ctx_label") or format_ctx_label(n_ctx)
        model_alias = data.get("model_alias") or sprops.get("model_alias") or prefix

        run_items = list((data.get("runs") or {}).values())
        run_items.sort(
            key=lambda r: (
                TIER_ORDER.index(r.get("thinking_level", "medium"))
                if r.get("thinking_level") in TIER_ORDER
                else 99,
                int(r.get("run_idx", 0)),
            )
        )
        for r in run_items:
            tag = r["tag"]
            tier = r["thinking_level"]
            m = r.get("metrics") or {}
            g = r.get("grade") or {}
            total = int(g.get("total", 0) or 0)
            load_err = g.get("load_error")

            # Parse .jsonl for compactions / cap hits / T1 reasoning / auto-detected reasoning tokens
            comp = int(m.get("compactions", 0) or 0)
            reas_total = int(m.get("reasoning_tokens", 0) or 0)
            reas_source = str(
                m.get("reasoning_tokens_source")
                or ("provider" if reas_total > 0 else "none")
            )
            t1_reas = int(m.get("t1_reasoning_tokens", 0) or 0)
            max_reas = int(m.get("max_turn_reasoning_tokens", 0) or 0)
            peak_ctx = int(m.get("peak_context_tokens", 0) or 0)
            cap_hits = 0
            cap_uncapped = False

            # Portable lookup: prefer runs_dir / tag first so moving the repo never breaks reports
            sess_file = m.get("session_file")
            jpath: Path | None = None
            if sess_file:
                rel_jpath = runs_dir / tag / sess_file
                abs_jpath = Path(r.get("run_dir", "")) / sess_file
                jpath = rel_jpath if rel_jpath.is_file() else (abs_jpath if abs_jpath.is_file() else None)
            if jpath and jpath.is_file():
                recs = []
                for l in jpath.read_text(encoding="utf-8", errors="replace").splitlines():
                    l = l.strip()
                    if not l:
                        continue
                    try:
                        recs.append(json.loads(l))
                    except json.JSONDecodeError:
                        continue
                comp = sum(1 for rec in recs if rec.get("type") == "compaction")
                amsgs = [
                    rec["message"]
                    for rec in recs
                    if rec.get("type") == "message" and rec["message"].get("role") == "assistant"
                ]
                reas_l, reas_source, _ = extract_assistant_reasoning_tokens(amsgs)
                ctx_l = [
                    ((am.get("usage") or {}).get("input", 0) + (am.get("usage") or {}).get("cacheRead", 0))
                    for am in amsgs
                ]
                if reas_l:
                    reas_total = sum(reas_l)
                    t1_reas = reas_l[0]
                    max_reas = max(reas_l)
                    cap = CAPS.get(tier, 10**9)
                    if cap < 10**8:
                        over_thresh = (cap * 1.25) if reas_source == "estimated" else (cap + 256)
                        if max_reas > over_thresh:
                            cap_uncapped = True
                            cap_hits = 0
                        else:
                            cap_hits = sum(1 for x in reas_l if x >= cap - 50)
                if ctx_l:
                    peak_ctx = max(ctx_l)

            if load_err:
                real_pass, raw_pass, win32_td = 0, 0, 0
                real_fails = [("LOAD_ERR", str(load_err)[:100])]
            else:
                fs = g.get("failures") or []
                win32_td = sum(1 for f in fs if "WinError 32" in (f.get("traceback") or ""))
                real_fail_set = sorted(
                    set(
                        (f.get("category", "General"), f.get("test", "unknown"))
                        for f in fs
                        if "WinError 32" not in (f.get("traceback") or "")
                    )
                )
                real_pass = max(0, total - len(real_fail_set))
                raw_pass = int(g.get("passed", 0) or 0)
                real_fails = real_fail_set

            dur_s = (m.get("sum_llm_duration_ms", 0) or 0) / 1000.0
            out_tok = int(m.get("output_tokens", 0) or 0)
            eff_tps = (out_tok / dur_s) if dur_s > 0 else 0.0

            status = "OK"
            if r.get("stalled"):
                status = "STALLED"
            elif load_err:
                status = "EMPTY-STOP" if m.get("assistant_turns", 0) <= 1 else "LOAD-ERR"
            elif r.get("aborted_reason"):
                status = "ABORTED"
            elif r.get("timed_out"):
                status = "timeout"
            elif r.get("hit_max_turns"):
                status = "max-turns"

            jscore = judge_map.get(tag)
            rows.append(
                {
                    "prefix": prefix,
                    "model_alias": model_alias,
                    "n_ctx": n_ctx,
                    "ctx_label": ctx_label,
                    "tier": tier,
                    "run": int(r.get("run_idx", 0)),
                    "tag": tag,
                    "total": total,
                    "real": real_pass,
                    "raw": raw_pass,
                    "win32_td": win32_td,
                    "wall_m": float(r.get("wall_sec", 0.0) or 0.0) / 60.0,
                    "turns": int(m.get("assistant_turns", 0) or 0),
                    "out": out_tok,
                    "reas": reas_total,
                    "reas_source": reas_source,
                    "t1_reas": t1_reas,
                    "max_reas": max_reas,
                    "peak_ctx": peak_ctx,
                    "compact": comp,
                    "cap_hits": cap_hits,
                    "cap_uncapped": cap_uncapped,
                    "ram_kills": len(r.get("ram_watchdog_kills") or []),
                    "eff_tps": eff_tps,
                    "status": status,
                    "real_fails": real_fails,
                    "categories": g.get("categories") or {},
                    "judge": jscore,
                }
            )
    return rows, props_by_prefix


def build_reports(runs_dir: Path, title: str) -> None:
    rows, props_by_prefix = load_runs(runs_dir)
    if not rows:
        print(f"No runs found in {runs_dir}")
        return

    max_total = max((r["total"] for r in rows if r["total"] > 0), default=0)
    has_judge = any(r["judge"] is not None for r in rows)
    has_estimated_reas = any(r.get("reas_source") == "estimated" and r["reas"] > 0 for r in rows)

    by_tier_map: dict[tuple[str, str], list[dict[str, Any]]] = defaultdict(list)
    for r in rows:
        by_tier_map[(r["prefix"], r["tier"])].append(r)

    prefixes = list(dict.fromkeys(r["prefix"] for r in rows))
    tiers_summary: list[dict[str, Any]] = []
    for prefix in prefixes:
        for tier in TIER_ORDER:
            grp = by_tier_map.get((prefix, tier))
            if not grp:
                continue
            n = len(grp)
            jvals = [x["judge"]["total"] for x in grp if isinstance(x["judge"], dict) and "total" in x["judge"]]
            grp_est = any(x.get("reas_source") == "estimated" and x["reas"] > 0 for x in grp)
            grp_uncapped = any(x.get("cap_uncapped") for x in grp)
            tiers_summary.append(
                {
                    "prefix": prefix,
                    "model_alias": grp[0].get("model_alias", prefix),
                    "ctx_label": grp[0].get("ctx_label", "—"),
                    "tier": tier,
                    "cap": "uncapped" if grp_uncapped else CAP_LABELS.get(tier, "?"),
                    "n": n,
                    "scores": [x["real"] for x in grp],
                    "mean_real": sum(x["real"] for x in grp) / n,
                    "perfect": sum(1 for x in grp if x["total"] > 0 and x["real"] == x["total"]),
                    "wall_m": sum(x["wall_m"] for x in grp) / n,
                    "turns": sum(x["turns"] for x in grp) / n,
                    "out_k": sum(x["out"] for x in grp) / n / 1000.0,
                    "reas_k": sum(x["reas"] for x in grp) / n / 1000.0,
                    "reas_est": grp_est,
                    "ctx_k": sum(x["peak_ctx"] for x in grp) / n / 1000.0,
                    "comp": sum(1 for x in grp if x["compact"] > 0),
                    "tps": sum(x["eff_tps"] for x in grp) / n,
                    "judge_mean": (sum(jvals) / len(jvals)) if jvals else None,
                }
            )

    # Markdown report
    md_lines = [
        f"# {title} ({len(rows)} Runs)",
        "",
    ]
    if has_estimated_reas:
        md_lines += [
            "> *Note: Reasoning token values prefixed with `~` are auto-estimated from JSONL thinking content blocks proportionally against exact output tokens (used when an inference backend such as `llama-server` omits `usage.reasoning`).*",
            "",
        ]
    md_lines += [
        "## Tier Summary",
        "",
        "| Model | Ctx | Tier | Cap | n | Real Scores | Mean | Perfect | Avg Wall | Avg Turns | Out / Reas | Peak Ctx | Compact | tok/s |"
        + (" Judge (/25) |" if has_judge else ""),
        "|---|---:|---|---:|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|"
        + ("---:|" if has_judge else ""),
    ]
    for t in tiers_summary:
        sc = ", ".join(str(s) for s in t["scores"])
        rp = "~" if t["reas_est"] else ""
        line = (
            f"| `{t['prefix']}` | {t['ctx_label']} | `{t['tier']}` | {t['cap']} | {t['n']} | {sc} | "
            f"**{t['mean_real']:.2f}/{max_total}** | {t['perfect']}/{t['n']} | {t['wall_m']:.1f}m | "
            f"{t['turns']:.1f} | {t['out_k']:.0f}k / {rp}{t['reas_k']:.0f}k | {t['ctx_k']:.0f}k | "
            f"{t['comp']}/{t['n']} | {t['tps']:.1f} |"
        )
        if has_judge:
            jm = f"{t['judge_mean']:.1f}/25" if t["judge_mean"] is not None else "—"
            line += f" {jm} |"
        md_lines.append(line)

    md_lines += [
        "",
        "## All Runs",
        "",
        "| Run | Real | Raw | Wall | Turns | Out / Reas | Peak Ctx | Comp | Caps | tok/s | Status |"
        + (" Judge |" if has_judge else ""),
        "|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---|"
        + ("---:|" if has_judge else ""),
    ]
    for r in rows:
        rp = "~" if (r.get("reas_source") == "estimated" and r["reas"] > 0) else ""
        caps_disp = "—" if r.get("cap_uncapped") else str(r["cap_hits"])
        line = (
            f"| `{r['tag']}` | **{r['real']}/{r['total'] or max_total}** | {r['raw']} | {r['wall_m']:.1f}m | "
            f"{r['turns']} | {r['out']//1000}k / {rp}{r['reas']//1000}k | {r['peak_ctx']//1000}k | "
            f"{r['compact']} | {caps_disp} | {r['eff_tps']:.1f} | {r['status']} |"
        )
        if has_judge:
            jv = f"{r['judge']['total']}/25" if isinstance(r["judge"], dict) and "total" in r["judge"] else "—"
            line += f" {jv} |"
        md_lines.append(line)

    (runs_dir / "BENCHMARK_REPORT.md").write_text("\n".join(md_lines) + "\n", encoding="utf-8")

    # Self-contained HTML report
    palette = ["#58a6ff", "#d29922", "#3fb950", "#a371f7", "#f778ba"]
    color_map = {p: palette[i % len(palette)] for i, p in enumerate(prefixes)}

    bars_html = []
    for t in tiers_summary:
        pct = (t["mean_real"] / max_total * 100.0) if max_total else 0.0
        col = color_map[t["prefix"]]
        bars_html.append(
            f'<div class="bar-row"><div><strong>{html.escape(t["prefix"])}</strong> {html.escape(t["tier"])} '
            f'<span class="muted">(n={t["n"]})</span></div>'
            f'<div class="bar-track"><div class="bar-fill" style="width:{pct:.1f}%;background:{col}"></div></div>'
            f'<div class="num"><strong>{t["mean_real"]:.2f}</strong>/{max_total}</div></div>'
        )

    tier_trs = []
    for t in tiers_summary:
        jtd = f'<td class="num">{t["judge_mean"]:.1f}/25</td>' if (has_judge and t["judge_mean"] is not None) else ('<td class="num muted">—</td>' if has_judge else "")
        rp = "~" if t["reas_est"] else ""
        tier_trs.append(
            f'<tr><td><span class="pill" style="border-color:{color_map[t["prefix"]]};color:{color_map[t["prefix"]]}">{html.escape(t["prefix"])}</span></td>'
            f'<td class="num muted">{html.escape(t["ctx_label"])}</td>'
            f'<td><strong>{html.escape(t["tier"])}</strong></td><td class="num muted">{html.escape(t["cap"])}</td><td class="num">{t["n"]}</td>'
            f'<td>{", ".join(str(s) for s in t["scores"])}</td><td class="num"><strong>{t["mean_real"]:.2f}</strong></td>'
            f'<td class="num">{t["perfect"]}/{t["n"]}</td><td class="num">{t["wall_m"]:.1f}m</td><td class="num">{t["turns"]:.1f}</td>'
            f'<td class="num">{t["out_k"]:.0f}k / {rp}{t["reas_k"]:.0f}k</td><td class="num">{t["ctx_k"]:.0f}k</td>'
            f'<td class="num">{t["comp"]}/{t["n"]}</td><td class="num">{t["tps"]:.1f}</td>{jtd}</tr>'
        )

    run_trs = []
    for r in rows:
        tip = "; ".join(f"{c}::{t}" for c, t in r["real_fails"]) if r["real_fails"] else "All tests passed!"
        rp = "~" if (r.get("reas_source") == "estimated" and r["reas"] > 0) else ""
        caps_disp = "—" if r.get("cap_uncapped") else str(r["cap_hits"])
        jtd = ""
        if has_judge:
            if isinstance(r["judge"], dict) and "total" in r["judge"]:
                jtd = f'<td class="num"><strong>{r["judge"]["total"]}/25</strong></td>'
            else:
                jtd = '<td class="num muted">—</td>'
        run_trs.append(
            f'<tr data-model="{html.escape(r["prefix"])}" title="{html.escape(tip)}">'
            f'<td><strong>{html.escape(r["tag"])}</strong></td>'
            f'<td class="num"><strong>{r["real"]}/{r["total"] or max_total}</strong></td>'
            f'<td class="num muted">{r["raw"]}</td><td class="num">{r["wall_m"]:.1f}m</td>'
            f'<td class="num">{r["turns"]}</td><td class="num">{r["out"]//1000}k / {rp}{r["reas"]//1000}k</td>'
            f'<td class="num">{rp}{r["t1_reas"]:,}</td><td class="num">{rp}{r["max_reas"]:,}</td>'
            f'<td class="num">{r["peak_ctx"]//1000}k</td><td class="num">{r["compact"]}</td>'
            f'<td class="num">{caps_disp}</td><td class="num">{r["eff_tps"]:.1f}</td>'
            f'<td>{html.escape(r["status"])}</td>{jtd}</tr>'
        )

    filter_btns = ['<button class="fbtn active" onclick="filterM(\'ALL\', this)">All</button>'] + [
        f'<button class="fbtn" onclick="filterM(\'{html.escape(p)}\', this)">{html.escape(p)}</button>'
        for p in prefixes
    ]
    est_note_html = (
        '<p class="muted" style="font-size:0.84rem;margin-top:4px">'
        '<code>~</code> Reasoning tokens auto-estimated from JSONL thinking blocks proportionally against exact output tokens '
        '(backend omitted <code>usage.reasoning</code>).</p>'
        if has_estimated_reas
        else ""
    )

    html_doc = f"""<!DOCTYPE html>
<html lang="en"><head><meta charset="UTF-8"><title>{html.escape(title)}</title>
<style>
  body {{ margin:0; padding:28px 22px 60px; background:#0d1117; color:#e6edf3; font-family:-apple-system,BlinkMacSystemFont,"Segoe UI",Roboto,sans-serif; line-height:1.5; }}
  .wrap {{ max-width:1540px; margin:0 auto; }}
  h1 {{ margin:0 0 6px; }} h2 {{ margin:30px 0 12px; border-bottom:1px solid #30363d; padding-bottom:6px; }}
  .muted {{ color:#8b949e; }} .panel {{ background:#161b22; border:1px solid #30363d; border-radius:12px; padding:18px; margin-bottom:20px; overflow-x:auto; }}
  .bar-row {{ display:grid; grid-template-columns:minmax(260px, 380px) 1fr 90px; gap:12px; align-items:center; margin:8px 0; font-size:0.9rem; }}
  .bar-track {{ background:#1f2631; border:1px solid #30363d; height:14px; border-radius:999px; overflow:hidden; }}
  .bar-fill {{ height:100%; border-radius:999px; }}
  table {{ width:100%; border-collapse:collapse; font-size:0.86rem; font-variant-numeric:tabular-nums; }}
  th, td {{ padding:8px 9px; border-bottom:1px solid #30363d; text-align:left; white-space:nowrap; }}
  th {{ background:#1f2631; color:#8b949e; font-size:0.76rem; text-transform:uppercase; }}
  .num {{ text-align:right; }} .pill {{ padding:2px 8px; border-radius:999px; border:1px solid; font-size:0.75rem; font-weight:600; }}
  .fbtn {{ background:#1f2631; color:#e6edf3; border:1px solid #30363d; padding:5px 11px; border-radius:8px; cursor:pointer; margin-right:6px; font-weight:600; }}
  .fbtn.active {{ border-color:#58a6ff; background:rgba(88,166,255,0.16); }}
</style></head><body><div class="wrap">
<h1>{html.escape(title)}</h1>
<p class="muted">{len(rows)} total runs &bull; Objective test total: {max_total}</p>
{est_note_html}
<div class="panel"><h3>Mean Score by Model &amp; Tier</h3>{"".join(bars_html)}</div>
<h2>Tier Comparison</h2>
<div class="panel"><table><thead><tr>
  <th>Model</th><th class="num">Ctx</th><th>Tier</th><th class="num">Cap</th><th class="num">n</th><th>Scores</th><th class="num">Mean</th>
  <th class="num">Perfect</th><th class="num">Wall</th><th class="num">Turns</th><th class="num">Out/Reas</th>
  <th class="num">Peak Ctx</th><th class="num">Comp</th><th class="num">tok/s</th>{"<th class='num'>Judge</th>" if has_judge else ""}
</tr></thead><tbody>{"".join(tier_trs)}</tbody></table></div>
<h2>All Runs <span class="muted" style="font-size:0.8rem">(hover row for failures)</span></h2>
<div class="panel"><div style="margin-bottom:12px">{"".join(filter_btns)}</div>
<table id="rt"><thead><tr>
  <th>Run</th><th class="num">Real</th><th class="num">Raw</th><th class="num">Wall</th><th class="num">Turns</th>
  <th class="num">Out/Reas</th><th class="num">T1 Reas</th><th class="num">Max Reas</th><th class="num">Peak Ctx</th>
  <th class="num">Comp</th><th class="num">Caps</th><th class="num">tok/s</th><th>Status</th>{"<th class='num'>Judge</th>" if has_judge else ""}
</tr></thead><tbody>{"".join(run_trs)}</tbody></table></div>
</div><script>
function filterM(m,b){{document.querySelectorAll('.fbtn').forEach(x=>x.classList.remove('active'));b.classList.add('active');
document.querySelectorAll('#rt tbody tr').forEach(tr=>{{tr.style.display=(m==='ALL'||tr.dataset.model===m)?'':'none';}});}}
</script></body></html>"""

    (runs_dir / "BENCHMARK_REPORT.html").write_text(html_doc, encoding="utf-8")
    print(f"Generated BENCHMARK_REPORT.md and BENCHMARK_REPORT.html in {runs_dir} ({len(rows)} runs)")


def main() -> int:
    parser = argparse.ArgumentParser(description="Build MD + HTML benchmark reports.")
    parser.add_argument("--runs-dir", required=True)
    parser.add_argument("--title", default="LLM Benchmark Report")
    args = parser.parse_args()
    build_reports(Path(args.runs_dir).resolve(), args.title)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
