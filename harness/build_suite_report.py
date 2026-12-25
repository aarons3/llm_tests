#!/usr/bin/env python3
"""Suite-wide cross-benchmark Markdown + HTML leaderboard generator.

Aggregates results across all benchmarks in `--benchmarks-dir` (e.g., ivm_engine,
raft_sim, forgebuild_rescue) into SUITE_REPORT.md and SUITE_REPORT.html.

Usage:
    python harness/build_suite_report.py --benchmarks-dir benchmarks --out-dir .
"""

from __future__ import annotations

import argparse
import html
import sys
from collections import defaultdict
from pathlib import Path
from typing import Any

# Allow importing sibling build_report.py
sys.path.insert(0, str(Path(__file__).resolve().parent))
import build_report  # noqa: E402


def discover_benchmarks(benchmarks_dir: Path) -> list[tuple[str, Path]]:
    found: list[tuple[str, Path]] = []
    for child in sorted(benchmarks_dir.iterdir()):
        if not child.is_dir():
            continue
        runs_dir = child / "runs"
        if runs_dir.is_dir() and list(runs_dir.glob("results_*.json")):
            found.append((child.name, runs_dir))
    return found


def build_suite_report(benchmarks_dir: Path, out_dir: Path, title: str) -> None:
    benches = discover_benchmarks(benchmarks_dir)
    if not benches:
        print(f"No benchmark results found under {benchmarks_dir}")
        return

    # bench_name -> (rows, max_total)
    bench_data: dict[str, tuple[list[dict[str, Any]], int]] = {}
    model_tiers: set[tuple[str, str]] = set()
    for bname, runs_dir in benches:
        rows, _ = build_report.load_runs(runs_dir)
        if not rows:
            continue
        max_total = max((r["total"] for r in rows if r["total"] > 0), default=0)
        bench_data[bname] = (rows, max_total)
        for r in rows:
            model_tiers.add((r["prefix"], r["tier"]))

    if not bench_data:
        print("No runs loaded across benchmarks.")
        return

    bench_names = list(bench_data.keys())
    tier_order = build_report.TIER_ORDER
    sorted_mt = sorted(
        model_tiers,
        key=lambda mt: (mt[0], tier_order.index(mt[1]) if mt[1] in tier_order else 99),
    )

    # Aggregate per (prefix, tier, bench)
    cell: dict[tuple[str, str, str], dict[str, Any]] = {}
    for bname, (rows, max_total) in bench_data.items():
        grouped: dict[tuple[str, str], list[dict[str, Any]]] = defaultdict(list)
        for r in rows:
            grouped[(r["prefix"], r["tier"])].append(r)
        for (prefix, tier), grp in grouped.items():
            n = len(grp)
            mean_real = sum(x["real"] for x in grp) / n
            pct = (mean_real / max_total * 100.0) if max_total else 0.0
            clean = sum(1 for x in grp if x["status"] == "OK")
            stalled = sum(1 for x in grp if x["status"] == "STALLED")
            wall_m = sum(x["wall_m"] for x in grp) / n
            turns = sum(x["turns"] for x in grp) / n
            out_k = sum(x["out"] for x in grp) / n / 1000.0
            reas_k = sum(x["reas"] for x in grp) / n / 1000.0
            reas_est = any(x.get("reas_source") == "estimated" and x["reas"] > 0 for x in grp)
            cat_pcts: dict[str, float] = {}
            cat_totals: dict[str, list[float]] = defaultdict(list)
            for x in grp:
                for cname, cst in (x.get("categories") or {}).items():
                    ctot = int(cst.get("total", 0) or 0)
                    cpas = int(cst.get("passed", 0) or 0)
                    if ctot > 0:
                        cat_totals[cname].append(cpas / ctot * 100.0)
            for cname, vals in cat_totals.items():
                cat_pcts[cname] = sum(vals) / len(vals)
            cell[(prefix, tier, bname)] = {
                "n": n,
                "ctx_label": grp[0].get("ctx_label", "—"),
                "mean": mean_real,
                "max": max_total,
                "pct": pct,
                "clean": clean,
                "stalled": stalled,
                "wall_m": wall_m,
                "turns": turns,
                "out_k": out_k,
                "reas_k": reas_k,
                "reas_est": reas_est,
                "cat_pcts": cat_pcts,
            }

    leaderboard: list[dict[str, Any]] = []
    for prefix, tier in sorted_mt:
        present = [cell[(prefix, tier, b)] for b in bench_names if (prefix, tier, b) in cell]
        if not present:
            continue
        ctx_vals = list(dict.fromkeys(c["ctx_label"] for c in present if c.get("ctx_label") and c["ctx_label"] != "—"))
        ctx_display = "/".join(ctx_vals) if ctx_vals else "—"
        comp_pct = sum(c["pct"] for c in present) / len(present)
        total_runs = sum(c["n"] for c in present)
        total_clean = sum(c["clean"] for c in present)
        total_stalled = sum(c["stalled"] for c in present)
        avg_wall = sum(c["wall_m"] for c in present) / len(present)
        avg_turns = sum(c["turns"] for c in present) / len(present)
        avg_out_k = sum(c["out_k"] for c in present) / len(present)
        avg_reas_k = sum(c["reas_k"] for c in present) / len(present)
        reas_est = any(c["reas_est"] for c in present)
        leaderboard.append(
            {
                "prefix": prefix,
                "ctx_label": ctx_display,
                "tier": tier,
                "covered": len(present),
                "total_benches": len(bench_names),
                "comp_pct": comp_pct,
                "total_runs": total_runs,
                "clean_pct": (total_clean / total_runs * 100.0) if total_runs else 0.0,
                "stalled": total_stalled,
                "avg_wall": avg_wall,
                "avg_turns": avg_turns,
                "avg_out_k": avg_out_k,
                "avg_reas_k": avg_reas_k,
                "reas_est": reas_est,
            }
        )
    leaderboard.sort(key=lambda x: (-x["covered"], -x["comp_pct"], x["avg_wall"]))
    has_estimated_reas = any(r["reas_est"] and r["avg_reas_k"] > 0 for r in leaderboard)

    # Markdown output
    md = [
        f"# {title}",
        "",
        f"Benchmarks included: {', '.join(f'`{b}` ({bench_data[b][1]} tests)' for b in bench_names)}",
        "",
    ]
    if has_estimated_reas:
        md += [
            "> *Note: Reasoning token values prefixed with `~` are auto-estimated from JSONL thinking blocks when the inference backend omits `usage.reasoning`.*",
            "",
        ]
    md += [
        "## Cross-Benchmark Leaderboard",
        "",
        "| Model | Ctx | Tier | Coverage | Composite % | "
        + " | ".join(f"`{b}`" for b in bench_names)
        + " | Clean % | Stalls | Avg Wall | Avg Turns | Avg Out / Reas |",
        "|---|---:|---|---:|---:|" + "---:|" * len(bench_names) + "---:|---:|---:|---:|---:|",
    ]
    for row in leaderboard:
        p, t = row["prefix"], row["tier"]
        bcols = []
        for b in bench_names:
            c = cell.get((p, t, b))
            if c is None:
                bcols.append("—")
            else:
                bcols.append(f"**{c['pct']:.1f}%** ({c['mean']:.1f}/{c['max']}, n={c['n']})")
        rp = "~" if row["reas_est"] else ""
        md.append(
            f"| `{p}` | {row['ctx_label']} | `{t}` | {row['covered']}/{row['total_benches']} | **{row['comp_pct']:.1f}%** | "
            + " | ".join(bcols)
            + f" | {row['clean_pct']:.0f}% | {row['stalled']} | {row['avg_wall']:.1f}m | {row['avg_turns']:.1f} | {row['avg_out_k']:.0f}k / {rp}{row['avg_reas_k']:.0f}k |"
        )

    for bname in bench_names:
        rows, max_total = bench_data[bname]
        md += [
            "",
            f"## `{bname}` Category Breakdown ({max_total} tests)",
            "",
        ]
        cats = list(dict.fromkeys(c for r in rows for c in (r.get("categories") or {}).keys()))
        if cats:
            md.append("| Model | Tier | n | Overall | " + " | ".join(cats) + " |")
            md.append("|---|---|---:|---:|" + "---:|" * len(cats))
            for p, t in sorted_mt:
                c = cell.get((p, t, bname))
                if not c:
                    continue
                cvals = [f"{c['cat_pcts'][k]:.0f}%" if k in c["cat_pcts"] else "—" for k in cats]
                md.append(
                    f"| `{p}` | `{t}` | {c['n']} | **{c['mean']:.1f}/{c['max']} ({c['pct']:.1f}%)** | "
                    + " | ".join(cvals)
                    + " |"
                )

    out_dir.mkdir(parents=True, exist_ok=True)
    (out_dir / "SUITE_REPORT.md").write_text("\n".join(md) + "\n", encoding="utf-8")

    # HTML output
    palette = ["#58a6ff", "#3fb950", "#d29922", "#a371f7", "#f778ba", "#79c0ff"]
    prefixes = list(dict.fromkeys(r["prefix"] for r in leaderboard))
    cmap = {p: palette[i % len(palette)] for i, p in enumerate(prefixes)}

    bars = []
    for r in leaderboard:
        col = cmap[r["prefix"]]
        bars.append(
            f'<div class="bar-row"><div><strong>{html.escape(r["prefix"])}</strong> {html.escape(r["tier"])} '
            f'<span class="muted">({r["covered"]}/{r["total_benches"]})</span></div>'
            f'<div class="bar-track"><div class="bar-fill" style="width:{r["comp_pct"]:.1f}%;background:{col}"></div></div>'
            f'<div class="num"><strong>{r["comp_pct"]:.1f}%</strong></div></div>'
        )

    trs = []
    for r in leaderboard:
        p, t = r["prefix"], r["tier"]
        btds = []
        for b in bench_names:
            c = cell.get((p, t, b))
            if c is None:
                btds.append('<td class="num muted">—</td>')
            else:
                btds.append(
                    f'<td class="num"><strong>{c["pct"]:.1f}%</strong> '
                    f'<span class="muted">({c["mean"]:.1f}/{c["max"]})</span></td>'
                )
        rp = "~" if r["reas_est"] else ""
        trs.append(
            f'<tr><td><span class="pill" style="border-color:{cmap[p]};color:{cmap[p]}">{html.escape(p)}</span></td>'
            f'<td class="num muted">{html.escape(r["ctx_label"])}</td>'
            f'<td><strong>{html.escape(t)}</strong></td><td class="num">{r["covered"]}/{r["total_benches"]}</td>'
            f'<td class="num"><strong>{r["comp_pct"]:.1f}%</strong></td>{"".join(btds)}'
            f'<td class="num">{r["clean_pct"]:.0f}%</td><td class="num">{r["stalled"]}</td>'
            f'<td class="num">{r["avg_wall"]:.1f}m</td><td class="num">{r["avg_turns"]:.1f}</td>'
            f'<td class="num">{r["avg_out_k"]:.0f}k / {rp}{r["avg_reas_k"]:.0f}k</td></tr>'
        )

    bths = "".join(f'<th class="num">{html.escape(b)}</th>' for b in bench_names)
    est_note_html = (
        '<p class="muted" style="font-size:0.84rem;margin-top:4px">'
        '<code>~</code> Reasoning tokens auto-estimated from JSONL thinking blocks when backend omits <code>usage.reasoning</code>.</p>'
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
  .bar-row {{ display:grid; grid-template-columns:minmax(280px, 400px) 1fr 80px; gap:12px; align-items:center; margin:8px 0; font-size:0.9rem; }}
  .bar-track {{ background:#1f2631; border:1px solid #30363d; height:14px; border-radius:999px; overflow:hidden; }}
  .bar-fill {{ height:100%; border-radius:999px; }}
  table {{ width:100%; border-collapse:collapse; font-size:0.86rem; font-variant-numeric:tabular-nums; }}
  th, td {{ padding:8px 9px; border-bottom:1px solid #30363d; text-align:left; white-space:nowrap; }}
  th {{ background:#1f2631; color:#8b949e; font-size:0.76rem; text-transform:uppercase; }}
  .num {{ text-align:right; }} .pill {{ padding:2px 8px; border-radius:999px; border:1px solid; font-size:0.75rem; font-weight:600; }}
</style></head><body><div class="wrap">
<h1>{html.escape(title)}</h1>
<p class="muted">Benchmarks: {", ".join(html.escape(b) for b in bench_names)}</p>
{est_note_html}
<div class="panel"><h3>Composite Score Leaderboard</h3>{"".join(bars)}</div>
<h2>Cross-Benchmark Comparison</h2>
<div class="panel"><table><thead><tr>
  <th>Model</th><th class="num">Ctx</th><th>Tier</th><th class="num">Cov</th><th class="num">Composite</th>{bths}
  <th class="num">Clean</th><th class="num">Stalls</th><th class="num">Avg Wall</th><th class="num">Avg Turns</th><th class="num">Avg Out/Reas</th>
</tr></thead><tbody>{"".join(trs)}</tbody></table></div>
</div></body></html>"""

    (out_dir / "SUITE_REPORT.html").write_text(html_doc, encoding="utf-8")
    print(f"Generated SUITE_REPORT.md and SUITE_REPORT.html in {out_dir} ({len(bench_names)} benchmarks)")


def main() -> int:
    parser = argparse.ArgumentParser(description="Build cross-benchmark v2 suite report.")
    parser.add_argument("--benchmarks-dir", default="benchmarks")
    parser.add_argument("--out-dir", default=".")
    parser.add_argument("--title", default="Local LLM Coding Benchmark Suite v2")
    args = parser.parse_args()
    build_suite_report(Path(args.benchmarks_dir).resolve(), Path(args.out_dir).resolve(), args.title)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
