"""
Builds results/REPORT.md (min/median/max per scenario) and the SVG graphs in
results/plots/ from the latest run of each scenario. No matplotlib needed.

Run:  python analyze.py
"""

import csv
import glob
import os
import statistics

HERE = os.path.dirname(os.path.abspath(__file__))
RES = os.path.join(HERE, "results")
PLOTS = os.path.join(RES, "plots")

TABLE_METRICS = [
    ("total_completion_time_ms", "total_completion_time (ms)"),
    ("reassigned_task_count", "reassigned_task_count"),
    ("duplicate_results_dropped", "duplicate_results_dropped"),
    ("worker_idle_time_ms_mean", "worker_idle_time_ms (mean/worker)"),
    ("double_commits", "double commits (must be 0)"),
    ("duplicate_executions", "duplicate executions"),
    ("retransmitted_dispatches", "DATA retransmissions"),
    ("result_retransmissions", "TASK_RESULT retransmissions"),
    ("cached_resends", "cached re-sends (no recompute)"),
    ("workers_declared_dead", "workers declared dead"),
    ("max_attempt", "max Attempt Number"),
    ("mean_rtt_ms", "mean heartbeat RTT (ms)"),
]


def latest_runs():
    by_scen = {}
    for path in sorted(glob.glob(os.path.join(RES, "*_seed*", "runs.csv"))):
        name = os.path.basename(os.path.dirname(path)).split("_", 1)[1].rsplit("_seed", 1)[0]
        by_scen[name] = path                                  # newest wins
    out = {}
    for name, path in by_scen.items():
        with open(path, newline="") as f:
            out[name] = (path, list(csv.DictReader(f)))
    return out


def num(v):
    try:
        return float(v)
    except (TypeError, ValueError):
        return None


def mmm(rows, key):
    vals = [num(r.get(key)) for r in rows]
    vals = [v for v in vals if v is not None]
    if not vals:
        return None
    return min(vals), statistics.median(vals), max(vals)


def fmt(t):
    if t is None:
        return "-"
    return " / ".join(f"{v:.0f}" if abs(v) >= 10 or v == int(v) else f"{v:.2f}" for v in t)


def svg_plot(path, title, xlabel, ylabel, series, kind="line", xticks=None):
    """series = [(label, [(x, lo, median, hi), ...])]; draws the median with a min-max bar."""
    W, H, L, R, T, B = 640, 400, 70, 20, 40, 60
    pts = [p for _, s in series for p in s]
    if not pts:
        return
    xs = [p[0] for p in pts]
    ymax = max(p[3] for p in pts) or 1
    ymax *= 1.1
    xmin, xmax = (min(xs), max(xs)) if kind == "line" else (-0.5, len(xs) - 0.5)
    if xmax == xmin:
        xmax += 1
    sx = lambda x: L + (x - xmin) / (xmax - xmin) * (W - L - R)
    sy = lambda y: H - B - y / ymax * (H - T - B)
    colors = ["#2a6fb0", "#d9622b", "#3c9a5f", "#8e5ab5"]
    o = [f'<svg xmlns="http://www.w3.org/2000/svg" width="{W}" height="{H}" font-family="sans-serif" font-size="12">',
         f'<rect width="{W}" height="{H}" fill="white"/>',
         f'<text x="{W / 2}" y="22" text-anchor="middle" font-size="15" font-weight="bold">{title}</text>',
         f'<line x1="{L}" y1="{H - B}" x2="{W - R}" y2="{H - B}" stroke="#333"/>',
         f'<line x1="{L}" y1="{T}" x2="{L}" y2="{H - B}" stroke="#333"/>',
         f'<text x="{W / 2}" y="{H - 15}" text-anchor="middle">{xlabel}</text>',
         f'<text x="18" y="{H / 2}" text-anchor="middle" transform="rotate(-90 18 {H / 2})">{ylabel}</text>']
    for i in range(6):
        y = ymax / 1.1 * i / 5
        o.append(f'<line x1="{L}" y1="{sy(y):.1f}" x2="{W - R}" y2="{sy(y):.1f}" stroke="#eee"/>')
        o.append(f'<text x="{L - 6}" y="{sy(y) + 4:.1f}" text-anchor="end">{y:.0f}</text>')
    if kind == "line":
        for x in sorted(set(xs)):
            lab = xticks(x) if xticks else f"{x:g}"
            o.append(f'<text x="{sx(x):.1f}" y="{H - B + 18}" text-anchor="middle">{lab}</text>')
    for si, (label, s) in enumerate(series):
        c = colors[si % len(colors)]
        if kind == "line":
            o.append('<polyline fill="none" stroke="%s" stroke-width="2" points="%s"/>'
                     % (c, " ".join(f"{sx(x):.1f},{sy(m):.1f}" for x, _, m, _ in s)))
        for i, (x, lo, m, hi) in enumerate(s):
            X = sx(x) if kind == "line" else sx(i)
            if kind == "bar":
                o.append(f'<rect x="{X - 30:.1f}" y="{sy(m):.1f}" width="60" height="{sy(0) - sy(m):.1f}" fill="{c}" opacity="0.8"/>')
                o.append(f'<text x="{X:.1f}" y="{H - B + 18}" text-anchor="middle">{x}</text>')
            o.append(f'<line x1="{X:.1f}" y1="{sy(lo):.1f}" x2="{X:.1f}" y2="{sy(hi):.1f}" stroke="#222"/>')
            for yy in (lo, hi):
                o.append(f'<line x1="{X - 5:.1f}" y1="{sy(yy):.1f}" x2="{X + 5:.1f}" y2="{sy(yy):.1f}" stroke="#222"/>')
            o.append(f'<circle cx="{X:.1f}" cy="{sy(m):.1f}" r="3.5" fill="{c}"/>')
            o.append(f'<text x="{X + 7:.1f}" y="{sy(m) - 6:.1f}" font-size="10">{m:.0f}</text>')
        if kind == "line" and len(series) > 1:
            o.append(f'<text x="{W - R - 150}" y="{T + 15 + 15 * si}" fill="{c}">- {label}</text>')
    o.append(f'<text x="{W - R}" y="{H - 2}" text-anchor="end" font-size="9" fill="#777">'
             f'dot = median, bar = min..max over runs</text></svg>')
    with open(path, "w") as f:
        f.write("\n".join(o))


def main():
    data = latest_runs()
    if not data:
        raise SystemExit("no results/*/runs.csv found - run run_experiments.py first")
    os.makedirs(PLOTS, exist_ok=True)
    md = ["# RJDAP-PAMM Phase 2 - measured results", "",
          "Each cell is **min / median / max** over the runs of that scenario "
          "(`results/<stamp>_<scenario>_seed<seed>/runs.csv`).", ""]

    order = [s for s in ["baseline", "crash", "loss", "delay"] if s in data]
    order += sorted(s for s in data if s.startswith("loss_"))
    md.append("| metric | " + " | ".join(order) + " |")
    md.append("|---|" + "---|" * len(order))
    md.append("| runs | " + " | ".join(str(len(data[s][1])) for s in order) + " |")
    for key, label in TABLE_METRICS:
        md.append(f"| {label} | " + " | ".join(fmt(mmm(data[s][1], key)) for s in order) + " |")
    md.append("")
    md.append("## Acceptance verdicts")
    for s in order:
        acc = os.path.join(os.path.dirname(data[s][0]), "acceptance.txt")
        if os.path.exists(acc):
            with open(acc) as f:
                verdict = [l for l in f if l.startswith("OVERALL")]
            md.append(f"- **{s}**: {verdict[0].split(':', 1)[1].strip() if verdict else '?'} "
                      f"(`{os.path.relpath(acc, HERE)}`)")
    md.append("")

    sweep = sorted((s for s in data if s.startswith("loss_")), key=lambda s: int(s.split("_")[1]))
    if sweep:
        def series(key):
            pts = []
            for s in sweep:
                t = mmm(data[s][1], key)
                if t:
                    pts.append((int(s.split("_")[1]), *t))
            return pts
        pct = lambda x: f"{x:g}%"
        svg_plot(os.path.join(PLOTS, "loss_vs_reassignment.svg"), "Network Loss vs Reassignment Count",
                 "netem loss (%)", "reassigned_task_count", [("reassigned", series("reassigned_task_count"))], xticks=pct)
        svg_plot(os.path.join(PLOTS, "loss_vs_completion_time.svg"), "Network Loss vs Total Completion Time",
                 "netem loss (%)", "total_completion_time (ms)", [("time", series("total_completion_time_ms"))], xticks=pct)
        svg_plot(os.path.join(PLOTS, "loss_vs_duplicates.svg"), "Network Loss vs Duplicate Results Dropped",
                 "netem loss (%)", "count", [("duplicate_results_dropped", series("duplicate_results_dropped")),
                                             ("TASK_RESULT retransmissions", series("result_retransmissions")),
                                             ("DATA retransmissions", series("retransmitted_dispatches"))], xticks=pct)
        md += ["## Loss sweep", "", "![](plots/loss_vs_reassignment.svg)", "",
               "![](plots/loss_vs_completion_time.svg)", "", "![](plots/loss_vs_duplicates.svg)", ""]
    bars = [(s, *mmm(data[s][1], "total_completion_time_ms")) for s in order[:4]]
    svg_plot(os.path.join(PLOTS, "scenario_completion_time.svg"), "Total completion time per scenario (1000 tasks)",
             "scenario", "ms", [("time", bars)], kind="bar")
    idle = [(s, *mmm(data[s][1], "worker_idle_time_ms_mean")) for s in order[:4]]
    svg_plot(os.path.join(PLOTS, "scenario_worker_idle.svg"), "Mean worker idle time per scenario",
             "scenario", "ms", [("idle", idle)], kind="bar")
    md += ["## Required scenarios", "", "![](plots/scenario_completion_time.svg)", "",
           "![](plots/scenario_worker_idle.svg)", ""]

    with open(os.path.join(RES, "REPORT.md"), "w") as f:
        f.write("\n".join(md) + "\n")
    print("\n".join(md))
    print(f"\nwrote {os.path.join(RES, 'REPORT.md')} and {PLOTS}")


if __name__ == "__main__":
    main()
