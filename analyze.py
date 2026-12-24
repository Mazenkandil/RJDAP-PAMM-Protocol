"""
Builds results/REPORT.md (min/median/max per scenario) and the plots in
results/plots/ from the latest run of each scenario.

Run:  python analyze.py        (plots need matplotlib: pip install matplotlib)
"""

import csv
import glob
import os
import re
import statistics

try:
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt
except ImportError:
    plt = None

HERE = os.path.dirname(os.path.abspath(__file__))
RES = os.path.join(HERE, "results")
PLOTS = os.path.join(RES, "plots")

BLUE, ORANGE, AQUA = "#257de0", "#f47230", "#00b894"
INK, MUTED, GRID = "#191919", "#666666", "#e6e6e6"

REQUIRED = ["baseline", "crash", "loss", "delay"]
LABELS = {"baseline": "Baseline", "crash": "Worker crash", "loss": "10% loss", "delay": "150 ms delay"}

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
    ("hb_interval_ms_final_mean", "final heartbeat interval (ms)"),
    ("hb_longest_gap_ms", "longest gap between heartbeats (ms)"),
    ("largest_window_used", "largest window used"),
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
    if key == "duplicate_executions":       # unknown when a worker was killed before reporting
        rows = [r for r in rows if num(r["executions_reported"]) >= num(r["tasks_committed"])]
    vals = [num(r.get(key)) for r in rows]
    vals = [v for v in vals if v is not None]
    if not vals:
        return None
    return min(vals), statistics.median(vals), max(vals)


def fmt(t):
    if t is None:
        return "-"
    return " / ".join(f"{v:.0f}" if abs(v) >= 10 or v == int(v) else f"{v:.2f}" for v in t)


# --- plots ---

def new_axes(ylabel, xlabel=None, size=(6.5, 3.1)):
    fig, ax = plt.subplots(figsize=size)
    for side in ("top", "right", "left"):
        ax.spines[side].set_visible(False)
    ax.spines["bottom"].set_color("#bbbbbb")
    ax.grid(axis="y", color=GRID, linewidth=0.8)
    ax.set_axisbelow(True)
    ax.tick_params(length=0, colors=MUTED, labelsize=9)
    ax.set_ylabel(ylabel, color=MUTED, fontsize=9)
    if xlabel:
        ax.set_xlabel(xlabel, color=MUTED, fontsize=9)
    return fig, ax


def save(fig, ax, name, legend=True):
    if legend:                      # above the plot, so it never covers data
        ax.legend(frameon=False, fontsize=9, labelcolor=INK, ncol=3, loc="lower left",
                  bbox_to_anchor=(-0.02, 1.0), columnspacing=1.5, handlelength=1.8)
    ax.set_ylim(bottom=0)
    fig.tight_layout()
    fig.savefig(os.path.join(PLOTS, name + ".png"), dpi=200)
    plt.close(fig)


def bars(ax, x, stats, color, width, label=None, text=lambda v: f"{v:.1f}"):
    """Median as the bar, min-max as the whisker."""
    lo, mid, hi = zip(*stats)
    ax.bar(x, mid, width, color=color, label=label)
    ax.errorbar(x, mid, yerr=[[m - l for m, l in zip(mid, lo)], [h - m for h, m in zip(hi, mid)]],
                fmt="none", ecolor=INK, elinewidth=1, capsize=3)
    for xi, m, h in zip(x, mid, hi):
        ax.annotate(text(m), (xi, h), xytext=(0, 4), textcoords="offset points",
                    ha="center", fontsize=9, color=INK)


def sweep_line(ax, xs, stats, color, label):
    lo, mid, hi = zip(*stats)
    ax.fill_between(xs, lo, hi, color=color, alpha=0.12, linewidth=0)
    ax.set_xticks(xs)
    ax.plot(xs, mid, color=color, linewidth=2, marker="o", markersize=6,
            markeredgecolor="white", markeredgewidth=1, label=label)


def seconds(rows):
    return tuple(v / 1000 for v in mmm(rows, "total_completion_time_ms"))


def plot_sweep(data, sweep):
    xs = [int(s.split("_")[1]) for s in sweep]
    get = lambda key: [mmm(data[s][1], key) for s in sweep]

    fig, ax = new_axes("reassigned tasks (of 1000)", "packet loss (%)")
    sweep_line(ax, xs, get("reassigned_task_count"), BLUE, "measured median (band: min to max)")
    curve = [x / 2 for x in range(0, 2 * max(xs) + 1)]
    ax.plot(curve, [1000 * (x / 100) ** 2 for x in curve], color=MUTED, linewidth=1.5,
            linestyle=(0, (6, 4)), label="predicted: 1000 × loss²")
    save(fig, ax, "loss_vs_reassignment")

    fig, ax = new_axes("completion time (s)", "packet loss (%)")
    sweep_line(ax, xs, [seconds(data[s][1]) for s in sweep], BLUE, "median (band: min to max)")
    save(fig, ax, "loss_vs_completion_time")

    fig, ax = new_axes("count per run", "packet loss (%)")
    sweep_line(ax, xs, get("result_retransmissions"), BLUE, "results resent")
    sweep_line(ax, xs, get("retransmitted_dispatches"), ORANGE, "tasks resent")
    sweep_line(ax, xs, get("duplicate_results_dropped"), AQUA, "duplicates dropped")
    save(fig, ax, "loss_vs_duplicates")


def plot_comparison(data):
    names = [s for s in REQUIRED if s in data and f"simple_{s}" in data]
    if names:
        fig, ax = new_axes("completion time (s)")
        x = range(len(names))
        bars(ax, [i - 0.17 for i in x], [seconds(data[f"simple_{s}"][1]) for s in names], ORANGE, 0.3,
             "simple version (1 task at a time, fixed timers)")
        bars(ax, [i + 0.17 for i in x], [seconds(data[s][1]) for s in names], BLUE, 0.3, "RJDAP-PAMM")
        ax.set_xticks(list(x), [LABELS[s] for s in names])
        save(fig, ax, "simple_vs_full")

    names = [("simple_delay", "1 task"), ("window4_delay", "fixed 4"), ("delay", "adaptive (4 to 16)")]
    if all(n in data for n, _ in names):
        fig, ax = new_axes("completion time (s)", "window per worker, 150 ms delay", size=(5, 2.8))
        bars(ax, range(3), [seconds(data[n][1]) for n, _ in names], BLUE, 0.4)
        ax.set_xticks(range(3), [label for _, label in names])
        save(fig, ax, "window_under_delay", legend=False)


def plot_crash(data):
    """Cumulative commits of one crash run, with the moment of the kill."""
    if "crash" not in data:
        return
    run = os.path.join(os.path.dirname(data["crash"][0]), "run1")
    with open(os.path.join(run, "tasks.csv"), newline="") as f:
        rows = list(csv.DictReader(f))
    commits = sorted(float(r["commit_ms"]) / 1000 for r in rows)
    moved = [float(r["commit_ms"]) / 1000 for r in rows if r["reassigned"] == "1"]
    kill = commits[249]
    fig, ax = new_axes("tasks completed", "time since first dispatch (s)")
    ax.plot(commits, range(1, len(commits) + 1), color=BLUE, linewidth=2, label="tasks completed")
    ax.plot(moved, [sum(c <= t for c in commits) for t in moved], "o", color=ORANGE, markersize=8,
            markeredgecolor="white", label=f"the {len(moved)} reassigned tasks")
    ax.axvline(kill, color=MUTED, linewidth=1.5, linestyle=(0, (6, 4)))
    ax.annotate("worker 1 killed", (kill, 900), xytext=(6, 0), textcoords="offset points",
                fontsize=9, color=INK)
    ax.legend(frameon=False, fontsize=9, loc="lower right")
    save(fig, ax, "crash_timeline", legend=False)


def interval_steps(run):
    """(time, interval) steps of worker 1, up to its last answered heartbeat."""
    t0, last, pts = None, 0, [(0.0, 500)]
    with open(os.path.join(run, "worker_1.log"), encoding="utf-8") as f:
        for line in f:
            t = float(line.split()[0])
            t0 = t0 or t
            if "RECV HEARTBEAT_ACK" in line:
                last = t - t0
            m = re.search(r"HB interval \d+ -> (\d+) ms|HB seq=\d+ missed -> interval (\d+) ms", line)
            if m:
                pts.append((t - t0, int(m[1] or m[2])))
    pts = [p for p in pts if p[0] <= last]
    return pts + [(last, pts[-1][1])]


def plot_heartbeat(data):
    fig, ax = new_axes("heartbeat interval (ms)", "time since start (s)")
    for name, color in (("delay", BLUE), ("loss", ORANGE)):
        if name in data:
            pts = interval_steps(os.path.join(os.path.dirname(data[name][0]), "run1"))
            ax.step(*zip(*pts), where="post", color=color, linewidth=2, label=LABELS[name])
    ax.set_ylim(top=1050)
    save(fig, ax, "heartbeat_interval")


def main():
    data = latest_runs()
    if not data:
        raise SystemExit("no results/*/runs.csv found - run run_experiments.py first")
    os.makedirs(PLOTS, exist_ok=True)
    sweep = sorted(s for s in data if s.startswith("loss_"))
    groups = [("Required scenarios", [s for s in REQUIRED if s in data]),
              ("Loss sweep", sweep),
              ("Comparison with the simple version", [s for s in data if s.startswith(("simple_", "window4_"))])]

    md = ["# RJDAP-PAMM - measured results", "",
          "Each cell is **min / median / max** over the runs of that scenario.", ""]
    for title, names in groups:
        if not names:
            continue
        md += [f"## {title}", "", "| metric | " + " | ".join(names) + " |", "|---|" + "---|" * len(names),
               "| runs | " + " | ".join(str(len(data[s][1])) for s in names) + " |"]
        md += [f"| {label} | " + " | ".join(fmt(mmm(data[s][1], key)) for s in names) + " |"
               for key, label in TABLE_METRICS]
        md.append("")

    md.append("## Acceptance")
    for name, (path, _) in data.items():
        with open(os.path.join(os.path.dirname(path), "acceptance.txt")) as f:
            verdict = next((l.split(":", 1)[1].strip() for l in f if l.startswith("OVERALL")), "?")
        md.append(f"- **{name}**: {verdict}")

    if plt:
        if sweep:
            plot_sweep(data, sweep)
        plot_comparison(data)
        plot_crash(data)
        plot_heartbeat(data)
        md += ["", "## Plots", ""] + [f"![](plots/{os.path.basename(p)})\n"
                                      for p in sorted(glob.glob(os.path.join(PLOTS, "*.png")))]
    else:
        print("matplotlib not found: tables only")

    with open(os.path.join(RES, "REPORT.md"), "w", encoding="utf-8") as f:
        f.write("\n".join(md) + "\n")
    print("wrote", os.path.join("results", "REPORT.md"), "and" if plt else "without", "plots")


if __name__ == "__main__":
    main()
