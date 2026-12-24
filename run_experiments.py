"""
Runs the test scenarios: 1 server + 4 workers per run, N runs each,
with pcap capture, metrics collection and automatic acceptance checks.

  baseline | crash | loss | delay | loss_sweep | compare | all

"compare" repeats the scenarios with a simple version of the protocol (one task at a
time, fixed 1 s timeout, fixed heartbeat), plus the delay test with a fixed window of 4.

--mode sim (default) uses the seeded impairment in netsim.py and works anywhere;
--mode netem uses real tc/netem on Linux (needs root, see netem_commands.txt).
Results land in results/<timestamp>_<scenario>_seed<seed>/.

  python run_experiments.py --scenario all --runs 5
  sudo python3 run_experiments.py --mode netem --scenario loss
"""

import argparse
import csv
import json
import os
import platform
import re
import shutil
import statistics
import subprocess
import sys
import threading
import time

HERE = os.path.dirname(os.path.abspath(__file__))
PY = sys.executable

SCENARIOS = {
    "baseline": {"loss": 0.0, "server_delay_ms": 0},
    "crash":    {"loss": 0.0, "server_delay_ms": 0, "kill": True},
    "loss":     {"loss": 0.10, "server_delay_ms": 0},
    "delay":    {"loss": 0.0, "server_delay_ms": 150},
}
SIMPLE = {"window": 1, "max_window": 1, "fixed": True}
COMPARE = {f"simple_{name}": {**p, **SIMPLE} for name, p in SCENARIOS.items()}
COMPARE["window4_delay"] = {**SCENARIOS["delay"], "window": 4, "max_window": 4}
SWEEP_LOSSES = [0.0, 0.02, 0.05, 0.10, 0.15, 0.20]

SUMMARY_METRICS = [
    "total_completion_time_ms", "reassigned_task_count", "duplicate_results_dropped",
    "worker_idle_time_ms", "worker_idle_time_ms_mean", "duplicate_executions", "cached_resends",
    "retransmitted_dispatches", "result_retransmissions", "task_timeouts",
    "workers_declared_dead", "stale_epoch_nacks", "max_attempt", "mean_rtt_ms",
    "hb_interval_ms_final_mean", "hb_longest_gap_ms", "server_datagrams_sent", "largest_window_used",
]


def netem_commands(params, iface, port):
    cmds = []
    if params.get("server_delay_ms"):
        d = params["server_delay_ms"]
        cmds += [f"tc qdisc add dev {iface} root handle 1: prio",
                 f"tc qdisc add dev {iface} parent 1:3 handle 30: netem delay {d}ms",
                 f"tc filter add dev {iface} protocol ip parent 1:0 prio 3 u32 "
                 f"match ip sport {port} 0xffff flowid 1:3"]
    elif params.get("loss"):
        cmds.append(f"tc qdisc add dev {iface} root netem loss {params['loss'] * 100:g}%")
    return cmds


def sh(cmd, check=True):
    print(f"  $ {cmd}")
    return subprocess.run(cmd, shell=True, check=check)


def netem_apply(params, iface, port):
    sh(f"tc qdisc del dev {iface} root 2>/dev/null", check=False)
    for c in netem_commands(params, iface, port):
        sh(c)


def netem_clear(iface):
    sh(f"tc qdisc del dev {iface} root 2>/dev/null", check=False)


def find_capture_tool():
    if platform.system() == "Windows":
        for p in [shutil.which("dumpcap"), r"C:\Program Files\Wireshark\dumpcap.exe"]:
            if p and os.path.exists(p):
                return ("dumpcap", p)
        return None
    p = shutil.which("tcpdump")
    return ("tcpdump", p) if p else None


def start_capture(tool, pcap, port, iface):
    if tool is None:
        return None
    kind, exe = tool
    if kind == "dumpcap":
        cmd = [exe, "-q", "-i", r"\Device\NPF_Loopback", "-f", f"udp port {port}", "-F", "pcap", "-w", pcap]
    else:
        cmd = [exe, "-i", iface, "-U", "-w", pcap, "udp", "port", str(port)]
    proc = subprocess.Popen(cmd, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    time.sleep(1.5)                                   # dumpcap/tcpdump need a moment to start
    return proc


def stop_capture(proc):
    if proc is None:
        return
    time.sleep(0.5)
    proc.terminate()
    try:
        proc.wait(timeout=5)
    except subprocess.TimeoutExpired:
        proc.kill()


def run_once(params, run_dir, seed, args, capture_tool):
    os.makedirs(run_dir, exist_ok=True)
    sim = args.mode == "sim"
    loss = params.get("loss", 0.0) if sim else 0.0
    sdelay = params.get("server_delay_ms", 0) if sim else 0

    if args.mode == "netem":
        netem_apply(params, args.iface, args.port)
    cap = start_capture(capture_tool, os.path.join(run_dir, "capture.pcap"), args.port, args.iface)

    server_cmd = [PY, "-u", os.path.join(HERE, "server.py"), "--port", str(args.port),
                  "--tasks", str(args.tasks), "--min-workers", str(args.workers),
                  "--window", str(params.get("window", args.window)),
                  "--max-window", str(params.get("max_window", args.max_window)), "--outdir", run_dir, "--seed", str(seed),
                  "--sim-loss", str(loss), "--sim-delay-ms", str(sdelay)]
    fixed = params.get("fixed", False)
    if fixed:
        server_cmd.append("--fixed-rto")
    server = subprocess.Popen(server_cmd, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                              text=True, bufsize=1)
    time.sleep(0.4)
    workers = {}
    for i in range(1, args.workers + 1):
        workers[i] = subprocess.Popen(
            [PY, "-u", os.path.join(HERE, "worker.py"), "--label", str(i), "--port", str(args.port),
             "--outdir", run_dir, "--seed", str(seed * 100 + i), "--idle-exit", "2.5",
             "--sim-loss", str(loss)] + (["--fixed-rto", "--fixed-heartbeat"] if fixed else []),
            stdout=subprocess.DEVNULL, stderr=open(os.path.join(run_dir, f"worker_{i}.stderr"), "w"))

    kill_info = {}
    kill_at = int(args.tasks * args.kill_at) if params.get("kill") else None
    console = open(os.path.join(run_dir, "server_console.txt"), "w")

    def pump():
        for line in server.stdout:
            console.write(line)
            m = re.search(r"PROGRESS (\d+)", line)
            if m and kill_at is not None and "t" not in kill_info and int(m.group(1)) >= kill_at:
                workers[1].kill()                       # hard kill, no cleanup
                kill_info["t"] = time.time()
                kill_info["progress"] = int(m.group(1))
                console.write(f"### RUNNER: hard-killed worker label 1 at progress {m.group(1)}\n")
    th = threading.Thread(target=pump, daemon=True)
    th.start()

    try:
        server_rc = server.wait(timeout=args.timeout)
    except subprocess.TimeoutExpired:
        server.kill()
        server_rc = -999
    worker_rc = {}
    for i, w in workers.items():
        try:
            worker_rc[i] = w.wait(timeout=60)        # 12 unanswered INITs take 43 s
        except subprocess.TimeoutExpired:
            w.kill()
            worker_rc[i] = -999
    th.join(timeout=2)
    console.close()
    stop_capture(cap)
    if args.mode == "netem":
        netem_clear(args.iface)

    return collect(run_dir, params, seed, server_rc, worker_rc, kill_info, args)


def collect(run_dir, params, seed, server_rc, worker_rc, kill_info, args):
    with open(os.path.join(run_dir, "server_metrics.json")) as f:
        sm = json.load(f)
    wm = {}
    for i in worker_rc:
        p = os.path.join(run_dir, f"worker_{i}_metrics.json")
        if os.path.exists(p):
            with open(p) as f:
                wm[i] = json.load(f)
    c = sm["counters"]
    executions = sum(w["executions"] for w in wm.values())
    idle = [w["worker_idle_time_ms"] for w in wm.values()]
    rtts = [w["mean_rtt_ms"] for w in wm.values() if w["mean_rtt_ms"] is not None]
    hbs = [w["hb_interval_ms_final"] for w in wm.values()]
    killed = 1 if kill_info else None
    surviving_rc = {i: rc for i, rc in worker_rc.items() if i != killed}
    row = {
        "seed": seed,
        "mode": args.mode,
        "loss": params.get("loss", 0.0),
        "server_delay_ms": params.get("server_delay_ms", 0),
        "completed": int(sm["completed"]),
        "tasks_committed": sm["tasks_committed"],
        "double_commits": sm["double_commits"],
        "total_completion_time_ms": sm["total_completion_time_ms"],
        "reassigned_task_count": sm["reassigned_task_count"],
        "duplicate_results_dropped": sm["duplicate_results_dropped"],
        "worker_idle_time_ms": round(sum(idle), 1),
        "worker_idle_time_ms_mean": round(statistics.mean(idle), 1) if idle else "",
        "executions_reported": executions,
        # n/a if a worker was killed: it never writes its counts
        "duplicate_executions": executions - sm["tasks_committed"] if len(wm) == len(worker_rc) else "",
        "cached_resends": sum(w["cached_resends"] for w in wm.values()),
        "retransmitted_dispatches": c.get("retransmitted_dispatches", 0),
        "result_retransmissions": sum(w["result_retransmissions"] for w in wm.values()),
        "result_giveups": sum(w["result_giveups"] for w in wm.values()),
        "late_or_duplicate_acks": sum(w["late_or_duplicate_acks"] for w in wm.values()),
        "task_timeouts": c.get("task_timeouts", 0),
        "workers_declared_dead": c.get("workers_declared_dead", 0),
        "stale_epoch_nacks": c.get("nack_stale_epoch", 0),
        "incorrect_results": c.get("incorrect_results", 0),
        "max_attempt": sm["max_attempt"],
        "largest_window_used": sm["largest_window_used"],
        "mean_rtt_ms": round(statistics.mean(rtts), 2) if rtts else "",
        "hb_interval_ms_final_mean": round(statistics.mean(hbs), 1) if hbs else "",
        "hb_longest_gap_ms": max((w["hb_longest_gap_ms"] for w in wm.values()), default=""),
        "server_datagrams_sent": c.get("datagrams_sent", 0),
        "kill_progress": kill_info.get("progress", ""),
        "tasks_by_worker": "|".join(f"{k}:{v['tasks_committed']}" for k, v in sm["workers"].items()),
        "server_rc": server_rc,
        "worker_crashes": sum(1 for rc in surviving_rc.values() if rc != 0),
        "run_dir": os.path.relpath(run_dir, HERE),
    }
    if kill_info:
        # label 1 isn't always worker id 1, so look it up in its log
        row["killed_worker_id"] = killed_worker_id(run_dir)
    return row


def killed_worker_id(run_dir):
    try:
        with open(os.path.join(run_dir, "worker_1.log"), encoding="utf-8") as f:
            for line in f:
                m = re.search(r"registered: worker_id=(\d+)", line)
                if m:
                    return int(m.group(1))
    except OSError:
        pass
    return ""


def accept(name, row, tasks):
    name = name.split("_")[-1]              # simple_loss is judged like loss
    checks = [("100% of tasks committed", row["tasks_committed"] == tasks and row["completed"] == 1),
              ("no result counted twice (double_commits == 0)", row["double_commits"] == 0),
              ("every committed result correct", row["incorrect_results"] == 0)]
    if name == "baseline":
        checks.append(("zero duplicate executions", row["duplicate_executions"] == 0))
    if name == "crash":
        checks.append(("server declared the killed worker dead", row["workers_declared_dead"] >= 1))
        checks.append(("pending tasks were reassigned", row["reassigned_task_count"] >= 1))
        checks.append(("surviving workers exited cleanly", row["worker_crashes"] == 0))
    if name == "loss":
        checks.append(("duplicate suppression triggered (dup dropped > 0)",
                       row["duplicate_results_dropped"] > 0))
    if name == "delay":
        checks.append(("no worker crashed", row["worker_crashes"] == 0))
        checks.append(("bounded retransmission (no result give-ups)", row["result_giveups"] == 0))
        checks.append(("retransmissions <= 5% of tasks", row["result_retransmissions"] <= 0.05 * tasks))
    return checks


def summarise(rows):
    out = []
    for k in SUMMARY_METRICS:
        vals = [r[k] for r in rows if r.get(k) not in ("", None)]
        if vals:
            out.append({"metric": k, "n": len(vals), "min": min(vals),
                        "median": statistics.median(vals), "max": max(vals)})
    return out


def write_csv(path, rows, append=False):
    if not rows:
        return
    keys = list(rows[0].keys())
    for r in rows:
        keys += [k for k in r if k not in keys]
    exists = os.path.exists(path) and append
    with open(path, "a" if append else "w", newline="") as f:
        wr = csv.DictWriter(f, fieldnames=keys, extrasaction="ignore")
        if not exists:
            wr.writeheader()
        wr.writerows(rows)


def run_scenario(name, params, args, capture_tool):
    stamp = time.strftime("%Y%m%d-%H%M%S")
    sdir = os.path.join(args.out, f"{stamp}_{name}_seed{args.seed}")
    os.makedirs(sdir, exist_ok=True)
    print(f"\n=== scenario {name}  params={params}  mode={args.mode}  runs={args.runs}  -> {sdir}")
    if args.mode == "netem":
        print("  netem:", netem_commands(params, args.iface, args.port) or "(none)")
    rows, lines, all_ok = [], [], True
    for k in range(1, args.runs + 1):
        seed = args.seed + k - 1
        tool = capture_tool if k <= args.pcap_runs else None
        t0 = time.time()
        row = run_once(params, os.path.join(sdir, f"run{k}"), seed, args, tool)
        row = {"scenario": name, "run": k, **row}
        rows.append(row)
        checks = accept("sweep" if name.startswith("loss_") else name, row, args.tasks)
        ok = all(c[1] for c in checks)
        all_ok &= ok
        lines.append(f"run {k} (seed {seed}): {'PASS' if ok else 'FAIL'}")
        lines += [f"    [{'x' if c[1] else ' '}] {c[0]}" for c in checks]
        print(f"  run {k}: {'PASS' if ok else 'FAIL'}  completion={row['total_completion_time_ms']}ms "
              f"reassigned={row['reassigned_task_count']} dup_dropped={row['duplicate_results_dropped']} "
              f"retx_data={row['retransmitted_dispatches']} retx_result={row['result_retransmissions']} "
              f"dead={row['workers_declared_dead']} ({time.time() - t0:.1f}s)")
    write_csv(os.path.join(sdir, "runs.csv"), rows)
    write_csv(os.path.join(sdir, "summary.csv"), summarise(rows))
    write_csv(os.path.join(args.out, "all_runs.csv"), rows, append=True)
    header = [f"scenario={name} params={json.dumps(params)} mode={args.mode} tasks={args.tasks} "
              f"workers={args.workers} window={args.window}-{args.max_window} base_seed={args.seed}",
              f"python={platform.python_version()} os={platform.platform()}",
              f"netem: {netem_commands(params, args.iface, args.port) if args.mode == 'netem' else 'n/a (sim mode)'}",
              f"OVERALL: {'PASS' if all_ok else 'FAIL'}", ""]
    with open(os.path.join(sdir, "acceptance.txt"), "w") as f:
        f.write("\n".join(header + lines) + "\n")
    print(f"  => {name}: {'PASS' if all_ok else 'FAIL'}")
    return all_ok


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--scenario", default="all",
                    choices=list(SCENARIOS) + ["loss_sweep", "compare", "all", "required"])
    ap.add_argument("--runs", type=int, default=5)
    ap.add_argument("--seed", type=int, default=42)
    ap.add_argument("--mode", choices=["sim", "netem"], default="sim")
    ap.add_argument("--iface", default="lo")
    ap.add_argument("--tasks", type=int, default=1000)
    ap.add_argument("--workers", type=int, default=4)
    ap.add_argument("--window", type=int, default=4)
    ap.add_argument("--max-window", type=int, default=16)
    ap.add_argument("--port", type=int, default=9000)
    ap.add_argument("--kill-at", type=float, default=0.25, help="crash scenario: kill at this fraction")
    ap.add_argument("--pcap-runs", type=int, default=2, help="capture a pcap for the first N runs")
    ap.add_argument("--no-pcap", action="store_true")
    ap.add_argument("--timeout", type=float, default=320)
    ap.add_argument("--out", default=os.path.join(HERE, "results"))
    args = ap.parse_args()

    if args.mode == "netem":
        if platform.system() != "Linux":
            sys.exit("--mode netem needs Linux (tc). Use --mode sim on Windows/macOS.")
        if os.geteuid() != 0:
            sys.exit("--mode netem needs root for tc: sudo python3 run_experiments.py --mode netem ...")
    capture_tool = None if args.no_pcap else find_capture_tool()
    print(f"capture tool: {capture_tool[0] if capture_tool else 'none (no pcap will be written)'}")

    todo = []
    if args.scenario in ("all", "required"):
        todo += list(SCENARIOS.items())
    elif args.scenario in SCENARIOS:
        todo.append((args.scenario, SCENARIOS[args.scenario]))
    if args.scenario in ("all", "loss_sweep"):
        todo += [(f"loss_{int(p * 100):02d}", {"loss": p, "server_delay_ms": 0}) for p in SWEEP_LOSSES]

    if args.scenario in ("all", "compare"):
        todo += list(COMPARE.items())

    results = {name: run_scenario(name, params, args, capture_tool) for name, params in todo}
    print("\n=== overall")
    for name, ok in results.items():
        print(f"  {name:<15} {'PASS' if ok else 'FAIL'}")
    return 0 if all(results.values()) else 1


if __name__ == "__main__":
    sys.exit(main())
