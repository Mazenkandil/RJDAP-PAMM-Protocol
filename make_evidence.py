"""
Pulls the pcap and log excerpts quoted in the Mini-RFC into evidence/,
using the latest run of each scenario. Needs tshark for the pcap parts.

Run:  python make_evidence.py
"""

import glob
import os
import re
import shutil
import subprocess

HERE = os.path.dirname(os.path.abspath(__file__))
RES = os.path.join(HERE, "results")
EVD = os.path.join(HERE, "evidence")
TSHARK = shutil.which("tshark") or r"C:\Program Files\Wireshark\tshark.exe"
LUA = os.path.join(HERE, "rjdap.lua")


def run_dir(scenario, run=1):
    dirs = sorted(glob.glob(os.path.join(RES, f"????????-??????_{scenario}_seed*")))
    return os.path.join(dirs[-1], f"run{run}") if dirs else None


def tshark(pcap, display_filter, limit=40):
    if not (os.path.exists(TSHARK) and os.path.exists(pcap)):
        return "(tshark or capture.pcap not available)\n"
    cmd = [TSHARK, "-X", f"lua_script:{LUA}", "-r", pcap, "-Y", display_filter,
           "-t", "r", "-T", "fields", "-E", "separator=\t",
           "-e", "frame.number", "-e", "frame.time_relative", "-e", "udp.srcport", "-e", "udp.dstport",
           "-e", "rjdap.type", "-e", "rjdap.task", "-e", "rjdap.worker", "-e", "rjdap.attempt",
           "-e", "rjdap.epoch", "-e", "rjdap.len", "-e", "rjdap.crc"]
    out = subprocess.run(cmd, capture_output=True, text=True).stdout.splitlines()[:limit]
    names = {"1": "INIT", "2": "INIT_ACK", "3": "HEARTBEAT", "4": "HEARTBEAT_ACK", "5": "DATA",
             "6": "TASK_RESULT", "7": "ACK_RESULT", "8": "TASK_NACK"}
    rows = ["frame   t(s)       src -> dst      type           task  wkr att ep  len  crc32"]
    for line in out:
        f = line.split("\t")
        if len(f) < 11:
            continue
        rows.append(f"{f[0]:>6} {float(f[1]):9.6f}  {f[2]:>5} -> {f[3]:<5}  {names.get(f[4], f[4]):<13} "
                    f"{f[5]:>5} {f[6]:>3} {f[7]:>3} {f[8]:>2} {f[9]:>4}  {f[10]}")
    return "\n".join(rows) + "\n"


def grep(path, pattern, limit=40):
    if not os.path.exists(path):
        return ""
    rx = re.compile(pattern)
    with open(path, encoding="utf-8") as f:
        return "".join([l for l in f if rx.search(l)][:limit])


def first_match(path, pattern):
    with open(path, encoding="utf-8") as f:
        for line in f:
            m = re.search(pattern, line)
            if m:
                return m
    return None


def write(name, title, parts):
    os.makedirs(EVD, exist_ok=True)
    with open(os.path.join(EVD, name), "w", encoding="utf-8") as f:
        f.write(f"{title}\n{'=' * len(title)}\n\n")
        for head, body in parts:
            f.write(f"--- {head}\n{body}\n")
    print("wrote", os.path.join("evidence", name))


def main():
    d = run_dir("baseline")
    if d:
        pcap = os.path.join(d, "capture.pcap")
        write("01_baseline_session.txt", f"Baseline: registration + one task end-to-end ({os.path.relpath(d, HERE)})", [
            ("pcap: registration and first heartbeats (first 16 RJDAP packets)", tshark(pcap, "rjdap", 16)),
            ("pcap: task 5 (DATA -> TASK_RESULT -> ACK_RESULT)", tshark(pcap, "rjdap.task==5")),
            ("server.log, task 5", grep(os.path.join(d, "server.log"), r"task=5 ")),
        ])

    d = run_dir("loss")
    if d:
        pcap, slog = os.path.join(d, "capture.pcap"), os.path.join(d, "server.log")
        m = first_match(slog, r"RETX DATA task=(\d+) worker=(\d+)")
        if m:
            t = m.group(1)
            write("02_loss_retransmission.txt", f"Loss 10%: lost packet -> DATA retransmission, task {t} "
                  f"({os.path.relpath(d, HERE)})", [
                ("pcap", tshark(pcap, f"rjdap.task=={t}")),
                ("server.log", grep(slog, rf"task={t} ")),
                ("all worker logs", "".join(grep(p, rf"task={t} ") for p in sorted(glob.glob(os.path.join(d, "worker_?.log"))))),
            ])
        m = first_match(slog, r"DUP result task=(\d+)")
        if m:
            t = m.group(1)
            write("03_loss_duplicate_suppressed.txt", f"Loss 10%: duplicate TASK_RESULT dropped (exactly-once), task {t} "
                  f"({os.path.relpath(d, HERE)})", [
                ("pcap", tshark(pcap, f"rjdap.task=={t}")),
                ("server.log", grep(slog, rf"task={t} ")),
                ("all worker logs", "".join(grep(p, rf"task={t} ") for p in sorted(glob.glob(os.path.join(d, "worker_?.log"))))),
            ])
        write("04_loss_lost_init_ack.txt", f"Loss 10%: registration under loss ({os.path.relpath(d, HERE)})", [
            ("pcap: INIT / INIT_ACK", tshark(pcap, "rjdap.type==1 || rjdap.type==2")),
            ("server.log", grep(slog, r"INIT|joined|SIMLOSS INIT")),
        ])

    d = run_dir("crash")
    if d:
        con = os.path.join(d, "server_console.txt")
        tasks = re.findall(r"REASSIGN task=(\d+)", open(con, encoding="utf-8").read()) if os.path.exists(con) else []
        flt = " || ".join(f"rjdap.task=={t}" for t in tasks) or "rjdap.type==0"
        write("05_crash_reassignment.txt", f"Worker crash: detection + reassignment ({os.path.relpath(d, HERE)})", [
            ("server console (runner kill marker + recovery events)",
             grep(con, r"RUNNER|RETX|SUSPECT|TIMEOUT|REASSIGN|DEAD")),
            ("pcap: every packet of the reassigned tasks", tshark(os.path.join(d, "capture.pcap"), flt, 60)),
        ])

    d = run_dir("delay")
    if d:
        write("06_delay_heartbeat_rtt.txt", f"Delayed ACKs (150 ms server outbound): heartbeat exchange "
              f"({os.path.relpath(d, HERE)})", [
            ("pcap: worker 1 heartbeats and their ACKs (ACK is 150 ms later)",
             tshark(os.path.join(d, "capture.pcap"), "(rjdap.type==3 || rjdap.type==4) && rjdap.worker==1", 16)),
            ("worker logs: heartbeat interval history + final summary", "".join(
                grep(p, r"executions=") for p in sorted(glob.glob(os.path.join(d, "worker_?.log"))))),
            ("server.log: spurious retransmissions (if any) and duplicates dropped", grep(
                os.path.join(d, "server.log"), r"RETX|DUP")),
        ])


if __name__ == "__main__":
    main()
