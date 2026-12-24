"""
Hunts for rare failures: 30 short runs at 20% and 30% loss, some with a killed worker.
Runs 3 at a time, so use it for correctness only, not for timing (~4 min).

Run:  python stress_test.py
"""

import argparse
import concurrent.futures
import sys
import tempfile

import run_experiments as R

TASKS = 150


def one_run(k, out):
    loss = 0.2 if k % 2 == 0 else 0.3
    args = argparse.Namespace(mode="sim", iface="", port=9100 + k, tasks=TASKS, workers=4,
                              window=4, max_window=16, kill_at=0.25, timeout=100)
    row = R.run_once({"loss": loss, "server_delay_ms": 0, "kill": k % 5 == 0},
                     f"{out}/{k}", 1000 + k, args, None)
    ok = row["tasks_committed"] == TASKS and row["double_commits"] == 0 and row["worker_crashes"] == 0
    print(f"run {k:2} loss={loss:.0%} committed={row['tasks_committed']} {'ok' if ok else 'FAILED'}", flush=True)
    return ok


if __name__ == "__main__":
    with tempfile.TemporaryDirectory() as out, concurrent.futures.ThreadPoolExecutor(3) as pool:
        results = list(pool.map(lambda k: one_run(k, out), range(30)))
    print(f"{sum(results)} of {len(results)} runs ok")
    sys.exit(0 if all(results) else 1)
