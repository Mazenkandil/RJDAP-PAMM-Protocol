#!/usr/bin/env bash
# run_experiments.sh - Linux test bed: REAL netem on the loopback interface + tcpdump pcaps.
#
#   ./run_experiments.sh                 # all 4 required scenarios + loss sweep, 5 runs each
#   ./run_experiments.sh loss            # one scenario: baseline | crash | loss | delay | loss_sweep
#   ./run_experiments.sh delay --runs 3  # extra options are passed to run_experiments.py
#
# Needs: python3 (>= 3.8), iproute2 (tc), tcpdump, sudo.
# The exact tc commands used are printed for every run and listed in netem_commands.txt.
# The qdisc is always removed again, also on Ctrl-C.
set -euo pipefail
cd "$(dirname "$0")"

IFACE="${IFACE:-lo}"
SCENARIO="${1:-all}"
shift || true

cleanup() { sudo tc qdisc del dev "$IFACE" root 2>/dev/null || true; }
trap cleanup EXIT INT TERM

sudo -E python3 run_experiments.py --mode netem --iface "$IFACE" --scenario "$SCENARIO" "$@"
sudo chown -R "$(id -u):$(id -g)" results 2>/dev/null || true
python3 analyze.py
