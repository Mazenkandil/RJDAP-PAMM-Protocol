"""
Baseline scenario in one command (kept from Phase 1, now a wrapper).

Run:  python run_baseline.py          (or: python run_baseline.py --runs 5)
"""

import os
import subprocess
import sys

HERE = os.path.dirname(os.path.abspath(__file__))

if __name__ == "__main__":
    extra = sys.argv[1:] or ["--runs", "1"]
    sys.exit(subprocess.call([sys.executable, os.path.join(HERE, "run_experiments.py"),
                              "--scenario", "baseline", *extra]))
