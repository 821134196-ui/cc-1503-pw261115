"""Stand-alone child process used by the commit-abort scenarios.

Usage:
    python -m executor.commit_probe --root DIR --task T --version V \
        --rows N --fault-point commit_before_visible|commit_after_visible \
        [--attempt-kind primary|shadow]

The child claims an attempt, computes its data file, seals it, then calls the
commit protocol with a fault armed to ``os._exit(93)`` at the requested point.
Exit code 93 means "simulated process loss", which the parent treats like
SIGKILL: nothing in the child's ``finally`` blocks has run.
"""

from __future__ import annotations

import argparse
import sys
from pathlib import Path

from .coordinator import Executor
from .faults import EXIT, FaultInjector
from .store import Store
from .worker import Spec


def main(argv=None) -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--root", required=True)
    ap.add_argument("--task", required=True)
    ap.add_argument("--version", required=True)
    ap.add_argument("--rows", type=int, default=20)
    ap.add_argument("--fault-point", required=True)
    ap.add_argument("--attempt-kind", default="primary")
    args = ap.parse_args(argv)

    root = Path(args.root)
    fault = FaultInjector()
    fault.arm(args.fault_point, EXIT)
    store = Store(root / "store.db", root / "manifests", fault=fault)
    ex = Executor(store, root / "data", policy="keep_candidate",
                  fault=fault, commit_delay=0.0)

    spec = Spec(args.task, 0, args.version, rows=args.rows)
    ex.register(spec)
    attempt, res = ex.work(spec, args.attempt_kind, "probe")
    if res is None:
        return 0
    # Commit directly, so the exit fault fires inside the protocol.
    ex.adjudicate(args.task, prefer="first_finished")
    return 0


if __name__ == "__main__":
    sys.exit(main())
