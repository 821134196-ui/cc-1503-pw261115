"""End-to-end demo on a multi-partition batch.

    python3 -m executor.demo [--seed N] [--runs N]

Builds a 6-partition batch, makes 2 partitions slow, lets the executor spawn
temporary replicas (shadows), injects a shadow crash on one task, and prints
the attempt tables, the manifest versions, downstream reads, and the
cancel-old vs keep-candidate cost comparison.
"""

from __future__ import annotations

import argparse
import tempfile
from pathlib import Path

from .coordinator import KEEP_CANDIDATE, Executor
from .downstream import DownstreamJob
from .faults import FaultInjector
from .invariants import assert_single_publish
from .store import Store
from .worker import Spec


def build(seed: int = 7):
    specs = []
    for partition in range(6):
        for j in range(2):          # two tasks per partition
            slow = partition in (2, 4) and j == 1
            specs.append(Spec(
                task_id=f"p{partition}-t{j}",
                partition=partition,
                version="v1",
                rows=80 if slow else 40,
                row_ms=1.0 if slow else 0.4,
            ))
    return specs


def run_demo(seed: int = 7, crash_shadow_task: str = "p2-t1"):
    root = Path(tempfile.mkdtemp(prefix="pxe-demo-"))
    fault = FaultInjector()
    fault.arm("worker_checkpoint", "crash",
              match=lambda c: (c.get("task_id") == crash_shadow_task
                               and c.get("attempt_no", 0) >= 2
                               and c.get("row") == 4))
    store = Store(root / "store.db", root / "manifests", fault=fault)
    ex = Executor(store, root / "data", policy=KEEP_CANDIDATE, fault=fault,
                  slow_ms=30.0)
    specs = build(seed)
    for s in specs:
        store.add_task(s.task_id, s.partition, s.version, {})
        ex.register(s)

    result = ex.run_all(specs, concurrency=4, slow_ms=30.0)

    job = DownstreamJob(root / "manifests", root / "data", root / "out.json")
    downstream = job.run([s.task_id for s in specs])

    print(f"root: {root}")
    print(f"tasks: {len(specs)}  wall: {result.wall_ms:.0f} ms")
    print("\nattempts and decisions")
    print("-" * 78)
    print(f"{'task':<12}{'attempts (no:kind:state)':<44}{'published':<12}")
    for s in specs:
        att = store.attempts(s.task_id)
        desc = " ".join(f"{a.attempt_no}:{a.kind}:{a.state[:6]}" for a in att)
        m = store.manifest(s.task_id)
        pub = f"a{m.attempt_no}" if m else "-"
        print(f"{s.task_id:<12}{desc:<44}{pub:<12}")

    print("\ninvariants")
    print("-" * 78)
    winners = set()
    for s in specs:
        doc = assert_single_publish(store, s.task_id)
        winners.add(doc["version"])
    print(f"single publisher for all {len(specs)} tasks: yes")
    print(f"versions ever published: {sorted(winners)}")
    print(f"downstream: {downstream['status']} "
          f"versions={sorted(set(downstream.get('versions', {}).values()))}")

    print("\npolicy cost comparison (same workload, 1 run each)")
    print("-" * 78)
    from .compare import compare, render
    table = compare(runs=1)
    print(render(table))
    return root


def main(argv=None) -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--seed", type=int, default=7)
    args = ap.parse_args(argv)
    run_demo(args.seed)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
