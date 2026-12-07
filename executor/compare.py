"""Quantitative comparison: cancel-the-old-task vs keep-the-candidate.

Run:  python3 -m executor.compare [--runs N] [--json PATH]

For each policy and each workload shape we report:

* ``wall_ms``       -- task latency
* ``rows_worked``   -- every row written by every attempt, including rows
                       written by attempts that crash or lose
* ``wasted_rows``   -- rows_worked - rows_published
* ``waste_ratio``   -- wasted_rows / rows_worked
* ``retries``       -- tasks that had to restart from scratch
* ``losers_cleaned``-- loser data files removed (cleanup actually ran)

The interesting result is the crossover.  When the shadow *succeeds*, cancel-
old wins (the slow primary is abandoned, no duplicate finish).  When the
shadow *crashes*, keep-candidate wins by construction: the kept primary is
already near completion, so the waste is bounded by the shadow's partial
work instead of a full re-run.
"""

from __future__ import annotations

import argparse
import json
import statistics
import tempfile
from pathlib import Path
from typing import Optional

from .coordinator import CANCEL_OLD, KEEP_CANDIDATE, Executor
from .faults import FaultInjector
from .store import Store
from .worker import Spec

POLICIES = (CANCEL_OLD, KEEP_CANDIDATE)
SHAPES = ("shadow_succeeds", "shadow_crashes_early", "shadow_crashes_late")


def _run_once(policy: str, shape: str, *,
              rows: int = 120, row_ms: float = 1.0, slow_ms: float = 20.0,
              crash_row: Optional[int] = None) -> dict:
    root = Path(tempfile.mkdtemp(prefix=f"cmp-{policy}-"))
    fault = FaultInjector()
    if shape != "shadow_succeeds":
        # Crash only attempt_no >= 2 (the shadow), at a configurable row.
        row = crash_row if crash_row is not None else (
            3 if shape == "shadow_crashes_early" else rows - 6)
        fault.arm("worker_checkpoint", "crash",
                  match=lambda c, r=row: (c.get("attempt_no", 0) >= 2
                                          and c.get("row") == r))
    store = Store(root / "store.db", root / "manifests", fault=fault)
    ex = Executor(store, root / "data", policy=policy, fault=fault,
                  slow_ms=slow_ms)
    store.add_task("t", 0, "v1", {})
    st = ex.run_task(Spec("t", 0, "v1", rows=rows, row_ms=row_ms),
                     slow_ms=slow_ms)
    # Retry accounting comes from the executor; a second retry is possible if
    # both attempts died, so loop until published or a hard cap.
    guard = 0
    while store.manifest("t") is None and guard < 3:
        guard += 1
        st.retries += 1
        try:
            ex.work(Spec("t", 0, "v1", rows=rows, row_ms=row_ms), "retry", "r")
        except BaseException:
            st.crashes += 1
        m = ex.adjudicate("t")
        if m is not None:
            break
    out = st.as_dict()
    out["policy"] = policy
    out["shape"] = shape
    out["published"] = store.manifest("t") is not None
    out["attempts_detail"] = [(a.attempt_no, a.kind, a.state)
                              for a in store.attempts("t")]
    return out


def compare(runs: int = 3) -> dict:
    rows_by = {}
    for shape in SHAPES:
        for policy in POLICIES:
            samples = [_run_once(policy, shape) for _ in range(runs)]
            agg = {
                "policy": policy,
                "shape": shape,
                "runs": runs,
                "wall_ms": round(statistics.mean(s["wall_ms"] for s in samples), 1),
                "rows_worked": round(statistics.mean(
                    s["rows_worked"] for s in samples), 1),
                "wasted_rows": round(statistics.mean(
                    s["wasted_rows"] for s in samples), 1),
                "waste_ratio": round(statistics.mean(
                    s["waste_ratio"] for s in samples), 3),
                "retries": round(statistics.mean(
                    s["retries"] for s in samples), 1),
                "crashes": round(statistics.mean(
                    s["crashes"] for s in samples), 1),
                "losers_cleaned": round(statistics.mean(
                    s["losers_cleaned"] for s in samples), 1),
                "published": all(s["published"] for s in samples),
                "committed": sorted({s["committed_attempt"] for s in samples}),
            }
            rows_by.setdefault(shape, {})[policy] = agg
    return rows_by


def render(table: dict) -> str:
    lines = []
    head = ("shape", "policy", "wall_ms", "rows_worked", "wasted",
            "waste_ratio", "retries", "cleaned", "published")
    widths = (22, 14, 9, 12, 8, 12, 9, 9, 10)
    fmt = "  ".join(f"{{:<{w}}}" for w in widths)
    lines.append(fmt.format(*head))
    lines.append("-" * (sum(widths) + 2 * (len(widths) - 1)))
    for shape in SHAPES:
        for policy in POLICIES:
            a = table[shape][policy]
            lines.append(fmt.format(
                shape, policy, a["wall_ms"], a["rows_worked"],
                a["wasted_rows"], a["waste_ratio"], a["retries"],
                a["losers_cleaned"], str(a["published"])))
    return "\n".join(lines)


def verdict(table: dict) -> dict:
    out = {}
    for shape in SHAPES:
        a = table[shape][CANCEL_OLD]
        b = table[shape][KEEP_CANDIDATE]
        out[shape] = {
            "cheaper_work": CANCEL_OLD if a["wasted_rows"] < b["wasted_rows"]
                                  else KEEP_CANDIDATE,
            "delta_wasted_rows": round(b["wasted_rows"] - a["wasted_rows"], 1),
            "delta_wall_ms": round(b["wall_ms"] - a["wall_ms"], 1),
            "retries_cancel_old": a["retries"],
            "retries_keep": b["retries"],
        }
    return out


def main(argv=None) -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--runs", type=int, default=3)
    ap.add_argument("--json", type=str, default=None)
    args = ap.parse_args(argv)
    table = compare(args.runs)
    print(render(table))
    print()
    for shape, v in verdict(table).items():
        print(f"{shape:<22} cheaper-by-wasted-work={v['cheaper_work']:<14} "
              f"delta_wasted={v['delta_wasted_rows']:+.1f} "
              f"delta_wall={v['delta_wall_ms']:+.1f}ms "
              f"retries(cancel/keep)={v['retries_cancel_old']}/"
              f"{v['retries_keep']}")
    if args.json:
        Path(args.json).write_text(json.dumps(
            {"table": table, "verdict": verdict(table)}, indent=2, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
