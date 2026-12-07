"""Named scenarios used by tests and by the policy comparison.

Each scenario builds an isolated root and returns a :class:`ScenarioRun`
with the store, the executor stats, and the downstream view, so callers can
assert invariants without knowing the setup details.
"""

from __future__ import annotations

import tempfile
import threading
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Optional

from .coordinator import (CANCEL_OLD, KEEP_CANDIDATE, Executor, RunResult,
                         TaskStats)
from .downstream import DownstreamJob, read_task
from .faults import FaultInjector
from .store import Store
from .worker import Spec


@dataclass
class ScenarioRun:
    name: str
    policy: str
    root: Path
    store: Store
    executor: Executor
    stats: Optional[TaskStats] = None
    run: Optional[RunResult] = None

    @property
    def data_root(self) -> Path:
        return self.root / "data"

    @property
    def manifest_dir(self) -> Path:
        return self.root / "manifests"


def _root(name: str) -> Path:
    return Path(tempfile.mkdtemp(prefix=f"pxe-{name}-"))


def _new(name: str, policy: str, *, fault=None, slow_ms=40.0,
         commit_delay=0.0, cleanup_delay=0.0) -> ScenarioRun:
    root = _root(name)
    store = Store(root / "store.db", root / "manifests", fault=fault)
    ex = Executor(store, root / "data", policy=policy, fault=fault,
                  slow_ms=slow_ms, commit_delay=commit_delay,
                  cleanup_delay=cleanup_delay)
    return ScenarioRun(name, policy, root, store, ex)


# ---------------------------------------------------------------------------
# S1. Slow partition, shadow succeeds.  One publish either policy.
# -------------------------------------------------------------------------
def slow_shadow_success(policy=CANCEL_OLD) -> ScenarioRun:
    s = _new("slow-shadow", policy, slow_ms=30.0)
    s.store.add_task("t-slow", 0, "v1", {})
    spec = Spec("t-slow", 0, "v1", rows=45, row_ms=1.0)  # ~45 ms
    s.stats = s.executor.run_task(spec, slow_ms=30.0)
    return s


# ---------------------------------------------------------------------------
# S2. Two versions both finish.  Only one manifest; downstream never reads the
#     other version as success.  The shadow recomputes under version v2.
# -------------------------------------------------------------------------
def two_versions(policy=KEEP_CANDIDATE, *, shadow_version="v2",
                 shadow_crash_at: Optional[int] = None) -> ScenarioRun:
    s = _new("two-versions", policy, slow_ms=30.0)
    s.store.add_task("t-two", 0, "v1", {})
    primary = Spec("t-two", 0, "v1", rows=45, row_ms=1.0)
    # Run primary and a competing version concurrently, both to READY,
    # then adjudicate exactly once.
    diffs: dict = {}
    st = s.executor.stats.setdefault("t-two", TaskStats("t-two"))
    st.start_ns = time.monotonic_ns()

    fault = s.executor.fault
    if shadow_crash_at is not None:
        fault.arm("worker_failpoint", "crash",
                  match=lambda c, k=shadow_crash_at: c.get("row") == k)

    def run(kind, version, box):
        try:
            a, res = s.executor.work(
                Spec("t-two", 0, version, rows=45, row_ms=1.0), kind, kind)
            box[kind] = (a, res)
        except BaseException:
            box[kind] = None

    box: dict = {}
    threads = [threading.Thread(target=run, args=("primary", "v1", box)),
               threading.Thread(target=run, args=("shadow", shadow_version, box))]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    m = s.executor.adjudicate("t-two", prefer="first_finished")
    st.end_ns = time.monotonic_ns()
    s.stats = st
    return s


# ---------------------------------------------------------------------------
# S3. Shadow crash after the primary was cancelled (cancel_old) -> retry.
# ---------------------------------------------------------------------------
def shadow_crash_cancel_old() -> ScenarioRun:
    fault = FaultInjector()
    s = _new("crash-cancel", CANCEL_OLD, slow_ms=20.0, fault=fault)
    s.store.add_task("t-crash", 0, "v1", {})
    # Crash the first shadow attempt only (attempt_no >= 2).
    fault.arm("worker_checkpoint", "crash",
              match=lambda c: (c.get("task_id") == "t-crash"
                               and c.get("attempt_no", 0) >= 2))
    spec = Spec("t-crash", 0, "v1", rows=40, row_ms=1.0)
    s.stats = s.executor.run_task(spec, slow_ms=20.0)
    return s


# ---------------------------------------------------------------------------
# S4. Shadow crash under keep_candidate -> kept primary wins, zero rework.
# ---------------------------------------------------------------------------
def shadow_crash_keep() -> ScenarioRun:
    fault = FaultInjector()
    s = _new("crash-keep", KEEP_CANDIDATE, slow_ms=20.0, fault=fault)
    s.store.add_task("t-crash", 0, "v1", {})
    # Only the shadow (attempt_no >= 2) crashes; the primary keeps running.
    fault.arm("worker_checkpoint", "crash",
              match=lambda c: (c.get("task_id") == "t-crash"
                               and c.get("attempt_no", 0) >= 2))
    spec = Spec("t-crash", 0, "v1", rows=40, row_ms=1.0)
    s.stats = s.executor.run_task(spec, slow_ms=20.0)
    return s


# ---------------------------------------------------------------------------
# S5. Stale acknowledgement: a loser's delayed commit request after the
#     decision must be rejected and must not alter the visible manifest.
# ---------------------------------------------------------------------------
def stale_ack(policy=KEEP_CANDIDATE) -> ScenarioRun:
    s = _new("stale-ack", policy, slow_ms=25.0)
    s.store.add_task("t-stale", 0, "v1", {})
    # Two sealed attempts, winner decided, then the loser's ack arrives late.
    a1, r1 = s.executor.work(Spec("t-stale", 0, "v1", rows=10, row_ms=0.0),
                             "primary", "w0")
    a2, r2 = s.executor.work(Spec("t-stale", 0, "v2", rows=10, row_ms=0.0),
                             "shadow", "s")
    m = s.executor.adjudicate("t-stale", prefer="newest")  # v2 attempt wins
    late = s.store.commit("t-stale", a1.attempt_no, a1.token,
                          a1.data_path, a1.sha256)      # stale request
    s.late_result = late  # type: ignore[attr-defined]
    s.winner_attempt = m.attempt_no  # type: ignore[attr-defined]
    return s


# ---------------------------------------------------------------------------
# S6. Downstream view: both data files exist, but only the manifest-gated
#     consumer is allowed to call success.
# ---------------------------------------------------------------------------
def downstream_gate() -> dict:
    root = _root("gate")
    store = Store(root / "store.db", root / "manifests")
    store.add_task("t", 0, "v1", {})
    data = root / "data" / "t"
    data.mkdir(parents=True, exist_ok=True)
    # Two complete data files, no decision yet.
    import json
    for name, version in (("a001-primary-vv1.json", "v1"),
                          ("a002-shadow-vv2.json", "v2")):
        (data / name).write_text(json.dumps(
            {"rows": [{"i": 0, "partition": 0, "version": version}]}))
    naive_done = sorted(p.name for p in data.glob("*.json"))
    gated = read_task(root / "manifests", "t", root / "data")
    return {"naive_done": naive_done, "gated_status": gated.status,
            "root": str(root)}


def downstream_after_commit(policy=KEEP_CANDIDATE) -> dict:
    s = two_versions(policy)
    job = DownstreamJob(s.manifest_dir, s.data_root, s.root / "out.json")
    out = job.run(["t-two"])
    return {"out": out, "manifest": s.store.manifest("t-two"),
            "root": str(s.root)}
