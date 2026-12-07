"""Coordinator: slow-task detection, shadow spawn, adjudication, cleanup.

The coordinator is the *only* component allowed to publish.  Workers only
produce sealed attempt data.  A task converges in two phases:

1. **Compute.**  Run the primary.  If it is slower than ``slow_ms``, spawn an
   ephemeral shadow replica in parallel, under the chosen policy.
2. **Adjudicate.**  Once every spawned attempt has settled (READY / ABORTED /
   CANCELLED / COMMITTED), call :meth:`Store.commit` for the surviving
   candidates.  The ``manifest`` primary key admits exactly one.  Then, and
   only then, clean up loser data.

Two policies, measured in ``compare.py``:

``cancel_old``
    On shadow spawn, cancel the slow primary and delete its file immediately
    (cleanup point = spawn).  Cheap when the shadow succeeds; if the shadow
    crashes, the whole task must be retried from scratch.

``keep_candidate``
    Leave the primary running (or READY) and race both attempts to the commit
    protocol.  Loser files are kept until after the final decision (cleanup
    point = post-commit).  More duplicate work when the shadow succeeds, but a
    shadow crash falls back to the kept primary with zero rework.
"""

from __future__ import annotations

import json
import threading
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Optional

from .store import RUNNING, Store
from .worker import Progress, Spec, Worker, WorkResult, data_path_for

CANCEL_OLD = "cancel_old"
KEEP_CANDIDATE = "keep_candidate"
POLICIES = (CANCEL_OLD, KEEP_CANDIDATE)


@dataclass
class TaskStats:
    task_id: str
    attempts: int = 0
    commit_calls: int = 0
    committed_attempt: Optional[int] = None
    committed_version: Optional[str] = None
    rows_worked: int = 0
    bytes_worked: int = 0
    rows_published: int = 0
    losers_cleaned: int = 0
    retries: int = 0
    shadows: int = 0
    crashes: int = 0
    start_ns: int = 0
    end_ns: int = 0

    @property
    def wall_ms(self) -> float:
        return max(0.0, (self.end_ns - self.start_ns) / 1e6)

    @property
    def wasted_rows(self) -> int:
        return self.rows_worked - self.rows_published

    @property
    def waste_ratio(self) -> float:
        return 0.0 if not self.rows_worked else self.wasted_rows / self.rows_worked

    def as_dict(self) -> dict:
        return {
            "task": self.task_id,
            "attempts": self.attempts,
            "shadows": self.shadows,
            "retries": self.retries,
            "crashes": self.crashes,
            "commit_calls": self.commit_calls,
            "committed_attempt": self.committed_attempt,
            "committed_version": self.committed_version,
            "rows_worked": self.rows_worked,
            "wasted_rows": self.wasted_rows,
            "waste_ratio": round(self.waste_ratio, 3),
            "rows_published": self.rows_published,
            "losers_cleaned": self.losers_cleaned,
            "wall_ms": round(self.wall_ms, 1),
        }


@dataclass
class RunResult:
    stats: dict[str, TaskStats]
    wall_ms: float

    def totals(self) -> dict:
        rows = sum(s.rows_worked for s in self.stats.values())
        pub = sum(s.rows_published for s in self.stats.values())
        return {
            "tasks": len(self.stats),
            "rows_worked": rows,
            "rows_published": pub,
            "wasted_rows": rows - pub,
            "waste_ratio": round(0.0 if not rows else (rows - pub) / rows, 3),
            "retries": sum(s.retries for s in self.stats.values()),
            "wall_ms": round(self.wall_ms, 1),
        }


class Executor:
    def __init__(self, store: Store, data_root: Path,
                 policy: str = KEEP_CANDIDATE, fault=None,
                 slow_ms: float = 150.0, commit_delay: float = 0.0,
                 cleanup_delay: float = 0.0):
        assert policy in POLICIES, policy
        self.store = store
        self.data_root = Path(data_root)
        self.policy = policy
        self.fault = fault
        self.slow_ms = slow_ms
        self.commit_delay = commit_delay
        self.cleanup_delay = cleanup_delay
        self.stats: dict[str, TaskStats] = {}
        self._specs: dict[str, Spec] = {}
        self._lock = threading.Lock()

    # ---- low-level attempt execution -------------------------------------
    def work(self, spec: Spec, kind: str, instance: str,
             progress: Optional[Progress] = None,
             on_claim=None) -> tuple[Optional[object], Optional[WorkResult]]:
        """Claim an attempt and run to READY (or preemption/crash).  No publish."""
        try:
            a = self.store.claim(spec.task_id, instance, kind, spec.version,
                                 str(self.data_root / "_scratch" / instance))
        except RuntimeError:
            return None, None
        if on_claim is not None:
            on_claim(a)   # lets the slow detector cancel a live attempt
        w = Worker(self.store, self.data_root, self.fault)
        res = w.run(a, spec, progress or Progress())
        st = self._stat(spec.task_id)
        with self._lock:
            st.attempts += 1
            st.rows_worked += res.rows_written
            st.bytes_worked += res.bytes_written
        return a, res

    # ---- adjudication -----------------------------------------------------
    def adjudicate(self, task_id: str, prefer: str = "first_finished") -> Optional[object]:
        """Run the commit protocol over the sealed candidates.

        ``prefer`` only orders *attempts*; exactly one can win because the
        manifest row is a primary key and only a token-owning, READY attempt
        may insert it.  ``first_finished`` orders by seal time (stable tiebreak
        on attempt number); ``newest`` prefers the highest attempt number.
        """
        ready = self.store.ready_attempts(task_id)
        if not ready:
            return self.store.manifest(task_id)
        if prefer == "newest":
            ready.sort(key=lambda a: a.attempt_no, reverse=True)
        else:
            ready.sort(key=lambda a: (a.sealed_ns or 0, a.attempt_no))
        st = self._stat(task_id)
        for a in ready:
            if self.commit_delay:
                time.sleep(self.commit_delay)
            with self._lock:
                st.commit_calls += 1
            path = a.data_path or str(data_path_for(self.data_root, task_id, a))
            self.store.commit(task_id, a.attempt_no, a.token, path,
                              a.sha256 or "")
        m = self.store.manifest(task_id)
        if m is not None:
            st.committed_attempt = m.attempt_no
            st.committed_version = m.version
            st.rows_published = self._published_rows(m)
            self.cleanup_losers(task_id)
        return m

    def _published_rows(self, m) -> int:
        try:
            return len(json.loads(Path(m.data_path).read_text()).get("rows", []))
        except (OSError, ValueError):
            return 0

    def cleanup_losers(self, task_id: str) -> None:
        """The single cleanup point: only ever after a manifest exists."""
        m = self.store.manifest(task_id)
        if m is None:
            return
        losers = [a for a in self.store.attempts(task_id)
                  if a.attempt_no != m.attempt_no and a.data_path]
        if not losers:
            return
        if self.cleanup_delay:
            time.sleep(self.cleanup_delay)
        for a in losers:
            p = Path(a.data_path)
            if p.exists():
                try:
                    p.unlink()
                    self._stat(task_id).losers_cleaned += 1
                except OSError:
                    pass

    # ---- task orchestration ----------------------------------------------
    def run_task(self, spec: Spec, *, spawn_shadow: bool = True,
                 slow_ms: Optional[float] = None,
                 primary_start_delay: float = 0.0) -> TaskStats:
        self.register(spec)
        st = self._stat(spec.task_id)
        st.start_ns = time.monotonic_ns()
        slow_ms = self.slow_ms if slow_ms is None else slow_ms
        tid = spec.task_id
        box: dict = {}
        primary_done = threading.Event()
        shadow_threads: list[threading.Thread] = []

        def primary():
            if primary_start_delay:
                time.sleep(primary_start_delay)
            prog = Progress()
            box["primary_progress"] = prog
            try:
                a, res = self.work(
                    spec, "primary", "w0", progress=prog,
                    on_claim=lambda at: box.__setitem__("primary_attempt", at))
                box["primary"] = (a, res)
            except BaseException:
                st.crashes += 1
                box["primary_crashed"] = True
                self._account_partial(spec.task_id, prog)
                self._abort_live(tid, kind="primary")
            finally:
                primary_done.set()

        t = threading.Thread(target=primary, daemon=True)
        t.start()

        spawned = False
        if spawn_shadow:
            start = time.monotonic()
            while not primary_done.is_set():
                if (time.monotonic() - start) * 1000.0 >= slow_ms:
                    break
                time.sleep(0.001)
            primary_ready = self._primary_ready(tid)
            if (not primary_done.is_set() and self.store.manifest(tid) is None
                    and not primary_ready):
                spawned = True
                st.shadows += 1
                shadow_threads.append(self._spawn_shadow(spec, st))
                if not primary_done.is_set():
                    # Under keep_candidate, the primary keeps running and its
                    # sealed result is routed into the same adjudication.
                    pass
        t.join()
        for th in shadow_threads:
            th.join()

        # Phase 2: one final decision over everything that survived.
        m = self.adjudicate(tid)
        if m is None and not self.store.ready_attempts(tid):
            # Both candidates died (or the only candidate crashed).  One
            # bounded retry, then a final decision.
            st.retries += 1
            try:
                self.work(spec, "retry", "r-retry")
            except BaseException:
                st.crashes += 1
            m = self.adjudicate(tid)
        st.end_ns = time.monotonic_ns()
        return st

    def _spawn_shadow(self, spec: Spec, st: TaskStats) -> threading.Thread:
        tid = spec.task_id
        primary = self._live_primary(tid)
        if self.policy == CANCEL_OLD and primary is not None:
            if self.store.cancel(tid, primary.attempt_no, "shadow-spawned"):
                self._unlink_quiet(data_path_for(self.data_root, tid, primary))

        def shadow():
            prog = Progress()
            try:
                self.work(spec, "shadow", "s-shadow", progress=prog)
            except BaseException:
                st.crashes += 1
                self._account_partial(tid, prog)
                self._abort_live(tid, kind="shadow")

        th = threading.Thread(target=shadow, daemon=True)
        th.start()
        return th

    def _live_primary(self, task_id: str):
        for a in self.store.attempts(task_id):
            if a.kind == "primary" and a.state == RUNNING:
                return a
        return None

    def _primary_ready(self, task_id: str) -> bool:
        """The primary already finished while we were watching the clock.

        Spawning a shadow then is pure waste, so the detector declines.
        """
        for a in self.store.attempts(task_id):
            if a.kind == "primary" and a.state in ("ready", "committed"):
                return True
        return False

    def _account_partial(self, task_id: str, prog: Progress) -> None:
        """Count rows a crashed attempt wrote before dying (waste is real)."""
        st = self._stat(task_id)
        with self._lock:
            st.rows_worked += prog.rows
            st.bytes_worked += prog.bytes
        st.attempts += 1

    def _abort_live(self, task_id: str, *, kind: Optional[str] = None) -> None:
        """Abort RUNNING attempts whose owner thread died.

        Under ``keep_candidate`` only the crashed attempt's kind is aborted so
        a live primary is never stolen from.
        """
        for a in self.store.attempts(task_id):
            if a.state == RUNNING and (kind is None or a.kind == kind):
                self.store.mark_aborted(task_id, a.attempt_no, "worker-crashed")

    # ---- multi-task -------------------------------------------------------
    def run_all(self, specs: list[Spec], *, spawn_shadow: bool = True,
                concurrency: int = 4, slow_ms: Optional[float] = None) -> RunResult:
        t0 = time.monotonic()
        groups: dict[int, list[Spec]] = {}
        for s in specs:
            groups.setdefault(s.partition, []).append(s)
        for group in groups.values():
            buckets = [group[i::concurrency] for i in range(concurrency)]
            buckets = [b for b in buckets if b]

            def loop(items):
                for spec in items:
                    try:
                        self.run_task(spec, spawn_shadow=spawn_shadow,
                                      slow_ms=slow_ms)
                    except Exception:
                        pass

            threads = [threading.Thread(target=loop, args=(b,), daemon=True)
                       for b in buckets]
            for th in threads:
                th.start()
            for th in threads:
                th.join()
        return RunResult(dict(self.stats), (time.monotonic() - t0) * 1000.0)

    # ---- helpers ----------------------------------------------------------
    def register(self, spec: Spec) -> None:
        self._specs[spec.task_id] = spec
        self._stat(spec.task_id)

    def _stat(self, task_id: str) -> TaskStats:
        return self.stats.setdefault(task_id, TaskStats(task_id))

    @staticmethod
    def _unlink_quiet(path: Path) -> None:
        try:
            path.unlink()
        except OSError:
            pass

    def cancel(self, task_id: str, attempt_no: int, reason: str) -> bool:
        return self.store.cancel(task_id, attempt_no, reason)
