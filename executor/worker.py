"""One attempt of one task.

The worker never publishes.  It writes an attempt-scoped data file, seals it
(digest is computed over the final bytes), then asks the coordinator to
commit.  Between chunks of work it checks that it still owns its attempt: a
cancellation or an abort makes it stop and clean up its own scratch file.

``BaseException`` (including the fault injector's ``SimulatedCrash``)
propagates out untouched: like SIGKILL it skips every ``finally``, leaving a
partial data file and a still-RUNNING attempt row for :meth:`Store.recover`
to abort.
"""

from __future__ import annotations

import json
import os
import threading
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Optional

from .fsutil import digest_file, safe_name
from .store import Attempt, Store


# Outcomes
READY = "ready"            # sealed; the coordinator will adjudicate
PREEMPTED = "preempted"    # lost ownership / cancelled before sealing
FAILED = "failed"

_END = "\x00"  # exact final byte of every data file


@dataclass
class Progress:
    """Plain counters shared with the supervisor; no locking surprises."""

    rows: int = 0
    bytes: int = 0
    last_ns: int = field(default_factory=time.monotonic_ns)
    done: bool = False
    _lock: threading.Lock = field(default_factory=threading.Lock)

    def bump(self, rows: int, nbytes: int) -> None:
        with self._lock:
            self.rows += rows
            self.bytes += nbytes
            self.last_ns = time.monotonic_ns()


@dataclass
class Spec:
    """Deterministic work description; same rows for every attempt."""

    task_id: str
    partition: int
    version: str
    rows: int
    row_ms: float = 0.0
    fail_at_row: Optional[int] = None

    def row_payload(self, i: int) -> dict:
        return {"i": i, "partition": self.partition, "version": self.version}


@dataclass
class WorkResult:
    outcome: str
    task_id: str
    attempt_no: int
    version: str
    kind: str
    rows_written: int
    bytes_written: int
    digest: Optional[str] = None
    detail: str = ""

    @property
    def sealed(self) -> bool:
        return self.outcome == READY




def data_path_for(data_root: Path, task_id: str, attempt: Attempt) -> Path:
    return Path(data_root) / safe_name(task_id) / (
        f"a{attempt.attempt_no:03d}-{attempt.kind}-v{attempt.version}.json"
    )


class Worker:
    def __init__(self, store: Store, data_root: Path, fault=None,
                 check_every: int = 1):
        self.store = store
        self.data_root = Path(data_root)
        self.fault = fault
        self.check_every = max(1, check_every)
        self.attempts_run: list[WorkResult] = []
        self._lock = threading.Lock()

    # ---- the job itself --------------------------------------------------
    def run(self, attempt: Attempt, spec: Spec,
            progress: Optional[Progress] = None) -> WorkResult:
        progress = progress or Progress()
        path = data_path_for(self.data_root, attempt.task_id, attempt)
        path.parent.mkdir(parents=True, exist_ok=True)
        tmp = path.with_name(path.name + ".writing")
        rows = 0
        written = 0
        fh = open(tmp, "wb")
        try:
            fh.write(b'{"rows":[')
            for i in range(spec.rows):
                if not self.store.is_running(
                        attempt.task_id, attempt.attempt_no, attempt.token):
                    fh.close()
                    self._unlink(tmp)
                    return self._done(WorkResult(
                        PREEMPTED, attempt.task_id, attempt.attempt_no,
                        attempt.version, attempt.kind, rows, written,
                        detail="lost-ownership"))
                if spec.fail_at_row is not None and i == spec.fail_at_row:
                    self.store.fault_hit("worker_failpoint",
                                         task_id=attempt.task_id,
                                         attempt_no=attempt.attempt_no,
                                         token=attempt.token, row=i)
                chunk = json.dumps(spec.row_payload(i)).encode()
                if i:
                    fh.write(b",")
                fh.write(chunk)
                rows += 1
                written += len(chunk) + 1
                progress.bump(1, len(chunk) + 1)
                if spec.row_ms > 0:
                    time.sleep(spec.row_ms / 1000.0)
                if i % self.check_every == 0 and i:
                    self.store.fault_hit("worker_checkpoint",
                                         task_id=attempt.task_id,
                                         attempt_no=attempt.attempt_no,
                                         token=attempt.token, row=i)
            fh.write(b"]}\n")
            fh.flush()
            os.fsync(fh.fileno())
            fh.close()
            os.replace(tmp, path)
            digest = digest_file(path)
        except BaseException:
            # No cleanup: mimics SIGKILL.  The attempt stays RUNNING and
            # recovery aborts it; the partial .writing file is garbage.
            try:
                fh.close()
            except Exception:
                pass
            raise

        progress.done = True
        try:
            sealed = self.store.seal(attempt.task_id, attempt.attempt_no,
                                     attempt.token, str(path), digest)
        except BaseException:
            raise
        if not sealed:
            self._unlink(path)
            return self._done(WorkResult(
                PREEMPTED, attempt.task_id, attempt.attempt_no, attempt.version,
                attempt.kind, rows, written, digest, "seal-rejected"))

        return self._done(WorkResult(READY, attempt.task_id, attempt.attempt_no,
                                     attempt.version, attempt.kind, rows,
                                     written, digest, "sealed"))

    def _done(self, res: WorkResult) -> WorkResult:
        with self._lock:
            self.attempts_run.append(res)
        return res

    @staticmethod
    def _unlink(path: Path) -> None:
        try:
            path.unlink()
        except OSError:
            pass
