"""Control store: the single source of truth for task state and adjudication.

SQLite (WAL + ``synchronous=FULL``) stands in for an external durable
coordinator.  Only state mutations happen here; the externally visible
manifest is a *projection* of the ``manifest`` row, written after the
deciding transaction commits.  That asymmetry is intentional:

* the DB row is the linearization point for "this attempt is THE result";
* the manifest file may be missing temporarily after a crash (replayed by
  :meth:`Store.recover`), but it can never contain two winners.

Ownership is *explicit and state based*.  Spawning a second attempt (shadow
or retry) does not revoke the first one; revocation happens only through
``cancel`` / ``mark_aborted`` / ``supersede``.  That is what makes a
"keep the candidate until commit" policy possible: several attempts may be
RUNNING or READY at once, and exactly one wins the ``manifest`` insert.

Attempt numbers are monotonic per task and never reused.  A retry after a
crash is a new attempt, and so is a competing version.  The attempt that owns
a commit is identified by ``(task_id, attempt_no, token)``.
"""

from __future__ import annotations

import json
import sqlite3
import threading
import time
import uuid
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path
from typing import Iterator, Optional

from .fsutil import read_json, safe_name, write_json_atomic

# Attempt / task lifecycle ------------------------------------------------
PENDING = "pending"
RUNNING = "running"
READY = "ready"            # data complete and sealed; awaits adjudication
COMMITTED = "committed"    # adjudicated winner; manifest row exists
SUPERSEDED = "superseded"  # lost adjudication; data is garbage
CANCELLED = "cancelled"    # deliberately preempted (policy), never publishes
ABORTED = "aborted"        # owner died mid-attempt; data never sealed

LIVE = (RUNNING, READY)
TERMINAL_TASK = (COMMITTED, SUPERSEDED, CANCELLED)

# Commit outcomes
COMMITTED_BY_US = "committed-by-us"
ALREADY_OURS = "already-ours"
REJECTED = "rejected"

SCHEMA = """
PRAGMA journal_mode=WAL;
PRAGMA synchronous=FULL;

CREATE TABLE IF NOT EXISTS tasks (
    task_id      TEXT PRIMARY KEY,
    partition    INTEGER NOT NULL,
    version      TEXT NOT NULL,
    payload      TEXT NOT NULL,
    state        TEXT NOT NULL,
    created_ns   INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS attempts (
    task_id      TEXT NOT NULL,
    attempt_no   INTEGER NOT NULL,
    token        TEXT NOT NULL,
    instance     TEXT NOT NULL,
    kind         TEXT NOT NULL,           -- primary | shadow | retry
    state        TEXT NOT NULL,
    version      TEXT NOT NULL,
    scratch      TEXT NOT NULL,
    data_path    TEXT,
    sha256       TEXT,
    claimed_ns   INTEGER NOT NULL,
    sealed_ns    INTEGER,
    PRIMARY KEY (task_id, attempt_no)
);

CREATE TABLE IF NOT EXISTS manifest (
    task_id      TEXT PRIMARY KEY,
    attempt_no   INTEGER NOT NULL,
    version      TEXT NOT NULL,
    data_path    TEXT NOT NULL,
    sha256       TEXT NOT NULL,
    committed_ns INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS events (
    seq        INTEGER PRIMARY KEY AUTOINCREMENT,
    task_id    TEXT,
    attempt_no INTEGER,
    kind       TEXT NOT NULL,
    detail     TEXT,
    at_ns      INTEGER NOT NULL
);
"""


@dataclass(frozen=True)
class Attempt:
    task_id: str
    attempt_no: int
    token: str
    instance: str
    kind: str
    state: str
    version: str
    scratch: str
    data_path: Optional[str]
    sha256: Optional[str]
    claimed_ns: int
    sealed_ns: Optional[int]


@dataclass(frozen=True)
class Manifest:
    task_id: str
    attempt_no: int
    version: str
    data_path: str
    sha256: str
    committed_ns: int


@dataclass(frozen=True)
class CommitResult:
    status: str
    attempt_no: int
    reason: str = ""

    @property
    def published_ours(self) -> bool:
        return self.status in (COMMITTED_BY_US, ALREADY_OURS)

    def __bool__(self) -> bool:
        return self.published_ours


class Store:
    """Connection-per-thread wrapper over one SQLite file."""

    def __init__(self, path: Path, manifest_dir: Path,
                 fault: "object | None" = None):
        self.path = Path(path)
        self.manifest_dir = Path(manifest_dir)
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self.manifest_dir.mkdir(parents=True, exist_ok=True)
        self._local = threading.local()
        self.fault = fault
        with self._connect() as conn:
            conn.executescript(SCHEMA)

    # ---- plumbing -------------------------------------------------------
    def _connect(self) -> sqlite3.Connection:
        conn = sqlite3.connect(
            self.path, timeout=30.0, isolation_level=None, check_same_thread=False
        )
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA busy_timeout=30000")
        return conn

    @property
    def conn(self) -> sqlite3.Connection:
        c = getattr(self._local, "conn", None)
        if c is None:
            c = self._connect()
            self._local.conn = c
        return c

    @contextmanager
    def tx(self) -> Iterator[sqlite3.Connection]:
        conn = self.conn
        conn.execute("BEGIN IMMEDIATE")
        try:
            yield conn
            conn.execute("COMMIT")
        except BaseException:
            try:
                conn.execute("ROLLBACK")
            except sqlite3.Error:
                pass
            raise

    def _event(self, c: sqlite3.Connection, kind: str, task_id=None,
               attempt_no=None, detail=None) -> None:
        c.execute(
            "INSERT INTO events(kind, task_id, attempt_no, detail, at_ns)"
            " VALUES (?,?,?,?,?)",
            (kind, task_id, attempt_no, detail, time.time_ns()),
        )

    def log(self, kind: str, *, task_id=None, attempt_no=None, detail=None) -> None:
        with self.tx() as c:
            self._event(c, kind, task_id, attempt_no, detail)

    def events(self) -> list[dict]:
        rows = self.conn.execute("SELECT * FROM events ORDER BY seq").fetchall()
        return [dict(r) for r in rows]

    def event_kinds(self) -> list[str]:
        return [e["kind"] for e in self.events()]

    def events_for(self, task_id: str) -> list[dict]:
        rows = self.conn.execute(
            "SELECT * FROM events WHERE task_id=? ORDER BY seq", (task_id,)
        ).fetchall()
        return [dict(r) for r in rows]

    def fault_hit(self, point: str, *, task_id=None, attempt_no=None,
                  token=None, **extra) -> None:
        if self.fault is not None:
            self.fault.hit(point, task_id=task_id, attempt_no=attempt_no,
                           token=token, **extra)

    # ---- task CRUD -------------------------------------------------------
    def add_task(self, task_id: str, partition: int, version: str,
                 payload: dict | str) -> None:
        text = payload if isinstance(payload, str) else json.dumps(
            payload, sort_keys=True)
        with self.tx() as c:
            c.execute(
                "INSERT INTO tasks(task_id, partition, version, payload, state, created_ns)"
                " VALUES (?,?,?,?,?,?)",
                (task_id, partition, version, text, PENDING, time.time_ns()),
            )
            self._event(c, "task-add", task_id, None, f"p{partition}/v{version}")

    def task_row(self, task_id: str) -> Optional[sqlite3.Row]:
        return self.conn.execute(
            "SELECT * FROM tasks WHERE task_id=?", (task_id,)
        ).fetchone()

    def task_state(self, task_id: str) -> Optional[str]:
        r = self.task_row(task_id)
        return None if r is None else r["state"]

    def tasks(self) -> list[sqlite3.Row]:
        return self.conn.execute(
            "SELECT * FROM tasks ORDER BY partition, task_id"
        ).fetchall()

    def force_state(self, task_id: str, state: str) -> None:
        with self.tx() as c:
            c.execute("UPDATE tasks SET state=? WHERE task_id=?", (state, task_id))

    # ---- attempts --------------------------------------------------------
    def attempts(self, task_id: str) -> list[Attempt]:
        rows = self.conn.execute(
            "SELECT * FROM attempts WHERE task_id=? ORDER BY attempt_no", (task_id,)
        ).fetchall()
        return [Attempt(**dict(r)) for r in rows]

    def attempt(self, task_id: str, attempt_no: int) -> Optional[Attempt]:
        r = self.conn.execute(
            "SELECT * FROM attempts WHERE task_id=? AND attempt_no=?",
            (task_id, attempt_no),
        ).fetchone()
        return None if r is None else Attempt(**dict(r))

    def claim(self, task_id: str, instance: str, kind: str, version: str,
              scratch: str) -> Attempt:
        """Issue the next attempt number and mark the task running.

        One IMMEDIATE transaction, so two schedulers racing cannot both
        claim attempt N.  Claiming does *not* revoke earlier attempts.
        """
        with self.tx() as c:
            cur = c.execute("SELECT state FROM tasks WHERE task_id=?",
                            (task_id,)).fetchone()
            if cur is None:
                raise KeyError(task_id)
            if cur["state"] in TERMINAL_TASK:
                raise RuntimeError(f"task {task_id} is terminal ({cur['state']})")
            prev = c.execute(
                "SELECT MAX(attempt_no) AS n FROM attempts WHERE task_id=?", (task_id,)
            ).fetchone()["n"]
            no = (prev or 0) + 1
            token = uuid.uuid4().hex
            c.execute(
                "INSERT INTO attempts(task_id, attempt_no, token, instance, kind,"
                " state, version, scratch, claimed_ns)"
                " VALUES (?,?,?,?,?,?,?,?,?)",
                (task_id, no, token, instance, kind, RUNNING, version, scratch,
                 time.time_ns()),
            )
            c.execute("UPDATE tasks SET state=? WHERE task_id=?", (RUNNING, task_id))
            self._event(c, "claim", task_id, no,
                        f"{kind}@{instance} v{version} tok={token[:8]}")
        self.fault_hit("after_claim", task_id=task_id, attempt_no=no, token=token)
        return self.attempt(task_id, no)  # type: ignore[return-value]

    def is_running(self, task_id: str, attempt_no: int, token: str) -> bool:
        """True iff this attempt still owns its own slot and is RUNNING.

        Deliberately ignores later attempts: a shadow or retry does not revoke
        a live candidate.  Revocation is explicit.
        """
        r = self.conn.execute(
            "SELECT state, token FROM attempts WHERE task_id=? AND attempt_no=?",
            (task_id, attempt_no),
        ).fetchone()
        return (r is not None and r["token"] == token and r["state"] == RUNNING)

    def seal(self, task_id: str, attempt_no: int, token: str,
             data_path: str, sha256: str) -> bool:
        """RUNNING -> READY, only by the attempt's own owner.

        A single conditional UPDATE is the linearization.  A cancelled,
        aborted, superseded, or already sealed attempt cannot seal again.
        """
        with self.tx() as c:
            task_state = c.execute(
                "SELECT state FROM tasks WHERE task_id=?", (task_id,)
            ).fetchone()["state"]
            if task_state in TERMINAL_TASK:
                self._event(c, "seal-rejected", task_id, attempt_no,
                            f"task-terminal:{task_state}")
                return False
            n = c.execute(
                "UPDATE attempts SET state=?, sealed_ns=?, data_path=?, sha256=?"
                " WHERE task_id=? AND attempt_no=? AND token=? AND state=?",
                (READY, time.time_ns(), data_path, sha256,
                 task_id, attempt_no, token, RUNNING),
            ).rowcount
            if n != 1:
                self._event(c, "seal-rejected", task_id, attempt_no, "not-running")
                return False
            self._event(c, "sealed", task_id, attempt_no, None)
        self.fault_hit("after_seal", task_id=task_id, attempt_no=attempt_no,
                       token=token)
        return True

    def ready_attempts(self, task_id: str) -> list[Attempt]:
        return [a for a in self.attempts(task_id) if a.state == READY]

    def supersede(self, task_id: str, keep_no: int, reason: str) -> list[int]:
        """Adjudication: every still-live non-keeper becomes SUPERSEDED once.

        Terminal losers (CANCELLED, ABORTED, SUPERSEDED) keep their reason.
        """
        out: list[int] = []
        with self.tx() as c:
            rows = c.execute(
                "SELECT attempt_no FROM attempts WHERE task_id=? AND attempt_no<>?"
                " AND state IN (?,?)",
                (task_id, keep_no, RUNNING, READY),
            ).fetchall()
            for r in rows:
                c.execute(
                    "UPDATE attempts SET state=? WHERE task_id=? AND attempt_no=?",
                    (SUPERSEDED, task_id, r["attempt_no"]),
                )
                out.append(r["attempt_no"])
            self._event(c, "adjudicated", task_id, keep_no,
                        f"{reason} losers={out}")
        return out

    def cancel(self, task_id: str, attempt_no: int, reason: str) -> bool:
        """Policy preemption.  Idempotent; only affects a live attempt."""
        with self.tx() as c:
            n = c.execute(
                "UPDATE attempts SET state=? WHERE task_id=? AND attempt_no=?"
                " AND state IN (?,?)",
                (CANCELLED, task_id, attempt_no, RUNNING, READY),
            ).rowcount
            if n:
                self._event(c, "cancelled", task_id, attempt_no, reason)
            return n == 1

    def mark_aborted(self, task_id: str, attempt_no: int, reason: str) -> bool:
        with self.tx() as c:
            n = c.execute(
                "UPDATE attempts SET state=? WHERE task_id=? AND attempt_no=?"
                " AND state=?", (ABORTED, task_id, attempt_no, RUNNING),
            ).rowcount
            if n:
                self._event(c, "aborted", task_id, attempt_no, reason)
            return n == 1

    # ---- manifest --------------------------------------------------------
    def manifest(self, task_id: str) -> Optional[Manifest]:
        r = self.conn.execute(
            "SELECT * FROM manifest WHERE task_id=?", (task_id,)
        ).fetchone()
        return None if r is None else Manifest(**dict(r))

    def manifest_path(self, task_id: str) -> Path:
        return self.manifest_dir / f"{safe_name(task_id)}.json"

    def commit(self, task_id: str, attempt_no: int, token: str,
               data_path: Optional[str] = None,
               sha256: Optional[str] = None) -> CommitResult:
        """Exactly-once publish protocol.

        Phase 1 (transaction, the linearization point):
          - verify the caller still owns the attempt slot (token + READY);
          - if no manifest row: insert one from the attempt's *sealed* path and
            digest -- caller-supplied values are only a cross-check.  This
            insert decides the winner.
          - if a manifest row exists: only the *same* attempt may claim
            success (idempotent replay); every other attempt is rejected, even
            if its data file exists and even if the visible file is missing.
        Phase 2 (outside the transaction): project the row to the visible
          manifest file with fsync + atomic rename.  Replay is idempotent.
        Phase 3: adjudicate losers.

        Caller-supplied ``data_path``/``sha256`` must equal the sealed values
        when given; otherwise the request is rejected.  This stops a stale or
        forged acknowledgement from publishing a manifest that points at bytes
        other than the ones the attempt sealed.
        """
        replay = False
        with self.tx() as c:
            row = c.execute(
                "SELECT a.state AS astate, a.token AS tok,"
                " a.data_path AS dpath, a.sha256 AS dsha, a.version AS ver"
                " FROM attempts a WHERE a.task_id=? AND a.attempt_no=?",
                (task_id, attempt_no),
            ).fetchone()
            if row is None or row["tok"] != token:
                self._event(c, "commit-rejected", task_id, attempt_no, "stale-token")
                return CommitResult(REJECTED, attempt_no, "stale-token")

            existing = c.execute(
                "SELECT * FROM manifest WHERE task_id=?", (task_id,)
            ).fetchone()
            if existing is not None:
                if existing["attempt_no"] == attempt_no:
                    self._event(c, "commit-idempotent", task_id, attempt_no, None)
                    replay = True
                else:
                    self._event(c, "commit-rejected", task_id, attempt_no,
                                f"already-committed:a{existing['attempt_no']}")
                    return CommitResult(REJECTED, attempt_no,
                                        "other-attempt-won")

            if replay:
                pass
            elif row["astate"] != READY:
                self._event(c, "commit-rejected", task_id, attempt_no,
                            f"state:{row['astate']}")
                return CommitResult(REJECTED, attempt_no, f"state:{row['astate']}")
            elif data_path is not None and data_path != row["dpath"]:
                self._event(c, "commit-rejected", task_id, attempt_no,
                            "sealed-data-path-mismatch")
                return CommitResult(REJECTED, attempt_no,
                                    "sealed-data-path-mismatch")
            elif sha256 is not None and sha256 != row["dsha"]:
                self._event(c, "commit-rejected", task_id, attempt_no,
                            "sealed-digest-mismatch")
                return CommitResult(REJECTED, attempt_no, "sealed-digest-mismatch")

            if not replay:
                c.execute(
                    "INSERT INTO manifest(task_id, attempt_no, version, data_path,"
                    " sha256, committed_ns) VALUES (?,?,?,?,?,?)",
                    (task_id, attempt_no, row["ver"], row["dpath"],
                     row["dsha"], time.time_ns()),
                )
                c.execute("UPDATE tasks SET state=? WHERE task_id=?",
                          (COMMITTED, task_id))
                c.execute("UPDATE attempts SET state=?"
                          " WHERE task_id=? AND attempt_no=?",
                          (COMMITTED, task_id, attempt_no))
                self._event(c, "committed-row", task_id, attempt_no, None)

        # Point of no return.  A crash here leaves a row without a visible
        # file; downstream sees nothing, and recovery replays the file.
        self.fault_hit("commit_before_visible", task_id=task_id,
                       attempt_no=attempt_no, token=token)
        self.write_visible(task_id)
        # A crash here leaves the visible file in place but the ack to the
        # scheduler undelivered.  Recovery, or a replay, must be a no-op.
        if not replay:
            self.fault_hit("commit_after_visible", task_id=task_id,
                           attempt_no=attempt_no, token=token)
            self.supersede(task_id, attempt_no, "committed")
            self.log("commit-returned", task_id=task_id, attempt_no=attempt_no)
            return CommitResult(COMMITTED_BY_US, attempt_no, "published")
        return CommitResult(ALREADY_OURS, attempt_no, "already-committed")

    def write_visible(self, task_id: str) -> None:
        m = self.manifest(task_id)
        if m is None:
            return
        write_json_atomic(
            self.manifest_path(task_id),
            {
                "task_id": task_id,
                "attempt_no": m.attempt_no,
                "version": m.version,
                "data_path": m.data_path,
                "data_sha256": m.sha256,
                "committed_ns": m.committed_ns,
            },
        )

    def visible_is(self, task_id: str) -> bool:
        m = self.manifest(task_id)
        if m is None:
            return False
        doc = read_json(self.manifest_path(task_id))
        return (
            doc is not None
            and doc.get("attempt_no") == m.attempt_no
            and doc.get("data_sha256") == m.sha256
        )

    def recover(self) -> dict[str, int]:
        """Start-up repair after a scheduler or committing worker crashed.

        1. If a manifest row exists but the visible file is missing/wrong,
           republish it.  This covers a crash between the deciding
           transaction and the file rename (``commit_before_visible``).
        2. Any still-RUNNING attempt is orphaned (its owner is gone) and
           becomes ABORTED; partial data is never sealed.
        3. With no manifest row yet, commit the highest-numbered READY
           attempt with its stored token and sealed digest.  This covers a
           crash *before* the deciding transaction and preserves a kept
           candidate when a shadow crashed.
        4. For every committed task, adjudicate leftover live attempts.
        """
        stats = {"republished": 0, "resumed": 0, "aborted": 0,
                 "finalized": 0, "skipped": 0}
        for t in self.tasks():
            tid = t["task_id"]
            m = self.manifest(tid)
            if m is not None:
                if not self.visible_is(tid):
                    self.write_visible(tid)
                    stats["republished"] += 1
                if self.supersede(tid, m.attempt_no, "recovery"):
                    stats["finalized"] += 1
                continue
            if t["state"] in TERMINAL_TASK:
                stats["skipped"] += 1
                continue
            attempts = self.attempts(tid)
            for a in attempts:
                if a.state == RUNNING:
                    self.mark_aborted(tid, a.attempt_no, "recovery:owner-dead")
                    stats["aborted"] += 1
            ready = [a for a in attempts
                     if a.state == READY and a.data_path and a.sha256]
            if ready:
                a = max(ready, key=lambda x: x.attempt_no)
                res = self.commit(tid, a.attempt_no, a.token,
                                  a.data_path, a.sha256)
                if res.published_ours:
                    stats["resumed"] += 1
                else:
                    stats["skipped"] += 1
            else:
                stats["skipped"] += 1
        return stats
