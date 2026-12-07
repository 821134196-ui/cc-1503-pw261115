# Pointwise delivery: a small distributed batch executor with shadow replicas

A partition-wise batch job. Each task produces one **data file** and one
**externally visible manifest**. A slow partition is covered by an
**ephemeral replica (shadow)** running on another worker.

The hard requirement:

> When two versions of a task have both computed, **exactly one** may be
> published, and before the final decision no reader may treat the *other*
> version's data as success.

Everything below is implemented in `executor/` and exercised by `tests/`.

---

## 1. State model

Two stores with different roles:

| store | role | authority |
|---|---|---|
| SQLite `store.db` (`tasks`, `attempts`, `manifest`, `events`) | control store, single source of truth | **linearization point** |
| `manifests/<task>.json` | externally visible publication | **projection** of the `manifest` row |

The visible file is derived, never authoritative. It can briefly be absent
after a crash; it can never name two winners. Downstream reads **only** the
visible file. Nobody reads attempt data directly.

Attempt lifecycle:

```
RUNNING -> READY -> COMMITTED           (winner)
RUNNING -> CANCELLED                    (policy preemption)
RUNNING -> ABORTED                      (owner died; recovery)
RUNNING/READY -> SUPERSEDED             (lost the final decision)
```

Task lifecycle: `pending → running → committed`, with `committed` set inside
the same transaction that inserts the manifest row.

## 2. Attempt numbering

`attempts(task_id, attempt_no)` is a primary key; `attempt_no` is
`MAX(attempt_no)+1` computed **inside** a `BEGIN IMMEDIATE` transaction in
`Store.claim`. Consequences:

* two schedulers racing for the same task cannot both claim attempt *N*;
* a crash-retry is a **new** attempt, never a re-use of the dead one;
* a shadow is just another attempt — it does not inherit or replace the
  primary's number;
* every attempt carries an unforgeable `token` (UUID). Ownership checks are
  `(task_id, attempt_no, token)`, never "the newest attempt".

`is_running` deliberately ignores later attempts: **claiming a shadow does not
revoke the primary**. Revocation is explicit (`cancel`, `mark_aborted`,
`supersede`). This is what makes "keep the candidate" possible.

## 3. Commit protocol (`Store.commit`)

1. **Transaction (decides).**
   * caller's token must match the attempt row;
   * if a `manifest` row already exists:
     * same attempt → idempotent success (`already-ours`), no write;
     * any other attempt → rejected (`other-attempt-won`), **even if its data
       file is on disk** and **even if the visible file is currently missing**;
   * otherwise the attempt must be `READY`, and the caller-supplied path/digest
     must equal the **sealed** path/digest (`seal` recorded them);
   * insert the manifest row. The table's primary key on `task_id` is the
     linearization point: only one insertion can ever succeed.
2. **Fault point `commit_before_visible`.** The row exists; the visible file
   does not. Downstream therefore sees **absent**, not success.
3. **Publish.** Write a uniquely-named staging file, `fsync`, `rename`, `fsync`
   the directory. Replay is idempotent.
4. **Fault point `commit_after_visible`.** Visible file placed; the in-process
   acknowledgement to the scheduler has not been delivered.
5. **Adjudicate.** Every still-live non-winner attempt becomes `SUPERSEDED`.

Because the DB row is the linearization point, a crash in 2→3 leaves an
"invisible commit": `Store.recover` republishes it. A crash in 4→5 leaves the
visible file; recovery sees it is correct and does nothing.

### Stale acknowledgements

A commit request carries the attempt's token. If the attempt has since been
cancelled, superseded, or aborted, the transaction rejects it. If a *newer*
attempt already published, the request is rejected with
`other-attempt-won`. The caller's recency is never trusted; only the store's
state is. Two extra checks close the forgery holes: a mismatched `data_path`
or `sha256` is rejected even from a token-owning attempt
(`sealed-data-path-mismatch`, `sealed-digest-mismatch`).

## 4. Cleanup points

| policy | cleanup point | what is deleted |
|---|---|---|
| `cancel_old` | at shadow spawn | primary file, immediately (attempt is `CANCELLED`) |
| `keep_candidate` | after manifest exists | every loser file (`SUPERSEDED`/`ABORTED`) |
| crash recovery | after repair / re-decision | loser files of the decided task |

Deleting a loser before a decision exists would be wrong under
`keep_candidate`: that data may have to win if the shadow dies. The single
call site `Executor.cleanup_losers` refuses to act while
`manifest(task)` is `None`.

## 5. Downstream contract

`DownstreamJob` reads each task's visible manifest and requires a **valid**
manifest (parses, names a data file whose digest matches). Status is
`absent`/`torn`/`valid`; anything but `valid` blocks the whole downstream
job. Two complete data files on disk therefore do **not** mean "both done".

## 6. Shadow policy and crash handling

Primary runs; if still not finished after `slow_ms`, a shadow is spawned.

* `cancel_old`: primary is cancelled at spawn and its file removed. A shadow
  crash leaves nothing sealed → one bounded **retry** from scratch.
* `keep_candidate`: primary keeps running. If the shadow crashes, its own
  attempt is aborted while the primary proceeds; the primary wins with zero
  rework. If both finish, the earliest seal wins; the loser's file is removed
  post-decision.

**Invariant:** a live primary is never stolen from. `_abort_live` aborts only
the crashed attempt's kind.

## 7. Measured comparison (`python3 -m executor.compare`)

Workload: one task, 120 rows, ~1 ms/row (≈120 ms primary). Shadow spawned at
20 ms. Five runs per cell; numbers are averages.

| shape | policy | wall_ms | rows worked | wasted | waste% | retries |
|---|---|---:|---:|---:|---:|---:|
| shadow succeeds | cancel_old | 224 | 138 | 18 | 13 | 0 |
| shadow succeeds | keep_candidate | 216 | 240 | 120 | 50 | 0 |
| shadow crashes early | cancel_old | 223 | 141 | 21 | 15 | 1 |
| shadow crashes early | keep_candidate | 192 | 124 | 4 | 3 | 0 |
| shadow crashes late | cancel_old | 363 | 253 | 133 | 53 | 1 |
| shadow crashes late | keep_candidate | 214 | 235 | 115 | 49 | 0 |

Crossover, as designed:

* **shadow succeeds** → cancel-old is ~100 wasted rows cheaper: abandoning the
  slow primary avoids a duplicate finish. (keep-candidate wastes a full
  120-row secondary run; cancel-old wastes only the rows the primary wrote
  before it was cancelled.)
* **shadow crashes** → keep-candidate is cheaper *and* faster, because the kept
  primary is near completion (no full retry). The late-crash case narrows the
  waste gap because the aborted shadow had nearly finished; keep-candidate
  still avoids the retry and saves ~150 ms.

This is the tradeoff in one line: *cancel-old pays on shadow failure;
keep-candidate pays duplicate compute on shadow success.*

## 8. Reproduction of wrong publishes (`executor/naive.py`)

The naive implementation publishes whenever a data file exists, lets any late
ack overwrite the manifest, and lets downstream treat file existence as
success. `reproduce_wrong_publish` shows three consecutive "successful" reads
returning `v1, v2, v1` — two versions accepted for one partition. Tests assert
the naive model *does* fail and the real executor *does not*, so the protocol's
guarantees are demonstrated by contrast.

## 9. Files

```
executor/store.py        control store, claim/seal/commit/adjudicate/recover
executor/worker.py       attempt execution, ownership checks, sealing
executor/coordinator.py  slow detection, shadows, policy, cleanup, retries
executor/faults.py       crash / block / process-exit / deferred-ack injection
executor/commit_probe.py child process that dies at a chosen commit point
executor/downstream.py   versioned, manifest-gated read model
executor/naive.py        deliberately wrong executor for reproduction
executor/compare.py      cancel-old vs keep-candidate measurement
executor/scenarios.py    named failure scenarios used by the tests
executor/demo.py         12-task batch demo with slow partitions + crash
tests/                   protocol, repro, policy tests (stdlib unittest)
```

Run: `python3 -m unittest discover -s tests -v` and
`python3 -m executor.compare --runs 3`.

## 10. Limits

* SQLite models a durable coordinator; a real deployment would use a
  transactional metadata service with the same insert on `task_id`.
* The digest/path cross-check assumes `seal` actually measured the bytes it
  recorded (it does, in `Worker.run`, via `digest_file` after `fsync`).
* Shadow placement is abstract; the executor models a separate worker with an
  attempt row, not real scheduling or network isolation.
* `recover` is conservative: a READY attempt whose newer sibling is RUNNING is
  left alone; the newer attempt owns the task.
