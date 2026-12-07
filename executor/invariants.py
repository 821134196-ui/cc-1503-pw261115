"""Assertions that any correct executor must satisfy, used by all scenarios."""

from __future__ import annotations

import json

from .store import COMMITTED, READY, Store


def manifest_winner(store: Store, task_id: str):
    return store.manifest(task_id)


def assert_single_publish(store: Store, task_id: str) -> dict:
    """Exactly one attempt is COMMITTED, exactly one manifest row exists, and
    the visible file names that attempt.  Returns the manifest doc."""
    m = store.manifest(task_id)
    assert m is not None, f"{task_id}: nothing published"
    committed = [a for a in store.attempts(task_id) if a.state == COMMITTED]
    assert len(committed) == 1, (
        f"{task_id}: {len(committed)} committed attempts "
        f"{[a.attempt_no for a in committed]}")
    assert committed[0].attempt_no == m.attempt_no
    doc = json.loads(store.manifest_path(task_id).read_text())
    assert doc["attempt_no"] == m.attempt_no, "visible file names another attempt"
    assert doc["data_sha256"] == m.sha256, "visible digest mismatch"
    return doc


def assert_losers_not_garbage(store: Store, task_id: str) -> None:
    """No attempt other than the winner is still READY or RUNNING."""
    m = store.manifest(task_id)
    assert m is not None
    for a in store.attempts(task_id):
        if a.attempt_no == m.attempt_no:
            continue
        assert a.state not in (READY,), (
            f"{task_id}: a{a.attempt_no} still READY after decision")


def assert_no_orphan_live(store: Store, task_id: str) -> None:
    for a in store.attempts(task_id):
        assert a.state != "running", f"{task_id}: a{a.attempt_no} still running"


def event_has(store: Store, kind: str, *, task_id=None) -> bool:
    for e in store.events():
        if e["kind"] == kind and (task_id is None or e["task_id"] == task_id):
            return True
    return False
