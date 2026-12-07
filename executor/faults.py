"""Deterministic-ish fault injection for the executor tests.

We model three failure classes that matter to the commit protocol:

* ``crash`` -- the process aborts at this point.  Implemented as a
  ``BaseException`` so ordinary ``except Exception`` recovery in the worker
  does not swallow it; the worker additionally skips cleanup when it sees
  ``SimulatedCrash`` (mimicking SIGKILL's no-finally behaviour).
* ``block`` -- the worker parks at this point until the test releases it.
  Used to make races repeatable (e.g. both versions ready before commit).
* ``defer`` -- the event is swallowed and handed back to the test, which
  decides when to deliver it.  Used for stale acknowledgements.

Faults are scoped by a predicate over the call context ``(name, ctx)`` so a
scenario can target exactly one attempt.
"""

from __future__ import annotations

import os
import threading
import time
from dataclasses import dataclass, field
from typing import Any, Callable, Optional

Context = dict[str, Any]
Predicate = Callable[[Context], bool]

CRASH = "crash"
BLOCK = "block"
DEFER = "defer"
EXIT = "exit"          # os._exit(93): models the whole process dying
NOOP = "noop"


class SimulatedCrash(BaseException):
    """Raised at a crash point.  Deliberately not an Exception subclass."""

    def __init__(self, point: str, ctx: Context):
        super().__init__(f"simulated crash at {point}")
        self.point = point
        self.ctx = ctx


@dataclass
class _Rule:
    action: str
    match: Optional[Predicate] = None
    once: bool = True
    fired: int = 0
    gate: threading.Event = field(default_factory=threading.Event)
    deferred: list[Context] = field(default_factory=list)


class FaultInjector:
    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._rules: dict[str, list[_Rule]] = {}
        self._hits: list[tuple[str, Context, float]] = []
        self._blocked: dict[str, int] = {}
        self._deferred: list[tuple[str, Context]] = []

    # ---- configuration -------------------------------------------------
    def arm(
        self,
        point: str,
        action: str = CRASH,
        *,
        match: Optional[Predicate] = None,
        once: bool = True,
    ) -> "FaultInjector":
        with self._lock:
            rule = _Rule(action=action, match=match, once=once)
            rule.gate.set()  # unblocked until somebody blocks the gate
            self._rules.setdefault(point, []).append(rule)
        return self

    def clear(self, point: Optional[str] = None) -> None:
        with self._lock:
            if point is None:
                self._rules.clear()
            else:
                self._rules.pop(point, None)

    # ---- runtime --------------------------------------------------------
    def hit(self, point: str, **ctx: Any) -> None:
        """Call at a fault point.  May raise SimulatedCrash or block."""
        rule = self._select(point, ctx)
        if rule is None:
            return
        if rule.action == NOOP:
            return
        if rule.action == CRASH:
            raise SimulatedCrash(point, ctx)
        if rule.action == DEFER:
            self._deferred.append((point, ctx))
            raise _Deferred(point, ctx)
        if rule.action == EXIT:
            os._exit(93)
        if rule.action == BLOCK:
            rule.gate.wait(timeout=30.0)

    def _select(self, point: str, ctx: Context) -> Optional[_Rule]:
        with self._lock:
            for rule in self._rules.get(point, []):
                if rule.once and rule.fired >= 1:
                    continue
                if rule.match is not None and not rule.match(ctx):
                    continue
                rule.fired += 1
                self._hits.append((point, dict(ctx), time.time_ns()))
                return rule
        return None

    # ---- test control ---------------------------------------------------
    def block(self, point: str, *, match: Optional[Predicate] = None,
              once: bool = False) -> None:
        """Make hits of *point* park until :meth:`release`."""
        with self._lock:
            rule = _Rule(action=BLOCK, match=match, once=once)
            rule.gate.clear()
            self._rules.setdefault(point, []).append(rule)

    def release(self, point: str) -> None:
        """Release every blocking rule at *point*."""
        with self._lock:
            for rule in self._rules.get(point, []):
                if rule.action == BLOCK:
                    rule.gate.set()

    def blocked_count(self, point: str) -> int:
        with self._lock:
            return sum(r.fired for r in self._rules.get(point, [])
                       if r.action == BLOCK)

    def wait_blocked(self, point: str, n: int, timeout: float = 10.0) -> bool:
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            if self.blocked_count(point) >= n:
                return True
            time.sleep(0.002)
        return self.blocked_count(point) >= n

    def take_deferred(self) -> list[tuple[str, Context]]:
        with self._lock:
            out, self._deferred = self._deferred, []
            return out

    def hits(self, point: Optional[str] = None) -> list[tuple[str, Context, float]]:
        with self._lock:
            return [(p, dict(c), t) for (p, c, t) in self._hits
                    if point is None or p == point]

    def reset(self) -> None:
        self.clear()
        with self._lock:
            self._hits.clear()
            self._deferred.clear()


class _Deferred(Exception):
    """Internal: returned via exception so callers do not enqueue the event."""

    def __init__(self, point: str, ctx: Context):
        self.point = point
        self.ctx = ctx
        super().__init__(point)
