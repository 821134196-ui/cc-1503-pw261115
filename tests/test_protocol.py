"""Tests driven by the stdlib ``unittest`` runner (no third-party deps).

Run with:  python3 -m unittest discover -s tests -v
"""

from __future__ import annotations

import json
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

from executor import scenarios as sc
from executor.downstream import read_task
from executor.fsutil import digest_file, read_json
from executor.invariants import assert_losers_not_garbage, assert_single_publish
from executor.store import Store


PROJECT = Path(__file__).resolve().parents[1]


def new_store(tmp: Path) -> Store:
    return Store(tmp / "store.db", tmp / "manifests")


class AttemptNumberingTests(unittest.TestCase):
    def test_attempts_are_monotonic_and_never_reused(self):
        tmp = Path(tempfile.mkdtemp())
        s = new_store(tmp)
        s.add_task("t", 0, "v1", {})
        seen = []
        for kind in ("primary", "shadow", "retry"):
            a = s.claim("t", kind, kind, "v1", "x")
            seen.append(a.attempt_no)
            s.cancel("t", a.attempt_no, "test")
        self.assertEqual(seen, [1, 2, 3])

    def test_claim_after_commit_is_refused(self):
        tmp = Path(tempfile.mkdtemp())
        s = new_store(tmp)
        s.add_task("t", 0, "v1", {})
        a = s.claim("t", "w", "primary", "v1", "x")
        s.seal("t", a.attempt_no, a.token, "/tmp/x", "sha")
        s.commit("t", a.attempt_no, a.token, "/tmp/x", "sha")
        with self.assertRaises(RuntimeError):
            s.claim("t", "w2", "retry", "v1", "x")

    def test_seal_requires_current_token(self):
        tmp = Path(tempfile.mkdtemp())
        s = new_store(tmp)
        s.add_task("t", 0, "v1", {})
        a = s.claim("t", "w", "primary", "v1", "x")
        self.assertTrue(s.seal("t", 1, a.token, "/d", "h"))
        self.assertFalse(s.seal("t", 1, "wrong-token", "/d", "h"))
        self.assertFalse(s.seal("t", 1, a.token, "/d", "h"))  # already READY


class TwoVersionTests(unittest.TestCase):
    def test_one_winner_and_loser_not_readable(self):
        for policy in ("cancel_old", "keep_candidate"):
            with self.subTest(policy=policy):
                run = sc.two_versions(policy)
                doc = assert_single_publish(run.store, "t-two")
                assert_losers_not_garbage(run.store, "t-two")
                self.assertEqual(
                    [a.state for a in run.store.attempts("t-two")
                     if a.attempt_no != doc["attempt_no"]],
                    ["superseded"])
                # Visible manifest digest matches the published data file.
                m = run.store.manifest("t-two")
                self.assertEqual(digest_file(Path(m.data_path)), m.sha256)

    def test_second_commit_cannot_overwrite_first(self):
        tmp = Path(tempfile.mkdtemp())
        s = new_store(tmp)
        s.add_task("t", 0, "v1", {})
        data = tmp / "d"
        data.mkdir()
        p1 = data / "v1.json"
        p2 = data / "v2.json"
        p1.write_text('{"rows":[]}')
        p2.write_text('{"rows":[]}')
        a1 = s.claim("t", "w", "primary", "v1", "x")
        s.seal("t", 1, a1.token, str(p1), digest_file(p1))
        a2 = s.claim("t", "s", "shadow", "v2", "y")
        s.seal("t", 2, a2.token, str(p2), digest_file(p2))
        r1 = s.commit("t", 1, a1.token, str(p1), digest_file(p1))
        r2 = s.commit("t", 2, a2.token, str(p2), digest_file(p2))
        self.assertNotEqual(r1.status, "rejected")
        self.assertEqual(r2.status, "rejected")
        self.assertEqual(s.manifest("t").attempt_no, 1)
        self.assertTrue(s.visible_is("t"))


class StaleAckTests(unittest.TestCase):
    def test_late_loser_ack_is_rejected_and_manifest_unchanged(self):
        run = sc.stale_ack()
        before = read_json(run.store.manifest_path("t-stale"))
        late = run.late_result
        self.assertEqual(late.status, "rejected")
        self.assertFalse(late.published_ours)
        after = read_json(run.store.manifest_path("t-stale"))
        self.assertEqual(before, after)
        self.assertEqual(run.store.manifest("t-stale").attempt_no,
                         run.winner_attempt)
        assert_single_publish(run.store, "t-stale")

    def test_repeated_ack_from_winner_is_idempotent_not_double_publish(self):
        tmp = Path(tempfile.mkdtemp())
        s = new_store(tmp)
        s.add_task("t", 0, "v1", {})
        p = tmp / "d.json"
        p.write_text('{"rows":[]}')
        a = s.claim("t", "w", "primary", "v1", "x")
        s.seal("t", 1, a.token, str(p), digest_file(p))
        r1 = s.commit("t", 1, a.token, str(p), digest_file(p))
        r2 = s.commit("t", 1, a.token, str(p), digest_file(p))
        self.assertEqual(r1.status, "committed-by-us")
        self.assertEqual(r2.status, "already-ours")
        self.assertEqual(len([x for x in s.events()
                              if x["kind"] == "committed-row"]), 1)

    def test_stale_token_after_new_attempt_is_rejected(self):
        tmp = Path(tempfile.mkdtemp())
        s = new_store(tmp)
        s.add_task("t", 0, "v1", {})
        a1 = s.claim("t", "w", "primary", "v1", "x")
        s.seal("t", 1, a1.token, "/d1", "h1")
        a2 = s.claim("t", "s", "shadow", "v1", "y")
        s.seal("t", 2, a2.token, "/d2", "h2")
        # Using a.superseded stale token object for a different attempt
        bad = s.commit("t", 1, a2.token, "/d1", "h1")
        self.assertEqual(bad.status, "rejected")
        self.assertIn("stale-token", bad.reason)
        self.assertIsNone(s.manifest("t"))


class ProcessAbortTests(unittest.TestCase):
    """Commit aborted in a real child process, then recovery in the parent."""

    def _probe(self, root: Path, point: str) -> int:
        return subprocess.run(
            [sys.executable, "-m", "executor.commit_probe", "--root", str(root),
             "--task", "t-abort", "--version", "v1", "--rows", "15",
             "--fault-point", point],
            cwd=str(PROJECT), capture_output=True, text=True).returncode

    def test_abort_before_visible_is_repaired(self):
        root = Path(tempfile.mkdtemp())
        Store(root / "store.db", root / "manifests").add_task(
            "t-abort", 0, "v1", {})
        self.assertEqual(self._probe(root, "commit_before_visible"), 93)
        s = Store(root / "store.db", root / "manifests")
        m = s.manifest("t-abort")
        self.assertIsNotNone(m, "row must have been committed before the abort")
        self.assertFalse(s.visible_is("t-abort"),
                         "no externally visible publish before repair")
        self.assertEqual(read_task(root / "manifests", "t-abort",
                                   root / "data").status, "absent")
        stats = s.recover()
        self.assertEqual(stats["republished"], 1)
        self.assertTrue(s.visible_is("t-abort"))
        # downstream sees exactly the committed attempt
        self.assertEqual(json.loads(s.manifest_path("t-abort").read_text())
                         ["attempt_no"], m.attempt_no)

    def test_abort_after_visible_needs_no_republish(self):
        root = Path(tempfile.mkdtemp())
        Store(root / "store.db", root / "manifests").add_task(
            "t-abort", 0, "v1", {})
        self.assertEqual(self._probe(root, "commit_after_visible"), 93)
        s = Store(root / "store.db", root / "manifests")
        self.assertTrue(s.visible_is("t-abort"),
                        "visible publish happened before the abort")
        stats = s.recover()
        self.assertEqual(stats["republished"], 0)
        self.assertEqual(stats["resumed"], 0)
        # idempotent replay: still one row, one file
        self.assertEqual(s.events().count(next(
            e for e in s.events() if e["kind"] == "committed-row")), 1)

    def test_worker_crash_mid_write_never_publishes_partial(self):
        root = Path(tempfile.mkdtemp())
        Store(root / "store.db", root / "manifests").add_task("t", 0, "v1", {})
        script = PROJECT / "_crash_worker.py"
        script.write_text(
            "import os, sys, json\n"
            "from pathlib import Path\n"
            "from executor.coordinator import Executor\n"
            "from executor.faults import FaultInjector\n"
            "from executor.store import Store\n"
            "from executor.worker import Spec\n"
            "root = Path(sys.argv[1])\n"
            "f = FaultInjector()\n"
            "f.arm('worker_checkpoint', 'exit', match=lambda c: c.get('row') == 7)\n"
            "s = Store(root/'store.db', root/'manifests', fault=f)\n"
            "ex = Executor(s, root/'data', policy='keep_candidate', fault=f)\n"
            "ex.register(Spec('t', 0, 'v1', rows=20))\n"
            "try:\n"
            "    ex.work(Spec('t', 0, 'v1', rows=20), 'primary', 'w')\n"
            "except BaseException:\n"
            "    pass\n")
        rc = subprocess.run([sys.executable, str(script), str(root)],
                            cwd=str(PROJECT), capture_output=True,
                            text=True).returncode
        self.assertEqual(rc, 93, "child must die at the worker checkpoint")
        s = Store(root / "store.db", root / "manifests")
        self.assertIsNone(s.manifest("t"), "partial data must not be published")
        self.assertEqual(read_task(root / "manifests", "t", root / "data").status,
                         "absent")
        a = s.attempt("t", 1)
        self.assertEqual(a.state, "running")  # orphaned until recovery
        s.recover()
        self.assertEqual(s.attempt("t", 1).state, "aborted")
        # no data file was ever sealed
        self.assertIsNone(s.manifest("t"))


class ForgedAckTests(unittest.TestCase):
    def test_digest_mismatch_is_rejected(self):
        tmp = Path(tempfile.mkdtemp())
        s = new_store(tmp)
        s.add_task("t", 0, "v1", {})
        p = tmp / "d.json"
        p.write_text('{"rows":[]}')
        a = s.claim("t", "w", "primary", "v1", "x")
        s.seal("t", 1, a.token, str(p), digest_file(p))
        res = s.commit("t", 1, a.token, str(p), "0" * 64)
        self.assertEqual(res.status, "rejected")
        self.assertEqual(res.reason, "sealed-digest-mismatch")
        self.assertIsNone(s.manifest("t"))

    def test_path_mismatch_is_rejected(self):
        tmp = Path(tempfile.mkdtemp())
        s = new_store(tmp)
        s.add_task("t", 0, "v1", {})
        p1 = tmp / "one.json"
        p2 = tmp / "two.json"
        p1.write_text('{"rows":[]}')
        p2.write_text('{"rows":[]}')
        a = s.claim("t", "w", "primary", "v1", "x")
        s.seal("t", 1, a.token, str(p1), digest_file(p1))
        res = s.commit("t", 1, a.token, str(p2), digest_file(p1))
        self.assertEqual(res.reason, "sealed-data-path-mismatch")
        self.assertIsNone(s.manifest("t"))


if __name__ == "__main__":
    unittest.main()
