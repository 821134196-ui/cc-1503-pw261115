"""Structural assertions for the two spawn policies."""

from __future__ import annotations

import unittest

from executor import scenarios as sc
from executor.invariants import assert_single_publish


class PolicyBehaviour(unittest.TestCase):
    def test_cancel_old_on_shadow_crash_requires_full_retry(self):
        run = sc.shadow_crash_cancel_old()
        attempts = run.store.attempts("t-crash")
        kinds = [a.kind for a in attempts]
        self.assertEqual(kinds, ["primary", "shadow", "retry"])
        self.assertEqual(attempts[0].state, "cancelled")
        self.assertIn(attempts[1].state, ("aborted", "superseded"))
        self.assertTrue(attempts[2].state == "committed")
        self.assertGreaterEqual(run.stats.retries, 1)
        assert_single_publish(run.store, "t-crash")

    def test_keep_candidate_on_shadow_crash_reuses_primary(self):
        run = sc.shadow_crash_keep()
        attempts = run.store.attempts("t-crash")
        self.assertEqual([a.kind for a in attempts], ["primary", "shadow"])
        self.assertEqual(attempts[0].state, "committed")
        self.assertEqual(attempts[1].state, "aborted")
        self.assertEqual(run.stats.retries, 0)
        self.assertEqual(run.stats.attempts, 2)
        # Only the shadow's partial rows are waste.
        self.assertEqual(run.stats.rows_published, run.stats.rows_worked
                         - run.stats.wasted_rows)
        self.assertLessEqual(run.stats.wasted_rows, 10)
        assert_single_publish(run.store, "t-crash")

    def test_cancel_old_abandons_primary_when_shadow_wins(self):
        run = sc.slow_shadow_success("cancel_old")
        attempts = run.store.attempts("t-slow")
        self.assertEqual(attempts[0].state, "cancelled")
        self.assertEqual(attempts[1].state, "committed")
        # The cancelled primary did not write its full row count.
        self.assertLess(run.stats.rows_worked, 2 * run.stats.rows_published)

    def test_keep_candidate_commits_first_finished(self):
        run = sc.slow_shadow_success("keep_candidate")
        attempts = run.store.attempts("t-slow")
        self.assertEqual(attempts[0].state, "committed")
        self.assertEqual(attempts[1].state, "superseded")
        self.assertTrue(run.store.visible_is("t-slow"))
        self.assertEqual(run.stats.losers_cleaned, 1)


if __name__ == "__main__":
    unittest.main()
