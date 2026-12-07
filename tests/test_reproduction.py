"""Reproduce wrong publishes; show the protocol prevents them."""

from __future__ import annotations

import json
import tempfile
import unittest
from pathlib import Path

from executor import naive, scenarios as sc
from executor.downstream import DownstreamJob, read_task
from executor.invariants import assert_single_publish


class WrongPublishReproduction(unittest.TestCase):
    def test_naive_executor_really_publishes_twice(self):
        root = Path(tempfile.mkdtemp())
        r = naive.reproduce_wrong_publish(root)
        self.assertTrue(r["wrong_publish"])
        self.assertEqual(r["distinct_versions_seen_as_success"], ["v1", "v2"])
        self.assertEqual([x["version"] for x in r["reads"]], ["v1", "v2", "v1"])

    def test_correct_executor_never_shows_two_versions(self):
        run = sc.two_versions("keep_candidate")
        job = DownstreamJob(run.manifest_dir, run.data_root, run.root / "out.json")
        out = job.run(["t-two"])
        self.assertEqual(out["status"], "ok")
        self.assertEqual(len(out["versions"]), 1)
        # Re-read many times: stable.
        docs = [read_task(run.manifest_dir, "t-two", run.data_root)
                for _ in range(20)]
        self.assertEqual(len({d.version for d in docs}), 1)
        self.assertEqual(len({d.attempt_no for d in docs}), 1)
        assert_single_publish(run.store, "t-two")

    def test_late_loser_ack_does_not_change_the_read(self):
        run = sc.stale_ack()
        before = read_task(run.manifest_dir, "t-stale", run.data_root)
        self.assertEqual(run.late_result.status, "rejected")
        after = read_task(run.manifest_dir, "t-stale", run.data_root)
        self.assertEqual((before.version, before.attempt_no),
                         (after.version, after.attempt_no))


class DownstreamGate(unittest.TestCase):
    def test_two_complete_files_are_not_done_without_a_decision(self):
        g = sc.downstream_gate()
        self.assertEqual(sorted(g["naive_done"]),
                         ["a001-primary-vv1.json", "a002-shadow-vv2.json"])
        self.assertEqual(g["gated_status"], "absent")

    def test_downstream_blocks_until_manifest(self):
        run = sc.two_versions("cancel_old")
        job = DownstreamJob(run.manifest_dir, run.data_root, run.root / "o.json")
        out = job.run(["t-two", "t-absent"])
        self.assertEqual(out["status"], "blocked")
        self.assertIn("absent", out["reason"])

    def test_manifest_pointing_at_mismatched_data_is_torn(self):
        root = Path(tempfile.mkdtemp())
        (root / "manifests").mkdir()
        data = root / "d.json"
        data.write_text(json.dumps({"rows": []}))
        (root / "manifests" / "t.json").write_text(json.dumps({
            "task_id": "t", "attempt_no": 1, "version": "v1",
            "data_path": str(data), "data_sha256": "0" * 64}))
        res = read_task(root / "manifests", "t", root)
        self.assertEqual(res.status, "torn")


if __name__ == "__main__":
    unittest.main()
