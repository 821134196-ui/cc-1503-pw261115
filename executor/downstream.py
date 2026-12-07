"""Durable, versioned downstream read model.

Downstream consumers (e.g. a concatenation job) read the *visible* manifest
file, never the data file directly and never the DB.  Their output records
the version and attempt they consumed, so a wrong publish is detectable.

A consumer polls the manifest.  Until a manifest exists and is intact, the
consumer sees ``absent`` and must treat the task as not-yet-successful --
this is the rule that stops "version B's data file is there, so B is done"
from becoming a successful downstream read before the final adjudication.
"""

from __future__ import annotations

import json
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Optional

from .fsutil import digest_file, read_json, safe_name, write_json_atomic


@dataclass
class ReadResult:
    task_id: str
    status: str          # absent | valid | torn
    version: Optional[str] = None
    attempt_no: Optional[int] = None
    rows: int = 0
    data_sha256: Optional[str] = None


def read_task(manifest_dir: Path, task_id: str, data_root: Path) -> ReadResult:
    """One shot read of the externally visible view."""
    doc = read_json(manifest_dir / f"{safe_name(task_id)}.json")
    if doc is None:
        return ReadResult(task_id, "absent")
    data_path = Path(doc["data_path"])
    if not data_path.exists():
        return ReadResult(task_id, "torn", doc.get("version"),
                          doc.get("attempt_no"))
    actual = digest_file(data_path)
    if actual != doc.get("data_sha256"):
        return ReadResult(task_id, "torn", doc.get("version"),
                          doc.get("attempt_no"), data_sha256=actual)
    payload = json.loads(data_path.read_text())
    return ReadResult(
        task_id, "valid", doc.get("version"), doc.get("attempt_no"),
        rows=len(payload.get("rows", [])), data_sha256=actual,
    )


def wait_for_published(manifest_dir: Path, task_id: str, data_root: Path,
                       timeout: float = 10.0) -> ReadResult:
    deadline = time.monotonic() + timeout
    last = read_task(manifest_dir, task_id, data_root)
    while time.monotonic() < deadline:
        if last.status == "valid":
            return last
        time.sleep(0.005)
        last = read_task(manifest_dir, task_id, data_root)
    return last


@dataclass
class DownstreamJob:
    """Concatenating consumer that records which version it consumed."""

    manifest_dir: Path
    data_root: Path
    out_path: Path
    read_attempts: list = field(default_factory=list)

    def run(self, task_ids: list[str]) -> dict:
        versions: dict[str, str] = {}
        attempts: dict[str, int] = {}
        total_rows = 0
        for tid in task_ids:
            res = read_task(self.manifest_dir, tid, self.data_root)
            self.read_attempts.append(res)
            if res.status != "valid":
                return {
                    "status": "blocked",
                    "reason": f"{tid}:{res.status}",
                    "partial_versions": versions,
                }
            versions[tid] = res.version or "?"
            attempts[tid] = res.attempt_no or 0
            total_rows += res.rows
        out = {
            "status": "ok",
            "versions": versions,
            "attempts": attempts,
            "rows": total_rows,
        }
        write_json_atomic(
            self.out_path, out, stage_path=self.out_path.with_suffix(".staging"),
        )
        return out
