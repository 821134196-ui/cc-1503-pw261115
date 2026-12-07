"""A deliberately incorrect executor, used to reproduce wrong publishes.

It does the three things a naive pointwise executor does:

1. publishes the manifest as soon as *this* attempt's data file exists
   (no ownership check, no compare-and-publish);
2. lets a late acknowledgement from any attempt overwrite the manifest;
3. lets downstream treat "manifest file exists" as success without checking
   that it is stable across the final decision.

The tests run this and assert that it actually exhibits the failure, so the
correct executor's guarantees are demonstrated by contrast, not assumed.
"""

from __future__ import annotations

import json
from pathlib import Path
from .fsutil import digest_file, safe_name, write_json_atomic


def _data(root: Path, task: str, attempt: int, version: str) -> Path:
    return root / "data" / safe_name(task) / f"a{attempt:03d}-{version}.json"


def write_attempt(root: Path, task: str, attempt: int, version: str,
                  rows: int = 10) -> str:
    p = _data(root, task, attempt, version)
    p.parent.mkdir(parents=True, exist_ok=True)
    p.write_text(json.dumps({"rows": [{"i": i, "version": version}
                                      for i in range(rows)]}))
    return str(p)


def naive_publish(root: Path, task: str, attempt: int, version: str,
                  data_path: str) -> None:
    """Publish unconditionally: whoever calls last owns the manifest."""
    write_json_atomic(
        root / "manifests" / f"{safe_name(task)}.json",
        {"task_id": task, "attempt_no": attempt, "version": version,
         "data_path": data_path, "data_sha256": digest_file(Path(data_path))},
    )
    # no CAS, no token, no "already committed?" check


def naive_downstream(root: Path, task: str) -> dict:
    """Treat any existing, readable manifest as success."""
    doc = json.loads((root / "manifests" / f"{safe_name(task)}.json").read_text())
    p = Path(doc["data_path"])
    return {"status": "ok" if p.exists() else "missing",
            "version": doc["version"], "attempt": doc["attempt_no"]}


def reproduce_wrong_publish(root: Path, task: str = "t") -> dict:
    """Both versions finish; a stale ack from the loser arrives last.

    Under the naive protocol the manifest is republished for the loser after
    the winner was already visible, so two downstream reads return two
    different "successful" versions for one partition.
    """
    p1 = write_attempt(root, task, 1, "v1")
    p2 = write_attempt(root, task, 2, "v2")
    naive_publish(root, task, 1, "v1", p1)      # v1 becomes visible
    first = naive_downstream(root, task)
    naive_publish(root, task, 2, "v2", p2)      # v2 overwrites (no CAS)
    second = naive_downstream(root, task)
    naive_publish(root, task, 1, "v1", p1)      # stale ack replays v1
    third = naive_downstream(root, task)
    versions = {first["version"], second["version"], third["version"]}
    return {
        "reads": [first, second, third],
        "distinct_versions_seen_as_success": sorted(versions),
        "wrong_publish": len(versions) > 1,
    }
