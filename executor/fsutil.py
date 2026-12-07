"""Filesystem helpers: digests and crash-safe atomic replacement."""

from __future__ import annotations

import hashlib
import json
import os
import re
import tempfile
from pathlib import Path
from typing import Any, Optional


def safe_name(value: str) -> str:
    """Make a task/attempt name usable as a single path component."""
    return re.sub(r"[^A-Za-z0-9_.-]", "_", value)


def digest_bytes(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def digest_file(path: Path, chunk: int = 1 << 20) -> str:
    h = hashlib.sha256()
    with open(path, "rb") as fh:
        while True:
            block = fh.read(chunk)
            if not block:
                break
            h.update(block)
    return h.hexdigest()


def fsync_dir(path: Path) -> None:
    """Persist a directory entry (rename/create) to disk."""
    try:
        fd = os.open(path, os.O_RDONLY)
    except OSError:
        return
    try:
        os.fsync(fd)
    except OSError:
        pass
    finally:
        os.close(fd)


def write_json_atomic(
    final_path: Path,
    payload: dict[str, Any],
    *,
    stage_path: Optional[Path] = None,
    fsync: bool = True,
) -> str:
    """Write JSON to a unique staging file, fsync, rename into place.

    Returns the sha256 of the exact bytes written.  If the process dies at any
    point, the final path is either absent/old (no new visibility) or contains
    the complete new bytes -- never a torn document.  A unique staging name
    keeps two concurrent replays from sharing (and truncating) one temp file.
    """
    data = json.dumps(payload, indent=2, sort_keys=True).encode("utf-8")
    final_path.parent.mkdir(parents=True, exist_ok=True)
    if stage_path is None:
        fd, name = tempfile.mkstemp(
            dir=final_path.parent, prefix=f".{final_path.name}.", suffix=".tmp"
        )
        os.close(fd)
        stage_path = Path(name)
    with open(stage_path, "wb") as fh:
        fh.write(data)
        fh.flush()
        if fsync:
            os.fsync(fh.fileno())
    os.replace(stage_path, final_path)
    if fsync:
        fsync_dir(final_path.parent)
    return digest_bytes(data)


def read_json(path: Path) -> Optional[dict[str, Any]]:
    try:
        with open(path, "rb") as fh:
            return json.loads(fh.read().decode("utf-8"))
    except (OSError, ValueError):
        return None
