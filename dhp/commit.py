"""Atomic, exclusive commit of a validated attempt.

The winner's files are *copied* (new inodes) into a temp directory, re-verified,
then the directory is renamed to committed/<task>. rename() onto an existing
non-empty directory fails, so exactly one attempt can win a task. Copying (not
renaming the attempt directory) means a zombie process that still holds an open
file descriptor on the attempt's output cannot alter committed bytes.
"""
from __future__ import annotations

import errno
import os
import shutil
import time
from dataclasses import dataclass
from pathlib import Path

from .paths import WorkDir
from .util import atomic_write_json, fsync_dir, read_json, sha256_file


@dataclass
class CommitOutcome:
    won: bool
    record: dict | None = None
    reason: str = ""


def commit_attempt(wd: WorkDir, task_id: str, attempt: int, sidecar: dict, kind: str = "primary") -> CommitOutcome:
    dest = wd.committed_dir(task_id)
    if dest.exists():
        return CommitOutcome(False, reason="already committed")
    src = wd.attempt_dir(task_id, attempt)
    tmp = wd.committed_root / f".tmp.{task_id}.a{attempt:03d}.{os.getpid()}"
    shutil.rmtree(tmp, ignore_errors=True)
    tmp.mkdir(parents=True)
    try:
        out_name = sidecar["output_file"]
        for name in (out_name, "sidecar.json"):
            shutil.copyfile(src / name, tmp / name)
            with open(tmp / name, "rb") as f:
                os.fsync(f.fileno())
        if sha256_file(tmp / out_name) != sidecar["output_checksum"]:
            raise OSError("copy does not match validated checksum")
        rec = {"schema_version": 1, "task_id": task_id, "attempt": attempt, "kind": kind,
               "output_file": out_name, "file_sha256": sidecar["output_checksum"],
               "content_digest": sidecar["content_digest"], "events_in": sidecar["events_in"],
               "events_out": sidecar["events_out"], "events_rejected": sidecar["events_rejected"],
               "committed_at": time.time()}
        atomic_write_json(tmp / "commit.json", rec)
        fsync_dir(tmp)
        try:
            os.rename(tmp, dest)
        except OSError as e:
            if e.errno in (errno.ENOTEMPTY, errno.EEXIST):
                return CommitOutcome(False, reason="lost race")
            raise
        fsync_dir(wd.committed_root)
        for p in dest.iterdir():
            os.chmod(p, 0o444)
        return CommitOutcome(True, rec)
    finally:
        shutil.rmtree(tmp, ignore_errors=True)


def uncommit(wd: WorkDir, task_id: str, reason: str) -> Path | None:
    """Move a committed output out of the way (kept for forensics)."""
    dest = wd.committed_dir(task_id)
    if not dest.exists():
        return None
    for p in dest.iterdir():
        os.chmod(p, 0o644)
    wd.quarantine_dir.mkdir(parents=True, exist_ok=True)
    target = wd.quarantine_dir / f"{task_id}.{int(time.time() * 1000)}.{reason}"
    os.rename(dest, target)
    return target


def verify_committed(wd: WorkDir, task_id: str) -> bool:
    """Check-at-use: committed bytes still match the commit record."""
    d = wd.committed_dir(task_id)
    try:
        rec = read_json(d / "commit.json")
        return sha256_file(d / rec["output_file"]) == rec["file_sha256"]
    except Exception:
        return False
