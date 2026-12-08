"""Append-only event log: the single source of truth for orchestration state.

Resume = replay. Appends take an exclusive flock so the orchestrator and DAGMan
POST scripts can write concurrently. A torn final line (crash mid-write) is
ignored on read.
"""
from __future__ import annotations

import fcntl
import json
import os
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from .paths import WorkDir


class StateLog:
    def __init__(self, wd: WorkDir):
        self.path = wd.state
        self.path.parent.mkdir(parents=True, exist_ok=True)

    def append(self, type: str, **fields: Any) -> None:
        line = (json.dumps({"ts": time.time(), "type": type, **fields}, sort_keys=True) + "\n").encode()
        fd = os.open(self.path, os.O_WRONLY | os.O_APPEND | os.O_CREAT, 0o644)
        try:
            fcntl.flock(fd, fcntl.LOCK_EX)
            os.write(fd, line)
            os.fsync(fd)
        finally:
            try:
                fcntl.flock(fd, fcntl.LOCK_UN)
            finally:
                os.close(fd)

    def read(self) -> list[dict]:
        if not self.path.exists():
            return []
        out = []
        with open(self.path, "rb") as f:
            for raw in f:
                try:
                    out.append(json.loads(raw))
                except json.JSONDecodeError:
                    continue            # torn write at crash time
        return out


@dataclass
class TaskView:
    task_id: str
    status: str = "pending"             # pending | committed | quarantined
    failures: int = 0
    committed_attempt: int | None = None
    content_digest: str | None = None
    quarantine_reason: str | None = None
    launched: int = 0


def replay(events: list[dict]) -> dict[str, TaskView]:
    tasks: dict[str, TaskView] = {}
    def tv(tid):
        return tasks.setdefault(tid, TaskView(tid))
    for e in events:
        t, tid = e["type"], e.get("task_id")
        if t == "launch":
            tv(tid).launched += 1
        elif t == "attempt_failed":
            tv(tid).failures += 1
        elif t == "committed":
            v = tv(tid)
            v.status, v.committed_attempt, v.content_digest = "committed", e["attempt"], e.get("content_digest")
        elif t == "quarantined":
            v = tv(tid)
            v.status, v.quarantine_reason = "quarantined", e.get("reason")
        elif t == "commit_invalidated":
            v = tv(tid)
            v.status, v.committed_attempt, v.content_digest = "pending", None, None
            v.failures = 0
    return tasks
