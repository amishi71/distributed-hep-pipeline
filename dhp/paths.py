from __future__ import annotations

import os
from pathlib import Path


class WorkDir:
    """Layout of one pipeline run on (shared) storage."""

    def __init__(self, root: str | os.PathLike):
        self.root = Path(root).resolve()

    # frozen run description
    @property
    def config(self) -> Path: return self.root / "config.json"
    @property
    def scenario(self) -> Path: return self.root / "scenario.json"
    @property
    def manifest(self) -> Path: return self.root / "manifest.json"
    @property
    def inputs(self) -> Path: return self.root / "inputs"
    @property
    def tasks(self) -> Path: return self.root / "tasks"
    @property
    def logs(self) -> Path: return self.root / "logs"
    @property
    def state(self) -> Path: return self.root / "state" / "events.jsonl"
    @property
    def results(self) -> Path: return self.root / "results"
    @property
    def quarantine_dir(self) -> Path: return self.root / "quarantine"

    def task_file(self, task_id: str) -> Path:
        return self.tasks / f"{task_id}.json"

    def attempt_dir(self, task_id: str, attempt: int) -> Path:
        return self.root / "attempts" / task_id / f"a{attempt:03d}"

    def attempts_root(self, task_id: str) -> Path:
        return self.root / "attempts" / task_id

    def committed_dir(self, task_id: str) -> Path:
        return self.root / "committed" / task_id

    @property
    def committed_root(self) -> Path: return self.root / "committed"

    def ensure(self) -> None:
        for p in (self.inputs, self.tasks, self.logs, self.state.parent,
                  self.results, self.root / "attempts", self.committed_root):
            p.mkdir(parents=True, exist_ok=True)


def alloc_attempt(wd: WorkDir, task_id: str) -> int:
    """Atomically reserve the next attempt number (exclusive mkdir)."""
    wd.attempts_root(task_id).mkdir(parents=True, exist_ok=True)
    k = 1
    while True:
        try:
            os.mkdir(wd.attempt_dir(task_id, k))
            return k
        except FileExistsError:
            k += 1
