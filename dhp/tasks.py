"""Task graph definition: PREP -> SKIM[N] -> TRAIN -> APPLY[N] -> MERGE -> FINAL."""
from __future__ import annotations

from dataclasses import dataclass, asdict
from typing import Optional

from .manifest import Manifest
from .paths import WorkDir
from .util import atomic_write_json, read_json

STAGES = ["skim", "train", "apply"]     # PREP/MERGE/FINAL run in the orchestrator


@dataclass
class TaskSpec:
    task_id: str
    stage: str
    chunk_id: Optional[str]
    expected_events: int

    def to_dict(self):
        return asdict(self)


def build_tasks(man: Manifest) -> dict[str, list[TaskSpec]]:
    out: dict[str, list[TaskSpec]] = {s: [] for s in STAGES}
    for c in man.chunks:
        out["skim"].append(TaskSpec(f"skim_{c.chunk_id}", "skim", c.chunk_id, c.n_events))
    out["train"].append(TaskSpec("train", "train", None, 0))
    for c in man.chunks:
        out["apply"].append(TaskSpec(f"apply_{c.chunk_id}", "apply", c.chunk_id, c.n_events))
    return out


def write_task_files(wd: WorkDir, tasks: dict[str, list[TaskSpec]]) -> None:
    for specs in tasks.values():
        for t in specs:
            atomic_write_json(wd.task_file(t.task_id), t.to_dict())


def load_task(wd: WorkDir, task_id: str) -> TaskSpec:
    return TaskSpec(**read_json(wd.task_file(task_id)))
