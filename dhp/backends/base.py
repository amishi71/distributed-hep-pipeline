from __future__ import annotations

from dataclasses import dataclass, field
from pathlib import Path
from typing import Optional


@dataclass
class JobSpec:
    task_id: str
    attempt: int
    argv: list[str]
    env: dict[str, str]
    log_dir: Path
    timeout_s: float = 0.0
    cpus: int = 1
    memory_mb: int = 1024


@dataclass
class JobStatus:
    state: str                      # running | finished
    exit_code: Optional[int] = None  # finished only; negative = killed by signal
    detail: str = ""


class Backend:
    """Minimal scheduler interface the engine needs."""
    name = "abstract"

    def submit(self, spec: JobSpec) -> str: raise NotImplementedError
    def poll(self, handle: str) -> JobStatus: raise NotImplementedError
    def cancel(self, handle: str) -> None: raise NotImplementedError
    def reap_orphan(self, handle: str, task_id: str) -> None: return None
    def close(self) -> None: return None
