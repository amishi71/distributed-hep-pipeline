"""Subprocess backend: used for tests, CI and `make demo` (no scheduler needed)."""
from __future__ import annotations

import os
import signal
import subprocess
from pathlib import Path

from .base import Backend, JobSpec, JobStatus


class LocalBackend(Backend):
    name = "local"

    def __init__(self):
        self._procs: dict[str, subprocess.Popen] = {}

    def submit(self, spec: JobSpec) -> str:
        spec.log_dir.mkdir(parents=True, exist_ok=True)
        base = spec.log_dir / f"{spec.task_id}.a{spec.attempt:03d}"
        out, err = open(f"{base}.out", "wb"), open(f"{base}.err", "wb")
        env = {**os.environ, **spec.env}
        p = subprocess.Popen(spec.argv, stdout=out, stderr=err, env=env, start_new_session=True)
        out.close(); err.close()
        h = str(p.pid)
        self._procs[h] = p
        return h

    def poll(self, handle: str) -> JobStatus:
        p = self._procs.get(handle)
        if p is None:
            return JobStatus("finished", None, "unknown handle")
        rc = p.poll()
        if rc is None:
            return JobStatus("running")
        return JobStatus("finished", rc)

    def cancel(self, handle: str) -> None:
        p = self._procs.get(handle)
        if p is None or p.poll() is not None:
            return
        try:
            os.killpg(p.pid, signal.SIGKILL)
        except ProcessLookupError:
            pass
        p.wait()

    def reap_orphan(self, handle: str, task_id: str) -> None:
        """Best effort after an orchestrator crash: kill a leftover job process."""
        try:
            pid = int(handle)
            cmd = Path(f"/proc/{pid}/cmdline").read_bytes().decode(errors="ignore")
            if "dhp.jobs.wrapper" in cmd and task_id in cmd:
                os.killpg(pid, signal.SIGKILL)
        except (ValueError, OSError):
            pass
