"""Slurm adapter (sbatch / sacct / squeue / scancel).

STATUS: command construction and state mapping are unit-tested against a fake
command runner. It has NOT been run against a real Slurm cluster. Flags and
output formats here come from my reading of the Slurm docs and must be
verified (see docs/verification.md). Jobs are submitted individually (not as
job arrays) so each attempt has its own id; arrays are a later optimisation.
"""
from __future__ import annotations

import shlex
import subprocess
from pathlib import Path
from typing import Callable

from ..paths import WorkDir
from .base import Backend, JobSpec, JobStatus

Runner = Callable[[list[str]], tuple[int, str, str]]


def default_runner(argv: list[str]) -> tuple[int, str, str]:
    p = subprocess.run(argv, capture_output=True, text=True)
    return p.returncode, p.stdout, p.stderr


RUNNING = {"PENDING", "RUNNING", "CONFIGURING", "COMPLETING", "SUSPENDED", "REQUEUED", "RESIZING", "SIGNALING",
           "STAGE_OUT", "REQUEUE_HOLD", "REQUEUE_FED", "RESV_DEL_HOLD", "SPECIAL_EXIT"}


def _hms(seconds: float) -> str:
    s = max(int(seconds), 60)
    return f"{s // 3600}:{(s % 3600) // 60:02d}:{s % 60:02d}"


class SlurmBackend(Backend):
    name = "slurm"

    def __init__(self, wd: WorkDir, runner: Runner | None = None, partition: str | None = None,
                 account: str | None = None):
        self.wd, self.run, self.partition, self.account = wd, runner or default_runner, partition, account
        (wd.root / "slurm").mkdir(parents=True, exist_ok=True)

    def script_text(self, spec: JobSpec) -> str:
        base = spec.log_dir / f"{spec.task_id}.a{spec.attempt:03d}"
        lines = ["#!/bin/bash", f"#SBATCH --job-name=dhp-{spec.task_id}-a{spec.attempt}",
                 f"#SBATCH --output={base}.out", f"#SBATCH --error={base}.err",
                 f"#SBATCH --cpus-per-task={spec.cpus}", f"#SBATCH --mem={spec.memory_mb}M",
                 "#SBATCH --no-requeue"]
        if spec.timeout_s:
            lines.append(f"#SBATCH --time={_hms(spec.timeout_s + 60)}")
        if self.partition:
            lines.append(f"#SBATCH --partition={self.partition}")
        if self.account:
            lines.append(f"#SBATCH --account={self.account}")
        lines += [f"export {k}={shlex.quote(v)}" for k, v in spec.env.items()]
        lines.append("exec " + " ".join(shlex.quote(a) for a in spec.argv))
        return "\n".join(lines) + "\n"

    def submit(self, spec: JobSpec) -> str:
        spec.log_dir.mkdir(parents=True, exist_ok=True)
        path = self.wd.root / "slurm" / f"{spec.task_id}.a{spec.attempt:03d}.sh"
        path.write_text(self.script_text(spec))
        rc, out, err = self.run(["sbatch", "--parsable", str(path)])
        if rc != 0 or not out.strip():
            raise RuntimeError(f"sbatch failed ({rc}): {err.strip()}")
        return out.strip().split(";")[0]          # "<jobid>[;<cluster>]"

    def poll(self, handle: str) -> JobStatus:
        rc, out, _ = self.run(["sacct", "-j", handle, "-X", "-n", "-P", "-o", "State,ExitCode"])
        line = next((l for l in out.splitlines() if l.strip()), "")
        if rc != 0 or not line:                    # not in accounting yet: ask the queue
            rc, out, _ = self.run(["squeue", "-h", "-j", handle, "-o", "%T"])
            state = out.strip().split()[0] if out.strip() else ""
            return JobStatus("running", detail=state or "unknown (not yet visible)")
        state, _, exitcode = line.partition("|")
        state = state.split()[0].rstrip("+")
        if state in RUNNING:
            return JobStatus("running", detail=state)
        code_s, _, sig_s = exitcode.partition(":")
        code, sig = int(code_s or 0), int(sig_s or 0)
        if state == "COMPLETED":
            return JobStatus("finished", 0)
        if state == "FAILED":
            return JobStatus("finished", code if code else (-sig if sig else 1), "FAILED")
        # CANCELLED, TIMEOUT, NODE_FAIL, OUT_OF_MEMORY, PREEMPTED, BOOT_FAIL, DEADLINE, ...
        return JobStatus("finished", -(sig or 9), state)

    def cancel(self, handle: str) -> None:
        self.run(["scancel", handle])
