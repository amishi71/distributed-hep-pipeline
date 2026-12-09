"""HTCondor adapter (condor_submit / condor_q / condor_history / condor_rm).

STATUS: unit-tested against a fake command runner; NOT run against a real
HTCondor pool. JobStatus codes, ExitCode/ExitSignal and the condor_history
flags were checked against the official docs; `condor_q -json -attributes`,
`-attributes` together with `-json`, the submit-file quoting and the
"submitted to cluster N." output line were not. Run scripts/condor_probe.py
against a real pool (docs/htcondor-smoke-test.md). Assumes a
shared filesystem (should_transfer_files = NO), which real grid sites do not
offer; see docs/limitations.
"""
from __future__ import annotations

import json
import re
import shlex
import subprocess
from typing import Callable

from ..paths import WorkDir
from .base import Backend, JobSpec, JobStatus
from .slurm import default_runner

Runner = Callable[[list[str]], tuple[int, str, str]]

# JobStatus: 1 Idle, 2 Running, 3 Removed, 4 Completed, 5 Held, 6 Transferring Output, 7 Suspended
ATTRS = "JobStatus,ExitCode,ExitBySignal,ExitSignal,HoldReason"


class CondorBackend(Backend):
    name = "condor"

    def __init__(self, wd: WorkDir, runner: Runner | None = None):
        self.wd, self.run = wd, runner or default_runner
        (wd.root / "condor").mkdir(parents=True, exist_ok=True)

    def submit_text(self, spec: JobSpec) -> str:
        base = spec.log_dir / f"{spec.task_id}.a{spec.attempt:03d}"
        env = " ".join(f"{k}={v}" for k, v in spec.env.items())
        args = " ".join(shlex.quote(a) for a in spec.argv[1:])
        return "\n".join([
            "universe = vanilla", f"executable = {spec.argv[0]}",
            f'arguments = "{args.replace(chr(34), chr(34) * 2)}"', f'environment = "{env}"',
            f"output = {base}.out", f"error = {base}.err", f"log = {base}.log",
            f"request_cpus = {spec.cpus}", f"request_memory = {spec.memory_mb}",
            "should_transfer_files = NO", "on_exit_hold = false", "queue", ""])

    def submit(self, spec: JobSpec) -> str:
        spec.log_dir.mkdir(parents=True, exist_ok=True)
        path = self.wd.root / "condor" / f"{spec.task_id}.a{spec.attempt:03d}.sub"
        path.write_text(self.submit_text(spec))
        rc, out, err = self.run(["condor_submit", str(path)])
        m = re.search(r"submitted to cluster (\d+)", out)
        if rc != 0 or not m:
            raise RuntimeError(f"condor_submit failed ({rc}): {err.strip() or out.strip()}")
        return m.group(1)

    def _ad(self, cluster: str):
        for cmd in (["condor_q", "-json", "-constraint", f"ClusterId == {cluster}", "-attributes", ATTRS],
                    ["condor_history", "-json", "-limit", "1", "-constraint", f"ClusterId == {cluster}",
                     "-attributes", ATTRS]):
            rc, out, _ = self.run(cmd)
            if rc == 0 and out.strip():
                try:
                    ads = json.loads(out)
                except json.JSONDecodeError:
                    continue
                if ads:
                    return ads[0]
        return None

    def poll(self, handle: str) -> JobStatus:
        ad = self._ad(handle)
        if ad is None:
            return JobStatus("running", detail="not visible yet")
        st = ad.get("JobStatus")
        if st in (1, 2, 6, 7):
            return JobStatus("running", detail=str(st))
        if st == 4:
            if ad.get("ExitBySignal"):
                return JobStatus("finished", -int(ad.get("ExitSignal", 9)), "signal")
            return JobStatus("finished", int(ad.get("ExitCode", 1)))
        if st == 5:                               # held: treat as a failed attempt and clean up
            self.run(["condor_rm", handle])
            return JobStatus("finished", -1, f"held: {ad.get('HoldReason', '')}")
        return JobStatus("finished", -1, "removed")

    def cancel(self, handle: str) -> None:
        self.run(["condor_rm", handle])
