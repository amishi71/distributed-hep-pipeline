"""DAGMan POST script: decides node success/failure after the job exits.

Policy (see docs/dagman-vs-us.md):
  job exit 0   -> validate + atomic commit; invalid output => failure
  failure      -> permanent codes quarantine the task and exit 0 so the DAG
                  continues with partial results; otherwise exit 1 so DAGMan
                  retries, until retries are exhausted, then quarantine + exit 0.
"""
from __future__ import annotations

import time

from . import exitcodes as ec
from .commit import commit_attempt
from .config import Config
from .manifest import Manifest
from .paths import WorkDir
from .state import StateLog
from .tasks import load_task
from .util import read_json
from .validate.checks import validate_attempt


def latest_attempt(wd: WorkDir, task_id: str) -> int | None:
    root = wd.attempts_root(task_id)
    ks = [int(p.name[1:]) for p in root.glob("a*") if p.is_dir()] if root.exists() else []
    return max(ks) if ks else None


def postscript(wd: WorkDir, task_id: str, job_exit: int, retry: int, max_retries: int) -> int:
    cfg = Config.from_dict(read_json(wd.config))
    man = Manifest.load(wd.manifest)
    spec = load_task(wd, task_id)
    st = StateLog(wd)
    k = latest_attempt(wd, task_id) or 0
    cls = ec.classify(job_exit)
    st.append("launch", task_id=task_id, attempt=k, kind="dagman", handle="dagman")
    rt = 0.0
    sc = wd.attempt_dir(task_id, k) / "sidecar.json"
    if sc.exists():
        try:
            rt = read_json(sc).get("runtime_s", 0.0)
        except Exception:
            pass
    st.append("attempt_end", task_id=task_id, attempt=k, exit_code=job_exit, cls=cls, duration_s=rt, kind="dagman")
    reason = cls
    if job_exit == 0:
        res = validate_attempt(wd, cfg, man, spec, k, 0)
        st.append("validation", task_id=task_id, attempt=k, ok=res.ok, layers=res.layers, detail=res.summary()[:500])
        if res.ok:
            out = commit_attempt(wd, task_id, k, res.sidecar, "dagman")
            if out.won:
                st.append("committed", task_id=task_id, attempt=k, kind="dagman",
                          content_digest=out.record["content_digest"], events_out=out.record["events_out"])
            return 0
        reason = "validation"
    elif job_exit in ec.PERMANENT:
        st.append("quarantined", task_id=task_id, reason=f"permanent:{cls}")
        return 0
    st.append("attempt_failed", task_id=task_id, attempt=k, reason=reason, layers=[])
    if retry >= max_retries:
        st.append("quarantined", task_id=task_id, reason=f"retries_exhausted:{reason}")
        return 0
    st.append("retry_scheduled", task_id=task_id, failures=retry + 1, delay_s=0.0, reason=reason)
    return 1
