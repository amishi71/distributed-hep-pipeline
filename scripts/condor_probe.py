#!/usr/bin/env python3
"""Probe a REAL HTCondor pool and check the assumptions dhp's HTCondor adapter makes.

Run it where condor_submit / condor_q / condor_history / condor_rm work:

    python scripts/condor_probe.py [--timeout 180] [--report probe_report.json]

It submits five tiny jobs (ok, exit 7, SIGKILL itself, sleeps then is condor_rm'd,
submitted on hold), polls them through dhp.backends.condor.CondorBackend, and prints
a PASS/FAIL table plus the raw ClassAds so you can see the real attribute names.
Paste the report into docs/verification.md. It has never been run against a real
pool by the author: expect the first run to find something.
"""
from __future__ import annotations

import argparse
import json
import os
import re
import subprocess
import sys
import tempfile
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from dhp.backends.base import JobSpec  # noqa: E402
from dhp.backends.condor import CondorBackend  # noqa: E402
from dhp.paths import WorkDir  # noqa: E402

PY = sys.executable
# name -> (argv after the interpreter, expected (state, exit_code) or a predicate description)
JOBS = {
    "ok":       (["-c", "print('ok')"],                                                     "finished with exit 0"),
    "exit7":    (["-c", "import sys; sys.exit(7)"],                                         "finished with exit 7"),
    "sigkill":  (["-c", "import os,signal; os.kill(os.getpid(), signal.SIGKILL)"],          "finished with a negative exit (-9)"),
    "removed":  (["-c", "import time; time.sleep(600)"],                                    "finished (removed) after condor_rm"),
}


def sh(argv, runner=None):
    runner = runner or (lambda a: _run(a))
    return runner(argv)


def _run(argv):
    p = subprocess.run(argv, capture_output=True, text=True)
    return p.returncode, p.stdout, p.stderr


def evaluate(name: str, status: dict) -> tuple[str, str]:
    """Pure function: (PASS|FAIL, reason) for one probe result. Unit-tested."""
    st, code, detail = status.get("state"), status.get("exit_code"), status.get("detail", "")
    if name == "ok":
        return ("PASS", "") if (st, code) == ("finished", 0) else ("FAIL", f"expected finished/0, got {st}/{code} {detail}")
    if name == "exit7":
        return ("PASS", "") if (st, code) == ("finished", 7) else ("FAIL", f"expected finished/7, got {st}/{code} {detail}")
    if name == "sigkill":
        ok = st == "finished" and code is not None and code < 0
        return ("PASS", f"exit {code}") if ok else ("FAIL", f"expected finished/negative, got {st}/{code} {detail}")
    if name == "removed":
        ok = st == "finished" and code is not None and code < 0 and "removed" in detail
        return ("PASS", "") if ok else ("FAIL", f"expected finished/negative/'removed', got {st}/{code} {detail}")
    if name == "held":
        ok = st == "finished" and code is not None and code < 0 and "held" in detail
        return ("PASS", detail) if ok else ("FAIL", f"expected finished/negative/'held', got {st}/{code} {detail}")
    return "FAIL", "unknown probe"


def run_probe(be: CondorBackend, workdir: WorkDir, timeout: float, poll_s: float = 2.0, runner=None) -> dict:
    run = runner or _run
    report = {"version": run(["condor_version"])[1].strip(), "jobs": {}, "raw": {}}
    handles, seen = {}, {}
    for i, (name, (args, _)) in enumerate(JOBS.items(), 1):
        spec = JobSpec(f"probe_{name}", 1, [PY] + args, {}, workdir.logs, timeout_s=timeout)
        handles[name] = be.submit(spec)
        seen[name] = []
    # a job submitted on hold, written by hand because the adapter never needs it
    sub = workdir.root / "condor" / "probe_held.sub"
    sub.write_text(f"universe = vanilla\nexecutable = {PY}\narguments = \"-c pass\"\nshould_transfer_files = NO\n"
                   f"hold = true\nqueue\n")
    rc, out, err = run(["condor_submit", str(sub)])
    m = re.search(r"submitted to cluster (\d+)", out)
    if rc != 0 or not m:
        report["jobs"]["held"] = {"verdict": "FAIL", "reason": f"condor_submit failed: {err.strip() or out.strip()}"}
    else:
        handles["held"] = m.group(1); seen["held"] = []
    deadline = time.time() + timeout
    finished: dict[str, dict] = {}
    cancelled = False
    while time.time() < deadline and len(finished) < len(handles):
        for name, h in handles.items():
            if name in finished:
                continue
            st = be.poll(h)
            if not seen[name] or seen[name][-1] != st.detail:
                seen[name].append(st.detail or st.state)
            if name == "removed" and st.state == "running" and not cancelled and st.detail in ("2", "1"):
                if st.detail == "2":                      # running: now remove it
                    be.cancel(h); cancelled = True
            if st.state == "finished":
                finished[name] = {"state": st.state, "exit_code": st.exit_code, "detail": st.detail}
        time.sleep(poll_s)
    for name, h in handles.items():
        res = finished.get(name, {"state": "running", "exit_code": None, "detail": "timeout waiting"})
        verdict, reason = evaluate(name, res)
        report["jobs"][name] = {"cluster": h, **res, "states_seen": seen[name], "verdict": verdict, "reason": reason}
        if name == "held":
            run(["condor_rm", h])
        rc, out, _ = run(["condor_history", "-json", "-limit", "1", "-constraint", f"ClusterId == {h}"])
        report["raw"][name] = out[:4000]
    rc, out, _ = run(["condor_q", "-help", "status"])
    report["condor_q_help_status"] = out[-1200:]
    rc, out, _ = run(["condor_submit_dag", "-help"])
    report["condor_submit_dag_available"] = rc == 0 or bool(out or _)
    return report


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--timeout", type=float, default=180)
    ap.add_argument("--report", default="condor_probe_report.json")
    a = ap.parse_args(argv)
    try:
        _run(["condor_version"])
    except FileNotFoundError:
        print("condor_version not found: run this where HTCondor's command-line tools are installed", file=sys.stderr)
        return 2
    wd = WorkDir(tempfile.mkdtemp(prefix="dhp-condor-probe-"))
    wd.logs.mkdir(parents=True, exist_ok=True)
    be = CondorBackend(wd)
    rep = run_probe(be, wd, a.timeout)
    Path(a.report).write_text(json.dumps(rep, indent=2))
    print(rep["version"])
    bad = 0
    for name, r in rep["jobs"].items():
        print(f"{r['verdict']:4}  {name:8} {r.get('states_seen', '')}  {r.get('reason', '')}")
        bad += r["verdict"] != "PASS"
    print(f"\nreport written to {a.report} (includes raw condor_history ads); {bad} failing probe(s)")
    return 1 if bad else 0


if __name__ == "__main__":
    sys.exit(main())
