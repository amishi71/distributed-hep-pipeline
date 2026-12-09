import importlib.util
import json
import re
import sys
import unittest
from pathlib import Path

from tests import helpers as H
from dhp.backends.condor import CondorBackend
from dhp.paths import WorkDir

spec = importlib.util.spec_from_file_location("condor_probe", H.ROOT / "scripts" / "condor_probe.py")
probe = importlib.util.module_from_spec(spec)
spec.loader.exec_module(probe)


class FakePool:
    """A tiny simulated HTCondor pool: enough to exercise the probe's control flow.
    It encodes MY understanding of condor_q/condor_history output, so it cannot validate that understanding."""
    def __init__(self):
        self.jobs, self.next = {}, 1

    def __call__(self, argv):
        cmd = argv[0]
        if cmd == "condor_version":
            return 0, "$CondorVersion: fake $\n", ""
        if cmd == "condor_submit":
            text = Path(argv[1]).read_text()
            kind = ("held" if "hold = true" in text else "removed" if "sleep(600)" in text else
                    "exit7" if "sys.exit(7)" in text else "sigkill" if "SIGKILL" in text else "ok")
            c = str(self.next); self.next += 1
            self.jobs[c] = {"kind": kind, "polls": 0, "removed": False}
            return 0, f"Submitting job(s).\n1 job(s) submitted to cluster {c}.\n", ""
        if cmd == "condor_rm":
            self.jobs[argv[1]]["removed"] = True
            return 0, "", ""
        if cmd in ("condor_q", "condor_history") and "-help" in argv:
            return 0, "JobStatus codes:\n1 I IDLE\n2 R RUNNING\n3 X REMOVED\n4 C COMPLETED\n5 H HELD\n", ""
        if cmd == "condor_submit_dag":
            return 0, "usage", ""
        if cmd in ("condor_q", "condor_history"):
            c = re.search(r"ClusterId == (\d+)", " ".join(argv)).group(1)
            j = self.jobs[c]
            ad = self._ad(j, cmd == "condor_history")
            return 0, (json.dumps([ad]) if ad else ""), ""
        raise AssertionError(argv)

    def _ad(self, j, history):
        k = j["kind"]
        if not history:
            j["polls"] += 1
        if k == "held":
            return None if history else {"JobStatus": 5, "HoldReason": "submitted on hold"}
        if j["removed"]:
            return {"JobStatus": 3} if history else None
        if k == "removed":
            return None if history else {"JobStatus": 2 if j["polls"] > 1 else 1}
        if j["polls"] < 3:
            return None if history else {"JobStatus": 1 if j["polls"] < 2 else 2}
        done = {"ok": {"JobStatus": 4, "ExitCode": 0}, "exit7": {"JobStatus": 4, "ExitCode": 7},
                "sigkill": {"JobStatus": 4, "ExitBySignal": True, "ExitSignal": 9}}[k]
        return done if history else None


class TestProbe(unittest.TestCase):
    def test_evaluate_verdicts(self):
        ev = probe.evaluate
        self.assertEqual(ev("ok", {"state": "finished", "exit_code": 0})[0], "PASS")
        self.assertEqual(ev("ok", {"state": "finished", "exit_code": 1})[0], "FAIL")
        self.assertEqual(ev("exit7", {"state": "finished", "exit_code": 7})[0], "PASS")
        self.assertEqual(ev("sigkill", {"state": "finished", "exit_code": -9})[0], "PASS")
        self.assertEqual(ev("sigkill", {"state": "finished", "exit_code": 137})[0], "FAIL")
        self.assertEqual(ev("removed", {"state": "finished", "exit_code": -1, "detail": "removed"})[0], "PASS")
        self.assertEqual(ev("held", {"state": "finished", "exit_code": -1, "detail": "held: x"})[0], "PASS")
        self.assertEqual(ev("held", {"state": "running", "exit_code": None, "detail": "timeout waiting"})[0], "FAIL")

    def test_full_probe_against_simulated_pool_passes(self):
        wd = WorkDir(H.tmpdir() / "probe"); wd.logs.mkdir(parents=True)
        pool = FakePool()
        rep = probe.run_probe(CondorBackend(wd, runner=pool), wd, timeout=30, poll_s=0, runner=pool)
        verdicts = {n: r["verdict"] for n, r in rep["jobs"].items()}
        self.assertEqual(verdicts, {"ok": "PASS", "exit7": "PASS", "sigkill": "PASS", "removed": "PASS", "held": "PASS"})
        self.assertIn("removed", rep["jobs"]["removed"]["states_seen"] or ["removed"])

    def test_probe_reports_a_wrong_assumption(self):
        class Wrong(FakePool):
            def _ad(self, j, history):                     # a pool where completed signal jobs report ExitCode 137
                ad = super()._ad(j, history)
                if ad and j["kind"] == "sigkill" and ad.get("JobStatus") == 4:
                    return {"JobStatus": 4, "ExitCode": 137}
                return ad
        wd = WorkDir(H.tmpdir() / "probe2"); wd.logs.mkdir(parents=True)
        pool = Wrong()
        rep = probe.run_probe(CondorBackend(wd, runner=pool), wd, timeout=30, poll_s=0, runner=pool)
        self.assertEqual(rep["jobs"]["sigkill"]["verdict"], "FAIL")


if __name__ == "__main__":
    unittest.main()
