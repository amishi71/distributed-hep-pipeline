import json
import unittest
from pathlib import Path

from tests import helpers as H
from dhp.backends import dagman, mockdag
from dhp.backends.base import JobSpec
from dhp.backends.condor import CondorBackend
from dhp.backends.local import LocalBackend
from dhp.backends.slurm import SlurmBackend
from dhp.chaos import committed_digests
from dhp.faults.injector import FaultSpec, Scenario
from dhp.final import finalize
from dhp.manifest import Manifest
from dhp.merge import merge_results
from dhp.paths import WorkDir
from dhp.pipeline import prepare


class FakeRunner:
    """Scripted command runner: {argv[0]: callable(argv) -> (rc, out, err)}."""
    def __init__(self, **handlers):
        self.h, self.calls = handlers, []

    def __call__(self, argv):
        self.calls.append(argv)
        return self.h[argv[0]](argv)


def spec(tmp, task="skim_c0001", attempt=2):
    return JobSpec(task, attempt, ["/usr/bin/python3", "-m", "dhp.jobs.wrapper", "--task", task],
                   {"PYTHONPATH": "/opt/dhp"}, Path(tmp) / "logs", timeout_s=600)


class TestSlurm(unittest.TestCase):
    def setUp(self):
        self.wd = WorkDir(H.tmpdir() / "run")

    def test_submit_script_and_parse(self):
        r = FakeRunner(sbatch=lambda a: (0, "4242;cluster1\n", ""))
        be = SlurmBackend(self.wd, runner=r, partition="short")
        h = be.submit(spec(self.wd.root))
        self.assertEqual(h, "4242")
        self.assertEqual(r.calls[0][:2], ["sbatch", "--parsable"])
        txt = Path(r.calls[0][2]).read_text()
        for needle in ("#SBATCH --no-requeue", "#SBATCH --time=0:11:00", "#SBATCH --partition=short",
                       "#SBATCH --mem=1024M", "export PYTHONPATH=/opt/dhp", "exec /usr/bin/python3 -m dhp.jobs.wrapper"):
            self.assertIn(needle, txt)

    def test_submit_failure_raises(self):
        be = SlurmBackend(self.wd, runner=FakeRunner(sbatch=lambda a: (1, "", "invalid account")))
        with self.assertRaises(RuntimeError):
            be.submit(spec(self.wd.root))

    def test_state_mapping(self):
        def poll(sacct_line, squeue=""):
            r = FakeRunner(sacct=lambda a: (0, sacct_line, ""), squeue=lambda a: (0, squeue, ""))
            return SlurmBackend(self.wd, runner=r).poll("1")
        self.assertEqual(poll("RUNNING|0:0\n").state, "running")
        self.assertEqual(poll("PENDING|0:0\n").state, "running")
        s = poll("COMPLETED|0:0\n"); self.assertEqual((s.state, s.exit_code), ("finished", 0))
        s = poll("FAILED|3:0\n"); self.assertEqual(s.exit_code, 3)
        s = poll("FAILED|0:9\n"); self.assertEqual(s.exit_code, -9)
        s = poll("TIMEOUT|0:0\n"); self.assertEqual((s.state, s.exit_code < 0), ("finished", True))
        s = poll("CANCELLED by 123|0:0\n"); self.assertEqual(s.state, "finished")
        s = poll("OUT_OF_MEMORY|0:125\n"); self.assertTrue(s.exit_code < 0)
        s = poll("", squeue="PENDING\n"); self.assertEqual(s.state, "running")     # not in accounting yet

    def test_cancel(self):
        r = FakeRunner(scancel=lambda a: (0, "", ""))
        SlurmBackend(self.wd, runner=r).cancel("77")
        self.assertEqual(r.calls, [["scancel", "77"]])


class TestCondor(unittest.TestCase):
    def setUp(self):
        self.wd = WorkDir(H.tmpdir() / "run")

    def test_submit_file_and_cluster_parse(self):
        r = FakeRunner(condor_submit=lambda a: (0, "Submitting job(s).\n1 job(s) submitted to cluster 981.\n", ""))
        h = CondorBackend(self.wd, runner=r).submit(spec(self.wd.root))
        self.assertEqual(h, "981")
        txt = Path(r.calls[0][1]).read_text()
        for needle in ("universe = vanilla", "executable = /usr/bin/python3", "should_transfer_files = NO",
                       "environment = \"PYTHONPATH=/opt/dhp\"", "queue"):
            self.assertIn(needle, txt)

    def test_state_mapping_queue_then_history(self):
        def mk(q, hist=""):
            return CondorBackend(self.wd, runner=FakeRunner(
                condor_q=lambda a: (0, q, ""), condor_history=lambda a: (0, hist, ""), condor_rm=lambda a: (0, "", "")))
        self.assertEqual(mk(json.dumps([{"JobStatus": 2}])).poll("1").state, "running")
        self.assertEqual(mk(json.dumps([{"JobStatus": 1}])).poll("1").state, "running")
        s = mk("", json.dumps([{"JobStatus": 4, "ExitCode": 20}])).poll("1")
        self.assertEqual((s.state, s.exit_code), ("finished", 20))
        s = mk("", json.dumps([{"JobStatus": 4, "ExitBySignal": True, "ExitSignal": 9}])).poll("1")
        self.assertEqual(s.exit_code, -9)
        self.assertEqual(mk("", json.dumps([{"JobStatus": 3}])).poll("1").exit_code, -1)
        self.assertEqual(mk("", "").poll("1").state, "running")                     # not visible yet

    def test_held_job_is_removed_and_reported_failed(self):
        r = FakeRunner(condor_q=lambda a: (0, json.dumps([{"JobStatus": 5, "HoldReason": "memory"}]), ""),
                       condor_rm=lambda a: (0, "", ""))
        s = CondorBackend(self.wd, runner=r).poll("5")
        self.assertEqual(s.state, "finished"); self.assertIn("held", s.detail)
        self.assertIn(["condor_rm", "5"], r.calls)


class TestEngineOnFakeBatchSystem(unittest.TestCase):
    """The same engine drives a 'scheduler' whose submit/poll go through the adapter interfaces.
    Here the fake scheduler executes jobs locally, so this checks the engine<->adapter contract."""
    def test_pipeline_through_slurm_adapter_with_fake_commands(self):
        import subprocess, sys, os, itertools
        procs, ids = {}, itertools.count(100)
        wd_holder = {}

        def sbatch(argv):
            script = Path(argv[2]).read_text().splitlines()
            env = dict(os.environ); cmd = None
            for l in script:
                if l.startswith("export "):
                    k, _, v = l[7:].partition("="); env[k] = v.strip("'")
                if l.startswith("exec "):
                    import shlex; cmd = shlex.split(l[5:])
            jid = str(next(ids)); procs[jid] = subprocess.Popen(cmd, env=env, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
            return 0, jid + "\n", ""

        def sacct(argv):
            p = procs[argv[2]]; rc = p.poll()
            if rc is None: return 0, "RUNNING|0:0\n", ""
            return 0, ("COMPLETED|0:0\n" if rc == 0 else f"FAILED|{rc if rc > 0 else 0}:{-rc if rc < 0 else 0}\n"), ""

        def scancel(argv):
            procs[argv[1]].kill(); return 0, "", ""
        cfg = H.small_cfg(**{"data.max_chunks": 4})
        root = H.tmpdir() / "run"; wd = WorkDir(root)
        be = SlurmBackend(wd, runner=FakeRunner(sbatch=sbatch, sacct=sacct, scancel=scancel, squeue=lambda a: (0, "", "")))
        scen = Scenario("t", 1, [FaultSpec("kill_midrun", chunks=["skim_c0001"], max_attempt=1)])
        from dhp.pipeline import run_pipeline
        rc, summ = run_pipeline(cfg, root, scen, H.source(), backend=be)
        self.assertEqual(rc, 0)
        self.assertEqual(summ["run"]["failures_by_reason"], {"signal": 1})
        ref_cfg, ref, _ = H.baseline()
        # same 4-chunk config run locally must give the same digest
        rc2, ref4, _ = H.run(cfg)
        self.assertEqual(summ["hist_digest"], ref4["hist_digest"])


class TestDagMode(unittest.TestCase):
    def build(self, scenario=None, **over):
        cfg = H.small_cfg(**over)
        wd = WorkDir(H.tmpdir() / "run")
        man = prepare(cfg, wd, scenario, H.source())
        return cfg, wd, man, dagman.generate(wd, cfg, man)

    def test_dag_structure(self):
        cfg, wd, man, dag = self.build()
        nodes, parents, final, maxjobs = mockdag.parse(dag)
        n = len(man.chunks)
        self.assertEqual(len(nodes), 2 * n + 3)                       # skim + apply + train + merge + final
        self.assertEqual(final, "final"); self.assertEqual(maxjobs, cfg.exec.slots)
        self.assertEqual(parents["train"], {f"skim_c{i:04d}" for i in range(n)})
        for i in range(n):
            self.assertEqual(parents[f"apply_c{i:04d}"], {"train"})
            nd = nodes[f"skim_c{i:04d}"]
            self.assertEqual(nd["retry"], cfg.exec.max_attempts - 1)
            self.assertIn("$RETURN", nd["post"]); self.assertIn("$RETRY", nd["post"])
        text = dag.read_text()
        self.assertIn("NODE_STATUS_FILE", text); self.assertIn("JOBSTATE_LOG", text)

    def test_dag_run_with_faults_matches_engine_baseline(self):
        s = Scenario("t", 1, [FaultSpec("kill_midrun", chunks=["skim_c0001"], max_attempt=1),
                              FaultSpec("nan_fill", chunks=["apply_c0002"], max_attempt=1),
                              FaultSpec("drop_events_exit0", chunks=["skim_c0003"], max_attempt=2)])
        cfg, wd, man, dag = self.build(s)
        res = mockdag.run(dag)
        self.assertEqual(set(res["status"].values()), {"done"})
        self.assertEqual(res["retries_used"]["skim_c0001"], 1)
        self.assertEqual(res["retries_used"]["skim_c0003"], 2)
        info = merge_results(wd, cfg, man)
        rc, summ = finalize(wd, cfg, info)
        self.assertEqual(rc, 0)
        _, base, _ = H.baseline()
        self.assertEqual(summ["hist_digest"], base["hist_digest"])

    def test_dag_permanent_failure_gives_partial_not_a_dead_dag(self):
        s = Scenario("t", 1, [FaultSpec("corrupt_input", chunks=["c0002"], permanent=True, stages=["skim"])])
        cfg, wd, man, dag = self.build(s)
        res = mockdag.run(dag)
        # quarantine => POST exits 0 => the DAG keeps going; only the FINAL coverage gate fails
        self.assertEqual({n for n, st in res["status"].items() if st != "done"}, {"final"})
        self.assertEqual(res["retries_used"]["skim_c0002"], 0)
        info = merge_results(wd, cfg, man)
        self.assertEqual(info["coverage"]["missing_chunks"], ["c0002"])
        rc, _ = finalize(wd, cfg, info)
        self.assertEqual(rc, 2)
        self.assertEqual(finalize(wd, cfg, info, allow_partial=True)[0], 0)
        # with partial results allowed in the config, the whole DAG succeeds
        cfg2, wd2, man2, dag2 = self.build(s, **{"coverage.allow_partial": True})
        self.assertEqual(set(mockdag.run(dag2)["status"].values()), {"done"})

    def test_postscript_accepts_the_negative_return_values_dagman_uses_for_signals(self):
        """DAGMan reports a job killed by signal N as $RETURN = -N (and -1001/-1002 for submit failure /
        external removal). The POST script must parse those and treat them as retryable crashes."""
        from dhp import cli
        from dhp.state import StateLog
        cfg, wd, man, dag = self.build()
        for code in ("-9", "-1001", "-1002"):
            rc = cli.main(["postscript", "--workdir", str(wd.root), "--task", "skim_c0000",
                           "--job-exit", code, "--retry", "0", "--max-retries", "3"])
            self.assertEqual(rc, 1, code)                                    # non-zero => DAGMan retries
        rc = cli.main(["postscript", "--workdir", str(wd.root), "--task", "skim_c0000",
                       "--job-exit", "-9", "--retry", "3", "--max-retries", "3"])
        self.assertEqual(rc, 0)                                              # exhausted => quarantine, DAG continues
        q = [e for e in StateLog(wd).read() if e["type"] == "quarantined"]
        self.assertEqual(q[-1]["reason"], "retries_exhausted:signal")

    def test_dag_retries_exhausted_quarantines_instead_of_failing_dag(self):
        s = Scenario("t", 1, [FaultSpec("exit_transient", chunks=["skim_c0001"])])   # fails every attempt
        cfg, wd, man, dag = self.build(s)
        res = mockdag.run(dag)
        self.assertEqual(res["retries_used"]["skim_c0001"], cfg.exec.max_attempts - 1)
        self.assertEqual(res["status"]["skim_c0001"], "done")
        q = merge_results(wd, cfg, man)["coverage"]["quarantined"]
        self.assertEqual(q["skim_c0001"], "retries_exhausted:transient")


if __name__ == "__main__":
    unittest.main()
