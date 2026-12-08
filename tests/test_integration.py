import json
import os
import signal
import subprocess
import sys
import time
import unittest
from collections import Counter

from tests import helpers as H
from dhp.chaos import committed_digests
from dhp.faults.injector import FaultSpec, Scenario
from dhp.paths import WorkDir
from dhp.state import StateLog


def sc(*faults, seed=1):
    return Scenario("test", seed, [FaultSpec(**f) for f in faults])


def launches(wd, task):
    return sum(1 for e in StateLog(wd).read() if e["type"] == "launch" and e["task_id"] == task)


class Base(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.cfg, cls.base, cls.base_wd = H.baseline()
        cls.base_digest = cls.base["hist_digest"]
        cls.base_tasks = committed_digests(cls.base_wd)

    def assertEqualsBaseline(self, rc, summ, wd):
        self.assertEqual(rc, 0, summ["coverage"])
        self.assertEqual(summ["coverage"]["event_fraction"], 1.0)
        self.assertEqual(summ["hist_digest"], self.base_digest)
        mine = committed_digests(wd)
        self.assertEqual({t for t in mine if mine[t] != self.base_tasks.get(t)}, set(), "task outputs differ from baseline")


class TestBaseline(Base):
    def test_complete_and_deterministic(self):
        self.assertEqual(self.base["coverage"]["chunks_fully_processed"], 6)
        rc, summ, wd = H.run(self.cfg)
        self.assertEqualsBaseline(rc, summ, wd)

    def test_train_metrics_present_and_labelled_as_demo(self):
        m = json.loads((self.base_wd.committed_dir("train") / "sidecar.json").read_text())["metrics"]
        self.assertTrue(0.5 < m["auc_train"] <= 1.0)
        self.assertIn("pipeline demonstration", m["note"])


class TestFaultRecovery(Base):
    def test_crashes_and_transient_exits_recover(self):
        s = sc(dict(kind="kill_midrun", chunks=["skim_c0001", "apply_c0002"], max_attempt=1),
               dict(kind="exit_transient", chunks=["skim_c0003"], max_attempt=2))
        rc, summ, wd = H.run(self.cfg, s)
        self.assertEqualsBaseline(rc, summ, wd)
        self.assertEqual(summ["run"]["failures_by_reason"], {"signal": 2, "transient": 2})
        self.assertEqual(summ["run"]["retries_scheduled"], 4)

    def test_every_silent_corruption_kind_is_caught_and_retried(self):
        s = sc(dict(kind="drop_events_exit0", chunks=["skim_c0000", "apply_c0001"], max_attempt=1),
               dict(kind="nan_fill", chunks=["skim_c0001", "apply_c0000"], max_attempt=1),
               dict(kind="truncate_output", chunks=["skim_c0002"], max_attempt=1),
               dict(kind="flip_bytes", chunks=["skim_c0003"], max_attempt=1),
               dict(kind="zero_length", chunks=["skim_c0004"], max_attempt=1),
               dict(kind="sidecar_lies", chunks=["skim_c0005"], max_attempt=1),
               dict(kind="swap_keys", chunks=["apply_c0002"], max_attempt=1))
        rc, summ, wd = H.run(self.cfg, s)
        self.assertEqualsBaseline(rc, summ, wd)
        self.assertEqual(summ["run"]["failures_by_reason"], {"validation": 9})
        self.assertEqual(summ["run"]["attempts_launched"], 13 + 9)       # 13 tasks + one retry per fault

    def test_permanent_bad_input_is_quarantined_without_retries_and_partial_is_correct(self):
        s = sc(dict(kind="corrupt_input", chunks=["c0002"], permanent=True, stages=["skim"]))
        rc, summ, wd = H.run(self.cfg, s)
        self.assertEqual(rc, 2)                                           # gate refuses incomplete coverage
        cov = summ["coverage"]
        self.assertEqual(cov["missing_chunks"], ["c0002"])
        self.assertAlmostEqual(cov["event_fraction"], 5 / 6, places=6)
        self.assertEqual(set(cov["quarantined"]), {"skim_c0002", "apply_c0002"})
        self.assertEqual(launches(wd, "skim_c0002"), 1)                   # no retry storm
        self.assertEqual(launches(wd, "apply_c0002"), 0)                  # never launched: upstream missing
        mine = committed_digests(wd)
        for t in (t for t in mine if t.startswith("skim_")):
            self.assertEqual(mine[t], self.base_tasks[t])
        rc2, summ2, _ = H.run(self.cfg, s, allow_partial=True)
        self.assertEqual(rc2, 0)

    def test_retries_exhausted_quarantines(self):
        s = sc(dict(kind="kill_midrun", chunks=["skim_c0001"]))           # every attempt dies
        rc, summ, wd = H.run(self.cfg, s)
        self.assertEqual(summ["coverage"]["quarantined"]["skim_c0001"], "retries_exhausted:signal")
        self.assertEqual(launches(wd, "skim_c0001"), self.cfg.exec.max_attempts)

    def test_late_writer_cannot_change_committed_output(self):
        s = sc(dict(kind="late_writer", p=1.0, params={"delay_s": 1.0}))
        rc, summ, wd = H.run(self.cfg, s)
        self.assertEqualsBaseline(rc, summ, wd)
        time.sleep(2.0)                                                   # let the zombies write
        from dhp.chaos import modified_after_commit
        from dhp.commit import verify_committed
        self.assertGreater(modified_after_commit(wd), 0, "no zombie write landed: test is vacuous")
        for t in committed_digests(wd):
            self.assertTrue(verify_committed(wd, t))
        self.assertEqual(committed_digests(wd), self.base_tasks)


class TestStragglersAndCanaries(Base):
    def test_speculation_beats_a_straggler(self):
        s = sc(dict(kind="straggler_sleep", chunks=["skim_c0004"], max_attempt=1, params={"seconds": 9}))
        rc, summ, wd = H.run(self.cfg, s)
        self.assertEqualsBaseline(rc, summ, wd)
        r = summ["run"]
        self.assertEqual((r["speculative_launched"], r["speculative_wins"], r["cancelled"]), (1, 1, 1))
        self.assertLess(r["makespan_s"], 8.0)                             # without speculation it is >= 9 s
        rc, off, _ = H.run(self.cfg.replace(**{"straggler.enabled": False}), s)
        self.assertEqual(off["run"]["speculative_launched"], 0)
        self.assertGreaterEqual(off["run"]["makespan_s"], 9.0)

    def test_single_task_stage_needs_the_absolute_timeout(self):
        """`train` has no siblings, so the statistical detector cannot see it; the opt-in timeout can."""
        s = sc(dict(kind="straggler_sleep", chunks=["train"], max_attempt=1, params={"seconds": 7}))
        rc, summ, wd = H.run(self.cfg, s)
        self.assertGreaterEqual(summ["run"]["makespan_s"], 7.0)                       # unprotected by default
        self.assertEqual(summ["run"]["speculative_launched"], 0)
        rc, summ, wd = H.run(self.cfg.replace(**{"straggler.singleton_timeout_s": 2.0}), s)
        self.assertEqualsBaseline(rc, summ, wd)
        self.assertEqual((summ["run"]["speculative_launched"], summ["run"]["speculative_wins"]), (1, 1))
        self.assertLess(summ["run"]["makespan_s"], 7.0)

    def test_canary_catches_a_drift_that_validators_cannot(self):
        s = sc(dict(kind="value_drift", chunks=["skim_c0001"], max_attempt=1))
        rc, summ, wd = H.run(self.cfg.replace(**{"canary.enabled": False}), s)
        self.assertEqual(rc, 0)                                           # the run "succeeds"...
        self.assertNotEqual(summ["hist_digest"], self.base_digest)        # ...with a silently wrong train/apply result
        rc, summ, wd = H.run(self.cfg.replace(**{"canary.enabled": True, "canary.fraction": 1.0}), s)
        self.assertEqualsBaseline(rc, summ, wd)
        self.assertEqual(summ["run"]["canary"].get("canary_replaced"), 1)

    def test_canary_cannot_see_a_systematic_error(self):
        """Limitation, stated as a test: re-execution only detects *non-reproducible* errors.
        A bug that corrupts every attempt identically agrees with itself, so nothing is flagged."""
        s = Scenario("t", 1, [FaultSpec("value_drift", chunks=["skim_c0002"])])      # every attempt drifts
        rc, summ, wd = H.run(self.cfg.replace(**{"canary.enabled": True, "canary.fraction": 1.0}), s)
        self.assertNotEqual(summ["hist_digest"], self.base_digest)
        self.assertEqual(summ["run"]["canary"].get("canary_mismatch"), None)


class TestResume(Base):
    def test_resuming_a_finished_run_does_no_new_work(self):
        from dhp.pipeline import run_pipeline
        cfg = self.cfg.replace(**{"canary.enabled": True, "canary.fraction": 0.5})
        rc, summ, wd = H.run(cfg)
        n_launch = sum(1 for e in StateLog(wd).read() if e["type"] == "launch")
        self.assertGreater(summ["run"]["canary"].get("canary_ok", 0), 0)
        rc2, summ2 = run_pipeline(cfg, wd.root, resume=True)
        self.assertEqual(rc2, 0)
        self.assertEqual(sum(1 for e in StateLog(wd).read() if e["type"] == "launch"), n_launch)
        self.assertEqual(summ2["hist_digest"], summ["hist_digest"])

    def test_orchestrator_sigkill_then_resume_matches_baseline(self):
        cfg = self.cfg.replace(**{"cost.sleep_s": 0.5})
        for kill_after in (1.2, 3.5):
            root = H.tmpdir()
            cfgf = root / "cfg.json"; cfgf.write_text(json.dumps(cfg.to_dict()))
            cmd = [sys.executable, "-m", "dhp", "run", "--config", str(cfgf), "--source", H.source(),
                   "--workdir", str(root / "run")]
            env = {**os.environ, "PYTHONPATH": str(H.ROOT)}
            p = subprocess.Popen(cmd, env=env, cwd=H.ROOT, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
                                 start_new_session=True)
            time.sleep(kill_after)
            os.kill(p.pid, signal.SIGKILL); p.wait()                      # leave the children orphaned
            wd = WorkDir(root / "run")
            before = {t for t, d in committed_digests(wd).items()}
            r = subprocess.run(cmd + ["--resume"], env=env, cwd=H.ROOT, capture_output=True, text=True)
            self.assertEqual(r.returncode, 0, r.stdout + r.stderr)
            self.assertEqual(committed_digests(wd), self.base_tasks)
            summ = json.loads((wd.results / "summary.json").read_text())
            self.assertEqual(summ["hist_digest"], self.base_digest)
            self.assertGreaterEqual(summ["run"]["resumes"], 1)
            for t in before:                                              # committed work is never redone
                self.assertEqual(launches(wd, t), 1, f"{t} re-run after resume (kill at {kill_after}s)")


if __name__ == "__main__":
    unittest.main()
