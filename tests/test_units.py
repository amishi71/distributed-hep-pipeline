import json
import tempfile
import unittest
from pathlib import Path

import numpy as np

from tests.helpers import ROOT  # noqa: F401  (sets sys.path)
from dhp.config import Config
from dhp.faults.injector import FaultSpec, Injector, Scenario
from dhp.jobs import classifier as clf
from dhp.monitor import straggler as strag
from dhp.config import StragglerCfg
from dhp.state import StateLog, replay
from dhp.paths import WorkDir
from dhp.util import content_digest, unit_hash


class TestConfig(unittest.TestCase):
    def test_typo_is_an_error(self):
        with self.assertRaises(KeyError):
            Config.from_dict({"exec": {"slotz": 3}})
        with self.assertRaises(KeyError):
            Config.from_dict({"nope": 1})

    def test_replace_dotted_and_roundtrip(self):
        c = Config().replace(**{"exec.slots": 9})
        self.assertEqual(c.exec.slots, 9)
        self.assertEqual(Config.from_dict(c.to_dict()), c)

    def test_profiles_load(self):
        for n in ("ci", "experiment", "showcase"):
            Config.load(ROOT / "configs" / f"{n}.yaml")


class TestUtil(unittest.TestCase):
    def test_unit_hash_deterministic_and_uniform(self):
        self.assertEqual(unit_hash(1, "a"), unit_hash(1, "a"))
        xs = np.array([unit_hash("k", i) for i in range(5000)])
        self.assertTrue(0.45 < xs.mean() < 0.55 and xs.min() >= 0 and xs.max() < 1)

    def test_content_digest_ignores_key_order_but_not_values(self):
        a = {"x": np.arange(5.0), "y": np.ones(3)}
        b = {"y": np.ones(3), "x": np.arange(5.0)}
        self.assertEqual(content_digest(a), content_digest(b))
        b["x"] = b["x"] + 1e-12
        self.assertNotEqual(content_digest(a), content_digest(b))


class TestStraggler(unittest.TestCase):
    cfg = StragglerCfg(k=4.0, floor_factor=2.0, min_abs_s=1.0, min_completed=4, min_completed_frac=0.25)

    def test_inactive_until_enough_siblings(self):
        self.assertIsNone(strag.threshold([1, 1, 1], 100, self.cfg))          # < min_completed
        self.assertIsNone(strag.threshold([1] * 10, 100, self.cfg))           # < 25% of 100
        self.assertIsNotNone(strag.threshold([1] * 25, 100, self.cfg))

    def test_floor_applies_when_runtimes_identical(self):
        # MAD = 0, so the floor (2x median = 6) dominates
        self.assertAlmostEqual(strag.threshold([3.0] * 8, 8, self.cfg), 6.0)

    def test_robust_to_one_outlier_in_history(self):
        t = strag.threshold([2, 2, 2.1, 1.9, 2, 2.05, 90], 7, self.cfg)
        self.assertLess(t, 10)                                                  # mean-based would be ~14+

    def test_find(self):
        hits = strag.find([2.0] * 8, [("a", 3.0), ("b", 50.0)], 8, self.cfg)
        self.assertEqual([h.key for h in hits], ["b"])


class TestInjector(unittest.TestCase):
    def inj(self, sc, task="skim_c0001", attempt=1):
        return Injector(sc, task, "skim", task.split("_")[1], attempt, Path(tempfile.mkdtemp()))

    def test_unknown_kind_rejected(self):
        with self.assertRaises(ValueError):
            FaultSpec(kind="bogus")

    def test_decisions_reproducible_and_seed_dependent(self):
        mk = lambda seed: Scenario("s", seed, [FaultSpec("kill_midrun", p=0.5)])
        a = [bool(self.inj(mk(1), f"skim_c{i:04d}")._active) for i in range(100)]
        b = [bool(self.inj(mk(1), f"skim_c{i:04d}")._active) for i in range(100)]
        c = [bool(self.inj(mk(2), f"skim_c{i:04d}")._active) for i in range(100)]
        self.assertEqual(a, b)
        self.assertNotEqual(a, c)
        self.assertTrue(30 < sum(a) < 70)

    def test_max_attempt_and_permanent(self):
        sc = Scenario("s", 1, [FaultSpec("kill_midrun", p=1.0, max_attempt=1)])
        self.assertTrue(self.inj(sc, attempt=1)._active)
        self.assertFalse(self.inj(sc, attempt=2)._active)
        perm = Scenario("s", 1, [FaultSpec("corrupt_input", p=0.5, permanent=True)])
        fired = {bool(self.inj(perm, "skim_c0003", attempt=a)._active) for a in range(1, 8)}
        self.assertEqual(len(fired), 1)                                         # same decision on every attempt

    def test_targeting_by_chunk(self):
        sc = Scenario("s", 1, [FaultSpec("kill_midrun", chunks=["c0003"])])
        self.assertTrue(self.inj(sc, "skim_c0003")._active)
        self.assertFalse(self.inj(sc, "skim_c0004")._active)

    def test_log_deduplicates(self):
        i = self.inj(Scenario("s", 1, [FaultSpec("corrupt_input", p=1.0, permanent=True)]))
        i.input_bytes(b"abcdefgh" * 20)
        i.input_bytes(b"abcdefgh" * 20)
        self.assertEqual(len(i.log), 1)


class TestClassifier(unittest.TestCase):
    def test_fit_deterministic_and_learns(self):
        rng = np.random.default_rng(0)
        X = rng.normal(size=(500, 5)); y = (X[:, 0] + 0.3 * rng.normal(size=500) > 0).astype(float)
        m1, m2 = clf.fit(X, y, 100, 0.5, 1e-3), clf.fit(X, y, 100, 0.5, 1e-3)
        self.assertEqual(content_digest(m1), content_digest(m2))
        self.assertGreater(clf.auc(y, clf.predict(m1, X)), 0.9)

    def test_auc_ties_and_perfect(self):
        y = np.array([0, 0, 1, 1.0])
        self.assertEqual(clf.auc(y, np.array([0.1, 0.2, 0.8, 0.9])), 1.0)
        self.assertEqual(clf.auc(y, np.array([0.5, 0.5, 0.5, 0.5])), 0.5)


class TestState(unittest.TestCase):
    def test_replay_and_torn_last_line(self):
        wd = WorkDir(tempfile.mkdtemp()); st = StateLog(wd)
        st.append("launch", task_id="t1", attempt=1)
        st.append("attempt_failed", task_id="t1", attempt=1, reason="x")
        st.append("committed", task_id="t1", attempt=2, content_digest="d")
        st.append("quarantined", task_id="t2", reason="bad")
        with open(wd.state, "ab") as f:
            f.write(b'{"ts": 1, "type": "committed", "task_id": "t3", "att')    # crash mid-write
        v = replay(st.read())
        self.assertEqual((v["t1"].status, v["t1"].failures, v["t1"].committed_attempt), ("committed", 1, 2))
        self.assertEqual(v["t2"].status, "quarantined")
        self.assertNotIn("t3", v)

    def test_invalidation_resets(self):
        wd = WorkDir(tempfile.mkdtemp()); st = StateLog(wd)
        st.append("committed", task_id="t", attempt=1, content_digest="d")
        st.append("commit_invalidated", task_id="t", reason="r")
        self.assertEqual(replay(st.read())["t"].status, "pending")


if __name__ == "__main__":
    unittest.main()
