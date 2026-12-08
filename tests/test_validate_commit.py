import multiprocessing as mp
import os
import re
import shutil
import tempfile
import unittest
from pathlib import Path

import numpy as np

from tests import helpers as H
from dhp.commit import commit_attempt, uncommit, verify_committed
from dhp.config import Config
from dhp.io import events as evio
from dhp.jobs.wrapper import run_attempt
from dhp.manifest import Manifest
from dhp.paths import WorkDir
from dhp.pipeline import prepare
from dhp.tasks import load_task
from dhp.util import atomic_write_json, content_digest, read_json, sha256_file
from dhp.validate.checks import validate_attempt


def fresh_skim():
    cfg = H.small_cfg()
    wd = WorkDir(H.tmpdir() / "run")
    man = prepare(cfg, wd, None, H.source())
    assert run_attempt(wd, "skim_c0000", 1) == 0
    return cfg, wd, man


def rewrite(wd, task, attempt, fn, fix_sidecar=True):
    """Replace arrays with fn(arrays); optionally make the sidecar consistent with the new bytes."""
    d = wd.attempt_dir(task, attempt)
    sc = read_json(d / "sidecar.json")
    arrays, meta = evio.read_arrays(d / sc["output_file"])
    arrays = fn({k: v.copy() for k, v in arrays.items()})
    (d / sc["output_file"]).unlink()
    evio.write_arrays(d / sc["output_file"], arrays, meta)
    if fix_sidecar:
        sc["output_checksum"] = sha256_file(d / sc["output_file"])
        sc["content_digest"] = content_digest(arrays)
    atomic_write_json(d / "sidecar.json", sc)
    return sc


class TestValidatorLayers(unittest.TestCase):
    def setUp(self):
        self.cfg, self.wd, self.man = fresh_skim()
        self.spec = load_task(self.wd, "skim_c0000")
        self.out = self.wd.attempt_dir("skim_c0000", 1) / "out.npz"

    def v(self, exit_code=0):
        return validate_attempt(self.wd, self.cfg, self.man, self.spec, 1, exit_code)

    def test_good_attempt_is_valid(self):
        self.assertTrue(self.v().ok, self.v().summary())

    def test_exit_layer(self):
        self.assertEqual(self.v(137).layers, ["exit"])

    def test_missing_sidecar_is_file_layer(self):
        (self.out.parent / "sidecar.json").unlink()
        self.assertEqual(self.v().layers, ["file"])

    def test_truncated_file(self):
        with open(self.out, "r+b") as f:
            f.truncate(os.path.getsize(self.out) // 2)
        self.assertIn("file", self.v().layers)

    def test_zero_length_file(self):
        open(self.out, "wb").close()
        self.assertIn("file", self.v().layers)

    def test_flipped_bytes_never_pass(self):
        size = os.path.getsize(self.out)
        for seed in range(10):
            shutil.copyfile(self.out, str(self.out) + ".orig")
            rng = np.random.default_rng(seed)
            with open(self.out, "r+b") as f:
                for pos in rng.integers(0, size, size=8):
                    f.seek(int(pos)); b = f.read(1); f.seek(int(pos)); f.write(bytes([b[0] ^ 0xFF]))
            r = self.v()
            self.assertFalse(r.ok, f"seed {seed} slipped through")
            self.assertTrue(set(r.layers) <= {"file", "checksum"})
            os.replace(str(self.out) + ".orig", self.out)

    def test_sidecar_checksum_lie_is_checksum_layer_only(self):
        sc = read_json(self.out.parent / "sidecar.json"); sc["output_checksum"] = "sha256:" + "0" * 64
        atomic_write_json(self.out.parent / "sidecar.json", sc)
        self.assertEqual(self.v().layers, ["checksum"])

    def test_nan_values(self):
        def f(a): a["m"][3] = np.nan; return a
        rewrite(self.wd, "skim_c0000", 1, f)
        self.assertIn("values", self.v().layers)

    def test_dropped_rows_with_consistent_digests(self):
        rewrite(self.wd, "skim_c0000", 1, lambda a: {k: (v[:-5] if not k.startswith("h__") else v) for k, v in a.items()})
        self.assertIn("conservation", self.v().layers)

    def test_events_in_disagrees_with_manifest(self):
        sc = read_json(self.out.parent / "sidecar.json")
        sc["events_in"] -= 100; sc["events_rejected"] -= 100
        atomic_write_json(self.out.parent / "sidecar.json", sc)
        r = self.v()
        self.assertEqual(r.layers, ["conservation"])

    def test_selection_violation(self):
        def f(a): a["pt1"][0] = 0.1; return a
        rewrite(self.wd, "skim_c0000", 1, f)
        self.assertIn("values", self.v().layers)

    def test_histogram_inconsistent_with_columns(self):
        def f(a): a["h__mass__counts"][5] += 1; return a
        rewrite(self.wd, "skim_c0000", 1, f)
        self.assertIn("values", self.v().layers)

    def test_foreign_keys_are_provenance(self):
        def f(a): a["event"] = a["event"] + 7; return a
        rewrite(self.wd, "skim_c0000", 1, f)
        self.assertIn("provenance", self.v().layers)

    def test_known_blind_spot_small_consistent_scale_error_passes(self):
        """Documented limitation: a 0.2% scale error on an unbounded column that keeps every
        invariant intact is invisible to single-run validation. Only re-execution (canary) sees it."""
        def f(a): a["pt1"] = a["pt1"] * 1.002; return a
        rewrite(self.wd, "skim_c0000", 1, f)
        self.assertTrue(self.v().ok)

    def test_validation_package_never_imports_fault_injection(self):
        for p in (Path(__file__).parent.parent / "dhp" / "validate").glob("*.py"):
            src = p.read_text()
            self.assertIsNone(re.search(r"^\s*(from|import)\s+[\w.]*(faults|injector)", src, re.M), p.name)
            self.assertNotIn("injected.json", src, p.name)


class TestCommit(unittest.TestCase):
    def setUp(self):
        self.cfg, self.wd, self.man = fresh_skim()
        self.sc = read_json(self.wd.attempt_dir("skim_c0000", 1) / "sidecar.json")

    def test_commit_is_exclusive_across_processes(self):
        for k in range(2, 7):
            shutil.copytree(self.wd.attempt_dir("skim_c0000", 1), self.wd.attempt_dir("skim_c0000", k))
        with mp.get_context("fork").Pool(6) as pool:
            res = pool.starmap(_commit, [(str(self.wd.root), k, self.sc) for k in range(1, 7)])
        self.assertEqual(sum(res), 1, res)
        self.assertTrue(verify_committed(self.wd, "skim_c0000"))
        self.assertEqual([p.name for p in self.wd.committed_root.iterdir()], ["skim_c0000"])   # no temp litter

    def test_zombie_holding_fd_cannot_change_committed_bytes(self):
        out = self.wd.attempt_dir("skim_c0000", 1) / "out.npz"
        fd = os.open(out, os.O_RDWR)                       # the zombie's descriptor, opened before commit
        self.assertTrue(commit_attempt(self.wd, "skim_c0000", 1, self.sc).won)
        before = sha256_file(self.wd.committed_dir("skim_c0000") / "out.npz")
        os.lseek(fd, 64, 0); os.write(fd, b"GARBAGE" * 20); os.close(fd)
        self.assertNotEqual(sha256_file(out), self.sc["output_checksum"])                  # the write landed
        self.assertEqual(sha256_file(self.wd.committed_dir("skim_c0000") / "out.npz"), before)
        self.assertTrue(verify_committed(self.wd, "skim_c0000"))

    def test_tampering_after_commit_is_detected_and_uncommit_moves_aside(self):
        commit_attempt(self.wd, "skim_c0000", 1, self.sc)
        f = self.wd.committed_dir("skim_c0000") / "out.npz"
        os.chmod(f, 0o644)
        with open(f, "r+b") as fh:
            fh.seek(100); fh.write(b"\x00\x00\x00\x00")
        self.assertFalse(verify_committed(self.wd, "skim_c0000"))
        moved = uncommit(self.wd, "skim_c0000", "test")
        self.assertTrue(moved.exists())
        self.assertFalse(self.wd.committed_dir("skim_c0000").exists())


def _commit(root, k, sc):
    return commit_attempt(WorkDir(root), "skim_c0000", k, sc).won


if __name__ == "__main__":
    unittest.main()
