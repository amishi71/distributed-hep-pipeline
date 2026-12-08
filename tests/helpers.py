from __future__ import annotations

import json
import shutil
import sys
import tempfile
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

from dhp.chaos import committed_digests, load_scenario
from dhp.config import Config
from dhp.data.ingest import ingest_csv
from dhp.data.synthetic import write_csv
from dhp.paths import WorkDir
from dhp.pipeline import prepare, run_pipeline

_CACHE = {}


def small_cfg(**over) -> Config:
    base = {"data.events_per_chunk": 1500, "data.max_chunks": 6, "cost.cpu_iters": 2, "cost.sleep_s": 0.15,
            "exec.slots": 4, "exec.backoff_base_s": 0.05, "exec.backoff_max_s": 0.3, "exec.attempt_timeout_s": 60,
            "canary.enabled": False, "straggler.min_abs_s": 1.5, "straggler.singleton_timeout_s": 0.0, "straggler.min_completed": 3,
            "train.n_per_chunk": 400, "train.iters": 50}
    base.update(over)
    return Config.load(ROOT / "configs" / "ci.yaml").replace(**base)


def source() -> str:
    """A small synthetic source file shared by all tests in the process."""
    if "src" not in _CACHE:
        d = Path(tempfile.mkdtemp(prefix="dhp-test-src-"))
        write_csv(str(d / "d.csv"), 12000, seed=7)
        ingest_csv(str(d / "d.csv"), str(d / "source.npz"))
        _CACHE["src"] = str(d / "source.npz")
    return _CACHE["src"]


def tmpdir() -> Path:
    return Path(tempfile.mkdtemp(prefix="dhp-test-"))


def run(cfg, scenario=None, name=None, **kw):
    root = tmpdir()
    sc = load_scenario(scenario) if isinstance(scenario, str) else scenario
    rc, summ = run_pipeline(cfg, root / "run", sc, source(), **kw)
    return rc, summ, WorkDir(root / "run")


def baseline(cfg=None):
    key = "base"
    if key not in _CACHE:
        cfg = cfg or small_cfg()
        rc, summ, wd = run(cfg)
        assert rc == 0, summ
        _CACHE[key] = (cfg, summ, wd)
    return _CACHE[key]


def cleanup():
    pass
