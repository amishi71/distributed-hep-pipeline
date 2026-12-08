"""Parameter sweeps that produce the numbers behind the README plots.

Every run is real (full pipeline, real subprocesses, real injected faults) but
on a single host: job duration is emulated with sleep, so makespans describe
the orchestration logic, not cluster hardware. Rows are appended to JSONL so a
sweep can be stopped and resumed.
"""
from __future__ import annotations

import json
import shutil
import tempfile
import time
from collections import Counter
from pathlib import Path

from .chaos import committed_digests
from .config import Config
from .faults.injector import FaultSpec, Scenario
from .paths import WorkDir
from .pipeline import run_pipeline
from .state import StateLog


def _rows(path: Path) -> list[dict]:
    return [json.loads(l) for l in path.read_text().splitlines()] if path.exists() else []


def _run(cfg: Config, scenario, source: str) -> dict:
    root = Path(tempfile.mkdtemp(prefix="dhp-exp-"))
    try:
        rc, s = run_pipeline(cfg, root / "run", scenario, source)
        wd = WorkDir(root / "run")
        ev = StateLog(wd).read()
        per_task = Counter(e["task_id"] for e in ev if e["type"] == "launch" and e["kind"] in ("primary", "retry", "speculative", "dagman"))
        r = s["run"]
        return {"rc": rc, "coverage": s["coverage"]["event_fraction"], "hist_digest": s["hist_digest"],
                "makespan_s": r["makespan_s"], "wasted_s": r["wasted_attempt_seconds"], "useful_s": r["useful_attempt_seconds"],
                "attempts": r["attempts_launched"], "spec_launched": r["speculative_launched"],
                "spec_wins": r["speculative_wins"], "failures": r["failures_by_reason"],
                "canary": r["canary"], "attempts_per_task": dict(Counter(per_task.values())),
                "digests": committed_digests(wd)}
    finally:
        shutil.rmtree(root, ignore_errors=True)


def baseline(cfg: Config, source: str, out: Path) -> dict:
    p = out / "baseline.json"
    if p.exists():
        return json.loads(p.read_text())
    b = _run(cfg, None, source)
    p.write_text(json.dumps(b))
    return b


def _loop(name, cfg, source, out, grid, make, seeds, budget_s, extra_cfg=None):
    out.mkdir(parents=True, exist_ok=True)
    path = out / f"{name}.jsonl"
    base = baseline(cfg, source, out)
    done = {(json.dumps(r["params"], sort_keys=True), r["seed"]) for r in _rows(path)}
    t0 = time.time()
    for params in grid:
        for seed in seeds:
            key = (json.dumps(params, sort_keys=True), seed)
            if key in done:
                continue
            if time.time() - t0 > budget_s:
                print(f"[{name}] time budget reached; rerun to continue")
                return
            c, sc = make(params, seed)
            r = _run(c, sc, source)
            r["params"], r["seed"] = params, seed
            r["equals_baseline"] = bool(r["coverage"] == 1.0 and r["hist_digest"] == base["hist_digest"])
            r["wrong_committed_tasks"] = sum(1 for t, d in r["digests"].items() if base["digests"].get(t) != d)
            bd = base["digests"]
            r["wrong_skim_tasks"] = sum(1 for t, d in r["digests"].items() if t.startswith("skim_") and bd.get(t) != d)
            r["train_wrong"] = r["digests"].get("train") != bd.get("train")
            del r["digests"]
            with open(path, "a") as f:
                f.write(json.dumps(r) + "\n")
            print(f"[{name}] {params} seed={seed}: makespan={r['makespan_s']}s wasted={r['wasted_s']}s "
                  f"spec={r['spec_launched']}/{r['spec_wins']} equal={r['equals_baseline']}")


def fault_mix(rate: float, seed: int, straggle_s: float) -> Scenario:
    return Scenario(f"mix{rate}", seed, [
        FaultSpec("kill_midrun", p=rate / 2, max_attempt=2),
        FaultSpec("nan_fill", p=rate / 2, max_attempt=2),
        FaultSpec("straggler_sleep", p=rate, max_attempt=1, params={"seconds": straggle_s})])


def sweep(cfg, source, out, rates, seeds, budget_s=240, straggle_s=12.0):
    cfg = cfg.replace(**{"canary.enabled": False})
    grid = [{"rate": r, "mode": m} for r in rates for m in ("speculation", "no_speculation")]
    make = lambda p, s: (cfg.replace(**{"straggler.enabled": p["mode"] == "speculation"}), fault_mix(p["rate"], s, straggle_s))
    _loop("sweep", cfg, source, out, grid, make, seeds, budget_s)


def sensitivity(cfg, source, out, floors, seeds, rate=0.2, budget_s=240, straggle_s=12.0):
    cfg = cfg.replace(**{"canary.enabled": False})
    grid = [{"floor_factor": f} for f in floors]
    def make(p, s):
        sc = Scenario("strag", s, [FaultSpec("straggler_sleep", p=rate, max_attempt=1, params={"seconds": straggle_s})])
        return cfg.replace(**{"straggler.floor_factor": p["floor_factor"], "straggler.min_abs_s": 0.0, "straggler.k": 1.0}), sc
    _loop("sensitivity", cfg, source, out, grid, make, seeds, budget_s)


def canary_curve(cfg, source, out, fractions, seeds, rate=0.25, budget_s=240):
    cfg = cfg.replace(**{"straggler.enabled": False})
    grid = [{"canary_fraction": f} for f in fractions]
    def make(p, s):
        sc = Scenario("drift", s, [FaultSpec("value_drift", p=rate, max_attempt=1)])
        return cfg.replace(**{"canary.enabled": p["canary_fraction"] > 0, "canary.fraction": max(p["canary_fraction"], 0.01)}), sc
    _loop("canary", cfg, source, out, grid, make, seeds, budget_s)
