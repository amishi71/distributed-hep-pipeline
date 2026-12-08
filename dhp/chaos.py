"""Chaos harness: run scenarios, compare to a fault-free baseline, build the
detection matrix from ground truth (injected.json) vs what validation saw."""
from __future__ import annotations

import json
import shutil
from collections import Counter, defaultdict
from pathlib import Path

from .config import Config
from .faults.injector import Scenario
from .merge import accumulate, hist_digest
from .paths import WorkDir
from .pipeline import run_pipeline
from .state import StateLog
from .util import read_json

SCENARIO_DIR = Path(__file__).parent / "faults" / "scenarios"


def load_scenario(name_or_path: str) -> Scenario:
    p = Path(name_or_path)
    if not p.exists():
        p = SCENARIO_DIR / f"{name_or_path}.yaml"
    return Scenario.load(p)


def committed_digests(wd: WorkDir) -> dict[str, str]:
    out = {}
    if wd.committed_root.exists():
        for d in sorted(wd.committed_root.iterdir()):
            if d.is_dir() and (d / "commit.json").exists():
                out[d.name] = read_json(d / "commit.json")["content_digest"]
    return out


def expected_partial_digest(baseline: WorkDir, cfg: Config, run: WorkDir) -> str:
    """Merged-histogram digest the baseline would give for exactly the tasks `run` committed."""
    mine = committed_digests(run)
    good = {"skim": [t for t in mine if t.startswith("skim_")], "apply": [t for t in mine if t.startswith("apply_")]}
    hists, _ = accumulate(baseline, cfg, good)
    return hist_digest(hists)


def skim_only_digest(wd: WorkDir, cfg: Config, tasks: list[str]) -> str:
    hists, _ = accumulate(wd, cfg, {"skim": sorted(tasks), "apply": []})
    return hist_digest(hists)


def modified_after_commit(wd: WorkDir) -> int:
    """Attempts whose output bytes changed on disk after the job finished (zombie writers)."""
    n = 0
    for sc in (wd.root / "attempts").glob("*/a*/sidecar.json"):
        try:
            rec = read_json(sc)
            out = sc.parent / rec["output_file"]
            from .util import sha256_file
            if out.exists() and sha256_file(out) != rec["output_checksum"]:
                n += 1
        except Exception:
            pass
    return n


def fault_outcomes(wd: WorkDir, base_digests: dict[str, str]) -> list[dict]:
    """One row per injected fault instance: what happened to that attempt."""
    ev = StateLog(wd).read()
    superseded = {(e["task_id"], e["attempt"]) for e in ev if e["type"] == "cancelled" and e.get("reason") == "sibling_committed"}
    end, val, comm = {}, {}, defaultdict(list)
    invalidated = defaultdict(list)
    for e in ev:
        k = (e.get("task_id"), e.get("attempt"))
        if e["type"] == "attempt_end":
            end[k] = e
        elif e["type"] == "validation":
            val[k] = e
        elif e["type"] == "committed":
            comm[e["task_id"]].append(e)
        elif e["type"] == "commit_invalidated":
            invalidated[e["task_id"]].append(e)
    rows = []
    for inj in sorted((wd.root / "attempts").glob("*/a*/injected.json")):
        task, att = inj.parent.parent.name, int(inj.parent.name[1:])
        faults_here = read_json(inj)
        for f in faults_here:
            k = (task, att)
            e, v = end.get(k), val.get(k)
            committed_here = [c for c in comm.get(task, []) if c["attempt"] == att]
            if e is None:
                out, layer = "no_end_event", None
            elif e["cls"] == "cancelled" and k in superseded:
                out, layer = "superseded", None          # a sibling attempt committed first; this one was killed
            elif e["cls"] in ("cancelled", "abandoned"):
                out, layer = "cancelled_before_judgment", None
            elif e["exit_code"] not in (0, None) or e["cls"] == "timeout":
                out, layer = "caught", "exit"
            elif v is not None and not v["ok"]:
                out, layer = "caught", v["layers"][0]
            elif committed_here:
                replaced = any(i["reason"] == "canary_mismatch" for i in invalidated.get(task, []))
                same = committed_here[0]["content_digest"] == base_digests.get(task)
                if replaced and not same:
                    out, layer = "caught", "canary"
                elif same:
                    out, layer = "benign", None
                else:
                    out, layer = "missed", None
            elif v is None:
                out, layer = "not_judged", None          # exited 0 after a sibling had already committed
            else:
                out, layer = "validated_not_committed", None
            rows.append({"task": task, "attempt": att, "kind": f["kind"], "corrupts_output": f["corrupts_output"],
                         "expected_layer": f["expected_layer"], "outcome": out, "layer": layer,
                         "co_occurring": len(faults_here) > 1})
    return rows


def matrix(rows: list[dict]) -> dict:
    """Per fault kind. Layer attribution uses only attempts that carried a single fault;
    attempts with several co-occurring faults are counted separately because the first
    failing layer cannot be credited to any one of them."""
    m: dict[str, dict] = {}
    for r in rows:
        d = m.setdefault(r["kind"], {"injected": 0, "expected_layer": r["expected_layer"], "outcomes": Counter(),
                                      "caught_by": Counter(), "co_occurring": 0})
        d["injected"] += 1
        if r["co_occurring"]:
            d["co_occurring"] += 1
            continue
        d["outcomes"][r["outcome"]] += 1
        if r["layer"]:
            d["caught_by"][r["layer"]] += 1
    return {k: {**v, "outcomes": dict(v["outcomes"]), "caught_by": dict(v["caught_by"])} for k, v in m.items()}


def run_scenario(cfg: Config, source: str, scenario: Scenario | None, root: Path, baseline: WorkDir | None,
                 label: str | None = None, **kw) -> dict:
    label = label or (scenario.name if scenario else "baseline")
    run_dir = root / label
    shutil.rmtree(run_dir, ignore_errors=True)
    rc, summary = run_pipeline(cfg, run_dir, scenario, source, **kw)
    wd = WorkDir(run_dir)
    res = {"label": label, "scenario": scenario.name if scenario else None, "rc": rc,
           "coverage": summary["coverage"]["event_fraction"], "hist_digest": summary["hist_digest"],
           "run": summary["run"], "gate": summary["gate"]}
    if baseline is not None:
        base = committed_digests(baseline)
        mine = committed_digests(wd)
        res["tasks_committed"] = len(mine)
        res["tasks_digest_mismatch"] = sorted(t for t, d in mine.items() if base.get(t) != d)
        full = res["coverage"] >= 1.0
        res["equals_baseline"] = bool(full and summary["hist_digest"] == read_json(baseline.results / "summary.json")["hist_digest"])
        res["partial_matches_expected"] = (summary["hist_digest"] == expected_partial_digest(baseline, cfg, wd))
        sk = [t for t in mine if t.startswith("skim_")]
        # skim outputs/mass histograms must equal the baseline's for the same chunks; train/apply
        # legitimately differ when fewer chunks reach training, so they are not compared here
        res["skim_partial_matches_baseline"] = (skim_only_digest(wd, cfg, sk) == skim_only_digest(baseline, cfg, sk)
                                                and all(base.get(t) == mine[t] for t in sk))
        res["attempt_files_modified_after_finish"] = modified_after_commit(wd)
        rows = fault_outcomes(wd, base)
        res["fault_rows"] = rows
        res["matrix"] = matrix(rows)
        res["reverify_failures"] = sum(1 for e in StateLog(wd).read()
                                       if e["type"] == "commit_invalidated" and e.get("reason") == "merge_reverify_failed")
    return res
