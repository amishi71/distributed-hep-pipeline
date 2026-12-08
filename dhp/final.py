"""FINAL stage: coverage gate + run summary/report built from the state log."""
from __future__ import annotations

from collections import Counter, defaultdict

from .config import Config
from .paths import WorkDir
from .state import StateLog
from .util import atomic_write_json, atomic_write_bytes


def summarize(wd: WorkDir) -> dict:
    ev = StateLog(wd).read()
    if not ev:
        return {}
    launches = [e for e in ev if e["type"] == "launch"]
    ends = [e for e in ev if e["type"] == "attempt_end"]
    committed = {}
    for e in ev:
        if e["type"] == "committed":
            committed[e["task_id"]] = e["attempt"]
        elif e["type"] == "commit_invalidated":
            committed.pop(e["task_id"], None)
    useful = wasted = 0.0
    for e in ends:
        d = e.get("duration_s") or 0.0
        if committed.get(e["task_id"]) == e["attempt"]:
            useful += d
        else:
            wasted += d
    fails = Counter(e["reason"] for e in ev if e["type"] == "attempt_failed")
    val_layers = Counter(l for e in ev if e["type"] == "validation" and not e["ok"] for l in e["layers"])
    kinds = Counter(e.get("kind") for e in launches)
    spec_wins = sum(1 for e in ev if e["type"] == "committed" and e.get("kind") == "speculative")
    stage_t = {}
    for e in ev:
        if e["type"] in ("stage_start", "stage_end"):
            stage_t.setdefault(e["stage"], {})[e["type"]] = e["ts"]
    return {
        "makespan_s": round(ev[-1]["ts"] - ev[0]["ts"], 3),
        "stage_seconds": {s: round(t["stage_end"] - t["stage_start"], 3) for s, t in stage_t.items() if len(t) == 2},
        "attempts_launched": len(launches), "attempts_by_kind": dict(kinds),
        "useful_attempt_seconds": round(useful, 3), "wasted_attempt_seconds": round(wasted, 3),
        "failures_by_reason": dict(fails), "validation_failures_by_layer": dict(val_layers),
        "speculative_launched": kinds.get("speculative", 0), "speculative_wins": spec_wins,
        "retries_scheduled": sum(1 for e in ev if e["type"] == "retry_scheduled"),
        "cancelled": sum(1 for e in ev if e["type"] == "cancelled"),
        "quarantined": {e["task_id"]: e["reason"] for e in ev if e["type"] == "quarantined"},
        "canary": dict(Counter(e["type"] for e in ev if e["type"].startswith("canary_") and e["type"] != "canary_stage")),
        "resumes": sum(1 for e in ev if e["type"] == "run_resume"),
    }


def finalize(wd: WorkDir, cfg: Config, merge_info: dict, allow_partial: bool | None = None) -> tuple[int, dict]:
    cov = merge_info["coverage"]
    allow = cfg.coverage.allow_partial if allow_partial is None else allow_partial
    frac = cov["event_fraction"]
    gate_ok = frac >= cfg.coverage.min_coverage or (allow and cov["chunks_fully_processed"] > 0)
    summary = {"coverage": cov, "hist_digest": merge_info["hist_digest"], "gate": {
        "min_coverage": cfg.coverage.min_coverage, "allow_partial": allow, "passed": bool(gate_ok)},
        "run": summarize(wd)}
    atomic_write_json(wd.results / "summary.json", summary)
    r = summary["run"]
    lines = [f"# Run report: {cfg.name}", "",
             f"- coverage: **{frac:.1%}** of events fully processed "
             f"({cov['chunks_fully_processed']}/{cov['chunks_total']} chunks)",
             f"- gate: {'PASSED' if gate_ok else 'FAILED'} (min {cfg.coverage.min_coverage:.0%}, allow_partial={allow})",
             f"- makespan: {r.get('makespan_s')} s; attempts: {r.get('attempts_launched')}; "
             f"wasted attempt time: {r.get('wasted_attempt_seconds')} s",
             f"- failures by reason: {r.get('failures_by_reason')}",
             f"- validation failures by layer: {r.get('validation_failures_by_layer')}",
             f"- speculative launched/won: {r.get('speculative_launched')}/{r.get('speculative_wins')}",
             f"- canary: {r.get('canary')}", f"- merged histogram digest: `{summary['hist_digest']}`"]
    if cov["missing_chunks"]:
        lines += ["", "## Missing chunks", ""] + [f"- {c}" for c in cov["missing_chunks"]]
        lines += ["", "## Quarantined tasks", ""] + [f"- {t}: {why}" for t, why in cov["quarantined"].items()]
    atomic_write_bytes(wd.results / "report.md", ("\n".join(lines) + "\n").encode())
    return (0 if gate_ok else 2), summary
