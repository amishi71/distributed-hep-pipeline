"""MERGE stage: re-verify every committed output, sum histograms in sorted
chunk order, concatenate scored events, compute coverage."""
from __future__ import annotations

import hashlib
import json

import numpy as np

from .commit import verify_committed
from .config import Config
from .io import get_io
from .io.events import split_columns_and_hists, write_arrays
from .manifest import Manifest
from .paths import WorkDir
from .state import StateLog, replay
from .util import atomic_write_json, read_json, content_digest


def _hist_digest(hists: dict) -> str:
    h = hashlib.sha256()
    for name in sorted(hists):
        h.update(name.encode())
        h.update(np.ascontiguousarray(hists[name]["counts"], dtype=np.float64).tobytes())
    return "sha256:" + h.hexdigest()


def accumulate(wd: WorkDir, cfg: Config, good: dict[str, list[str]]):
    """Sum histograms / concatenate scored events over committed tasks, in sorted task order."""
    io = get_io(cfg.io.format)
    hists: dict[str, dict] = {}

    def add(name, counts, edges):
        if name not in hists:
            hists[name] = {"counts": np.zeros_like(counts), "edges": edges}
        hists[name]["counts"] = hists[name]["counts"] + counts

    for tid in sorted(good["skim"]):
        rec = read_json(wd.committed_dir(tid) / "commit.json")
        arrays, _ = io.read_arrays(wd.committed_dir(tid) / rec["output_file"])
        _, h = split_columns_and_hists(arrays)
        for name, (cnt, edges) in h.items():
            add(name, cnt, edges)
    scored = {"run": [], "event": [], "replica": [], "m": [], "score": []}
    for tid in sorted(good["apply"]):
        rec = read_json(wd.committed_dir(tid) / "commit.json")
        arrays, _ = io.read_arrays(wd.committed_dir(tid) / rec["output_file"])
        cols, h = split_columns_and_hists(arrays)
        for name, (cnt, edges) in h.items():
            add(name, cnt, edges)
        for k in scored:
            scored[k].append(cols[k])
    return hists, scored


def hist_digest(hists: dict) -> str:
    return _hist_digest(hists)


def merge_results(wd: WorkDir, cfg: Config, man: Manifest) -> dict:
    """Returns a dict with coverage + merged hist digest. `reverify_failed` lists
    committed outputs whose bytes changed after commit (the caller re-runs them)."""
    state = StateLog(wd)
    view = replay(state.read())
    io = get_io(cfg.io.format)
    reverify_failed: list[str] = []
    good: dict[str, list[str]] = {"skim": [], "apply": []}
    for c in man.chunks:
        for stage in ("skim", "apply"):
            tid = f"{stage}_{c.chunk_id}"
            v = view.get(tid)
            if v and v.status == "committed":
                if verify_committed(wd, tid):
                    good[stage].append(tid)
                else:
                    reverify_failed.append(tid)
                    state.append("commit_invalidated", task_id=tid, reason="merge_reverify_failed")

    hists, scored = accumulate(wd, cfg, good)
    wd.results.mkdir(parents=True, exist_ok=True)
    merged_cols = {k: (np.concatenate(v) if v else np.zeros(0)) for k, v in scored.items()}
    write_arrays(wd.results / "merged_scored.npz", merged_cols, {"chunks": sorted(good["apply"])})
    hist_json = {n: {"counts": h["counts"].tolist(), "edges": h["edges"].tolist()} for n, h in hists.items()}
    digest = _hist_digest(hists)
    atomic_write_json(wd.results / "merged_hists.json", {"digest": digest, "hists": hist_json})

    skim_ok = {t[len("skim_"):] for t in good["skim"]}
    apply_ok = {t[len("apply_"):] for t in good["apply"]}
    full = skim_ok & apply_ok
    n_events = {c.chunk_id: c.n_events for c in man.chunks}
    total = sum(n_events.values())
    quarantined = {t: v.quarantine_reason for t, v in view.items() if v.status == "quarantined"}
    cov = {
        "chunks_total": len(man.chunks), "events_total": total,
        "skim_committed": len(skim_ok), "apply_committed": len(apply_ok),
        "chunks_fully_processed": len(full),
        "events_fully_processed": sum(n_events[c] for c in full),
        "event_fraction": (sum(n_events[c] for c in full) / total) if total else 0.0,
        "missing_chunks": sorted(set(n_events) - full),
        "quarantined": quarantined,
    }
    atomic_write_json(wd.results / "coverage.json", cov)
    return {"coverage": cov, "hist_digest": digest, "merged_content_digest": content_digest(merged_cols),
            "reverify_failed": reverify_failed}
