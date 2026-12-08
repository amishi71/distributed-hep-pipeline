from __future__ import annotations

import json
from collections import defaultdict
from pathlib import Path

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import numpy as np


def _rows(p):
    p = Path(p)
    return [json.loads(l) for l in p.read_text().splitlines()] if p.exists() else []


def _agg(rows, xkey, series_key, ykey):
    d = defaultdict(lambda: defaultdict(list))
    for r in rows:
        d[r["params"].get(series_key, "all")][r["params"][xkey]].append(r[ykey])
    return {s: {x: (np.mean(v), np.std(v), len(v)) for x, v in sorted(xs.items())} for s, xs in d.items()}


def _line(ax, data, label_fmt=str):
    for s, xs in data.items():
        x = list(xs); m = [xs[k][0] for k in x]; e = [xs[k][1] for k in x]
        ax.errorbar(x, m, yerr=e, marker="o", capsize=3, label=label_fmt(s))


def make_all(exp_dir: str, out_dir: str) -> list[str]:
    exp, out = Path(exp_dir), Path(out_dir)
    out.mkdir(parents=True, exist_ok=True)
    made = []
    sw = _rows(exp / "sweep.jsonl")
    if sw:
        n = len({r["seed"] for r in sw})
        fig, ax = plt.subplots(figsize=(5.5, 3.8))
        _line(ax, _agg(sw, "rate", "mode", "makespan_s"))
        ax.set(xlabel="fault rate (per attempt)", ylabel="makespan (s)", title=f"Makespan vs fault rate (mean ± sd, n={n} seeds)")
        ax.legend(); ax.grid(alpha=.3); fig.tight_layout(); fig.savefig(out / "makespan_vs_fault_rate.png", dpi=140); plt.close(fig)
        made.append("makespan_vs_fault_rate.png")
        fig, ax = plt.subplots(figsize=(5.5, 3.8))
        _line(ax, _agg(sw, "rate", "mode", "wasted_s"))
        ax.set(xlabel="fault rate (per attempt)", ylabel="wasted attempt time (s)", title="Work thrown away vs fault rate")
        ax.legend(); ax.grid(alpha=.3); fig.tight_layout(); fig.savefig(out / "wasted_vs_fault_rate.png", dpi=140); plt.close(fig)
        made.append("wasted_vs_fault_rate.png")
        hi = max(r["params"]["rate"] for r in sw)
        counts = defaultdict(int)
        for r in sw:
            if r["params"]["rate"] == hi and r["params"]["mode"] == "speculation":
                for k, v in r["attempts_per_task"].items():
                    counts[int(k)] += v
        if counts:
            fig, ax = plt.subplots(figsize=(5, 3.5))
            ks = sorted(counts); ax.bar(ks, [counts[k] for k in ks])
            ax.set_yscale("log"); ax.set(xlabel="attempts launched for a task", ylabel="tasks (log)", title=f"Attempts per task at fault rate {hi}")
            fig.tight_layout(); fig.savefig(out / "attempts_per_task.png", dpi=140); plt.close(fig)
            made.append("attempts_per_task.png")
    se = _rows(exp / "sensitivity.jsonl")
    if se:
        fig, axs = plt.subplots(1, 2, figsize=(9, 3.6))
        _line(axs[0], _agg(se, "floor_factor", "x", "makespan_s"), lambda s: "makespan")
        axs[0].set(xlabel="threshold floor (× median runtime)", ylabel="makespan (s)", title="Reaction time")
        _line(axs[1], _agg(se, "floor_factor", "x", "spec_launched"), lambda s: "speculative launched")
        _line(axs[1], _agg(se, "floor_factor", "x", "spec_wins"), lambda s: "speculative won")
        axs[1].set(xlabel="threshold floor (× median runtime)", ylabel="count", title="Useful vs wasted speculation"); axs[1].legend()
        for a in axs: a.grid(alpha=.3)
        fig.tight_layout(); fig.savefig(out / "straggler_threshold_sensitivity.png", dpi=140); plt.close(fig)
        made.append("straggler_threshold_sensitivity.png")
    ca = _rows(exp / "canary.jsonl")
    if ca:
        by = defaultdict(list)
        for r in ca:
            by[r["params"]["canary_fraction"]].append(r)
        fr = sorted(by)
        fig, axs = plt.subplots(1, 3, figsize=(12, 3.6))
        axs[0].errorbar(fr, [np.mean([r["wrong_skim_tasks"] for r in by[f]]) for f in fr],
                        yerr=[np.std([r["wrong_skim_tasks"] for r in by[f]]) for f in fr], marker="o", capsize=3)
        axs[0].set(xlabel="canary fraction", ylabel="corrupted skim chunks committed", title="Silent drift left in the data")
        axs[1].bar([str(f) for f in fr], [100 * np.mean([r["equals_baseline"] for r in by[f]]) for f in fr])
        axs[1].set(xlabel="canary fraction", ylabel="% runs with a correct final result", title="Final result correct", ylim=(0, 105))
        axs[2].errorbar(fr, [np.mean([r["wasted_s"] for r in by[f]]) for f in fr],
                        yerr=[np.std([r["wasted_s"] for r in by[f]]) for f in fr], marker="o", capsize=3, color="C3")
        axs[2].set(xlabel="canary fraction", ylabel="wasted attempt time (s)", title="What canaries cost")
        for a_ in (axs[0], axs[2]): a_.grid(alpha=.3)
        fig.tight_layout(); fig.savefig(out / "canary_tradeoff.png", dpi=140); plt.close(fig)
        made.append("canary_tradeoff.png")
    return made
