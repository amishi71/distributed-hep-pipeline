"""The three compute stages. Each returns a JobOutput; the wrapper writes it."""
from __future__ import annotations

from dataclasses import dataclass, field

import numpy as np

from ..io import get_io
from ..io.events import pack_hists, split_columns_and_hists
from ..manifest import Manifest
from ..util import sha256_bytes
from . import classifier as clf
from . import costmodel
from .upstream import UpstreamCorrupt, UpstreamMissing, committed_task_ids, load_committed


class InputError(Exception):
    """Permanent: the input is bad and will stay bad."""


class Inconsistent(Exception):
    """The job noticed something wrong with its own data."""


class TransientError(Exception):
    pass


@dataclass
class JobOutput:
    cols: dict                     # event-level columns (hooks may mutate these)
    make_hists: object             # callable(cols) -> {name: (counts, edges)}
    counters: dict                 # events_in / events_out / events_rejected
    extra: dict = field(default_factory=dict)
    fixed: dict = field(default_factory=dict)   # non-event arrays (e.g. model weights)


def _hist(x, bins, lo, hi):
    c, e = np.histogram(x, bins=bins, range=(lo, hi))
    return c.astype(np.float64), e


def mass_hists(cfg):
    h = cfg.hist
    def make(cols):
        return {"mass": _hist(cols["m"], h.mass_bins, cfg.selection.mass_min, cfg.selection.mass_max),
                "jpsi": _hist(cols["m"], h.jpsi_bins, h.jpsi_lo, h.jpsi_hi)}
    return make


def score_hists(cfg):
    def make(cols):
        return {"score": _hist(cols["score"], cfg.hist.score_bins, 0.0, 1.0)}
    return make


# ---------------------------------------------------------------------------
def run_skim(ctx) -> JobOutput:
    cfg, wd, spec, hooks = ctx.cfg, ctx.wd, ctx.spec, ctx.hooks
    chunk = ctx.manifest.chunk(spec.chunk_id)
    path = wd.root / chunk.input_file
    arrays = None
    for _try in range(2):                       # one re-read before declaring the input bad
        raw = hooks.input_bytes(path.read_bytes())
        if sha256_bytes(raw) == chunk.input_digest:
            arrays, _ = get_io("npz").read_arrays(raw)
            break
    if arrays is None:
        raise InputError(f"{chunk.input_file}: digest mismatch after re-read")
    arrays = hooks.filter_input(arrays)
    n_in = len(arrays["m"])
    costmodel.run(cfg, spec.task_id, arrays["m"])
    s = cfg.selection
    sel = ((arrays["q1"].astype(int) * arrays["q2"].astype(int) == -1)
           & (arrays["pt1"] > s.pt_min) & (arrays["pt2"] > s.pt_min)
           & (np.abs(arrays["eta1"]) < s.eta_max) & (np.abs(arrays["eta2"]) < s.eta_max)
           & (arrays["m"] >= s.mass_min) & (arrays["m"] <= s.mass_max))
    dphi = np.abs(np.angle(np.exp(1j * (arrays["phi1"] - arrays["phi2"]))))
    cols = {"run": arrays["run"][sel], "event": arrays["event"][sel], "replica": arrays["replica"][sel],
            "m": arrays["m"][sel], "pt1": arrays["pt1"][sel], "pt2": arrays["pt2"][sel],
            "eta1": arrays["eta1"][sel], "eta2": arrays["eta2"][sel], "dphi": dphi[sel]}
    n_sel = int(sel.sum())
    return JobOutput(cols, mass_hists(cfg),
                     {"events_in": n_in, "events_out": n_sel, "events_rejected": n_in - n_sel},
                     {"input_digest": chunk.input_digest})


def run_apply(ctx) -> JobOutput:
    cfg, wd, spec, hooks = ctx.cfg, ctx.wd, ctx.spec, ctx.hooks
    skim_id = f"skim_{spec.chunk_id}"
    try:
        arrays, _, sk_side, sk_rec = load_committed(wd, skim_id, cfg.io.format, hooks.input_bytes)
        model_arrays, _, tr_side, tr_rec = load_committed(wd, "train", cfg.io.format)
    except UpstreamCorrupt as e:
        raise TransientError(str(e))
    arrays, _ = split_columns_and_hists(arrays)
    arrays = hooks.filter_input(arrays)
    n_in = len(arrays["m"])
    costmodel.run(cfg, spec.task_id, arrays["m"])
    score = clf.predict(model_arrays, clf.make_features(arrays)) if n_in else np.zeros(0)
    cols = {"run": arrays["run"], "event": arrays["event"], "replica": arrays["replica"],
            "m": arrays["m"], "score": score}
    return JobOutput(cols, score_hists(cfg), {"events_in": n_in, "events_out": n_in, "events_rejected": 0},
                     {"skim_content_digest": sk_rec["content_digest"],
                      "skim_events_out": sk_side["events_out"],
                      "weights_digest": tr_rec["content_digest"]})


def run_train(ctx) -> JobOutput:
    cfg, wd, hooks = ctx.cfg, ctx.wd, ctx.hooks
    t = cfg.train
    ids = committed_task_ids(wd, "skim_")
    if not ids:
        raise UpstreamMissing("no committed skim outputs")
    Xs, ys, inputs, n_total = [], [], [], 0
    for tid in ids:
        try:
            arrays, _, _, rec = load_committed(wd, tid, cfg.io.format)
        except UpstreamCorrupt as e:
            raise TransientError(str(e))
        arrays, _ = split_columns_and_hists(arrays)
        n_total += len(arrays["m"])
        m = arrays["m"]
        sig = (m >= t.sig_lo) & (m <= t.sig_hi)
        bkg = ((m >= t.bkg_lo) & (m <= t.bkg_hi)) | ((m >= t.bkg2_lo) & (m <= t.bkg2_hi))
        idx = np.flatnonzero(sig | bkg)[: t.n_per_chunk]        # deterministic: first N labelled rows
        Xs.append(clf.make_features({k: v[idx] for k, v in arrays.items()}))
        ys.append(sig[idx].astype(np.float64))
        inputs.append({"task_id": tid, "content_digest": rec["content_digest"]})
    X, y = np.concatenate(Xs), np.concatenate(ys)
    if (y == 1).sum() < 20 or (y == 0).sum() < 20:
        raise Inconsistent(f"too few labelled events (sig={int((y==1).sum())}, bkg={int((y==0).sum())})")
    if t.classifier == "numpy_logreg":
        model = clf.fit(X, y, t.iters, t.lr, t.l2)
        s = clf.predict(model, X)
    elif t.classifier == "tmva":
        from . import classifier_tmva
        model, s = classifier_tmva.fit_predict(X, y, wd, t)
    else:
        raise ValueError(f"unknown classifier {t.classifier}")
    metrics = {"auc_train": clf.auc(y, s), "accuracy_train": float(((s > 0.5) == (y == 1)).mean()),
               "n_train": int(len(y)), "n_sig": int((y == 1).sum()), "n_bkg": int((y == 0).sum()),
               "features": clf.FEATURES, "classifier": t.classifier,
               "note": "labels from mass windows, mass excluded from features: pipeline demonstration, not a physics result"}
    return JobOutput({}, lambda cols: {}, {"events_in": n_total, "events_out": int(len(y)),
                                           "events_rejected": n_total - int(len(y))},
                     {"metrics": metrics, "train_inputs": inputs}, fixed=model)


STAGE_RUNNERS = {"skim": run_skim, "train": run_train, "apply": run_apply}
