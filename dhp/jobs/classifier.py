"""Classifier stage. Default is a dependency-free, deterministic logistic
regression so the pipeline's training stage is reproducible and testable.
A TMVA adapter exists as a scaffold (see classifier_tmva.py)."""
from __future__ import annotations

import numpy as np

FEATURES = ["pt1", "pt2", "eta1", "eta2", "dphi"]   # invariant mass is deliberately excluded


def make_features(cols: dict) -> np.ndarray:
    return np.column_stack([cols[f] for f in FEATURES]).astype(np.float64)


def _sigmoid(z):
    return 1.0 / (1.0 + np.exp(-np.clip(z, -50, 50)))


def fit(X: np.ndarray, y: np.ndarray, iters: int, lr: float, l2: float) -> dict[str, np.ndarray]:
    mu = X.mean(axis=0)
    sigma = X.std(axis=0) + 1e-12
    Xs = (X - mu) / sigma
    w = np.zeros(X.shape[1])
    b = 0.0
    n = len(y)
    for _ in range(iters):
        r = _sigmoid(Xs @ w + b) - y
        w = w - lr * (Xs.T @ r / n + l2 * w)
        b = b - lr * float(r.mean())
    return {"w": w, "b": np.array([b]), "mu": mu, "sigma": sigma}


def predict(model: dict[str, np.ndarray], X: np.ndarray) -> np.ndarray:
    if "tmva_xml" in model:                       # model produced by the (untested) TMVA adapter
        from . import classifier_tmva
        return classifier_tmva.predict(model, X)
    Xs = (X - model["mu"]) / model["sigma"]
    return _sigmoid(Xs @ model["w"] + float(model["b"][0]))


def auc(y: np.ndarray, s: np.ndarray) -> float:
    pos, neg = int((y == 1).sum()), int((y == 0).sum())
    if pos == 0 or neg == 0:
        return float("nan")
    _, inv, cnt = np.unique(s, return_inverse=True, return_counts=True)
    csum = np.cumsum(cnt)
    avg_rank = csum - (cnt - 1) / 2.0          # average 1-based rank per unique value
    ranks = avg_rank[inv]
    return float((ranks[y == 1].sum() - pos * (pos + 1) / 2.0) / (pos * neg))
