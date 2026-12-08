"""Straggler detection: robust outlier test on normalized runtimes.

A running task is a straggler when its elapsed time exceeds
    max( median + k * 1.4826 * MAD,  floor_factor * median,  min_abs_s )
of the (size-normalized) runtimes of tasks already committed in the same stage.
Detection only activates once enough siblings have finished, because a median
and MAD from two or three samples are meaningless.
"""
from __future__ import annotations

import math
from dataclasses import dataclass
from typing import Hashable, Sequence

import numpy as np

from ..config import StragglerCfg


def threshold(completed: Sequence[float], n_total: int, cfg: StragglerCfg) -> float | None:
    need = max(cfg.min_completed, math.ceil(cfg.min_completed_frac * n_total))
    if len(completed) < need:
        return None
    x = np.asarray(completed, dtype=float)
    med = float(np.median(x))
    mad = 1.4826 * float(np.median(np.abs(x - med)))
    return max(med + cfg.k * mad, cfg.floor_factor * med, cfg.min_abs_s)


@dataclass
class Straggler:
    key: Hashable
    elapsed: float
    threshold: float


def find(completed: Sequence[float], running: Sequence[tuple[Hashable, float]], n_total: int,
         cfg: StragglerCfg) -> list[Straggler]:
    """`running` holds (key, normalized_elapsed). Returns those past the threshold."""
    thr = threshold(completed, n_total, cfg)
    if thr is None:
        return []
    return [Straggler(k, e, thr) for k, e in running if e > thr]
