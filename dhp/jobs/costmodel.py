"""Stand-in for reconstruction cost.

`burn` does real CPU work (Newton iterations for sqrt, sanity-checked for finiteness) and
`latency` sleeps for a deterministic per-chunk duration. The result of the
work is verified but does not feed the physics output, so job output is a pure
function of the input chunk regardless of how long the job takes.
"""
from __future__ import annotations

import time

import numpy as np

from ..config import Config
from ..util import unit_hash


class CostError(RuntimeError):
    pass


def burn(m: np.ndarray, iters: int) -> None:
    if iters <= 0 or len(m) == 0:
        return
    x = m * m + 1.0
    y = x.copy()
    for _ in range(iters):
        y = 0.5 * (y + x / y)
    if not (np.all(np.isfinite(y)) and np.all(y > 0)):
        raise CostError("cost-model arithmetic produced non-finite values (bad input?)")


def latency(cfg: Config, key: str) -> float:
    base = cfg.cost.sleep_s
    if base <= 0:
        return 0.0
    j = cfg.cost.sleep_jitter
    return base * (1.0 + j * (2.0 * unit_hash(cfg.seed, "lat", key) - 1.0))


def run(cfg: Config, key: str, m: np.ndarray) -> None:
    burn(m, cfg.cost.cpu_iters)
    s = latency(cfg, key)
    if s > 0:
        time.sleep(s)
