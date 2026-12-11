"""Synthetic dimuon generator.

THIS IS NOT CMS DATA. It produces events with a plausible resonance structure
(continuum + J/psi + psi(2S) + Upsilon + Z) so that the pipeline can be built
and tested offline. Use `dhp ingest` on the real CMS Open Data CSV for real
events. The CSV schema written here is the one `dhp ingest` expects.
"""
from __future__ import annotations

import numpy as np

MU = 0.1056584
COLUMNS = ["Run", "Event", "E1", "px1", "py1", "pz1", "pt1", "eta1", "phi1", "Q1",
           "E2", "px2", "py2", "pz2", "pt2", "eta2", "phi2", "Q2", "M"]


def _boost(pstar, estar, pair_p, pair_e, pair_m):
    beta = pair_p / pair_e[:, None]
    b2 = np.sum(beta * beta, axis=1)
    gamma = pair_e / pair_m
    bp = np.sum(beta * pstar, axis=1)
    coef = np.where(b2 > 0, (gamma - 1.0) * bp / np.where(b2 > 0, b2, 1.0), 0.0) + gamma * estar
    p = pstar + coef[:, None] * beta
    e = gamma * (estar + bp)
    return e, p


def generate(n: int, seed: int = 12345) -> dict[str, np.ndarray]:
    rng = np.random.default_rng(seed)
    comp = rng.choice(5, size=n, p=[0.60, 0.20, 0.03, 0.07, 0.10])
    m = np.empty(n)
    k0 = comp == 0
    u = rng.random(k0.sum())
    m[k0] = np.minimum(2.0 * (1.0 - u) ** (-1.0 / 1.4), 110.0)       # falling continuum
    for idx, (mu_, sig) in {1: (3.0969, 0.045), 2: (3.686, 0.05), 3: (9.46, 0.20)}.items():
        k = comp == idx
        m[k] = rng.normal(mu_, sig, k.sum())
    kz = comp == 4
    m[kz] = np.clip(91.19 + 2.5 * rng.standard_cauchy(kz.sum()) * 0.5, 60, 110)
    m = np.clip(m, 2.0, 110.0)

    # resonances are slightly harder in pT than the continuum (gives the
    # classifier stage something to learn; mirrors reality only qualitatively)
    scale = np.where(comp == 0, 1.6 + 0.20 * m, 2.4 + 0.45 * m)
    pt_pair = rng.gamma(2.0, scale / 2.0)
    y = rng.normal(0.0, 1.4, n)
    phi_pair = rng.uniform(-np.pi, np.pi, n)
    mt = np.sqrt(m * m + pt_pair * pt_pair)
    pair_e = mt * np.cosh(y)
    pair_p = np.stack([pt_pair * np.cos(phi_pair), pt_pair * np.sin(phi_pair), mt * np.sinh(y)], axis=1)

    pstar_mag = np.sqrt(np.maximum(m * m / 4.0 - MU * MU, 1e-12))
    cos_t = rng.uniform(-1, 1, n)
    sin_t = np.sqrt(1 - cos_t * cos_t)
    ph = rng.uniform(-np.pi, np.pi, n)
    pstar = np.stack([pstar_mag * sin_t * np.cos(ph), pstar_mag * sin_t * np.sin(ph), pstar_mag * cos_t], axis=1)
    estar = np.sqrt(pstar_mag ** 2 + MU * MU)
    e1, p1 = _boost(pstar, estar, pair_p, pair_e, m)
    e2, p2 = _boost(-pstar, estar, pair_p, pair_e, m)

    def kin(p):
        pt = np.hypot(p[:, 0], p[:, 1])
        pmag = np.sqrt(np.sum(p * p, axis=1))
        eta = 0.5 * np.log((pmag + p[:, 2]) / np.maximum(pmag - p[:, 2], 1e-12))
        phi = np.arctan2(p[:, 1], p[:, 0])
        return pt, eta, phi

    pt1, eta1, phi1 = kin(p1)
    pt2, eta2, phi2 = kin(p2)
    q1 = rng.choice([-1, 1], size=n)
    same = rng.random(n) < 0.03
    q2 = np.where(same, q1, -q1)
    mass = np.sqrt(np.maximum((e1 + e2) ** 2 - np.sum((p1 + p2) ** 2, axis=1), 0.0))

    run = np.sort(rng.integers(146000, 149295, size=n))
    event = 1_000_000 + np.cumsum(rng.integers(1, 3000, size=n))
    return {"Run": run, "Event": event, "E1": e1, "px1": p1[:, 0], "py1": p1[:, 1], "pz1": p1[:, 2],
            "pt1": pt1, "eta1": eta1, "phi1": phi1, "Q1": q1,
            "E2": e2, "px2": p2[:, 0], "py2": p2[:, 1], "pz2": p2[:, 2],
            "pt2": pt2, "eta2": eta2, "phi2": phi2, "Q2": q2, "M": mass}


def write_csv(path: str, n: int = 100_000, seed: int = 12345) -> None:
    cols = generate(n, seed)
    fmt = []
    for c in COLUMNS:
        fmt.append("%d" if c in ("Run", "Event", "Q1", "Q2") else "%.9g")
    with open(path, "w") as f:
        f.write(",".join(COLUMNS) + "\n")
        for i in range(n):
            f.write(",".join(fm % cols[c][i] for fm, c in zip(fmt, COLUMNS)) + "\n")
