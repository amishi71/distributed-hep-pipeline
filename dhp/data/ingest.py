"""CSV -> source.npz, with data-quality checks.

Expected header (case-insensitive). Required: Run, Event, Q1, Q2 and either M
or the full 4-vectors (E1,px1,py1,pz1,E2,px2,py2,pz2). pt/eta/phi are used if
present, otherwise derived from the momentum components.

NOTE: the exact header of the real CMS Open Data record 700 file must be
checked against the downloaded file (`dhp ingest --print-header FILE`). This
module fails loudly, listing the columns it found, rather than guessing.
"""
from __future__ import annotations

import json
from pathlib import Path

import numpy as np

from ..io import events as evio
from ..util import sha256_file


class IngestError(Exception):
    pass


def _read_header(path: str) -> list[str]:
    with open(path) as f:
        return [c.strip() for c in f.readline().strip().split(",")]


def _derive(px, py, pz):
    pt = np.hypot(px, py)
    p = np.sqrt(px * px + py * py + pz * pz)
    eta = 0.5 * np.log((p + pz) / np.maximum(p - pz, 1e-12))
    return pt, eta, np.arctan2(py, px)


def ingest_csv(csv_path: str, out_path: str, mass_tol: float = 1e-3) -> dict:
    header = _read_header(csv_path)
    low = {h.lower(): i for i, h in enumerate(header)}

    def need(*names):
        miss = [n for n in names if n not in low]
        if miss:
            raise IngestError(f"missing columns {miss}; found {header}")

    need("run", "event", "q1", "q2")
    have_mass = "m" in low
    have_p4 = all(n in low for n in ("e1", "px1", "py1", "pz1", "e2", "px2", "py2", "pz2"))
    if not (have_mass or have_p4):
        raise IngestError(f"need column M or full 4-vectors; found {header}")
    want = [n for n in low if n in {
        "run", "event", "q1", "q2", "m", "e1", "px1", "py1", "pz1", "e2", "px2", "py2", "pz2",
        "pt1", "pt2", "eta1", "eta2", "phi1", "phi2"}]
    cols = [low[n] for n in want]
    raw = np.loadtxt(csv_path, delimiter=",", skiprows=1, usecols=cols, ndmin=2)
    d = {n: raw[:, i] for i, n in enumerate(want)}
    n_in = raw.shape[0]

    if have_p4:
        e = d["e1"] + d["e2"]
        px, py, pz = d["px1"] + d["px2"], d["py1"] + d["py2"], d["pz1"] + d["pz2"]
        m_calc = np.sqrt(np.maximum(e * e - px * px - py * py - pz * pz, 0.0))
        if have_mass:
            rel = np.abs(m_calc - d["m"]) / np.maximum(d["m"], 1e-6)
            bad = float(np.mean(rel > mass_tol))
            if bad > 0.01:
                raise IngestError(f"{bad:.1%} of rows have |M_csv - M_from_4vectors|/M > {mass_tol}")
        m = d["m"] if have_mass else m_calc
        for i in (1, 2):
            if f"pt{i}" not in d:
                d[f"pt{i}"], d[f"eta{i}"], d[f"phi{i}"] = _derive(d[f"px{i}"], d[f"py{i}"], d[f"pz{i}"])
    else:
        m = d["m"]
        for n in ("pt1", "pt2", "eta1", "eta2", "phi1", "phi2"):
            if n not in d:
                raise IngestError(f"column {n} required when 4-vectors are absent")

    finite = np.isfinite(m)
    for n in ("pt1", "pt2", "eta1", "eta2", "phi1", "phi2", "q1", "q2"):
        finite &= np.isfinite(d[n])
    run = d["run"].astype(np.int64)
    event = d["event"].astype(np.int64)
    # drop duplicate (run, event) keys, keeping the first occurrence
    key = np.stack([run, event], axis=1)
    _, first = np.unique(key, axis=0, return_index=True)
    keep = np.zeros(n_in, dtype=bool)
    keep[first] = True
    keep &= finite
    arrays = {
        "run": run[keep], "event": event[keep], "m": m[keep].astype(np.float64),
        "pt1": d["pt1"][keep], "pt2": d["pt2"][keep], "eta1": d["eta1"][keep], "eta2": d["eta2"][keep],
        "phi1": d["phi1"][keep], "phi2": d["phi2"][keep],
        "q1": d["q1"][keep].astype(np.int8), "q2": d["q2"][keep].astype(np.int8),
    }
    order = np.lexsort((arrays["event"], arrays["run"]))
    arrays = {k: v[order] for k, v in arrays.items()}
    report = {
        "csv": str(csv_path), "csv_sha256": sha256_file(csv_path), "rows_in": int(n_in),
        "rows_out": int(keep.sum()), "dropped_nonfinite_or_duplicate": int(n_in - keep.sum()),
        "columns_found": header,
    }
    Path(out_path).parent.mkdir(parents=True, exist_ok=True)
    evio.write_arrays(out_path, arrays, report)
    return report


if __name__ == "__main__":  # pragma: no cover
    import sys
    print(json.dumps(ingest_csv(sys.argv[1], sys.argv[2]), indent=2))
