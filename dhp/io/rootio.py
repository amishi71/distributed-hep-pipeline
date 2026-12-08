"""ROOT-file backend via uproot.  *** UNTESTED SCAFFOLD ***

Written from memory of the uproot 5 API; the build environment had neither
ROOT nor uproot, so none of this has been executed. The npz backend is the
tested one. `tests/test_rootio.py` contains a round-trip test that runs
automatically when uproot is installed; run it before trusting this module.

Layout: equal-length event columns -> TTree "events"; other arrays ->
one-branch TTrees "fixed__<name>"; histograms -> TH1 "h_<name>"; metadata ->
JSON string in "meta".
"""
from __future__ import annotations

import json
import os
from collections import Counter

import numpy as np

from .events import FileCorrupt, META_KEY, pack_hists, unpack_hists

EXT = "root"


def _uproot():
    try:
        import uproot
        return uproot
    except ImportError as e:  # pragma: no cover
        raise ImportError("io.format = root needs `pip install uproot`") from e


def write_arrays(path, arrays, meta=None):
    uproot = _uproot()
    path = str(path)
    hists = unpack_hists(arrays)
    plain = {k: np.asarray(v) for k, v in arrays.items() if not k.startswith("h__")}
    modal = Counter(len(v) for v in plain.values() if v.ndim == 1).most_common(1)
    n = modal[0][0] if modal else 0
    events = {k: v for k, v in plain.items() if v.ndim == 1 and len(v) == n and len(v) > 1}
    fixed = {k: v for k, v in plain.items() if k not in events}
    tmp = path + ".tmp"
    with uproot.recreate(tmp) as f:
        if events:
            f["events"] = events
        for k, v in fixed.items():
            f[f"fixed__{k}"] = {"v": np.atleast_1d(v)}
        for name, (counts, edges) in hists.items():
            f[f"h_{name}"] = (counts, edges)
        f["meta"] = json.dumps(meta or {}, sort_keys=True)
    os.replace(tmp, path)


def read_arrays(src):
    uproot = _uproot()
    try:
        out, meta = {}, {}
        with uproot.open(str(src)) as f:
            for key in f.keys(cycle=False):
                obj = f[key]
                if key == "events":
                    out.update({k: np.asarray(v) for k, v in obj.arrays(library="np").items()})
                elif key.startswith("fixed__"):
                    out[key[7:]] = np.asarray(obj.arrays(library="np")["v"])
                elif key.startswith("h_"):
                    counts, edges = obj.to_numpy()
                    out.update(pack_hists({key[2:]: (counts, edges)}))
                elif key == "meta":
                    meta = json.loads(str(obj))
        return out, meta
    except Exception as e:
        raise FileCorrupt(f"{type(e).__name__}: {e}") from e
