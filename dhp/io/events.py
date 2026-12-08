"""Event-file IO (npz backend). Self-contained: numpy + stdlib zip.

Reading forces every member to be decompressed/read, so the zip CRC-32 is
verified; truncated or bit-flipped files raise FileCorrupt.
"""
from __future__ import annotations

import io
import json
import os
from pathlib import Path
from typing import Mapping

import numpy as np

META_KEY = "__meta__"
EXT = "npz"


class FileCorrupt(Exception):
    pass


def write_arrays(path: str | os.PathLike, arrays: Mapping[str, np.ndarray], meta: dict | None = None) -> None:
    path = str(path)
    payload = {k: np.asarray(v) for k, v in arrays.items()}
    payload[META_KEY] = np.frombuffer(json.dumps(meta or {}, sort_keys=True).encode(), dtype=np.uint8)
    tmp = path + ".tmp"
    with open(tmp, "wb") as f:
        np.savez(f, **payload)
        f.flush()
        os.fsync(f.fileno())
    os.replace(tmp, path)


def read_arrays(src: str | os.PathLike | bytes) -> tuple[dict[str, np.ndarray], dict]:
    """Return (arrays, meta). Raises FileCorrupt on any structural problem."""
    try:
        fh = io.BytesIO(src) if isinstance(src, (bytes, bytearray)) else open(src, "rb")
        with fh:
            if not isinstance(src, (bytes, bytearray)) and os.fstat(fh.fileno()).st_size == 0:
                raise FileCorrupt("zero-length file")
            with np.load(fh, allow_pickle=False) as z:
                arrays = {k: z[k] for k in z.files}      # forces CRC verification of every member
    except FileCorrupt:
        raise
    except Exception as e:  # BadZipFile, EOFError, ValueError, OSError, ...
        raise FileCorrupt(f"{type(e).__name__}: {e}") from e
    meta_raw = arrays.pop(META_KEY, None)
    meta = {}
    if meta_raw is not None:
        try:
            meta = json.loads(bytes(meta_raw).decode())
        except Exception as e:
            raise FileCorrupt(f"bad metadata: {e}") from e
    return arrays, meta


def pack_hists(hists: Mapping[str, tuple[np.ndarray, np.ndarray]]) -> dict[str, np.ndarray]:
    out = {}
    for name, (counts, edges) in hists.items():
        out[f"h__{name}__counts"] = np.asarray(counts, dtype=np.float64)
        out[f"h__{name}__edges"] = np.asarray(edges, dtype=np.float64)
    return out


def unpack_hists(arrays: Mapping[str, np.ndarray]) -> dict[str, tuple[np.ndarray, np.ndarray]]:
    out = {}
    for k in arrays:
        if k.startswith("h__") and k.endswith("__counts"):
            name = k[3:-8]
            out[name] = (arrays[k], arrays[f"h__{name}__edges"])
    return out


def split_columns_and_hists(arrays: Mapping[str, np.ndarray]):
    cols = {k: v for k, v in arrays.items() if not k.startswith("h__")}
    return cols, unpack_hists(arrays)
