"""PREP stage: build the chunk manifest and materialize chunk input files.

Synthetic scale-up: with `replicas > 1` the source rows are replicated; each
replica shifts `event` by replica * EVENT_STRIDE so (run, event, replica) keys
stay unique. Replicas are identical physics events. This exists to give the
infrastructure something to chew on and is NOT a larger dataset.
"""
from __future__ import annotations

import math
import time
from dataclasses import dataclass, asdict
from pathlib import Path

import numpy as np

from .config import Config
from .io import events as evio
from .paths import WorkDir
from .util import atomic_write_json, read_json, sha256_file

EVENT_STRIDE = 1 << 40
SCHEMA = 1


@dataclass
class Chunk:
    chunk_id: str
    replica: int
    row_start: int
    row_stop: int
    n_events: int
    input_file: str       # relative to workdir
    input_digest: str     # sha256 of the input file


@dataclass
class Manifest:
    schema: int
    config_name: str
    source_file: str
    source_digest: str
    source_rows: int
    events_per_chunk: int
    replicas: int
    chunks: list[Chunk]

    @property
    def total_events(self) -> int:
        return sum(c.n_events for c in self.chunks)

    def chunk(self, chunk_id: str) -> Chunk:
        for c in self.chunks:
            if c.chunk_id == chunk_id:
                return c
        raise KeyError(chunk_id)

    def to_dict(self) -> dict:
        d = asdict(self)
        return d

    @classmethod
    def load(cls, path: str | Path) -> "Manifest":
        d = read_json(path)
        d["chunks"] = [Chunk(**c) for c in d["chunks"]]
        return cls(**d)


def build_manifest(cfg: Config, wd: WorkDir, source_path: str | None = None) -> Manifest:
    """Create manifest.json and one input file per chunk (idempotent)."""
    wd.ensure()
    src = Path(source_path or cfg.data.source)
    if not src.exists():
        raise FileNotFoundError(f"source {src} not found; run `dhp make-data` / `dhp ingest` first")
    arrays, _ = evio.read_arrays(src)
    n_rows = len(arrays["m"])
    epc = cfg.data.events_per_chunk
    per_rep = math.ceil(n_rows / epc)
    chunks: list[Chunk] = []
    idx = 0
    for rep in range(cfg.data.replicas):
        for j in range(per_rep):
            if cfg.data.max_chunks is not None and idx >= cfg.data.max_chunks:
                break
            lo, hi = j * epc, min((j + 1) * epc, n_rows)
            cid = f"c{idx:04d}"
            part = {k: v[lo:hi].copy() for k, v in arrays.items()}
            part["replica"] = np.full(hi - lo, rep, dtype=np.int32)
            part["event"] = part["event"] + np.int64(rep) * EVENT_STRIDE
            rel = f"inputs/{cid}.npz"
            fpath = wd.root / rel
            if not fpath.exists():
                evio.write_arrays(fpath, part, {"chunk_id": cid})
            chunks.append(Chunk(cid, rep, lo, hi, hi - lo, rel, sha256_file(fpath)))
            idx += 1
    man = Manifest(SCHEMA, cfg.name, str(src), sha256_file(src), n_rows, epc, cfg.data.replicas, chunks)
    atomic_write_json(wd.manifest, man.to_dict())
    return man
