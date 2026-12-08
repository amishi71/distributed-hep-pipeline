"""Run configuration (dataclasses, loaded from YAML, frozen into the workdir)."""
from __future__ import annotations

import dataclasses
import json
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Optional

import yaml


@dataclass
class DataCfg:
    source: str = "data/source.npz"
    events_per_chunk: int = 10000
    replicas: int = 1               # synthetic scale-up factor (see docs/dataset.md)
    max_chunks: Optional[int] = None


@dataclass
class CostCfg:
    cpu_iters: int = 0              # Newton iterations per event (real CPU work)
    sleep_s: float = 0.0            # emulated I/O / remote latency per job
    sleep_jitter: float = 0.4       # +/- fraction, deterministic per chunk


@dataclass
class SelectionCfg:
    pt_min: float = 2.0
    eta_max: float = 2.4
    mass_min: float = 2.0
    mass_max: float = 110.0


@dataclass
class HistCfg:
    mass_bins: int = 512
    jpsi_bins: int = 128
    jpsi_lo: float = 2.8
    jpsi_hi: float = 3.4
    score_bins: int = 100


@dataclass
class ExecCfg:
    backend: str = "local"          # local | slurm | condor
    slots: int = 4
    max_attempts: int = 4           # failed attempts per task before quarantine
    backoff_base_s: float = 0.2
    backoff_max_s: float = 5.0
    attempt_timeout_s: float = 120.0
    tick_s: float = 0.05


@dataclass
class StragglerCfg:
    enabled: bool = True
    k: float = 4.0                  # median + k * scaled MAD
    floor_factor: float = 2.0       # never flag below floor_factor * median
    min_abs_s: float = 1.0          # never flag below this many seconds
    min_completed: int = 4
    min_completed_frac: float = 0.25
    max_spec_per_task: int = 1
    max_spec_slot_frac: float = 0.34
    singleton_timeout_s: float = 0.0   # stages with <= min_completed tasks have no siblings to compare with; 0 = unprotected


@dataclass
class CanaryCfg:
    enabled: bool = True
    fraction: float = 0.05
    min_per_stage: int = 1


@dataclass
class CoverageCfg:
    min_coverage: float = 1.0
    allow_partial: bool = False


@dataclass
class TrainCfg:
    classifier: str = "numpy_logreg"   # numpy_logreg | tmva (untested scaffold)
    n_per_chunk: int = 2000
    iters: int = 200
    lr: float = 0.5
    l2: float = 1e-3
    sig_lo: float = 2.9
    sig_hi: float = 3.3
    bkg_lo: float = 2.0
    bkg_hi: float = 2.8
    bkg2_lo: float = 3.4
    bkg2_hi: float = 4.2


@dataclass
class IOCfg:
    format: str = "npz"             # npz | root (uproot; untested scaffold)


@dataclass
class Config:
    name: str = "default"
    seed: int = 1
    data: DataCfg = field(default_factory=DataCfg)
    cost: CostCfg = field(default_factory=CostCfg)
    selection: SelectionCfg = field(default_factory=SelectionCfg)
    hist: HistCfg = field(default_factory=HistCfg)
    exec: ExecCfg = field(default_factory=ExecCfg)
    straggler: StragglerCfg = field(default_factory=StragglerCfg)
    canary: CanaryCfg = field(default_factory=CanaryCfg)
    coverage: CoverageCfg = field(default_factory=CoverageCfg)
    train: TrainCfg = field(default_factory=TrainCfg)
    io: IOCfg = field(default_factory=IOCfg)

    def to_dict(self) -> dict:
        return dataclasses.asdict(self)

    @classmethod
    def from_dict(cls, d: dict) -> "Config":
        return _build(cls, d)

    @classmethod
    def load(cls, path: str | Path) -> "Config":
        p = Path(path)
        text = p.read_text()
        d = json.loads(text) if p.suffix == ".json" else yaml.safe_load(text)
        return cls.from_dict(d or {})

    def replace(self, **sections: Any) -> "Config":
        """Return a copy with dotted overrides, e.g. replace(**{"exec.slots": 2})."""
        d = self.to_dict()
        for key, val in sections.items():
            node = d
            parts = key.split(".")
            for part in parts[:-1]:
                node = node[part]
            if parts[-1] not in node:
                raise KeyError(f"unknown config key: {key}")
            node[parts[-1]] = val
        return Config.from_dict(d)


def _build(cls, d: dict):
    if not isinstance(d, dict):
        raise TypeError(f"expected mapping for {cls.__name__}, got {type(d).__name__}")
    fields = {f.name: f for f in dataclasses.fields(cls)}
    unknown = set(d) - set(fields)
    if unknown:
        raise KeyError(f"unknown config keys for {cls.__name__}: {sorted(unknown)}")
    kwargs = {}
    for name, f in fields.items():
        if name not in d:
            continue
        val = d[name]
        t = f.type if not isinstance(f.type, str) else None
        default = f.default_factory() if f.default_factory is not dataclasses.MISSING else None
        if dataclasses.is_dataclass(default):
            kwargs[name] = _build(type(default), val or {})
        else:
            kwargs[name] = val
    return cls(**kwargs)
