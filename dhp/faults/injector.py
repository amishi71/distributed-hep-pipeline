"""Seeded, reproducible fault injection, used only inside the job wrapper.

Design rules:
  * Decisions are a pure function of (scenario seed, fault index, task, attempt),
    so a schedule is reproducible regardless of scheduling order.
  * Validators never import this module (enforced by a test). They only see
    the artifacts a real failure would leave behind.
  * Every injected fault is logged to <attempt_dir>/injected.json. That file is
    ground truth for the detection matrix and is ignored by all validation.
"""
from __future__ import annotations

import os
import signal
import subprocess
import sys
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import numpy as np
import yaml

from ..util import atomic_write_json, read_json, unit_hash

# kind -> (hook, corrupts_output, expected detection layer or None)
REGISTRY: dict[str, tuple[str, bool, str | None]] = {
    "exit_transient":    ("pre_run",        False, "exit"),
    "straggler_sleep":   ("pre_run",        False, None),
    "kill_midrun":       ("mid_run",        False, "exit"),
    "corrupt_input":     ("input_bytes",    False, "exit"),
    "drop_events_exit0": ("filter_input",   True,  "conservation"),
    "nan_fill":          ("mutate_output",  True,  "values"),
    "value_drift":       ("mutate_output",  True,  None),            # adversarial: only canary can see it
    "swap_keys":         ("mutate_output",  True,  "provenance"),
    "truncate_output":   ("post_write",     True,  "file"),
    "flip_bytes":        ("post_write",     True,  "file"),
    "zero_length":       ("post_write",     True,  "file"),
    "late_writer":       ("post_write",     False, None),            # tests commit isolation
    "sidecar_lies":      ("post_sidecar",   True,  "checksum"),
}


@dataclass
class FaultSpec:
    kind: str
    p: float = 0.0
    chunks: list[str] = field(default_factory=list)   # explicit targets (task_id or chunk_id)
    stages: list[str] = field(default_factory=list)
    max_attempt: int = 0                              # 0 = any attempt
    params: dict[str, Any] = field(default_factory=dict)
    permanent: bool = False                           # decision ignores attempt number

    def __post_init__(self):
        if self.kind not in REGISTRY:
            raise ValueError(f"unknown fault kind {self.kind!r}; known: {sorted(REGISTRY)}")


@dataclass
class Scenario:
    name: str
    seed: int
    faults: list[FaultSpec]

    @classmethod
    def from_dict(cls, d: dict) -> "Scenario":
        return cls(d.get("name", "unnamed"), int(d.get("seed", 0)),
                   [FaultSpec(**f) for f in d.get("faults", [])])

    @classmethod
    def load(cls, path: str | Path) -> "Scenario":
        return cls.from_dict(yaml.safe_load(Path(path).read_text()))

    def to_dict(self) -> dict:
        return {"name": self.name, "seed": self.seed,
                "faults": [dict(kind=f.kind, p=f.p, chunks=f.chunks, stages=f.stages,
                                max_attempt=f.max_attempt, params=f.params, permanent=f.permanent)
                           for f in self.faults]}


NO_FAULTS = Scenario("none", 0, [])


class Injector:
    def __init__(self, scenario: Scenario | None, task_id: str, stage: str, chunk_id: str | None,
                 attempt: int, attempt_dir: Path, enabled: bool = True):
        self.sc = scenario or NO_FAULTS
        self.task_id, self.stage, self.chunk_id = task_id, stage, chunk_id
        self.attempt, self.dir = attempt, Path(attempt_dir)
        self.enabled = enabled
        self.log: list[dict] = []
        self._active = self._decide() if enabled else []

    # -- decisions ----------------------------------------------------------
    def _decide(self) -> list[tuple[int, FaultSpec]]:
        out = []
        for i, f in enumerate(self.sc.faults):
            if f.stages and self.stage not in f.stages:
                continue
            if f.max_attempt and self.attempt > f.max_attempt:
                continue
            targeted = bool(f.chunks)
            if targeted and self.task_id not in f.chunks and self.chunk_id not in f.chunks:
                continue
            p = f.p if f.p > 0 else (1.0 if targeted else 0.0)
            key = (self.sc.seed, self.sc.name, i, self.task_id) + (() if f.permanent else (self.attempt,))
            if unit_hash(*key) < p:
                out.append((i, f))
        return out

    def _fire(self, hook: str):
        for i, f in self._active:
            if REGISTRY[f.kind][0] == hook:
                yield i, f

    def _record(self, f: FaultSpec, **extra):
        if any(r["kind"] == f.kind for r in self.log):
            return                      # e.g. a persistently bad input is read twice; log it once
        self.log.append({"kind": f.kind, "hook": REGISTRY[f.kind][0],
                         "corrupts_output": REGISTRY[f.kind][1],
                         "expected_layer": REGISTRY[f.kind][2], "attempt": self.attempt, **extra})
        atomic_write_json(self.dir / "injected.json", self.log)

    def _rng(self, i: int, tag: str = "") -> np.random.Generator:
        h = int(unit_hash(self.sc.seed, i, self.task_id, self.attempt, tag) * 2**63)
        return np.random.default_rng(h)

    # -- hooks --------------------------------------------------------------
    def pre_run(self):
        for i, f in self._fire("pre_run"):
            self._record(f)
            if f.kind == "exit_transient":
                os._exit(10)
            if f.kind == "straggler_sleep":
                time.sleep(float(f.params.get("seconds", 30)))

    def mid_run(self):
        for i, f in self._fire("mid_run"):
            self._record(f)
            os.kill(os.getpid(), signal.SIGKILL)

    def input_bytes(self, raw: bytes) -> bytes:
        for i, f in self._fire("input_bytes"):
            self._record(f)
            b = bytearray(raw)
            rng = self._rng(i)
            for pos in rng.integers(0, len(b), size=int(f.params.get("n", 8))):
                b[int(pos)] ^= 0xFF
            raw = bytes(b)
        return raw

    def filter_input(self, arrays: dict) -> dict:
        for i, f in self._fire("filter_input"):
            self._record(f, keep_frac=float(f.params.get("keep_frac", 0.9)))
            n = len(arrays["m"])
            keep = int(n * float(f.params.get("keep_frac", 0.9)))
            arrays = {k: v[:keep] for k, v in arrays.items()}
        return arrays

    def mutate_output(self, cols: dict) -> dict:
        for i, f in self._fire("mutate_output"):
            self._record(f)
            cols = {k: v.copy() for k, v in cols.items()}
            n = len(next(iter(cols.values())))
            if f.kind == "nan_fill" and n:
                rng = self._rng(i)
                idx = rng.choice(n, size=max(1, int(n * float(f.params.get("frac", 0.01)))), replace=False)
                cols["m"][idx] = np.nan
            elif f.kind == "value_drift":
                # small multiplicative error in a column that has no hard range bound and is not
                # histogrammed in the skim stage (pt1) / is histogrammed consistently (score)
                eps = float(f.params.get("eps", 2e-3))
                if "pt1" in cols:
                    cols["pt1"] = cols["pt1"] * (1.0 + eps)
                else:                                   # score is bounded in [0, 1]: drift downwards, stay in range
                    cols["score"] = cols["score"] * (1.0 - eps)
            elif f.kind == "swap_keys" and n:
                cols["event"] = cols["event"] + np.int64(f.params.get("shift", 7))
        return cols

    def post_write(self, path: Path):
        for i, f in self._fire("post_write"):
            self._record(f)
            size = os.path.getsize(path)
            if f.kind == "truncate_output":
                with open(path, "r+b") as fh:
                    fh.truncate(int(size * float(f.params.get("frac", 0.5))))
            elif f.kind == "zero_length":
                with open(path, "wb"):
                    pass
            elif f.kind == "flip_bytes":
                rng = self._rng(i)
                with open(path, "r+b") as fh:
                    for pos in rng.integers(0, max(size, 1), size=int(f.params.get("n", 16))):
                        fh.seek(int(pos))
                        b = fh.read(1) or b"\x00"
                        fh.seek(int(pos))
                        fh.write(bytes([b[0] ^ 0xFF]))
            elif f.kind == "late_writer":
                # A zombie holding an open fd to the attempt's output that keeps
                # writing after the attempt "finished".
                delay = float(f.params.get("delay_s", 1.5))
                code = ("import os,sys,time;fd=os.open(sys.argv[1],os.O_RDWR);time.sleep(float(sys.argv[2]));"
                        "os.lseek(fd,64,0);os.write(fd,b'LATE-WRITER-GARBAGE'*8);os.close(fd)")
                subprocess.Popen([sys.executable, "-c", code, str(path), str(delay)],
                                 start_new_session=True, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)

    def post_sidecar(self, sidecar_path: Path):
        for i, f in self._fire("post_sidecar"):
            self._record(f)
            sc = read_json(sidecar_path)
            if f.kind == "sidecar_lies":
                sc["output_checksum"] = "sha256:" + "0" * 64
            atomic_write_json(sidecar_path, sc)
