"""High-level entry: prepare a run directory, run the engine, merge, finalize."""
from __future__ import annotations

import shutil
from pathlib import Path

from .backends.base import Backend
from .backends.local import LocalBackend
from .config import Config
from .engine import Engine
from .faults.injector import Scenario
from .final import finalize
from .manifest import Manifest, build_manifest
from .merge import merge_results
from .paths import WorkDir
from .tasks import build_tasks, write_task_files
from .util import atomic_write_json


def make_backend(cfg: Config, wd: WorkDir) -> Backend:
    if cfg.exec.backend == "local":
        return LocalBackend()
    if cfg.exec.backend == "slurm":
        from .backends.slurm import SlurmBackend
        return SlurmBackend(wd)
    if cfg.exec.backend == "condor":
        from .backends.condor import CondorBackend
        return CondorBackend(wd)
    raise ValueError(f"unknown backend {cfg.exec.backend}")


def prepare(cfg: Config, wd: WorkDir, scenario: Scenario | None, source: str | None = None) -> Manifest:
    """PREP: freeze config + scenario, build manifest and per-chunk inputs, write task specs."""
    wd.ensure()
    man = build_manifest(cfg, wd, source)
    atomic_write_json(wd.config, cfg.to_dict())
    if scenario is not None:
        atomic_write_json(wd.scenario, scenario.to_dict())
    elif wd.scenario.exists():
        wd.scenario.unlink()
    write_task_files(wd, build_tasks(man))
    return man


def run_pipeline(cfg: Config, workdir: str | Path, scenario: Scenario | None = None, source: str | None = None,
                 backend: Backend | None = None, allow_partial: bool | None = None,
                 log=None, resume: bool = False, retry_quarantined: bool = False) -> tuple[int, dict]:
    wd = WorkDir(workdir)
    if resume:
        cfg = Config.from_dict(__import__("json").loads(wd.config.read_text()))
        man = Manifest.load(wd.manifest)
    else:
        if wd.manifest.exists() or wd.state.exists():
            raise FileExistsError(f"{wd.root} is not empty (use --resume or pick a new directory)")
        man = prepare(cfg, wd, scenario, source)
    be = backend or make_backend(cfg, wd)
    try:
        info = None
        for _ in range(3):     # a re-verify failure at merge sends us back for another pass
            Engine(wd, cfg, be, man, log, retry_quarantined).run()
            info = merge_results(wd, cfg, man)
            if not info["reverify_failed"]:
                break
        return finalize(wd, cfg, info, allow_partial)
    finally:
        be.close()
