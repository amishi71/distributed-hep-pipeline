"""Job entry point: every task on every backend runs through here.

Contract:
  * writes only inside attempts/<task>/aNNN/ (never into committed/)
  * out.<ext> first, sidecar.json LAST: a sidecar means "attempt finished"
  * exit codes follow dhp.exitcodes
"""
from __future__ import annotations

import argparse
import os
import platform
import socket
import sys
import time
import traceback
from dataclasses import dataclass
from typing import Any

import numpy as np

from .. import __version__, exitcodes as ec
from ..config import Config
from ..faults.injector import Injector, Scenario
from ..io import ext_for, get_io
from ..io.events import FileCorrupt, pack_hists
from ..manifest import Manifest
from ..paths import WorkDir, alloc_attempt
from ..tasks import TaskSpec, load_task
from ..util import atomic_write_json, content_digest, read_json, sha256_file
from . import stages
from .upstream import UpstreamMissing

SIDECAR_SCHEMA = 1


@dataclass
class JobContext:
    cfg: Config
    wd: WorkDir
    spec: TaskSpec
    manifest: Manifest
    attempt: int
    hooks: Injector


def run_attempt(wd: WorkDir, task_id: str, attempt: int | str, faults: bool = True) -> int:
    cfg = Config.from_dict(read_json(wd.config))
    spec = load_task(wd, task_id)
    man = Manifest.load(wd.manifest)
    k = alloc_attempt(wd, task_id) if attempt == "auto" else int(attempt)
    adir = wd.attempt_dir(task_id, k)
    adir.mkdir(parents=True, exist_ok=True)
    scenario = Scenario.from_dict(read_json(wd.scenario)) if wd.scenario.exists() else None
    inj = Injector(scenario, task_id, spec.stage, spec.chunk_id, k, adir, enabled=faults)
    ctx = JobContext(cfg, wd, spec, man, k, inj)
    t0 = time.monotonic()
    try:
        inj.pre_run()
        out = stages.STAGE_RUNNERS[spec.stage](ctx)
        inj.mid_run()
        cols = inj.mutate_output(out.cols)
        hists = out.make_hists(cols)
        arrays: dict[str, Any] = {**cols, **pack_hists(hists), **out.fixed}
        io = get_io(cfg.io.format)
        path = adir / f"out.{ext_for(cfg.io.format)}"
        io.write_arrays(path, arrays, {"task_id": task_id, "attempt": k})
        file_sum = sha256_file(path)
        cdig = content_digest(arrays)
        inj.post_write(path)
        sidecar = {
            "schema_version": SIDECAR_SCHEMA, "task_id": task_id, "chunk_id": spec.chunk_id,
            "stage": spec.stage, "attempt": k, "output_file": path.name,
            "output_checksum": file_sum, "content_digest": cdig,
            "rows": int(len(next(iter(cols.values())))) if cols else int(out.counters["events_out"]),
            **out.counters, **out.extra,
            "runtime_s": round(time.monotonic() - t0, 4), "host": socket.gethostname(), "pid": os.getpid(),
            "software": {"dhp": __version__, "python": platform.python_version(), "numpy": np.__version__},
            "exit_code": 0,
        }
        sc_path = adir / "sidecar.json"
        atomic_write_json(sc_path, sidecar)
        inj.post_sidecar(sc_path)
        atomic_write_json(wd.attempts_root(task_id) / "LATEST", {"attempt": k})
        return ec.OK
    except stages.InputError as e:
        print(f"[{task_id} a{k}] permanent input error: {e}", file=sys.stderr)
        return ec.PERMANENT_INPUT
    except UpstreamMissing as e:
        print(f"[{task_id} a{k}] upstream missing: {e}", file=sys.stderr)
        return ec.UPSTREAM_MISSING
    except (stages.TransientError, FileCorrupt, OSError) as e:
        print(f"[{task_id} a{k}] transient: {e}", file=sys.stderr)
        return ec.TRANSIENT
    except stages.Inconsistent as e:
        print(f"[{task_id} a{k}] inconsistent: {e}", file=sys.stderr)
        return ec.INCONSISTENT
    except Exception:
        traceback.print_exc()
        return 1


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(prog="dhp-job")
    ap.add_argument("--workdir", required=True)
    ap.add_argument("--task", required=True)
    ap.add_argument("--attempt", default="auto")
    ap.add_argument("--no-faults", action="store_true", help="disable injection (reference runs)")
    a = ap.parse_args(argv)
    return run_attempt(WorkDir(a.workdir), a.task, a.attempt, faults=not a.no_faults)


if __name__ == "__main__":
    sys.exit(main())
