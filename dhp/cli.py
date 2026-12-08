from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

import yaml

from . import __version__
from .config import Config
from .paths import WorkDir


def _cfg(args) -> Config:
    cfg = Config.load(args.config)
    over = {}
    for kv in getattr(args, "set", None) or []:
        k, _, v = kv.partition("=")
        over[k] = yaml.safe_load(v)
    if getattr(args, "no_speculation", False):
        over["straggler.enabled"] = False
    if getattr(args, "backend", None):
        over["exec.backend"] = args.backend
    return cfg.replace(**over) if over else cfg


def _scenario(name):
    from .chaos import load_scenario
    return load_scenario(name) if name else None


def cmd_make_data(a):
    from .data.synthetic import write_csv
    Path(a.out).parent.mkdir(parents=True, exist_ok=True)
    write_csv(a.out, a.n, a.seed)
    print(f"wrote {a.n} SYNTHETIC dimuon events to {a.out} (not CMS data)")


def cmd_ingest(a):
    from .data.ingest import ingest_csv, _read_header
    if a.print_header:
        print(_read_header(a.csv)); return
    r = ingest_csv(a.csv, a.out)
    print(json.dumps({k: v for k, v in r.items() if k != "columns_found"}, indent=2))


def cmd_run(a):
    from .pipeline import run_pipeline
    cfg = _cfg(a)
    rc, s = run_pipeline(cfg, a.workdir, _scenario(a.scenario), a.source or cfg.data.source,
                         allow_partial=True if a.allow_partial else None, resume=a.resume,
                         retry_quarantined=a.retry_quarantined)
    cov, run = s["coverage"], s["run"]
    print(f"coverage {cov['event_fraction']:.1%} ({cov['chunks_fully_processed']}/{cov['chunks_total']} chunks) | "
          f"gate {'PASSED' if s['gate']['passed'] else 'FAILED'} | makespan {run['makespan_s']}s | "
          f"attempts {run['attempts_launched']} (wasted {run['wasted_attempt_seconds']}s) | "
          f"failures {run['failures_by_reason']} | speculative {run['speculative_launched']}/{run['speculative_wins']} | "
          f"quarantined {len(run['quarantined'])}")
    print(f"report: {WorkDir(a.workdir).results / 'report.md'}")
    return rc


def cmd_dag(a):
    from .backends import dagman, mockdag
    from .pipeline import prepare
    cfg = _cfg(a)
    wd = WorkDir(a.workdir)
    man = prepare(cfg, wd, _scenario(a.scenario), a.source or cfg.data.source)
    dag = dagman.generate(wd, cfg, man)
    print(f"DAG written: {dag}\nsubmit with: condor_submit_dag {dag}")
    if a.mock:
        res = mockdag.run(dag)
        print("mock DAGMan:", {k: sum(1 for v in res['status'].values() if v == k) for k in set(res['status'].values())})
        return 0
    return 0


def cmd_job(a):
    from .jobs.wrapper import run_attempt
    return run_attempt(WorkDir(a.workdir), a.task, a.attempt, faults=not a.no_faults)


def cmd_postscript(a):
    from .postscript import postscript
    return postscript(WorkDir(a.workdir), a.task, a.job_exit, a.retry, a.max_retries)


def _load(a):
    wd = WorkDir(a.workdir)
    from .manifest import Manifest
    return wd, Config.from_dict(json.loads(wd.config.read_text())), Manifest.load(wd.manifest)


def cmd_merge(a):
    from .merge import merge_results
    wd, cfg, man = _load(a)
    info = merge_results(wd, cfg, man)
    print(json.dumps({"coverage": info["coverage"]["event_fraction"], "hist_digest": info["hist_digest"]}))
    return 0


def cmd_final(a):
    from .final import finalize
    from .merge import merge_results
    wd, cfg, man = _load(a)
    rc, s = finalize(wd, cfg, merge_results(wd, cfg, man), True if a.allow_partial else None)
    print((wd.results / "report.md").read_text())
    return rc


def cmd_status(a):
    from .final import summarize
    from .state import StateLog, replay
    wd = WorkDir(a.workdir)
    v = replay(StateLog(wd).read())
    counts = {}
    for t in v.values():
        counts[t.status] = counts.get(t.status, 0) + 1
    print(json.dumps({"tasks": counts, "run": summarize(wd)}, indent=2, default=str))


def cmd_chaos(a):
    from .chaos import committed_digests, load_scenario, run_scenario
    cfg = _cfg(a)
    out = Path(a.out); out.mkdir(parents=True, exist_ok=True)
    src = a.source or cfg.data.source
    base_wd = WorkDir(out / "baseline")
    if a.rerun_baseline or not (base_wd.results / "summary.json").exists():
        r = run_scenario(cfg, src, None, out, None, label="baseline")
        (out / "baseline.result.json").write_text(json.dumps(r, indent=1, default=str))
        print(f"baseline: coverage {r['coverage']:.0%} digest {r['hist_digest'][:19]}")
    for name in a.scenarios.split(","):
        c, label = cfg, name
        if "@canary1" in name:
            name = name.split("@")[0]; c = cfg.replace(**{"canary.fraction": 1.0}); label = name + "_canary1"
        r = run_scenario(c, src, load_scenario(name), out, base_wd, label=label)
        (out / f"{label}.result.json").write_text(json.dumps(r, indent=1, default=str))
        print(f"{label}: rc={r['rc']} coverage={r['coverage']:.1%} equals_baseline={r['equals_baseline']} "
              f"mismatched_tasks={len(r['tasks_digest_mismatch'])} failures={r['run']['failures_by_reason']}")
    return 0


def cmd_experiments(a):
    from . import experiments as ex
    cfg = _cfg(a)
    out = Path(a.out)
    src = a.source or cfg.data.source
    seeds = [int(x) for x in a.seeds.split(",")]
    if a.which == "sweep":
        ex.sweep(cfg, src, out, [float(x) for x in a.rates.split(",")], seeds, a.budget)
    elif a.which == "sensitivity":
        ex.sensitivity(cfg, src, out, [float(x) for x in a.floors.split(",")], seeds, budget_s=a.budget)
    elif a.which == "canary":
        ex.canary_curve(cfg, src, out, [float(x) for x in a.fractions.split(",")], seeds, budget_s=a.budget)


def cmd_plots(a):
    from .plots import make_all
    print("\n".join(make_all(a.exp, a.out)))


def cmd_demo(a):
    import tempfile
    from .chaos import load_scenario
    from .data.ingest import ingest_csv
    from .data.synthetic import write_csv
    from .pipeline import run_pipeline
    tmp = Path(tempfile.mkdtemp(prefix="dhp-demo-"))
    write_csv(str(tmp / "d.csv"), 40000)
    ingest_csv(str(tmp / "d.csv"), str(tmp / "source.npz"))
    cfg = Config.load(a.config).replace(**{"data.max_chunks": 8, "canary.fraction": 0.25})
    print("== demo: 8 chunks, fault scenario 'mixed' (crashes, silent corruption, stragglers, zombie writers)")
    rc, s = run_pipeline(cfg, tmp / "run", load_scenario("mixed"), str(tmp / "source.npz"))
    r = s["run"]
    print(f"coverage {s['coverage']['event_fraction']:.0%}; failures {r['failures_by_reason']}; "
          f"validation failures by layer {r['validation_failures_by_layer']}; speculative {r['speculative_launched']}; "
          f"merged digest {s['hist_digest'][:23]}...\nreport: {tmp / 'run' / 'results' / 'report.md'}")
    return rc


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(prog="dhp", description="distributed-hep-pipeline")
    ap.add_argument("--version", action="version", version=__version__)
    sub = ap.add_subparsers(dest="cmd", required=True)

    def common(p, run=True):
        p.add_argument("--config", default="configs/ci.yaml")
        p.add_argument("--set", action="append", metavar="KEY=VAL", help="override config, e.g. exec.slots=2")
        p.add_argument("--source")
        p.add_argument("--scenario")

    p = sub.add_parser("make-data"); p.add_argument("--out", default="data/dimuon_synthetic.csv")
    p.add_argument("--n", type=int, default=100000); p.add_argument("--seed", type=int, default=12345); p.set_defaults(f=cmd_make_data)
    p = sub.add_parser("ingest"); p.add_argument("--csv", required=True); p.add_argument("--out", default="data/source.npz")
    p.add_argument("--print-header", action="store_true"); p.set_defaults(f=cmd_ingest)
    p = sub.add_parser("run"); common(p); p.add_argument("--workdir", required=True); p.add_argument("--backend")
    p.add_argument("--resume", action="store_true"); p.add_argument("--allow-partial", action="store_true")
    p.add_argument("--retry-quarantined", action="store_true"); p.add_argument("--no-speculation", action="store_true"); p.set_defaults(f=cmd_run)
    p = sub.add_parser("dag"); common(p); p.add_argument("--workdir", required=True)
    p.add_argument("--mock", action="store_true", help="execute with the mock DAGMan"); p.set_defaults(f=cmd_dag)
    p = sub.add_parser("job"); p.add_argument("--workdir", required=True); p.add_argument("--task", required=True)
    p.add_argument("--attempt", default="auto"); p.add_argument("--no-faults", action="store_true"); p.set_defaults(f=cmd_job)
    p = sub.add_parser("postscript"); p.add_argument("--workdir", required=True); p.add_argument("--task", required=True)
    p.add_argument("--job-exit", type=int, required=True); p.add_argument("--retry", type=int, default=0)
    p.add_argument("--max-retries", type=int, default=0); p.set_defaults(f=cmd_postscript)
    p = sub.add_parser("merge"); p.add_argument("--workdir", required=True); p.set_defaults(f=cmd_merge)
    p = sub.add_parser("final"); p.add_argument("--workdir", required=True); p.add_argument("--allow-partial", action="store_true"); p.set_defaults(f=cmd_final)
    p = sub.add_parser("status"); p.add_argument("--workdir", required=True); p.set_defaults(f=cmd_status)
    p = sub.add_parser("chaos"); common(p); p.add_argument("--out", default="results/chaos")
    p.add_argument("--scenarios", default="crashes,silent_corruption,stragglers,mixed,permanent_input,late_writer,adversarial")
    p.add_argument("--rerun-baseline", action="store_true"); p.set_defaults(f=cmd_chaos)
    p = sub.add_parser("experiments"); common(p); p.add_argument("--which", required=True, choices=["sweep", "sensitivity", "canary"])
    p.add_argument("--out", default="results/experiments"); p.add_argument("--seeds", default="1,2,3")
    p.add_argument("--rates", default="0,0.05,0.1,0.2"); p.add_argument("--floors", default="1.2,1.5,2,3,5,8")
    p.add_argument("--fractions", default="0,0.1,0.25,0.5,1.0"); p.add_argument("--budget", type=float, default=240)
    p.set_defaults(f=cmd_experiments)
    p = sub.add_parser("plots"); p.add_argument("--exp", default="results/experiments"); p.add_argument("--out", default="results/plots"); p.set_defaults(f=cmd_plots)
    p = sub.add_parser("demo"); p.add_argument("--config", default="configs/ci.yaml"); p.set_defaults(f=cmd_demo)
    a = ap.parse_args(argv)
    return int(a.f(a) or 0)


if __name__ == "__main__":
    sys.exit(main())
