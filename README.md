# distributed-hep-pipeline

![ci](https://github.com/amishi71/distributed-hep-pipeline/actions/workflows/ci.yml/badge.svg)

A fault-tolerant batch analysis pipeline for dimuon events: skim → train classifier → apply → merge → report, run as many
independent jobs through a local, Slurm or HTCondor backend. **The point of the project is what happens when jobs fail**,
including the failures that exit 0.

> **Scope, stated plainly.** This is *inspired by* the batch-processing model used at WLCG sites. It is not a WLCG
> reimplementation: no grid certificates, pilots, XRootD, storage elements or CRAB/WMAgent-style layers; it assumes a shared
> filesystem. The data is **synthetic** (a generator with a resonance structure), the Slurm/HTCondor/DAGMan paths have **never
> run against a real scheduler**, and all timings come from a single host. See [docs/verification.md](docs/verification.md)
> for the full register of what is and isn't verified.

## Quickstart (no scheduler needed)

```bash
pip install numpy pyyaml matplotlib        # matplotlib only for plots; tested on Python 3.12
python -m dhp demo                         # 8 chunks, a mixed fault scenario, prints a summary
python -m unittest discover -s tests -t .  # 68 tests, ~2 min (1 skipped without uproot)
```

Full run on the CI profile (16 chunks) with faults injected:

```bash
make data                                   # synthetic 100k-event CSV -> data/source.npz
python -m dhp run --config configs/ci.yaml --source data/source.npz \
    --workdir runs/demo --scenario mixed
cat runs/demo/results/report.md
python -m dhp run --workdir runs/demo --resume   # idempotent resume
```

## What it adds on top of a plain job runner

| Capability | Mechanism |
|---|---|
| Retry transient failures | exit-code taxonomy, exponential backoff |
| Don't retry hopeless inputs | permanent codes quarantine at once; dependents skipped, DAG keeps going |
| Catch **silent** corruption | layered validators: file, checksum, event conservation, values (histograms recomputed from columns), provenance |
| Exactly one winner per task | commit = copy + `rename()` of a temp dir; zombie writers can't touch committed bytes |
| Straggler mitigation | robust threshold (median + k·MAD, floor) → speculative duplicate, first valid result wins |
| Catch reproducible-but-wrong output | canary re-execution of a sample, 3rd-run tiebreak, replace committed output |
| Crash-safe orchestration | append-only event log; replay + filesystem reconcile; orphans reaped |
| Honest partial results | coverage accounting; final gate exits 2 below `coverage.min_coverage` unless partial is allowed |
| Reproducible chaos | seeded fault injector inside the job wrapper; ground truth logged separately from validators |

HTCondor DAGMan already provides retries and rescue DAGs; this repo does not claim those.
See [docs/dagman-vs-us.md](docs/dagman-vs-us.md).

## Architecture

```
PREP → SKIM[1..N] → TRAIN → APPLY[1..N] → MERGE → FINAL (coverage gate + report)
        │             │         │
        └─ every task runs through dhp.jobs.wrapper (fault injection → compute → out file → sidecar LAST)
                 attempts/<task>/aNNN/  ──validate──▶  commit ──▶ committed/<task>/   (+ state/events.jsonl)
```

Backends implement `submit / poll / cancel`: local subprocess (tested), Slurm and HTCondor (tested against fake command
runners only). A DAGMan path (`dhp dag`) generates a DAG whose POST scripts do validation, commit and quarantine.
Details: [docs/architecture.md](docs/architecture.md).

## Results (synthetic data, single host, CI/experiment profiles)

All numbers below are produced by code in this repo; raw rows are in `results/`.

**Chaos suite** ([docs/detection-matrix.md](docs/detection-matrix.md)), 8 runs against a fault-free baseline: 6 end with
merged histograms **identical** to the baseline (`crashes`, `silent_corruption`, `stragglers`, `mixed`, `late_writer`, and
`adversarial` with canaries on every task). `permanent_input` differs by design: two unreadable chunks are quarantined,
coverage is 87.5 %, the run exits 2, and the surviving skim outputs match the baseline. `adversarial` with default canary
sampling **exits 0 with a wrong result** (see below).

**Speculation vs stragglers** (mean ± sd over 3 seeds; kills, NaN-fills and 12 s stragglers at the given per-attempt rate):

| fault rate | makespan, no speculation | makespan, speculation | wasted attempt-s, no spec → spec |
|---|---|---|---|
| 0 | 8.8 ± 0.1 s | 8.7 ± 0.1 s | 0 → 0 |
| 0.05 | 27.8 ± 6.1 | 14.0 ± 2.7 | 0.8 → 13.3 |
| 0.10 | 27.5 ± 11.9 | 16.3 ± 4.1 | 8.2 → 25.7 |
| 0.20 | 37.7 ± 7.5 | 21.2 ± 5.0 | 28.3 → 43.2 |

Speculation lowers makespan and raises wasted time (the killed straggler's time is waste). Variance is large; n = 3.

![makespan](results/plots/makespan_vs_fault_rate.png)

**Silent drift vs canary sampling** (a 0.2 % scale error that every structural check accepts; 3 seeds):

| canary fraction | corrupted skim chunks left in final output | final result correct | wasted attempt-s |
|---|---|---|---|
| 0 | 5–6 | 0/3 | 0 |
| 0.1 | 3–6 | 0/3 | 5–9 |
| 0.25 | 2–5 | 0/3 | 12–18 |
| 0.5 | 1–4 | 0/3 | 33–42 |
| 1.0 | 0 | 3/3 | 69–73 |

![canary](results/plots/canary_tradeoff.png)

The honest reading: single-run validation cannot see this class of error; sampling reduces but does not remove it; only
full re-execution fixed it here, at the price of ≈ 70 s of wasted attempt time against ≈ 55 s of useful attempt time for the run itself. A bug that corrupts *every* attempt identically is
invisible even to canaries (there is a test saying so).

**Straggler threshold** ([plot](results/plots/straggler_threshold_sensitivity.png)): raising the threshold floor from 1.2× to
8× the median runtime raised makespan from ≈ 15 s to ≈ 33 s; no false-positive speculation was observed in that range on this
workload (every speculative launch corresponded to a real straggler).

## Known weaknesses

- Synthetic data; replicas for scale-up are identical events. Real record-700 CSV header **unverified**.
- Slurm / HTCondor / DAGMan code never ran against the real thing; DAG mode was run only through a mock DAGMan I wrote.
  The DAG directives and macros were checked against the official docs (see docs/verification.md); the plan for running on a
  real pool is docs/htcondor-smoke-test.md.
- ROOT (uproot) and TMVA adapters are **unexecuted scaffolds**; the default classifier is a numpy logistic regression whose
  scores saturate for ~25 % of events. TMVA is not part of the tested pipeline.
- Largest run: 24 chunks. The 120-chunk `showcase` profile has never been run.
- The faults are mine and so are the detectors: a regression suite, not evidence about unknown failure modes.
- Full list: [docs/limitations.md](docs/limitations.md). Mistakes found along the way: [docs/failure-model.md](docs/failure-model.md).

## Repository layout

```
dhp/                 package
  cli.py pipeline.py engine.py manifest.py tasks.py state.py commit.py merge.py final.py postscript.py
  jobs/              wrapper (entry point), stages (skim/train/apply), classifier(+tmva scaffold), costmodel, upstream
  validate/          layered output validation (never imports dhp.faults; a test enforces it)
  faults/            injector + scenarios/*.yaml
  monitor/           straggler detector
  backends/          local, slurm, condor, dagman (+ mockdag)
  io/                npz (tested) and root/uproot (scaffold)
  data/              synthetic generator, CSV ingest
  chaos.py experiments.py plots.py
configs/             ci / experiment / showcase profiles
tests/               68 tests (unittest; also runnable by pytest)
results/             chaos result JSONs, experiment rows (JSONL), plots
docs/                architecture, failure model, DAGMan comparison, dataset, verification, limitations, detection matrix
scripts/build_matrix.py  scripts/condor_probe.py (probe a real HTCondor pool)
LICENSE (MIT)
```

## Common commands

```bash
python -m dhp chaos --config configs/ci.yaml --source data/source.npz --out .work/chaos    # whole suite
python -m dhp experiments --config configs/experiment.yaml --source data/source.npz \
    --which sweep --set data.max_chunks=16 --set exec.slots=8                               # resumable
python -m dhp plots
python -m dhp dag --config configs/ci.yaml --source data/source.npz --workdir runs/dag --mock   # DAGMan path, mock executor
python -m dhp run ... --backend slurm        # needs sbatch/sacct on PATH; never run against real Slurm
python -m dhp ingest --csv real.csv --print-header   # inspect a real CMS CSV before ingesting
```

Config overrides: `--set exec.slots=2 --set canary.fraction=1.0`. Unknown keys are errors, not silently ignored.

## Adding things

- **A fault:** add a kind to `REGISTRY` in `dhp/faults/injector.py` (hook, whether it corrupts output, expected detection
  layer) and implement it at that hook; reference it from a scenario YAML.
- **A validation check:** add it to `dhp/validate/checks.py` under a layer; add a test in
  `tests/test_validate_commit.py` that builds a bad attempt and asserts the layer.
- **A backend:** subclass `dhp.backends.base.Backend`; test against a fake command runner like `tests/test_backends.py`.
