# Architecture

## Stages

| Stage | Parallelism | Output |
|---|---|---|
| PREP | 1 (orchestrator) | `manifest.json`, one `inputs/cNNNN.npz` per chunk, frozen `config.json` / `scenario.json`, task specs |
| SKIM | N | selected events + mass histograms |
| TRAIN | 1 | classifier weights + metrics (reads all committed skim outputs; replaces the separate SAMPLE_MERGE step of the original plan) |
| APPLY | N | scored events + score histogram |
| MERGE | 1 | merged histograms, merged scored events, coverage report; re-verifies every committed file |
| FINAL | 1 | coverage gate, `summary.json`, `report.md` |

## Directory layout of a run

```
<workdir>/
  config.json scenario.json manifest.json tasks/ inputs/
  attempts/<task>/aNNN/{out.npz, sidecar.json, injected.json}   # written by jobs; injected.json = fault ground truth
  committed/<task>/{out.npz, sidecar.json, commit.json}          # read-only, exactly one per task
  quarantine/                                                    # outputs moved aside after a canary replacement
  state/events.jsonl                                             # append-only, flock'd; the source of truth
  logs/  results/{merged_hists.json, merged_scored.npz, coverage.json, summary.json, report.md}
```

## Contracts

**Job wrapper** (`dhp.jobs.wrapper`): reads the frozen config/manifest/task, runs the stage, writes `out.<ext>` into its
own attempt directory, then writes `sidecar.json` **last** (a sidecar means "this attempt finished"). Exit codes:
0 ok · 10 transient · 20 permanent input · 21 upstream missing · 30 inconsistent · other = crash.

**Sidecar** (`schema_version 1`): `task_id, chunk_id, stage, attempt, output_file, output_checksum` (sha256 of the file),
`content_digest` (sha256 over array names/dtypes/shapes/bytes, independent of container metadata),
`events_in, events_out, events_rejected, rows, runtime_s, host, pid, software`, plus stage extras (`input_digest`,
`skim_content_digest`, `weights_digest`, `train_inputs`, `metrics`).

**Commit record** (`commit.json`): `task_id, attempt, kind, output_file, file_sha256, content_digest, events_*, committed_at`.

## Validation layers (`dhp/validate/checks.py`)

`exit → file → checksum → conservation → values → provenance`, plus `canary` (re-execution, in the engine). All failing
layers are recorded; the first is credited in the detection matrix. Histograms are *recomputed from the stored columns* and
compared with the stored ones.

## Engine (`dhp/engine.py`)

Single-threaded polling loop per stage: poll running attempts → classify exits → validate → commit → schedule retries
(backoff) → detect stragglers and launch speculative duplicates (capped per task and as a fraction of slots) → launch ready
tasks. After SKIM and APPLY, canary tasks are re-executed; a mismatch triggers a third run, and if two independent runs agree
against the committed output, the committed output is moved to `quarantine/` and replaced.

State is only ever *appended*; `replay()` rebuilds task status. On start the engine reaps orphaned attempts, re-verifies
committed files, and reconciles a commit that reached disk but not the log.

## Determinism

Job output is a pure function of the chunk (no RNG; sleep/CPU cost does not influence results). Merge order is sorted task
id. In this environment three baseline runs gave identical merged-histogram digests. Equality is defined on array contents
(`content_digest`), not file bytes.
