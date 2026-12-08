# Failure model

What can go wrong, how it is detected, what the pipeline does, and where the evidence is. "Evidence" means a test in
`tests/` or a run in `results/`; nothing here was exercised on a real cluster.

| Failure | Detection | Response | Evidence |
|---|---|---|---|
| Crash, SIGKILL, eviction | non-zero / signal exit | retry with exponential backoff, up to `exec.max_attempts` | `test_crashes_and_transient_exits_recover`, scenario `crashes` |
| Hung job | engine wall-clock timeout (`exec.attempt_timeout_s`) | kill, count as failure, retry | engine code; **no dedicated test** |
| Permanently bad input | exit 20 after a re-read (digest ≠ manifest) | quarantine immediately, no retry; dependents skipped, not launched | `test_permanent_bad_input_is_quarantined...` |
| Upstream missing | exit 21 / engine pre-check | quarantine dependents without launching | same test |
| Retries exhausted | failure count ≥ `max_attempts` | quarantine with reason `retries_exhausted:<cause>` | `test_retries_exhausted_quarantines` |
| Truncated / zero-length / bit-flipped output | zip CRC, readable, size, sha256 vs sidecar | reject attempt, retry | `TestValidatorLayers`, scenario `silent_corruption` |
| Wrong sidecar | sha256 and content digest recomputed | reject, retry | `test_sidecar_checksum_lie...` |
| Silent event loss (exit 0) | `events_in` vs manifest / upstream commit; row counts | reject, retry | `test_dropped_rows...`, `test_events_in_disagrees...` |
| NaN/Inf, out-of-range, histogram ≠ columns | values layer (histograms are *recomputed* from columns) | reject, retry | `test_nan_values`, `test_histogram_inconsistent...` |
| Output from the wrong events / wrong upstream | key-subset check, upstream digests, apply passthrough check | reject, retry | `test_foreign_keys_are_provenance` |
| Straggler | normalized runtime > max(median + k·1.4826·MAD, floor·median, min_abs) once enough siblings finished | speculative duplicate; first valid commit wins; loser killed | `test_speculation_beats_a_straggler`, `results/plots/` |
| Straggler in a stage with no siblings (`train`) | opt-in absolute `straggler.singleton_timeout_s` | same as above | `test_single_task_stage_needs_the_absolute_timeout` |
| Two attempts finish together | `rename()` of a temp dir onto `committed/<task>`; fails if it exists | exactly one winner (6 processes racing in a test) | `test_commit_is_exclusive_across_processes` |
| Zombie writes after commit | commit *copies* bytes to new inodes | committed bytes unchanged | `test_zombie_holding_fd...`, scenario `late_writer` (25 post-finish writes landed, 0 committed bytes changed) |
| Committed file altered later | sha256 re-verified at use (downstream jobs), at merge, and on resume | invalidate, re-run | `test_tampering_after_commit...` |
| Orchestrator crash | state log is append-only; replay + filesystem reconcile | resume without redoing committed work; orphan jobs reaped | `test_orchestrator_sigkill_then_resume...` (kills at 1.2 s and 3.5 s with tasks in flight) |
| Partial completion | coverage accounting | merge validated chunks only; gate refuses unless coverage ≥ `coverage.min_coverage` or partial allowed | `permanent_input` scenario, exit code 2 |
| Reproducible-but-wrong output (small consistent error) | **not detectable by single-run validation**; canary re-execution on a sample | mismatch → third run → replace committed if two runs agree | `test_canary_catches_a_drift...`, `results/plots/canary_tradeoff.png` |
| Systematic bug (every attempt wrong the same way) | **not detectable** (canaries agree with themselves) | none | `test_canary_cannot_see_a_systematic_error` |

## Exit-code contract

`0` ok · `10` transient · `20` permanent bad input · `21` upstream missing · `30` self-detected inconsistency ·
anything else (including death by signal) = unknown crash, retried.

## Known gaps

- A silent error that is small, internally consistent, and happens only on some attempts is caught only if a canary
  samples that task. In the experiment (16 chunks, ~6 corrupted skim chunks per run) canary fractions of 0.1, 0.25 and 0.5
  left 3–6, 2–5 and 1–4 corrupted chunks in the final output; only fraction 1.0 gave a correct result in all 3 seeds,
  at ≈ 70 s of wasted attempt time (the run's useful attempt time is ≈ 55 s; with no canaries the waste in this experiment was 0).
- Canaries do not cover `train`.
- A worker that is slow but alive on a *single-task* stage is protected only if `singleton_timeout_s` was set.
- The hung-job timeout has no dedicated test.
- DAGMan mode has no speculation or canaries, and its rescue-DAG interaction with our state log is untested.

## Mistakes made while building the tests (kept because they change how to read the results)

1. **The first "silent drift" fault was caught by accident.** It scaled the mass column, which pushed events sitting on
   the clipped 110 GeV edge out of range. Rewritten to scale an unbounded column (`pt1`).
2. **The second was caught by accident too.** The apply-stage version pushed classifier scores above 1. The score
   saturates for ~25 % of events because the linear model extrapolates beyond its training domain. It now scales scores
   *down*.
3. **A cost-model sanity check demanded convergence**, which spuriously failed at low iteration counts. Now only checks
   finiteness.
4. **Layer attribution in the first detection matrix was wrong** when several faults hit one attempt; it now uses
   single-fault attempts only.
5. **A sweep showed 12 s jumps that depended on the seed**; the cause was a straggler landing on `train`, which led to the
   singleton timeout. Results from before the fix are kept in `results/experiments/*_before_*.jsonl`.
6. **A "wrong tasks" metric counted cascade**: one bad skim chunk changes the model, so every apply task differs. The plot
   now counts corrupted skim chunks and whether the final result is correct.
