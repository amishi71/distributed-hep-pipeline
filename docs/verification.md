# Verification register

What is verified by execution in this repository, and what is **not** and must be checked before it is cited.

## Verified by running (Python 3.12 on Linux; also 3.14 on macOS arm64)

Pipeline logic, validators, atomic commit, resume, speculation, canaries, fault injection, the Slurm/HTCondor adapters
*against fake command runners*, DAG generation, and DAG-mode scripts *against a mock DAGMan*.

## Checked against official documentation (read, not executed), 2026-12-08

Nothing below has been *run*; these are claims in my code that match what the documentation says.

| Claim in the code | Source |
|---|---|
| DAG commands `JOB`, `SCRIPT POST <node> <exe> [args]`, `RETRY`, `CATEGORY <node> <cat>`, `MAXJOBS <cat> <n>`, `PARENT/CHILD`, `NODE_STATUS_FILE <file> [minUpdate] [ALWAYS-UPDATE]`, `JOBSTATE_LOG <file>` exist with that syntax | HTCondor manual, *DAGMan Quick Reference* (readthedocs 23.x / 24.0 / lts) |
| `RETRY N` means N retries (N+1 tries); `$RETRY` is 0 on the first try; `$MAX_RETRIES` is N; both usable as POST-script arguments | *Node Success/Failure* page (readthedocs 23.0) |
| A POST script's exit status decides node success, **even when the job failed** (this is what makes quarantine-without-killing-the-DAG work) | DAGMan manual, scripts section |
| `$RETURN` for a job killed by signal N is **-N** (range -1…-32); -1001 = submit failure, -1002 = externally removed | HTCondor wiki *MagicNumbers*; DAGMan manual. Our `postscript` parses these (test added) and retries them |
| Only one `FINAL` node is allowed and **its** success/failure decides the DAG's status (so our coverage gate failing the FINAL node fails the DAG, intentionally) | *Advanced DAGMan Functionality* page (readthedocs 24.0) |
| `JobStatus`: 1 Idle, 2 Running, 3 Removed, 4 Completed, 5 Held, 6 Transferring Output, 7 Suspended | HTCondor wiki *MagicNumbers*; htcondor-users post quoting `condor_q -help status` |
| `condor_history` has `-json`, `-limit N`, `-constraint expr`; job attributes `ExitCode` and `ExitSignal` exist | `condor_history` man page; HTCondor Week slides |
| HTCondor supports macOS 13+ and current Ubuntu/Debian/EL; a no-admin install and an `htcondor/mini` Docker image exist | "Getting HTCondor" page (readthedocs latest, 25.0) |

## NOT verified: external systems

| Item | Where used | Status |
|---|---|---|
| Exact `FINAL <node> <submitfile>` syntax line | `backends/dagman.py` | the docs excerpt I saw showed the rule (one FINAL node) but not the syntax line; my usage follows the `JOB` form |
| `$RETRY` after a **rescue DAG** | `postscript.py` (quarantine when `retry >= max_retries`) | a htcondor-users thread (Nov 2025, "DAGMAN $RETRY macro appears stuck") reports surprising `$RETRY` behaviour after rescue/recovery, and `DAGMAN_RESET_RETRIES_UPON_RESCUE` exists. **Our retry accounting across a rescue is untested and may be wrong** |
| Rescue-DAG behaviour with our state log | – | not exercised |
| `condor_q -json -constraint ... -attributes ...` | `backends/condor.py` | not seen in docs; `condor_history` documents `-attributes` only "when the -long option is used", so `-json -attributes` may not filter (harmless) or may error |
| `condor_submit` output line "submitted to cluster N." parsed by regex | `backends/condor.py` | from memory |
| Submit-file `arguments` / `environment` quoting; `on_exit_hold = false` | `backends/condor.py`, `dagman.py` | from memory |
| `ExitBySignal` attribute name | `backends/condor.py` | `ExitSignal` seen in docs, `ExitBySignal` not |
| `/usr/bin/env PYTHONPATH=… python …` as a `SCRIPT POST` executable | `dagman.py` | assumed to work |
| HTCondor on **Apple silicon** (arm64 macOS build, arm64 `htcondor/mini`) | – | unknown: the docs' macOS example tarball is x86_64; check `file $(which condor_master)` |
| Hold handling (we `condor_rm` held jobs and treat them as failed attempts) | `backends/condor.py` | policy, untested on a real pool |
| Slurm: `sbatch --parsable`, `#SBATCH` flags, `sacct -X -n -P -o State,ExitCode`, state names, `scancel` | `backends/slurm.py` | from memory, fake-runner tests only; **not checked against docs** |
| Slurm job arrays, dependency flags | – | not implemented (jobs are submitted individually) |
| uproot read/write | `io/rootio.py` | **scaffold, never executed**; round-trip test skips without uproot |
| TMVA via PyROOT | `jobs/classifier_tmva.py` | **scaffold, never executed**; TMVA's API varies between ROOT versions |
| Real CMS record 700 CSV header | `data/ingest.py` | unverified; ingest fails loudly instead of guessing |
| WLCG / CMS computing-model specifics | – | deliberately not claimed. Say "inspired by batch processing at WLCG sites" at most |
| Container images for HTCondor/Slurm | `containers/` | not provided; see `containers/README.md` |
| `showcase` profile (120 chunks, 16 slots) | `configs/showcase.yaml` | **never run**; engine polling cost at that scale unmeasured |

`scripts/condor_probe.py` automates the first-contact checks against a real pool (see `docs/htcondor-smoke-test.md`).
Its own logic is tested against a simulated pool that encodes the assumptions above, so those tests cannot validate them.

## Verified on other platforms

The full suite (64 tests at the time) also passed on macOS arm64 / Python 3.14, run by the repository owner, and the
`dhp demo` merged digest matched the Linux/3.12 run.

## What the measurements do and do not show

- Timings come from a **single-core host** with job duration emulated by `sleep`. They characterise the orchestration
  logic, not cluster performance, and the absolute makespans include CPU contention among concurrent jobs.
- The fault-rate sweep has 3 seeds per cell; the standard deviations are large (see the plots).
- The chaos scenarios use one seed each.
- The fault set is mine, and so are the detectors; the suite checks regressions in the failure handling and is not
  evidence about failure modes I did not think of.
