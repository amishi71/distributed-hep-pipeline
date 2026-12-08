# Verification register

What is verified by execution in this repository, and what is **not** and must be checked before it is cited.

## Verified by running (64 tests, Python 3.12, one Linux host)

Pipeline logic, validators, atomic commit, resume, speculation, canaries, fault injection, the Slurm/HTCondor adapters
*against fake command runners*, DAG generation, and DAG-mode scripts *against a mock DAGMan*.

## NOT verified: external systems

| Item | Where used | Status |
|---|---|---|
| DAGMan directives: `JOB`, `VARS`, `SCRIPT POST`, `RETRY`, `CATEGORY`, `MAXJOBS`, `PARENT/CHILD`, `FINAL`, `NODE_STATUS_FILE`, `JOBSTATE_LOG` | `backends/dagman.py` | written from memory, never run through `condor_submit_dag` |
| POST-script macros `$RETURN`, `$RETRY`, `$MAX_RETRIES`; POST exit status overriding node status; meaning of `RETRY N` (N+1 tries) | `postscript.py`, `dagman.py` | assumed; `$MAX_RETRIES` is not used (the number is baked into the DAG) |
| Rescue-DAG behaviour with our state log | – | not exercised |
| `condor_submit` fields; `condor_q/condor_history -json -attributes`; `JobStatus` codes 1–7; `ExitCode`, `ExitBySignal`, `ExitSignal`, `HoldReason` | `backends/condor.py` | from memory, fake-runner tests only |
| `sbatch --parsable`, `#SBATCH` flags, `sacct -X -n -P -o State,ExitCode`, state names, `scancel` | `backends/slurm.py` | from memory, fake-runner tests only |
| Slurm job arrays, dependency flags | – | not implemented (jobs are submitted individually) |
| uproot read/write | `io/rootio.py` | **scaffold, never executed**; round-trip test skips without uproot |
| TMVA via PyROOT | `jobs/classifier_tmva.py` | **scaffold, never executed**; TMVA's API varies between ROOT versions |
| Real CMS record 700 CSV header | `data/ingest.py` | unverified; ingest fails loudly instead of guessing |
| `hadd` determinism | – | not used: merge is done in Python in sorted task order |
| WLCG / CMS computing-model specifics | – | deliberately not claimed. Say "inspired by batch processing at WLCG sites" at most |
| Container images for HTCondor/Slurm | `containers/` | not provided; see `containers/README.md` |
| Python versions other than 3.12; CI workflow | `.github/workflows/ci.yml` | untested |
| `showcase` profile (120 chunks, 16 slots) | `configs/showcase.yaml` | **never run**; engine polling cost at that scale unmeasured |

## What the measurements do and do not show

- Timings come from a **single-core host** with job duration emulated by `sleep`. They characterise the orchestration
  logic, not cluster performance, and the absolute makespans include CPU contention among concurrent jobs.
- The fault-rate sweep has 3 seeds per cell; the standard deviations are large (see the plots).
- The chaos scenarios use one seed each.
- The fault set is mine, and so are the detectors; the suite checks regressions in the failure handling and is not
  evidence about failure modes I did not think of.
