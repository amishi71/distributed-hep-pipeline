# What HTCondor DAGMan gives us vs what this project adds

Read this before judging the project. Retries and rescue DAGs are DAGMan features, not something this repo invented.

| Concern | DAGMan (as I understand it; see `verification.md`) | This repo |
|---|---|---|
| Dependencies, throttling | `PARENT/CHILD`, `MAXJOBS` per category | generated into the DAG; the polling engine has its own slot limit |
| Retry | `RETRY node N` | DAG mode: uses it. Polling engine: own retry with backoff |
| Which failures retry | node exit status (POST script can override) | exit-code taxonomy: permanent codes quarantine instead of retrying |
| Failed node blocks descendants | yes: descendants do not run | **quarantine policy**: the POST script exits 0 for a quarantined task, so independent chunks keep going and the DAG finishes with partial results |
| Resume after crash | rescue DAG | polling engine: replay of the event log + filesystem reconcile. DAG mode: DAGMan's rescue DAG (**not exercised here**) |
| Output validation | none (a job that exits 0 is a success) | layered validators in the POST script |
| Atomic, exclusive commit | none | `committed/<task>` by directory rename; copy-on-commit |
| Straggler mitigation | none native | speculative duplicate with first-valid-wins (**polling engine only**) |
| Silent-error sampling | none | canary re-execution (**polling engine only**) |
| Coverage accounting / refusal gate | none | merge reports coverage; FINAL exits 2 below threshold |
| Fault injection | none | seeded injector inside the job wrapper |

## Two execution paths

1. **Polling engine (`dhp run`)**: one Python process drives any backend (local, Slurm, HTCondor via `condor_submit`).
   Everything in the right-hand column is available.
2. **DAGMan (`dhp dag`)**: generates `pipeline.dag`, submit files and POST scripts. Retries and throttling are DAGMan's;
   validation, commit and quarantine are ours. No speculation, no canaries.

## Caveat on DAG-mode evidence

DAG mode was executed only through `dhp/backends/mockdag.py`, a small DAGMan stand-in I wrote from my understanding of
the semantics. Passing tests show that *our scripts are consistent with that understanding*; they are not evidence about
what real DAGMan does.
