# Running the pipeline on a real HTCondor pool

Goal: turn "tested against fakes" into "ran on HTCondor", and record what had to change. Budget 3–8 hours; the first
contact with a real pool nearly always finds something. **Nothing here has been run by the author.**

## 0. Get a pool

Source: HTCondor's "Getting HTCondor" page (https://htcondor.readthedocs.io/en/latest/getting-htcondor/), read 2026-12-08.
Install steps change between versions, so follow the *current* page, not this summary. What it said:

- Supported platforms include several Linux distributions (Enterprise Linux 8/9/10, Debian 12/13, Ubuntu 22.04/24.04, ...)
  and "macOS 13 and later".
- A Docker image `htcondor/mini` is described as equivalent to the quick-start installation; start it as the docs'
  "docker images" page says, then continue with the Users' Quick Start Guide.
- A **no-administrator** install on Linux or macOS exists. The docs' "Linux or macOS (as user)" page gives, in this order:
  download with `curl -fsSL https://get.htcondor.org | /bin/bash -s -- --download` (read the script before piping it to a
  shell), then `cd condor && ./bin/make-personal-from-tarball`, then `. ~/condor/condor.sh` (every new shell), then
  `condor_master` if the machine has rebooted. If you download a tarball with a browser on macOS it is quarantined; the docs
  show `xattr -d com.apple.quarantine <file>`.

**Apple silicon is the open question.** The docs' macOS (admin) page uses an example tarball named
`condor-…-x86_64_macOS13-stripped.tar.gz`. I could not confirm that an arm64 build exists. After installing, run
`file "$(which condor_master)"`: if it says x86_64 it is running under Rosetta, which may or may not be fine. I also don't know
whether `htcondor/mini` ships an arm64 image. If neither works smoothly, use a Linux machine or VM (Ubuntu 22.04/24.04 is on
the supported list) and the Linux instructions.

Whichever route you take, this project needs: the repo directory visible at the **same path** to the HTCondor daemons (a
bind mount if you use a container), and the Python the jobs run (`sys.executable`, i.e. your venv's python) able to import
`numpy`, `yaml` and `dhp`. Confirm the basics before touching the repo:

```bash
condor_version && condor_status        # at least one slot listed
printf 'executable=/bin/echo\narguments=hi\noutput=hi.out\nlog=hi.log\nqueue\n' > hi.sub
condor_submit hi.sub && condor_q && sleep 10 && cat hi.out
```

## 1. Probe the adapter's assumptions (10 minutes)

```bash
python scripts/condor_probe.py --timeout 180
```

It submits five tiny jobs (ok, exit 7, SIGKILL, long sleep then `condor_rm`, submitted on hold), polls them through
`CondorBackend`, and prints PASS/FAIL per job. It writes `condor_probe_report.json` with the raw `condor_history` ads, so
you can see the real attribute names. Fix `dhp/backends/condor.py` until all five pass; what is most likely to need
changing: the `condor_q -json -attributes` call, the "submitted to cluster" regex, the quoting in `submit_text`.

## 2. Polling engine on HTCondor (30 minutes)

```bash
python -m dhp run --backend condor --config configs/ci.yaml --source data/source.npz \
    --workdir runs/condor-clean
python -m dhp run --backend condor --config configs/ci.yaml --source data/source.npz \
    --workdir runs/condor-mixed --scenario mixed
python -c "import json;print(json.load(open('results/chaos/baseline.result.json'))['hist_digest'])"   # expected digest
```

Success criteria: coverage 100 %, and the merged digest in `runs/condor-*/results/summary.json` equals the printed one
(same data, same code, so the numbers must not depend on the scheduler). Then try `--scenario permanent_input` (expect
exit 2 and 87.5 % coverage) and a hung job (`--set exec.attempt_timeout_s=5` with a straggler scenario).

## 3. DAGMan path (1–3 hours)

```bash
python -m dhp dag --config configs/ci.yaml --source data/source.npz --workdir runs/dag-clean   # no --mock
condor_submit_dag runs/dag-clean/dag/pipeline.dag
condor_q -dag                                    # watch; also: tail -f runs/dag-clean/dag/pipeline.dag.dagman.out
python -m dhp final --workdir runs/dag-clean     # after the DAG ends; compare the digest as above
```

Things to check against the real DAGMan (see `docs/verification.md`):

1. `FINAL` syntax is accepted and the FINAL node runs even when other nodes quarantined.
2. The POST script receives `$RETURN`, `$RETRY`, `$MAX_RETRIES` as expected; read `pipeline.dag.dagman.out`.
3. A quarantined node (POST exits 0 although the job failed) lets the DAG finish.
4. `MAXJOBS compute N` actually throttles.
5. **Rescue behaviour:** `condor_rm` the DAGMan job mid-run, resubmit with `condor_submit_dag`, and check whether it resumes
   from the rescue DAG, whether `$RETRY` restarts from 0 (see the `$RETRY` caveat in verification.md), and whether the
   state log in `state/events.jsonl` stays consistent. This is the most likely place to find a real bug.

Repeat with `--scenario silent_corruption` and `--scenario crashes`.

## 4. Record the result

For every deviation you fixed, add a row to `docs/verification.md` (what was assumed, what was true, what changed), move
the item from "NOT verified" to a new "Verified by running on HTCondor <version>" section, and only then change the
README wording from "never run against a real scheduler". Keep the `condor_probe_report.json` for the repo.
