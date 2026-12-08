"""Orchestration engine (polling): retries, quarantine, straggler speculation,
canary re-execution, atomic commit, resume-by-replay.

Works with any Backend (local subprocess, Slurm, HTCondor). On HTCondor the
native DAGMan path (dhp.backends.dagman) is an alternative that delegates
retries to DAGMan; this engine is what adds speculation and canaries.
"""
from __future__ import annotations

import math
import statistics
import sys
import time
from dataclasses import dataclass, field
from typing import Callable

from . import exitcodes as ec
from .backends.base import Backend, JobSpec
from .commit import commit_attempt, uncommit, verify_committed
from .config import Config
from .manifest import Manifest
from .monitor import straggler as strag
from .paths import WorkDir, alloc_attempt
from .state import StateLog, replay
from .tasks import STAGES, TaskSpec, build_tasks
from .util import read_json, repo_root, unit_hash
from .validate.checks import validate_attempt


@dataclass
class AttemptRT:
    task_id: str
    attempt: int
    kind: str                 # primary | retry | speculative | canary | tiebreak
    handle: str
    start: float


@dataclass
class TaskRT:
    spec: TaskSpec
    failures: int = 0
    not_before: float = 0.0
    done: bool = False
    spec_count: int = 0
    launched: bool = False
    running: dict = field(default_factory=dict)       # attempt -> AttemptRT


class Engine:
    def __init__(self, wd: WorkDir, cfg: Config, backend: Backend, man: Manifest,
                 log: Callable[[str], None] | None = None, retry_quarantined: bool = False):
        self.wd, self.cfg, self.backend, self.man = wd, cfg, backend, man
        self.state = StateLog(wd)
        self.log = log or (lambda s: None)
        self.retry_quarantined = retry_quarantined
        self.tasks = build_tasks(man)
        self.rt: dict[str, TaskRT] = {}
        self.completed_norm: dict[str, list[float]] = {s: [] for s in STAGES}
        self._env = {"PYTHONPATH": str(repo_root()), "PYTHONHASHSEED": "0"}

    # ------------------------------------------------------------------ run
    def run(self) -> None:
        events = self.state.read()
        resumed = any(e["type"] == "run_start" for e in events)
        self.state.append("run_resume" if resumed else "run_start", config=self.cfg.name,
                          backend=self.backend.name, n_chunks=len(self.man.chunks))
        self._recover(events)
        for stage in STAGES:
            self._run_stage(stage)
            if stage in ("skim", "apply") and self.cfg.canary.enabled:
                self._canaries(stage)
        self.state.append("run_end")

    # ------------------------------------------------------------- recovery
    def _recover(self, events: list[dict]) -> None:
        """Reconcile the log with the filesystem after a crash/restart."""
        # attempts that were launched but never reported an end: orphans
        ended = {(e["task_id"], e["attempt"]) for e in events if e["type"] == "attempt_end"}
        for e in events:
            if e["type"] == "launch" and (e["task_id"], e["attempt"]) not in ended:
                self.backend.reap_orphan(e.get("handle", ""), e["task_id"])
                self.state.append("attempt_end", task_id=e["task_id"], attempt=e["attempt"],
                                  exit_code=None, cls="abandoned", duration_s=0.0, kind=e.get("kind"))
                ended.add((e["task_id"], e["attempt"]))
        view = replay(self.state.read())
        for specs in self.tasks.values():
            for s in specs:
                v = view.get(s.task_id)
                st = v.status if v else "pending"
                if st == "committed" and not verify_committed(self.wd, s.task_id):
                    self.state.append("commit_invalidated", task_id=s.task_id, reason="resume_verify_failed")
                    st = "pending"
                if st == "quarantined" and self.retry_quarantined:
                    self.state.append("commit_invalidated", task_id=s.task_id, reason="requeue")
                    st = "pending"
                if st == "pending" and (self.wd.committed_dir(s.task_id) / "commit.json").exists() \
                        and verify_committed(self.wd, s.task_id):
                    rec = read_json(self.wd.committed_dir(s.task_id) / "commit.json")
                    self.state.append("committed", task_id=s.task_id, attempt=rec["attempt"],
                                      content_digest=rec["content_digest"], reconciled=True)

    # --------------------------------------------------------------- stages
    def _precheck(self, spec: TaskSpec) -> str | None:
        ok = lambda t: (self.wd.committed_dir(t) / "commit.json").exists()
        if spec.stage == "train":
            if not any(ok(f"skim_{c.chunk_id}") for c in self.man.chunks):
                return "upstream_missing:no skim outputs"
        elif spec.stage == "apply":
            if not ok(f"skim_{spec.chunk_id}"):
                return "upstream_missing:skim"
            if not ok("train"):
                return "upstream_missing:train"
        return None

    def _run_stage(self, stage: str) -> None:
        view = replay(self.state.read())
        specs = [s for s in self.tasks[stage] if view.get(s.task_id) is None or view[s.task_id].status == "pending"]
        self.state.append("stage_start", stage=stage, pending=len(specs), total=len(self.tasks[stage]))
        ref = statistics.median([s.expected_events for s in self.tasks[stage]] or [1]) or 1
        self._ref = ref
        pend: dict[str, TaskRT] = {}
        for s in specs:
            why = self._precheck(s)
            if why:
                self.state.append("quarantined", task_id=s.task_id, reason=why)
                continue
            rt = TaskRT(s, failures=(view[s.task_id].failures if s.task_id in view else 0))
            pend[s.task_id] = rt
            self.rt[s.task_id] = rt
        order = sorted(pend)
        while any(not pend[t].done for t in order):
            now = time.monotonic()
            self._poll_running(pend, now)
            if self.cfg.straggler.enabled:
                self._speculate(stage, pend, now)
            free = self.cfg.exec.slots - self._n_running(pend)
            for t in order:
                if free <= 0:
                    break
                rt = pend[t]
                if rt.done or rt.running or rt.not_before > now:
                    continue
                self._launch(rt, "retry" if rt.launched else "primary")
                free -= 1
            time.sleep(self.cfg.exec.tick_s)
        self.state.append("stage_end", stage=stage)

    def _n_running(self, pend) -> int:
        return sum(len(rt.running) for rt in pend.values())

    # -------------------------------------------------------------- launching
    def _launch(self, rt: TaskRT, kind: str) -> AttemptRT:
        k = alloc_attempt(self.wd, rt.spec.task_id)
        js = JobSpec(rt.spec.task_id, k,
                     [sys.executable, "-m", "dhp.jobs.wrapper", "--workdir", str(self.wd.root),
                      "--task", rt.spec.task_id, "--attempt", str(k)],
                     self._env, self.wd.logs, self.cfg.exec.attempt_timeout_s)
        h = self.backend.submit(js)
        a = AttemptRT(rt.spec.task_id, k, kind, h, time.monotonic())
        rt.running[k] = a
        rt.launched = True
        self.state.append("launch", task_id=rt.spec.task_id, attempt=k, kind=kind, handle=h)
        return a

    # ---------------------------------------------------------------- polling
    def _poll_running(self, pend, now) -> None:
        for rt in list(pend.values()):
            for k, a in list(rt.running.items()):
                st = self.backend.poll(a.handle)
                if st.state == "finished":
                    del rt.running[k]
                    self._finished(rt, a, st.exit_code)
                elif now - a.start > self.cfg.exec.attempt_timeout_s:
                    self.backend.cancel(a.handle)
                    del rt.running[k]
                    self._end_event(a, None, "timeout")
                    self._fail(rt, a, "timeout", [])

    def _end_event(self, a: AttemptRT, code, cls) -> float:
        dur = time.monotonic() - a.start
        self.state.append("attempt_end", task_id=a.task_id, attempt=a.attempt, exit_code=code,
                          cls=cls, duration_s=round(dur, 4), kind=a.kind)
        return dur

    def _finished(self, rt: TaskRT, a: AttemptRT, code) -> None:
        cls = ec.classify(code)
        dur = self._end_event(a, code, cls)
        if rt.done:
            return                                    # a sibling already won; this one was redundant
        if code == 0:
            res = validate_attempt(self.wd, self.cfg, self.man, rt.spec, a.attempt, 0)
            self.state.append("validation", task_id=a.task_id, attempt=a.attempt, ok=res.ok,
                              layers=res.layers, detail=res.summary()[:500])
            if res.ok:
                out = commit_attempt(self.wd, a.task_id, a.attempt, res.sidecar, a.kind)
                if out.won:
                    rec = out.record
                    self.state.append("committed", task_id=a.task_id, attempt=a.attempt, kind=a.kind,
                                      content_digest=rec["content_digest"], events_out=rec["events_out"],
                                      duration_s=round(dur, 4))
                    rt.done = True
                    self.completed_norm[rt.spec.stage].append(dur * self._ref / max(rt.spec.expected_events, 1))
                    self._cancel_siblings(rt, "sibling_committed")
                return
            self._fail(rt, a, "validation", res.layers)
        elif code in ec.PERMANENT:
            self.state.append("quarantined", task_id=a.task_id, reason=f"permanent:{cls}")
            rt.done = True
            self._cancel_siblings(rt, "quarantined")
        else:
            self._fail(rt, a, cls, [])

    def _fail(self, rt: TaskRT, a: AttemptRT, reason: str, layers: list[str]) -> None:
        rt.failures += 1
        self.state.append("attempt_failed", task_id=a.task_id, attempt=a.attempt, reason=reason, layers=layers)
        if rt.running:
            return                                    # a sibling attempt is still in flight
        if rt.failures >= self.cfg.exec.max_attempts:
            self.state.append("quarantined", task_id=a.task_id, reason=f"retries_exhausted:{reason}")
            rt.done = True
            return
        e = self.cfg.exec
        delay = min(e.backoff_base_s * 2 ** (rt.failures - 1), e.backoff_max_s)
        rt.not_before = time.monotonic() + delay
        self.state.append("retry_scheduled", task_id=a.task_id, failures=rt.failures, delay_s=delay, reason=reason)

    def _cancel_siblings(self, rt: TaskRT, reason: str) -> None:
        for k, a in list(rt.running.items()):
            self.backend.cancel(a.handle)
            self._end_event(a, None, "cancelled")
            self.state.append("cancelled", task_id=a.task_id, attempt=k, reason=reason)
            del rt.running[k]

    # -------------------------------------------------------------- stragglers
    def _speculate(self, stage: str, pend, now) -> None:
        sc = self.cfg.straggler
        n_spec = sum(1 for rt in pend.values() for a in rt.running.values() if a.kind == "speculative")
        cap = max(1, int(sc.max_spec_slot_frac * self.cfg.exec.slots))
        running, raw = [], {}
        for rt in pend.values():
            if rt.done or rt.spec_count >= sc.max_spec_per_task or len(rt.running) != 1:
                continue
            a = next(iter(rt.running.values()))
            if a.kind == "speculative":
                continue
            raw[rt.spec.task_id] = now - a.start
            running.append((rt.spec.task_id, (now - a.start) * self._ref / max(rt.spec.expected_events, 1)))
        if len(self.tasks[stage]) <= sc.min_completed:
            # too few tasks to have siblings: the statistical detector can never activate, so fall back
            # to an operator-supplied absolute timeout (off by default)
            thr = sc.singleton_timeout_s
            hits = [strag.Straggler(k, raw[k], thr) for k, _ in running if thr > 0 and raw[k] > thr]
        else:
            hits = strag.find(self.completed_norm[stage], running, len(self.tasks[stage]), sc)
        for h in hits:
            if n_spec >= cap or self.cfg.exec.slots - self._n_running(pend) <= 0:
                break
            rt = pend[h.key]
            a = self._launch(rt, "speculative")
            rt.spec_count += 1
            n_spec += 1
            self.state.append("speculative", task_id=h.key, attempt=a.attempt,
                              elapsed_norm_s=round(h.elapsed, 3), threshold_s=round(h.threshold, 3))

    # ----------------------------------------------------------------- canary
    def _canaries(self, stage: str) -> None:
        cc = self.cfg.canary
        view = replay(self.state.read())
        done = sorted(s.task_id for s in self.tasks[stage]
                      if view.get(s.task_id) and view[s.task_id].status == "committed")
        if not done:
            return
        n = min(len(done), max(cc.min_per_stage, round(cc.fraction * len(done))))
        pick = sorted(done, key=lambda t: unit_hash(self.cfg.seed, "canary", t))[:n]
        judged = {e["task_id"] for e in self.state.read()
                  if e["type"] in ("canary_ok", "canary_mismatch", "canary_inconclusive", "canary_false_alarm")}
        pick = [t for t in pick if t not in judged]            # resume: do not redo canaries already judged
        if not pick:
            return
        self.state.append("canary_stage", stage=stage, tasks=pick)
        for t, res in zip(pick, self._run_blocking([(t, "canary") for t in pick])):
            self._judge_canary(t, res)

    def _run_blocking(self, jobs: list[tuple[str, str]]) -> list[dict]:
        """Run (task_id, kind) attempts to completion; returns per-job result dicts."""
        out: list[dict | None] = [None] * len(jobs)
        queue = list(range(len(jobs)))
        live: dict[int, AttemptRT] = {}
        specs = {t: next(s for ss in self.tasks.values() for s in ss if s.task_id == t) for t, _ in jobs}
        while queue or live:
            while queue and len(live) < self.cfg.exec.slots:
                i = queue.pop(0)
                t, kind = jobs[i]
                rt = TaskRT(specs[t])
                live[i] = self._launch(rt, kind)
            for i, a in list(live.items()):
                st = self.backend.poll(a.handle)
                timed_out = time.monotonic() - a.start > self.cfg.exec.attempt_timeout_s
                if st.state == "finished" or timed_out:
                    if timed_out and st.state != "finished":
                        self.backend.cancel(a.handle)
                    code = st.exit_code if st.state == "finished" else None
                    self._end_event(a, code, ec.classify(code) if st.state == "finished" else "timeout")
                    res = {"attempt": a.attempt, "exit": code, "ok": False, "digest": None, "layers": []}
                    if code == 0:
                        v = validate_attempt(self.wd, self.cfg, self.man, specs[a.task_id], a.attempt, 0)
                        res.update(ok=v.ok, digest=v.sidecar["content_digest"] if v.ok else None,
                                   layers=v.layers, sidecar=v.sidecar)
                        self.state.append("validation", task_id=a.task_id, attempt=a.attempt, ok=v.ok,
                                          layers=v.layers, detail=v.summary()[:500], kind=a.kind)
                    out[i] = res
                    del live[i]
            time.sleep(self.cfg.exec.tick_s)
        return out  # type: ignore[return-value]

    def _judge_canary(self, task_id: str, res: dict) -> None:
        committed = read_json(self.wd.committed_dir(task_id) / "commit.json")
        if not res["ok"]:
            self.state.append("canary_inconclusive", task_id=task_id, attempt=res["attempt"],
                              exit=res["exit"], layers=res["layers"])
            return
        if res["digest"] == committed["content_digest"]:
            self.state.append("canary_ok", task_id=task_id, attempt=res["attempt"])
            return
        self.state.append("canary_mismatch", task_id=task_id, canary_attempt=res["attempt"],
                          committed_attempt=committed["attempt"])
        tie = self._run_blocking([(task_id, "tiebreak")])[0]
        if tie["ok"] and tie["digest"] == res["digest"]:
            # two independent runs agree with each other and not with the committed output
            uncommit(self.wd, task_id, "canary_mismatch")
            self.state.append("commit_invalidated", task_id=task_id, reason="canary_mismatch")
            out = commit_attempt(self.wd, task_id, tie["attempt"], tie["sidecar"], "tiebreak")
            if out.won:
                self.state.append("committed", task_id=task_id, attempt=tie["attempt"], kind="tiebreak",
                                  content_digest=out.record["content_digest"], replaced=True)
                self.state.append("canary_replaced", task_id=task_id)
        elif tie["ok"] and tie["digest"] == committed["content_digest"]:
            self.state.append("canary_false_alarm", task_id=task_id)
        else:
            uncommit(self.wd, task_id, "canary_unresolved")
            self.state.append("quarantined", task_id=task_id, reason="canary_unresolved")
