"""A small stand-in for DAGMan used to exercise our generated DAG and POST
scripts without an HTCondor install.

It implements only the semantics this project relies on, as I understand them
from the DAGMan manual: JOB/VARS/SCRIPT POST/RETRY/PARENT-CHILD/FINAL/MAXJOBS,
POST exit status deciding node success, descendants of a failed node being
skipped, FINAL always running. Passing tests against this mock demonstrates
that OUR scripts are consistent with those semantics. It is not evidence about
real DAGMan behaviour.
"""
from __future__ import annotations

import re
import shlex
import subprocess
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path


def parse(dag: Path):
    nodes, parents = {}, {}
    final = None
    maxjobs = 10**9
    for raw in dag.read_text().splitlines():
        line = raw.strip()
        if not line or line.startswith("#"):
            continue
        w = line.split()
        if w[0] in ("JOB", "FINAL"):
            nodes[w[1]] = {"sub": w[2], "vars": {}, "post": None, "retry": 0}
            if w[0] == "FINAL":
                final = w[1]
            parents.setdefault(w[1], set())
        elif w[0] == "VARS":
            for k, v in re.findall(r'(\w+)="([^"]*)"', line):
                nodes[w[1]]["vars"][k] = v
        elif w[0] == "SCRIPT" and w[1] == "POST":
            nodes[w[2]]["post"] = w[3:]
        elif w[0] == "RETRY":
            nodes[w[1]]["retry"] = int(w[2])
        elif w[0] == "MAXJOBS":
            maxjobs = int(w[2])
        elif w[0] == "PARENT":
            i = w.index("CHILD")
            for c in w[i + 1:]:
                parents.setdefault(c, set()).update(w[1:i])
    return nodes, parents, final, maxjobs


def _submit_cmd(subfile: str, vars_: dict) -> tuple[list[str], dict]:
    exe = args = None
    env = {}
    for l in Path(subfile).read_text().splitlines():
        k, _, v = l.partition("=")
        k, v = k.strip().lower(), v.strip()
        if k == "executable":
            exe = v
        elif k == "arguments":
            args = v
        elif k == "environment":
            env = dict(kv.split("=", 1) for kv in v.split())
    for k, v in vars_.items():
        args = args.replace(f"$({k})", v)
    return [exe] + shlex.split(args), env


def run(dag: Path) -> dict:
    nodes, parents, final, maxjobs = parse(dag)
    status = {n: "waiting" for n in nodes}       # waiting|running|done|failed|skipped
    lock = threading.Lock()
    tries = {n: 0 for n in nodes}
    import os

    def execute(n):
        info = nodes[n]
        while True:
            cmd, env = _submit_cmd(info["sub"], info["vars"])
            rc = subprocess.run(cmd, env={**os.environ, **env}, capture_output=True).returncode
            final_rc = rc
            if info["post"]:
                post = [a.replace("$RETURN", str(rc)).replace("$RETRY", str(tries[n])).replace("$JOB", n)
                        for a in info["post"]]
                final_rc = subprocess.run(post, capture_output=True).returncode
            if final_rc == 0:
                return "done"
            if tries[n] < info["retry"]:
                tries[n] += 1
                continue
            return "failed"

    with ThreadPoolExecutor(max_workers=min(maxjobs, 64)) as ex:
        futs = {}
        while True:
            with lock:
                for n, st in status.items():
                    if st != "waiting" or n == final:
                        continue
                    ps = parents[n]
                    if any(status[p] in ("failed", "skipped") for p in ps):
                        status[n] = "skipped"
                    elif all(status[p] == "done" for p in ps):
                        status[n] = "running"
                        futs[n] = ex.submit(execute, n)
                for n, f in list(futs.items()):
                    if f.done():
                        status[n] = f.result()
                        del futs[n]
                active = [n for n in status if n != final and status[n] in ("waiting", "running")]
            if not active:
                break
            time.sleep(0.05)
    if final:
        status[final] = execute(final)
    return {"status": status, "retries_used": tries}
