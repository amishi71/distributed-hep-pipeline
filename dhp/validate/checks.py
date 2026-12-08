"""Output validation, layered. Never imports dhp.faults (enforced by a test).

Layers, in the order they are evaluated:
  exit          the job reported failure
  file          sidecar + output exist, parse, have the expected columns/lengths
  checksum      file bytes and array contents match what the job recorded
  conservation  event accounting adds up against the manifest / upstream
  values        finite, in-range, consistent with the selection, histograms
                recomputed from the columns equal the stored ones
  provenance    inputs/keys/upstream digests are the ones the manifest says
A later layer (canary re-execution) lives in dhp.monitor.canary.
"""
from __future__ import annotations

from dataclasses import dataclass, field
from pathlib import Path

import numpy as np

from ..config import Config
from ..io import get_io
from ..io.events import FileCorrupt, split_columns_and_hists
from ..jobs.stages import mass_hists, score_hists
from ..manifest import Manifest
from ..paths import WorkDir
from ..tasks import TaskSpec
from ..util import content_digest, read_json, sha256_file

LAYERS = ["exit", "file", "checksum", "conservation", "values", "provenance", "canary"]

COLUMNS = {
    "skim": ["run", "event", "replica", "m", "pt1", "pt2", "eta1", "eta2", "dphi"],
    "apply": ["run", "event", "replica", "m", "score"],
    "train": [],
}
FIXED = {"train": ["w", "b", "mu", "sigma"]}
SIDECAR_REQUIRED = ["schema_version", "task_id", "stage", "attempt", "output_file", "output_checksum",
                    "content_digest", "events_in", "events_out", "events_rejected", "rows"]


@dataclass
class Failure:
    layer: str
    check: str
    message: str


@dataclass
class ValidationResult:
    failures: list[Failure] = field(default_factory=list)
    sidecar: dict | None = None
    content_digest: str | None = None

    @property
    def ok(self) -> bool:
        return not self.failures

    @property
    def layers(self) -> list[str]:
        seen = {f.layer for f in self.failures}
        return [l for l in LAYERS if l in seen]

    def add(self, layer, check, msg):
        self.failures.append(Failure(layer, check, msg))

    def summary(self) -> str:
        return "; ".join(f"[{f.layer}/{f.check}] {f.message}" for f in self.failures) or "ok"


def _keys(cols) -> set:
    return set(zip(cols["run"].tolist(), cols["event"].tolist(), cols["replica"].tolist()))


def validate_attempt(wd: WorkDir, cfg: Config, man: Manifest, spec: TaskSpec, attempt: int,
                     exit_code: int = 0) -> ValidationResult:
    res = ValidationResult()
    if exit_code != 0:
        res.add("exit", "exit_code", f"job exited with {exit_code}")
        return res
    adir = wd.attempt_dir(spec.task_id, attempt)

    # ---- file layer ------------------------------------------------------
    sc_path = adir / "sidecar.json"
    try:
        sc = read_json(sc_path)
    except Exception as e:
        res.add("file", "sidecar", f"sidecar missing/unreadable: {type(e).__name__}")
        return res
    res.sidecar = sc
    missing = [k for k in SIDECAR_REQUIRED if k not in sc]
    if missing:
        res.add("file", "sidecar_fields", f"sidecar lacks {missing}")
        return res
    if sc["task_id"] != spec.task_id or sc["attempt"] != attempt:
        res.add("file", "sidecar_identity", f"sidecar is for {sc['task_id']} a{sc['attempt']}")
    out = adir / sc["output_file"]
    arrays = cols = hists = None
    if not out.exists():
        res.add("file", "output_exists", "output file missing")
        return res
    if out.stat().st_size == 0:
        res.add("file", "output_nonempty", "zero-length output")
    else:
        try:
            arrays, _ = get_io(cfg.io.format).read_arrays(out)
            cols, hists = split_columns_and_hists(arrays)
        except FileCorrupt as e:
            res.add("file", "readable", f"cannot read output: {e}")
    if arrays is not None:
        need = COLUMNS[spec.stage]
        miss = [c for c in need if c not in cols]
        miss += [c for c in FIXED.get(spec.stage, []) if c not in arrays]
        if miss:
            res.add("file", "columns", f"missing columns {miss}")
        lens = {len(cols[c]) for c in need if c in cols}
        if len(lens) > 1:
            res.add("file", "column_lengths", f"unequal column lengths {sorted(lens)}")
        for name, (counts, edges) in hists.items():
            if len(edges) != len(counts) + 1:
                res.add("file", "hist_shape", f"histogram {name} has inconsistent shape")

    # ---- checksum layer --------------------------------------------------
    if sha256_file(out) != sc["output_checksum"]:
        res.add("checksum", "file_sha256", "output file does not match the checksum recorded by the job")
    if arrays is not None:
        res.content_digest = content_digest(arrays)
        if res.content_digest != sc["content_digest"]:
            res.add("checksum", "content_digest", "array contents do not match the digest recorded by the job")
    if cols is None or any(f.layer == "file" for f in res.failures):
        return res        # nothing trustworthy left to inspect

    rows = len(cols[COLUMNS[spec.stage][0]]) if COLUMNS[spec.stage] else sc["events_out"]

    # ---- conservation layer ---------------------------------------------
    if sc["events_in"] != sc["events_out"] + sc["events_rejected"]:
        res.add("conservation", "balance", f"events_in {sc['events_in']} != out {sc['events_out']} + rejected {sc['events_rejected']}")
    if sc["rows"] != rows or (COLUMNS[spec.stage] and sc["events_out"] != rows):
        res.add("conservation", "rows", f"file has {rows} rows, sidecar says out={sc['events_out']} rows={sc['rows']}")
    up_side = up_rec = None
    if spec.stage == "skim":
        chunk = man.chunk(spec.chunk_id)
        if sc["events_in"] != chunk.n_events:
            res.add("conservation", "events_in_vs_manifest", f"job read {sc['events_in']} events, manifest expects {chunk.n_events}")
    elif spec.stage == "apply":
        sk = wd.committed_dir(f"skim_{spec.chunk_id}")
        if (sk / "commit.json").exists():
            up_side, up_rec = read_json(sk / "sidecar.json"), read_json(sk / "commit.json")
            if sc["events_in"] != up_side["events_out"]:
                res.add("conservation", "events_in_vs_upstream", f"read {sc['events_in']} events, committed skim has {up_side['events_out']}")
        else:
            res.add("conservation", "upstream", "no committed skim output to account against")
    elif spec.stage == "train":
        tot = 0
        for ti in sc.get("train_inputs", []):
            d = wd.committed_dir(ti["task_id"])
            if (d / "sidecar.json").exists():
                tot += read_json(d / "sidecar.json")["events_out"]
        if tot != sc["events_in"]:
            res.add("conservation", "events_in_vs_upstream", f"train read {sc['events_in']} events, inputs sum to {tot}")

    # ---- values layer ----------------------------------------------------
    for name, a in arrays.items():
        if a.dtype.kind == "f" and not np.all(np.isfinite(a)):
            res.add("values", "finite", f"non-finite values in {name}")
    s = cfg.selection
    if spec.stage == "skim":
        if rows:
            ok = ((cols["pt1"] > s.pt_min) & (cols["pt2"] > s.pt_min) & (np.abs(cols["eta1"]) < s.eta_max)
                  & (np.abs(cols["eta2"]) < s.eta_max) & (cols["m"] >= s.mass_min) & (cols["m"] <= s.mass_max))
            if not np.all(ok):
                res.add("values", "selection", f"{int((~ok).sum())} rows violate the selection")
        _check_hists(res, hists, mass_hists(cfg)(cols), rows, "mass")
    elif spec.stage == "apply":
        if rows and not np.all((cols["score"] >= 0) & (cols["score"] <= 1)):
            res.add("values", "score_range", "score outside [0, 1]")
        _check_hists(res, hists, score_hists(cfg)(cols), rows, "score")
    else:
        if not (np.all(arrays["sigma"] > 0)):
            res.add("values", "sigma", "non-positive feature scale")
        auc = sc.get("metrics", {}).get("auc_train")
        if auc is None or not (0.0 <= auc <= 1.0):
            res.add("values", "auc", f"training AUC missing or out of range ({auc})")

    # ---- provenance layer ------------------------------------------------
    if spec.stage == "skim":
        chunk = man.chunk(spec.chunk_id)
        if sc.get("input_digest") != chunk.input_digest:
            res.add("provenance", "input_digest", "job consumed an input that is not the manifest's")
        inp, _ = get_io("npz").read_arrays(wd.root / chunk.input_file)
        extra = _keys(cols) - _keys(inp)
        if extra:
            res.add("provenance", "keys", f"{len(extra)} output events are not in the input chunk")
    elif spec.stage == "apply" and up_rec is not None:
        if sc.get("skim_content_digest") != up_rec["content_digest"]:
            res.add("provenance", "skim_digest", "apply consumed a different skim output than the committed one")
        tr = wd.committed_dir("train") / "commit.json"
        if not tr.exists() or sc.get("weights_digest") != read_json(tr)["content_digest"]:
            res.add("provenance", "weights_digest", "apply used weights other than the committed model")
        try:
            skim_arrays, _ = get_io(cfg.io.format).read_arrays(wd.committed_dir(f"skim_{spec.chunk_id}") / up_rec["output_file"])
            sk_cols, _ = split_columns_and_hists(skim_arrays)
            if _keys(cols) != _keys(sk_cols):
                res.add("provenance", "keys", "output event keys differ from the committed skim's")
            elif not np.array_equal(cols["m"], sk_cols["m"]):
                res.add("provenance", "passthrough", "mass differs from the committed skim's mass")
        except Exception as e:
            res.add("provenance", "upstream_read", f"cannot re-read committed skim: {type(e).__name__}")
    elif spec.stage == "train":
        for ti in sc.get("train_inputs", []):
            cj = wd.committed_dir(ti["task_id"]) / "commit.json"
            if not cj.exists() or read_json(cj)["content_digest"] != ti["content_digest"]:
                res.add("provenance", "train_inputs", f"{ti['task_id']} is not the committed skim output")
    return res


def _check_hists(res, stored, expected, rows, primary):
    for name, (counts, edges) in expected.items():
        if name not in stored:
            res.add("values", "hist_missing", f"histogram {name} missing")
            continue
        sc_counts, sc_edges = stored[name]
        if not (np.array_equal(sc_counts, counts) and np.array_equal(sc_edges, edges)):
            res.add("values", "hist_recompute", f"stored histogram {name} differs from one recomputed from the columns")
    if primary in stored and abs(float(stored[primary][0].sum()) - rows) > 0:
        res.add("values", "hist_integral", f"{primary} histogram integral {stored[primary][0].sum():.0f} != {rows} rows")
