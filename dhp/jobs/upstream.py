"""Reading committed upstream outputs, with check-at-use verification."""
from __future__ import annotations

from ..io import get_io
from ..paths import WorkDir
from ..util import read_json, sha256_bytes


class UpstreamMissing(Exception):
    pass


class UpstreamCorrupt(Exception):
    pass


def committed_task_ids(wd: WorkDir, prefix: str) -> list[str]:
    root = wd.committed_root
    if not root.exists():
        return []
    return sorted(p.name for p in root.iterdir()
                  if p.is_dir() and p.name.startswith(prefix) and (p / "commit.json").exists())


def load_committed(wd: WorkDir, task_id: str, fmt: str, raw_hook=None):
    """Return (arrays, meta, sidecar, commit_record). Verifies file digest."""
    d = wd.committed_dir(task_id)
    cj = d / "commit.json"
    if not cj.exists():
        raise UpstreamMissing(task_id)
    rec = read_json(cj)
    f = d / rec["output_file"]
    raw = f.read_bytes()
    if raw_hook is not None:
        raw = raw_hook(raw)
    if sha256_bytes(raw) != rec["file_sha256"]:
        raise UpstreamCorrupt(f"{task_id}: committed file digest mismatch")
    io = get_io(fmt)
    if fmt == "npz":
        arrays, meta = io.read_arrays(raw)
    else:
        arrays, meta = io.read_arrays(f)
    return arrays, meta, read_json(d / "sidecar.json"), rec
