"""Pluggable event-file formats. `npz` is the tested default; `root` is a scaffold."""
from __future__ import annotations

from . import events


def get_io(fmt: str):
    if fmt == "npz":
        return events
    if fmt == "root":
        from . import rootio  # imported lazily: needs uproot
        return rootio
    raise ValueError(f"unknown io format: {fmt}")


def ext_for(fmt: str) -> str:
    return {"npz": "npz", "root": "root"}[fmt]
