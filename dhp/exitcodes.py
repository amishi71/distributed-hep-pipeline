"""Exit-code contract between jobs and the orchestrator.

Anything not listed here (including death by signal) is treated as an
unknown crash and is retried.
"""
OK = 0
TRANSIENT = 10          # I/O hiccup, resource problem: retry with backoff
PERMANENT_INPUT = 20    # input is bad and will stay bad: quarantine, no retry
UPSTREAM_MISSING = 21   # an upstream stage has no committed output: quarantine
INCONSISTENT = 30       # job detected an internal inconsistency: retry

PERMANENT = {PERMANENT_INPUT, UPSTREAM_MISSING}

NAMES = {
    OK: "ok",
    TRANSIENT: "transient",
    PERMANENT_INPUT: "permanent_input",
    UPSTREAM_MISSING: "upstream_missing",
    INCONSISTENT: "inconsistent",
}


def classify(code: int | None) -> str:
    if code is None:
        return "unknown"
    if code < 0:
        return "signal"
    return NAMES.get(code, "crash")
