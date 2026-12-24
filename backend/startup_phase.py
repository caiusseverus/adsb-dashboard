"""What the start is doing, in a file, so an updater can tell a long start from a stuck one.

Only the installed program writes it: the updater reads it from outside, before the server answers.
"""
import json
import os
import time

import config
from version import PACKAGED, VERSION

PATH = config.DATA_DIR / "startup.json"
_last = 0.0
_phase = ""


def report(phase: str, percent: int | None = None) -> None:
    global _last, _phase
    if not PACKAGED:
        return
    _last, _phase = time.monotonic(), phase
    temporary = PATH.with_suffix(".tmp")
    try:
        temporary.write_text(json.dumps({"version": VERSION, "phase": phase, "percent": percent,
                                         "at": time.time(), "pid": os.getpid()}))
        os.replace(temporary, PATH)
    except OSError:
        pass  # a full disk is reported by what needs the space


def still_working() -> None:
    """Called often by long work: says every few seconds that it has not stopped."""
    if _phase and time.monotonic() - _last > 5:
        report(_phase)
