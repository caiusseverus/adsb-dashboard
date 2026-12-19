"""Where the worker's radar search stands on each code, from its SEARCH_STATUS messages.

Kept in memory only: the worker sends the whole picture every 30 s.
"""

from __future__ import annotations

import math
import threading
import time

_FRESH_S = 90.0  # three missed messages and the search is taken to have stopped reporting
_STATES = {"gathering", "waiting", "due", "searching", "fitting"}


def _number(value, *, minimum: float = 0.0) -> float:
    number = float(value)
    if not math.isfinite(number) or number < minimum:
        raise ValueError(f"impossible search status value {value!r}")
    return number


def _code(message: dict) -> dict:
    state = str(message["st"])
    if state not in _STATES:
        raise ValueError(f"unknown search state {state!r}")
    periods = [_number(p) for p in message.get("lp") or []]
    outcomes = [str(o) for o in message.get("lo") or []]
    if len(periods) != len(outcomes):
        raise ValueError("search status periods and outcomes do not pair up")
    last_at = message.get("la")
    return {
        "state": state,
        "bursts": int(_number(message.get("n", 0))),
        "span_s": _number(message.get("sp", 0)),
        "due_in_s": _number(message.get("du", 0), minimum=-math.inf),
        "place": int(_number(message.get("pl", 0))),
        "settled": bool(message.get("se")),
        "pending_fits": int(_number(message.get("pe", 0))),
        "last": None if last_at is None else {
            "ts": _number(last_at),
            "bursts": int(_number(message.get("lb", 0))),
            "found": [{"period_s": p, "outcome": o} for p, o in zip(periods, outcomes)],
        },
    }


class SearchStatus:
    """The latest SEARCH_STATUS. Safe to use from several threads."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._latest: dict | None = None

    def reset_timing(self) -> None:
        with self._lock:
            self._latest = None

    def on_search_status(self, message: dict) -> None:
        """Take a SEARCH_STATUS message from the worker. Raises ValueError if it is impossible."""
        free = float(message.get("fc", -1))
        latest = {
            "ts": _number(message["ts"]),
            "min_bursts": int(_number(message.get("mb", 0))),
            "min_span_s": _number(message.get("ms", 0)),
            "free_cpu": None if not math.isfinite(free) or free < 0 else min(free, 1.0),
            "idle_factor": _number(message.get("if", 0)),
            "fit_as_soon_as_eligible": message.get("fe") if type(message.get("fe")) is bool else None,
            "codes": {int(code["i"]): _code(code) for code in message.get("c") or []},
        }
        with self._lock:
            self._latest = latest

    def current(self, now: float | None = None) -> dict | None:
        """The latest status if it is recent, else None."""
        now = time.time() if now is None else now
        with self._lock:
            latest = self._latest
        if latest is None or not 0 <= now - latest["ts"] < _FRESH_S:
            return None
        return latest
