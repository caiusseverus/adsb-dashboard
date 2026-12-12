"""What each code is hearing: replies per minute and aircraft heard, over the last few minutes.

Fed with every DF11 batch, so it must stay cheap: one counter and one set entry per reply.
"""

from __future__ import annotations

import threading
import time
from collections import defaultdict

WINDOW_MIN = 5  # the summary covers this many whole minutes, plus the current one


class CodeActivity:
    def __init__(self, clock=time.time) -> None:
        self._clock = clock
        self._started = clock()
        self._lock = threading.Lock()
        self._minute = int(clock() // 60)
        self._counts: dict[int, int] = defaultdict(int)
        self._aircraft: dict[int, set[int]] = defaultdict(set)
        self._past: list[tuple[int, dict[int, int], dict[int, set[int]]]] = []  # (minute, counts, aircraft)
        self._last_heard: dict[int, float] = {}

    def add(self, events) -> None:
        """Count a batch of (ticks, iid, icao_hex, signal) DF11 events. Code 0 is not a radar."""
        now = self._clock()
        with self._lock:
            self._roll(int(now // 60))
            counts, aircraft = self._counts, self._aircraft
            for _ticks, iid, icao, _signal in events:
                if iid:
                    counts[iid] += 1
                    aircraft[iid].add(icao)
                    self._last_heard[iid] = now

    def _roll(self, minute: int) -> None:
        if minute == self._minute:
            return
        self._past = [entry for entry in self._past if entry[0] > minute - 1 - WINDOW_MIN]
        if self._minute > minute - 1 - WINDOW_MIN:
            self._past.append((self._minute, dict(self._counts), dict(self._aircraft)))
        self._minute = minute
        self._counts, self._aircraft = defaultdict(int), defaultdict(set)

    def summary(self) -> dict[int, dict]:
        """Per code: replies per minute and distinct aircraft over the window, and when it was last heard."""
        now = self._clock()
        with self._lock:
            self._roll(int(now // 60))
            past = [entry for entry in self._past if entry[0] >= self._minute - WINDOW_MIN]
            # Whole minutes kept, plus the part of this one that has gone; less while just started.
            minutes = min(WINDOW_MIN * 60 + now % 60, now - self._started) / 60
            totals: dict[int, int] = defaultdict(int)
            heard: dict[int, set] = defaultdict(set)
            for _minute, counts, aircraft in [*past, (self._minute, self._counts, self._aircraft)]:
                for iid, n in counts.items():
                    totals[iid] += n
                for iid, icaos in aircraft.items():
                    heard[iid] |= icaos
            return {
                iid: {
                    "replies_per_min": totals[iid] / minutes if minutes > 0 else None,
                    "aircraft": len(heard[iid]),
                    "last_heard": self._last_heard.get(iid),
                }
                for iid in totals
            }
