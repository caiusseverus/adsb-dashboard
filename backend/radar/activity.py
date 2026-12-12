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


class ReplyBuckets:
    """DF11 replies per code in 10 s buckets of receiver time, for counts over a fixed window.

    The radar state keeps only so many bursts per code, so counting those covered less than the
    window on a busy code. This counts every reply as it arrives. Not thread-safe: the radar
    state calls it under its own lock.
    """

    BUCKET_US = 10_000_000
    KEEP_US = 7_200 * 1_000_000  # the longest window asked for

    def __init__(self) -> None:
        self._buckets: dict[int, dict[int, int]] = {}  # iid -> bucket -> replies
        self._last: dict[int, tuple[float, str]] = {}  # iid -> (arrival_us, icao)
        self._first_us: float | None = None
        self._latest_us: float | None = None

    def add(self, arrival_us: float, iid: int, icao: str) -> None:
        bucket = int(arrival_us // self.BUCKET_US)
        counts = self._buckets.get(iid)
        if counts is None:
            counts = self._buckets[iid] = {}
        counts[bucket] = counts.get(bucket, 0) + 1
        last = self._last.get(iid)
        if last is None or arrival_us >= last[0]:
            self._last[iid] = (arrival_us, icao)
        if self._first_us is None:
            self._first_us = arrival_us
        if self._latest_us is None or arrival_us > self._latest_us:
            self._latest_us = arrival_us
        if len(counts) > self.KEEP_US // self.BUCKET_US + 2:  # drop buckets past keeping
            oldest = bucket - self.KEEP_US // self.BUCKET_US
            for old in [b for b in counts if b < oldest]:
                del counts[old]

    def forget(self, iid: int) -> None:
        self._buckets.pop(iid, None)
        self._last.pop(iid, None)

    def activity(self, window_s: float) -> dict[int, dict]:
        """Per code: replies in the last window_s of receiver time, when it was last heard and by
        which aircraft, and how many seconds the count covers (less while just started)."""
        if self._latest_us is None:
            return {}
        now_us = self._latest_us
        cutoff = int((now_us - window_s * 1_000_000) // self.BUCKET_US)
        covered_s = min(window_s, (now_us - self._first_us) / 1_000_000)
        out: dict[int, dict] = {}
        for iid, counts in self._buckets.items():
            count = sum(n for bucket, n in counts.items() if bucket > cutoff)
            if count:
                last_us, icao = self._last[iid]
                out[iid] = {"count": count, "last_us": last_us, "latest_icao": icao, "covered_s": covered_s}
        return out
