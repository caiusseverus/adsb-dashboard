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
        self._buckets: dict[int, tuple[dict, dict, dict]] = {}

    def add(self, events, *, observed_at=None) -> None:
        """Count validated replies independently of delivery; use observation wall time."""
        if observed_at is not None and len(events) != len(observed_at):
            raise ValueError("DF11 event and observation time counts differ")
        with self._lock:  # and then the time, or a call that waited would prune a newer minute
            now = self._clock()
            minute = int(now // 60)
            oldest = minute - WINDOW_MIN
            self._prune(minute)
            for i, event in enumerate(events):
                iid, icao = event[1], event[2]
                if not iid:
                    continue
                # A mapping estimate can be slightly ahead of wall time.
                # Do not project future activity; old observations retain
                # their original minute and cannot make a radar look fresh.
                ts = min(now, observed_at[i]) if observed_at is not None else now
                event_minute = int(ts // 60)
                if event_minute < oldest:
                    continue
                self._started = min(self._started, ts)
                bucket = self._buckets.get(event_minute)
                if bucket is None:
                    bucket = self._buckets[event_minute] = (defaultdict(int), defaultdict(set), {})
                counts, aircraft, heard = bucket
                counts[iid] += 1
                aircraft[iid].add(icao)
                heard[iid] = max(ts, heard.get(iid, ts))

    def _prune(self, minute: int) -> None:
        for key in list(self._buckets):
            if not minute - WINDOW_MIN <= key <= minute:
                del self._buckets[key]

    def summary(self) -> dict[int, dict]:
        """Reply rate, distinct aircraft and most recent observation within the window."""
        with self._lock:
            now = self._clock()
            self._prune(int(now // 60))
            # Whole minutes kept, plus the part of this one that has gone.
            minutes = min(WINDOW_MIN * 60 + now % 60, now - self._started) / 60
            totals: dict[int, int] = defaultdict(int)
            heard: dict[int, set[int]] = defaultdict(set)
            latest: dict[int, float] = {}
            for counts, aircraft, last in self._buckets.values():
                for iid, n in counts.items():
                    totals[iid] += n
                    heard[iid] |= aircraft[iid]
                    latest[iid] = max(last[iid], latest.get(iid, last[iid]))
            return {
                iid: {
                    "replies_per_min": totals[iid] / minutes if minutes > 0 else None,
                    "aircraft": len(heard[iid]),
                    "last_heard": latest[iid],
                }
                for iid in totals
            }
