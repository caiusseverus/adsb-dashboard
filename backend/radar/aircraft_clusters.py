"""What the times of an aircraft's individual replies say about where it is.

Radars tell an aircraft they know to leave their general calls unanswered, and ask it by its address instead.
Those answers do not say who asked, so they give no bearing. But a radar asks only while its beam is on the
aircraft: the answers come in clusters, one each time a beam passes. The place is where the known beams explain
the clusters, turn after turn. aircraft_combined.py looks for it.
"""
from __future__ import annotations

import math
import threading
from collections import deque

import numpy as np

from .aircraft_ranging import beam_at
from .aircraft_solver import WINDOW_US

KEEP_US = WINDOW_US + 15e6
FEWEST = 4                # replies in the window: fewer are not tried
GAP_US = 60e3             # replies nearer in time than this are one cluster
HALF_DEG, LATE_DEG = 1.75, 0.3   # half of a beam; replies come this much before its middle
# Of the radars that see an aircraft, ASKS ask it by its address, and those on HITS of their turns.
ASKS, HITS = 0.35, 0.75
SURE = 0.7                # a radar's score from which it counts as one that asks


class ReplyClusters:
    """Recent individual replies per aircraft."""

    def __init__(self):
        self._lock = threading.Lock()
        self._times: dict[int, deque[float]] = {}

    def clear(self) -> None:
        with self._lock:
            self._times.clear()

    def add(self, replies) -> None:
        """replies: (time in µs, address), oldest first."""
        with self._lock:
            for us, icao in replies:
                self._times.setdefault(icao, deque()).append(us)

    def prune(self, newest_us: float) -> None:
        with self._lock:
            for icao, times in list(self._times.items()):
                while times and times[0] < newest_us - KEEP_US:
                    times.popleft()
                if not times:
                    del self._times[icao]

    def heard(self, since_us: float) -> list[int]:
        """The aircraft with enough replies since then to be tried."""
        with self._lock:
            return [icao for icao, times in self._times.items() if len(times) >= FEWEST and times[-FEWEST] >= since_us]

    def between(self, icao: int, since_us: float, until_us: float) -> np.ndarray:
        """The middle of each cluster. Empty if the replies are too few."""
        with self._lock:
            times = np.array([us for us in self._times.get(icao, ()) if since_us <= us <= until_us])
        if len(times) < FEWEST:
            return np.empty(0)
        times.sort()
        starts = np.flatnonzero(np.diff(times, prepend=-math.inf) > GAP_US)
        return np.add.reduceat(times, starts) / np.diff(starts, append=len(times))


def one_per_radar(beams: dict, us: float) -> list:
    """The beam of each radar then. One listed twice, on two codes, has one vote."""
    out, known = [], {}
    for reports in beams.values():
        beam = beam_at(reports, us)
        if beam is None:
            continue
        periods = known.setdefault((beam.lat, beam.lon), [])
        if all(abs(p / beam.period_s - 1) > 1e-4 for p in periods):
            periods.append(beam.period_s)
            out.append(beam)
    return out


def each_radar(times, radars, since_us, until_us) -> np.ndarray:
    """Per radar and whole degree: how much better the clusters fit a radar that asks an aircraft in that
    direction on most turns than one that does not ask it."""
    period = np.array([b.period_s * 1e6 for b in radars])[:, None]
    epoch, offset = np.array([b.epoch_us for b in radars])[:, None], np.array([b.offset_deg for b in radars])[:, None]
    first, last = offset + 360 * (since_us - epoch) / period, offset + 360 * (until_us - epoch) / period
    base = 360 * (np.floor(first / 360) - 1)      # whole turns, so that a column is a direction
    pointed = offset + 360 * (times - epoch) / period + LATE_DEG - base
    turns = int(np.ceil((last - base).max() / 360)) + 1
    seen = np.zeros((len(radars), turns * 360), bool)
    row = np.broadcast_to(np.arange(len(radars))[:, None], pointed.shape)
    for d in range(-math.floor(HALF_DEG), math.floor(HALF_DEG) + 1):
        column = np.rint(pointed).astype(int) + d
        near = np.abs(column - pointed) <= HALF_DEG
        seen[row[near], column[near]] = True
    directions = np.arange(360)
    passes = np.floor((last - base - directions) / 360) - np.floor((first - base - directions) / 360)
    hits = np.minimum(seen.reshape(len(radars), turns, 360).sum(1), passes)
    by_chance = np.clip(1 - np.exp(-len(times) / (until_us - since_us) * period * 2 * HALF_DEG / 360), 0.01, 0.95)
    fits = hits * np.log(HITS / by_chance) + (passes - hits) * np.log((1 - HITS) / (1 - by_chance))
    return np.where((passes > 0) & (by_chance < HITS), np.log(1 - ASKS + ASKS * np.exp(fits)), 0.0)
