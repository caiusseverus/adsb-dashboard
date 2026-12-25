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


class Asking:
    """How well each radar fits as one that asked, per whole degree from it: how much better the clusters fit a radar
    that asks an aircraft in that direction on most turns than one that does not ask it."""

    def __init__(self, times, radars, since_us, until_us):
        self.radars, self.times = radars, times
        period = np.array([b.period_s * 1e6 for b in radars])[:, None]
        epoch, offset = np.array([b.epoch_us for b in radars])[:, None], np.array([b.offset_deg for b in radars])[:, None]
        first, last = offset + 360 * (since_us - epoch) / period, offset + 360 * (until_us - epoch) / period
        degrees = np.arange(360)
        # Turns are bits: the beam's passes over a direction in this time are bits 1 to n. One whose middle is just
        # outside, bit 0 or n + 1, is a pass too if a cluster came with it.
        before = np.floor((first - degrees) / 360).astype(int)
        self._turns = (np.uint64(2) << (np.floor((last - degrees) / 360).astype(int) - before).astype(np.uint64)) - np.uint64(2)
        pointed = offset + 360 * (times - epoch) / period + LATE_DEG
        self._on = np.zeros((len(radars), 360, len(times)), np.uint64)  # the turn a cluster came with, if the beam was there
        radar, cluster = np.indices(pointed.shape)
        for d in range(-math.ceil(HALF_DEG), math.ceil(HALF_DEG) + 1):
            degree = np.rint(pointed).astype(int) + d
            near = np.abs(degree - pointed) <= HALF_DEG
            r, towards = radar[near], degree[near] % 360
            self._on[r, towards, cluster[near]] = np.uint64(1) << (degree[near] // 360 - before[r, towards]).astype(np.uint64)
        by_chance = np.clip(1 - np.exp(-len(times) / (until_us - since_us) * period[:, 0] * 2 * HALF_DEG / 360), 0.01, 0.95)
        self._hit, self._miss = np.log(HITS / by_chance), np.log((1 - HITS) / (1 - by_chance))
        may = by_chance < HITS
        hits = np.bitwise_or.reduce(self._on, 2)
        self.alone = np.where(may[:, None], self._score(hits, self._turns | hits, self._hit[:, None], self._miss[:, None]), 0.0)

    @staticmethod
    def _score(hits, turns, hit, miss):
        """hits: the turns a cluster came with, however many came. turns: all that count."""
        hits, turns = np.bitwise_count(hits).astype(int), np.bitwise_count(turns).astype(int)
        return np.where(turns > 0, np.log(1 - ASKS + ASKS * np.exp(hits * hit + (turns - hits) * miss)), 0.0)

    def together(self, degrees, near):
        """The radars' scores for aircraft in these directions from them, each cluster counted for one radar only: the
        one that fits best alone. For the others it speaks neither for nor against. Radars that turn alike all fit the
        same clusters somewhere, so counted for each they would make a place of what one radar asked.

        degrees, near (is the radar near enough to ask?): per radar and place. None scores more than alone.
        Also, per place and cluster, which radar has it: its number in radars, or -1.
        """
        rows, places = np.arange(len(self.radars)), np.arange(degrees.shape[1])
        out = np.where(near, self.alone[rows[:, None], degrees], 0.0)
        whose = np.full((degrees.shape[1], self._on.shape[2]), -1, np.int16)
        for radar in np.argsort(-out, 0, kind="stable"):
            fits = out[radar, places] > 0
            if not fits.any():
                break
            at, r = places[fits], radar[fits]
            towards = degrees[r, at]
            on = self._on[r, towards]
            its = np.where(whose[at] < 0, on, np.uint64(0))
            hits, any_ = np.bitwise_or.reduce(its, 1), np.bitwise_or.reduce(on, 1)
            score = self._score(hits, (self._turns[r, towards] | any_) & ~(any_ & ~hits), self._hit[r], self._miss[r])
            out[r, at] = score
            whose[at] = np.where((its > 0) & (score > 0)[:, None], r[:, None], whose[at])
        return out, whose
