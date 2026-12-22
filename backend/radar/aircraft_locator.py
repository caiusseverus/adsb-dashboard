"""Locates aircraft that send no position, from the worker's observation stream.

LocatorCore keeps the last half minute of replies, beams and other aircraft's positions, and solves the
aircraft it is asked for. It has no clock of its own: time is the receiver's, so a recording
(tools/locate_replay.py) runs through the same code as the live receiver.

Answers are LAG_US old: a partner's position is interpolated between two of its reports, never extrapolated,
so a reply waits for the next report.
"""
from __future__ import annotations

import threading
from collections import deque

from .aircraft_ranging import PositionLog, ReplyLog, ecef, path_lengths
from .aircraft_solver import WINDOW_US, Bearing, Fix, Radar, solve
from .localise_observations import ObservationStore

LAG_US = 5e6
KEEP_US = WINDOW_US + LAG_US + 5e6


class LocatorCore:
    def __init__(self, receiver: tuple[float, float]):
        self.receiver = receiver
        self._receiver_xyz = ecef(*receiver, 0.05)
        self._lock = threading.Lock()
        self._replies = ReplyLog()
        self._positions = PositionLog()
        self._bursts: dict[int, deque] = {}
        self._paths: dict[int, tuple[float, deque]] = {}  # per aircraft: measured up to, its paths
        self._newest_us = 0.0
        # Events are kept here, so the store needs only its checks and its beams.
        self.store = ObservationStore(max_events=500, on_event=self._observe, on_clear=self.clear)

    def clear(self) -> None:
        with self._lock:
            self._replies.clear()
            self._positions.clear()
            self._bursts.clear()
            self._paths.clear()
            self._newest_us = 0.0

    def _observe(self, event: dict) -> None:
        with self._lock:
            self._newest_us = max(self._newest_us, event["centroid_us"])
            self._replies.add(event)
            self._bursts.setdefault(event["icao"], deque()).append(event)

    def add_position(self, icao: int, us: float, lat: float, lon: float, height_km: float) -> None:
        with self._lock:
            self._positions.add(icao, us, lat, lon, height_km)

    @property
    def newest_us(self) -> float:
        return self._newest_us

    def prune(self) -> None:
        with self._lock:
            before = self._newest_us - KEEP_US
            self._replies.prune(before)
            self._positions.prune(before)
            for icao, bursts in list(self._bursts.items()):
                while bursts and bursts[0]["centroid_us"] < before:
                    bursts.popleft()
                if not bursts:
                    del self._bursts[icao]
                    self._paths.pop(icao, None)

    def locate(self, icao: int, height_km: float | None = None, use_paths: bool = True) -> Fix:
        """The aircraft's place LAG_US ago. use_paths False leaves the ranges out, to compare."""
        beams = self.store.beams()
        until = self._newest_us - LAG_US
        since = until - WINDOW_US
        with self._lock:
            done_us, paths = self._paths.pop(icao, (since, deque()))
            bearings = []
            for event in self._bursts.get(icao, ()):
                us = event["centroid_us"]
                if not since <= us <= until:
                    continue
                if event.get("usable"):
                    bearings.append(Bearing(us, event["radar_id"], event["bearing_deg"]))
                if use_paths and us > done_us:
                    paths.extend(path_lengths(event, self._replies, beams, self._positions, self._receiver_xyz))
            if use_paths:
                while paths and paths[0].us < since:
                    paths.popleft()
                self._paths[icao] = (until, paths)
            paths = list(paths)
        radars = {i: Radar(r[-1].lat, r[-1].lon, r[-1].pinned, r[-1].period_s) for i, r in beams.items() if r}
        return solve(bearings, paths, radars, self.receiver, height_km)
