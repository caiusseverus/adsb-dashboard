"""An aircraft's place from the times of its individual replies alone.

Radars tell an aircraft they know to leave their general calls unanswered, and ask it by its address instead.
Those answers do not say who asked, so they give no bearing. But a radar asks only while its beam is on the
aircraft: the answers come in clusters, one each time a beam passes. The place is where the known beams explain
the clusters, turn after turn.

Such a place is a few km off, and about one in fifty is wrong altogether, so it only fills gaps: it is always
rough, and nothing learns from it or builds on it.
"""
from __future__ import annotations

import math
import threading
from collections import deque

import numpy as np

from .aircraft_ranging import azimuth, beam_at, wrap
from .aircraft_solver import KM_PER_DEG, ROUGH_KM, WINDOW_US, Fix, _ellipse

KEEP_US = WINDOW_US + 15e6
FEWEST = 4                # replies in the window: fewer are not tried
GAP_US = 60e3             # replies nearer in time than this are one cluster
CELL_KM, MAP_KM = 3.0, 300.0
RADAR_KM = 400.0          # a radar further off than this is not taken to ask
SITES_KEPT = 150          # each takes 0.4 MB
BEYOND_KM = 40.0          # past the horizon: for the antennas' own height
HALF_DEG, LATE_DEG = 1.75, 0.3   # half of a beam; replies come this much before its middle
# Of the radars that see an aircraft, ASKS ask it by its address, and those on HITS of their turns.
ASKS, HITS = 0.35, 0.75
SURE = 0.7                # a radar's score from which it counts as one that asks
# A place must lead every other over RIVAL_KM away by this much, or by the lower one and agree with an earlier
# place that shares no reply with it. Of 3,479 such places on three recordings 1.9 % were over 15 km off.
CLEAR_LEAD, LEAD = 8.0, 4.0
RIVAL_KM = 20.0
APART_US, RECENT_US = 29e6, 125e6
NEAR_KM, NEAR_KM_S = 6.0, 0.2
MISS_DEG, FAR_DEG = 1.0, 2.5     # how far a cluster usually misses the beam; past the second it is another radar's
PLACE_KM, SPEED_KM_S = 50.0, 0.125
SPREAD = 5.0              # so that nine places in ten are within the error given: set on two recordings, held on a third


class ReplyClusters:
    """Recent individual replies per aircraft. place() is for the solving thread alone."""

    def __init__(self, receiver: tuple[float, float]):
        self._receiver = receiver
        self._per_lon = KM_PER_DEG * math.cos(math.radians(receiver[0]))
        self._lock = threading.Lock()
        self._times: dict[int, deque[float]] = {}
        self._tried: dict[int, deque[tuple]] = {}   # per aircraft: (time, place) of tries with some lead
        steps = np.arange(-MAP_KM, MAP_KM + 1, CELL_KM)
        x, y = np.meshgrid(steps, steps)
        far = np.hypot(x, y)
        order = np.argsort(far, axis=None, kind="stable")  # nearest first, so a low aircraft needs only the first part
        self._far = far.ravel()[order]
        within = int(np.searchsorted(self._far, MAP_KM, side="right"))
        self._far, order = self._far[:within], order[:within]
        self._x, self._y = x.ravel()[order], y.ravel()[order]
        self._sites: dict[tuple, tuple[np.ndarray, np.ndarray]] = {}  # per radar place: direction and distance of each cell

    def clear(self) -> None:
        with self._lock:
            self._times.clear()
            self._tried = {}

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
            for icao, tried in list(self._tried.items()):
                while tried and tried[0][0] < newest_us - KEEP_US - RECENT_US:
                    tried.popleft()
                if not tried:
                    del self._tried[icao]

    def heard(self, since_us: float) -> list[int]:
        """The aircraft with enough replies since then to be tried."""
        with self._lock:
            return [icao for icao, times in self._times.items() if len(times) >= FEWEST and times[-FEWEST] >= since_us]

    def place(self, icao: int, until_us: float, beams: dict, height_km: float | None) -> Fix | None:
        """Where the aircraft was halfway through the last WINDOW_US, or None. beams: per radar its reports."""
        since_us = until_us - WINDOW_US
        with self._lock:
            times = np.array([us for us in self._times.get(icao, ()) if since_us <= us <= until_us])
            tried = self._tried.setdefault(icao, deque())
        if len(times) < FEWEST:
            return None
        times.sort()
        starts = np.flatnonzero(np.diff(times, prepend=-math.inf) > GAP_US)
        times = np.add.reduceat(times, starts) / np.diff(starts, append=len(times))
        radars = self._pointing(beams, until_us)
        if not radars:
            return None
        parts = _each_radar(times, radars, since_us, until_us)
        reach = MAP_KM if height_km is None else 4.12 * math.sqrt(max(height_km, 0.0) * 1000) + BEYOND_KM
        radar_reach = RADAR_KM if height_km is None else reach
        cells = int(np.searchsorted(self._far, reach))
        score, one = np.zeros(cells), np.empty(cells)
        for beam, part in zip(radars, parts):
            directions, distance = self._site(beam)
            part.take(directions[:cells], out=one, mode="clip")
            one *= distance[:cells] < radar_reach
            score += one
        best = int(np.argmax(score))
        x, y = self._x[:cells], self._y[:cells]
        others = score[np.hypot(x - x[best], y - y[best]) > RIVAL_KM]
        lead = float(score[best] - others.max()) if len(others) else 0.0
        if lead < LEAD:
            return None
        middle = since_us + WINDOW_US / 2
        fix = self._refine(x[best], y[best], times, radars, parts, middle, radar_reach)
        if fix is None:
            return None
        here = (fix.lon - self._receiver[1]) * self._per_lon, (fix.lat - self._receiver[0]) * KM_PER_DEG
        agrees = any(math.dist(here, there) < NEAR_KM + NEAR_KM_S * (middle - us) / 1e6
                     for us, there in tried if APART_US < middle - us < RECENT_US)
        with self._lock:
            tried.append((middle, here))
        return fix if lead >= CLEAR_LEAD or agrees else None

    def _pointing(self, beams: dict, us: float) -> list:
        """One beam per radar. A radar listed twice, on two codes, has one vote."""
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

    def _site(self, beam) -> tuple[np.ndarray, np.ndarray]:
        key = beam.lat, beam.lon
        if key not in self._sites:
            if len(self._sites) >= SITES_KEPT:  # fitted places move a little all day
                self._sites.clear()
            x, y = (beam.lon - self._receiver[1]) * self._per_lon, (beam.lat - self._receiver[0]) * KM_PER_DEG
            self._sites[key] = (np.rint(azimuth(beam.lat, beam.lon, *self._latlon(self._x, self._y))).astype(np.intp) % 360,
                                np.hypot(self._x - x, self._y - y).astype(np.float32))
        return self._sites[key]

    def _latlon(self, x, y):
        return self._receiver[0] + y / KM_PER_DEG, self._receiver[1] + x / self._per_lon

    def _refine(self, x, y, times, radars, parts, middle, radar_reach) -> Fix | None:
        """The best cell moved to where the radars that ask miss least, with the aircraft's movement."""
        chosen = []
        for beam, part in zip(radars, parts):
            site = np.array(((beam.lon - self._receiver[1]) * self._per_lon, (beam.lat - self._receiver[0]) * KM_PER_DEG))
            towards = int(round(float(azimuth(beam.lat, beam.lon, *self._latlon(x, y))))) % 360
            if part[towards] > SURE and math.dist(site, (x, y)) < radar_reach:
                chosen.append((beam, site, beam.azimuth(times) + LATE_DEG))
        s = (times - middle) / 1e6
        state = np.array([x, y, 0.0, 0.0])
        hold = np.array([1 / PLACE_KM, 1 / PLACE_KM, 1 / SPEED_KM_S, 1 / SPEED_KM_S])
        for _ in range(6):
            rows, misses, used = [], [], []
            for beam, site, pointed in chosen:
                east, north = state[0] + state[2] * s, state[1] + state[3] * s
                miss = wrap(pointed - azimuth(beam.lat, beam.lon, *self._latlon(east, north)))
                near = np.abs(miss) < FAR_DEG
                if not near.any():
                    continue
                away = np.stack([east[near] - site[0], north[near] - site[1]], 1)
                turn = np.degrees(np.stack([away[:, 1], -away[:, 0]], 1) / np.maximum((away ** 2).sum(1), 1.0)[:, None])
                weight = (1 + (miss[near] / MISS_DEG) ** 2) ** -0.5
                rows.append(np.hstack([turn, turn * s[near, None]]) * weight[:, None])
                misses.append(miss[near] * weight)
                used.append((beam, pointed[near], miss[near], times[near]))
            if not used:
                return None
            design = np.vstack([*rows, np.diag(hold)])
            step = np.linalg.lstsq(design, np.concatenate([*misses, [0, 0, *(-hold[2:] * state[2:])]]), rcond=None)[0]
            state += np.clip(step, [-8, -8, -0.3, -0.3], [8, 8, 0.3, 0.3])
            state[2:] = np.clip(state[2:], -0.3, 0.3)
        spread = SPREAD ** 2 * np.linalg.inv(design.T @ design)
        minor, major, deg = _ellipse(spread)
        if major > ROUGH_KM:
            return None
        lat, lon = self._latlon(state[0], state[1])
        evidence = [{"kind": "bearing", "us": float(us), "radar_id": beam.radar_id, "value": float(at % 360), "hint": True,
                     "miss": float(off), "agrees": True}
                    for beam, pointed, miss, when in used for us, at, off in zip(when, pointed, miss)]
        return Fix("rough", us=middle, lat=float(lat), lon=float(lon), east_m_s=float(state[2] * 1000),
                   north_m_s=float(state[3] * 1000), error_km=major, minor_km=minor, major_deg=deg,
                   bearing_radars=len(used), evidence=sorted(evidence, key=lambda e: e["us"]), basis="clusters",
                   spread=spread)


def _each_radar(times, radars, since_us, until_us) -> np.ndarray:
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
