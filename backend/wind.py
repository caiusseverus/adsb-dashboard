"""Wind and temperature aloft, worked out from what aircraft answer to radars.

An aircraft's movement over the ground less its movement through the air is the wind. A BDS 5,0 reply
gives track, ground speed and airspeed; a BDS 6,0 reply gives heading and Mach number. The heading is
magnetic, and each aircraft has its own small error in it, so both are learned from the traffic: where
aircraft fly in different directions through the same air, only one correction makes them agree.

Every half hour the values are put in cells of 2,000 ft by 1 degree by 1.5 degrees, the corrections are
improved, and each cell's wind is saved (wind_record.py). Nothing here reaches the tracks or the radars.
"""
from __future__ import annotations

import logging
import math
from dataclasses import dataclass, field

import numpy as np
import scipy.sparse as sp

log = logging.getLogger(__name__)

BLOCK_S = 1800
BAND_FT = 2000
CELL_LAT, CELL_LON = 1.0, 1.5
SAMPLE_S = 10             # how often the aircraft are looked at
MAX_ROLL = 3.0            # in a turn the two replies do not describe the same moment

_RAD = math.pi / 180
_NOISE_KT = 5.0           # one aircraft against the wind of its cell
_FIT_AIRCRAFT = 3         # cells with fewer teach nothing about the corrections
_AIRCRAFT_SD = (1.5, 1.5)  # a new aircraft's heading error (degrees) and airspeed error (%)
_LEAST_SD = 0.3           # an aircraft's correction never counts as better known than this
_SHARED_SD = (30.0, 3.0, 3.0, 2.0)  # heading error here, per 120 nm east and north; airspeed error in %
_SHARED_DRIFT = (0.05, 0.05, 0.05, 0.05)
_KNOWN_SD = 1.0           # nothing is published before the shared heading error is known this well, in degrees
_ODD_C = 30.0            # further than this from the standard atmosphere is a bad reply
_MOVED_DEG = 1.0          # a receiver moved further than this starts again


@dataclass
class Model:
    """What has been learned: errors all aircraft share, and those of each aircraft."""
    lat: float
    lon: float
    shared: np.ndarray = field(default_factory=lambda: np.zeros(4))
    shared_var: np.ndarray = field(default_factory=lambda: np.square(_SHARED_SD))
    aircraft: dict[int, tuple[float, float, float, float]] = field(default_factory=dict)  # errors, then variances

    @property
    def known(self) -> bool:
        return bool(self.shared_var[0] < _KNOWN_SD ** 2)


def _temperature(tas, mach):
    return (tas / (661.47 * mach)) ** 2 * 288.15 - 273.15


def _believable(rows: np.ndarray) -> np.ndarray:
    """Without the replies misread or mixed up, whose airspeed and Mach number give an impossible temperature."""
    standard = np.maximum(15 - 1.98 * rows[:, 4] / 1000, -56.5)
    return rows[np.abs(_temperature(rows[:, 7], rows[:, 9]) - standard) < _ODD_C]


def _median(values, weight, cell) -> np.ndarray:
    """The weighted median of each cell; every cell from 0 up has a value."""
    order = np.lexsort((values, cell))
    values, cell, below = values[order], cell[order], np.cumsum(weight[order])
    last = np.flatnonzero(np.diff(cell, append=-1))
    ends = below[last]
    starts = np.r_[0, ends[:-1]]
    return values[np.minimum(np.searchsorted(below, (starts + ends) / 2), last)]


def _groups(*columns) -> np.ndarray:
    return np.unique(np.stack(columns, 1), axis=0, return_inverse=True)[1].ravel()


def _vectors(rows: np.ndarray) -> tuple[np.ndarray, ...]:
    """One row for each aircraft and minute: aircraft, lat, lon, altitude, ground east and north, heading, airspeed, Mach."""
    t, icao, lat, lon, alt, track, gs, tas, heading, mach = rows.T
    group = _groups(icao, t // 60)
    count = np.bincount(group)
    mean = lambda x: np.bincount(group, x) / count  # noqa: E731
    east, north = mean(np.sin(heading * _RAD)), mean(np.cos(heading * _RAD))
    straight = np.hypot(east, north) > 0.9995
    return tuple(x[straight] for x in (
        mean(icao).round().astype(np.int64), mean(lat), mean(lon), mean(alt), mean(gs * np.sin(track * _RAD)),
        mean(gs * np.cos(track * _RAD)), np.arctan2(east, north), mean(tas), mean(mach)))


def _learn(model: Model, icao, x, y, ground, heading, tas, cell, share, use) -> None:
    """Improve the corrections from one block. The wind of each cell is unknown too, and is eliminated."""
    ids, who = np.unique(icao[use], return_inverse=True)
    n, rows = len(ids), np.arange(len(who))
    _, cell = np.unique(cell[use], return_inverse=True)
    x, y, heading, tas, share, ground = x[use], y[use], heading[use], tas[use], share[use], ground[:, use]
    new = (0.0, 0.0, _AIRCRAFT_SD[0] ** 2, _AIRCRAFT_SD[1] ** 2)
    own = np.array([model.aircraft.get(int(i), new) for i in ids])
    before = np.r_[model.shared, own[:, 0], own[:, 1]]
    trust = 1 / np.r_[model.shared_var, own[:, 2], own[:, 3]]
    theta, weight = before.copy(), np.ones(len(rows))
    members = sp.csr_matrix((np.ones(len(rows)), (cell, rows)))
    for _ in range(8):
        angle = heading + _RAD * (theta[0] + theta[1] * x + theta[2] * y + theta[4 + who])
        speed = tas * (1 + 0.01 * (theta[3] + theta[4 + n + who]))
        ahead = np.stack([np.sin(angle), np.cos(angle)])
        rest = ground - speed * ahead
        w = weight * share / _NOISE_KT ** 2
        total = members @ w
        normal, right, terms = np.diag(trust), -trust * (theta - before), []
        for part, turned in ((0, ahead[1]), (1, -ahead[0])):
            by_heading, by_speed = speed * _RAD * turned, tas * 0.01 * ahead[part]
            design = sp.csr_matrix((
                np.concatenate([by_heading, by_heading * x, by_heading * y, by_speed, by_heading, by_speed]),
                (np.tile(rows, 6), np.concatenate([np.repeat(np.arange(4), len(rows)), 4 + who, 4 + n + who]))),
                shape=(len(rows), 4 + 2 * n))
            weighted = sp.diags(w) @ design
            sums = members @ weighted
            normal += (design.T @ weighted - sums.T @ sp.diags(1 / total) @ sums).toarray()
            right += weighted.T @ rest[part] - sums.T @ ((members @ (w * rest[part])) / total)
            terms.append(design)
        step = np.linalg.solve(normal, right)
        theta += step
        left = np.stack([rest[p] - terms[p] @ step for p in (0, 1)])
        left -= np.stack([(members @ (w * left[p]) / total)[cell] for p in (0, 1)])
        weight = 1 / np.maximum(1, np.hypot(*left) / 8)
    var = np.diag(np.linalg.inv(normal))
    model.shared = theta[:4]
    model.shared_var = np.minimum(var[:4] + np.square(_SHARED_DRIFT), np.square(_SHARED_SD))
    own = np.stack([theta[4:4 + n], theta[4 + n:], *np.maximum(var[4:], _LEAST_SD ** 2).reshape(2, n)], 1)
    model.aircraft.update(zip(ids.tolist(), map(tuple, own.tolist())))


def process(model: Model, rows: list[tuple]) -> list[tuple]:
    """Learn from one block, and return its cells: band, lat, lon index, wind to the east and north (kt),
    temperature (C), aircraft, spread between them (kt), and whether the value is less certain."""
    values = _believable(np.array(rows, dtype=float).reshape(-1, 10))
    if not len(values):
        return []
    icao, lat, lon, alt, east, north, heading, tas, mach = _vectors(values)
    if not len(icao):
        return []
    ground = np.stack([east, north])
    x = ((lon - model.lon + 180) % 360 - 180) * math.cos(model.lat * _RAD) / 2  # in units of 120 nm
    y = (lat - model.lat) / 2
    keys = np.stack([alt // BAND_FT, lat // CELL_LAT, lon // CELL_LON], 1).astype(int)
    places, cell = np.unique(keys, axis=0, return_inverse=True)
    cell = cell.ravel()
    pair = _groups(cell, icao)
    share = 1 / np.bincount(pair)[pair]  # an aircraft counts once in a cell, however long it stayed
    aircraft = np.bincount(cell, share).round().astype(int)
    use = aircraft[cell] >= _FIT_AIRCRAFT
    if use.any():
        _learn(model, icao, x, y, ground, heading, tas, cell, share, use)
    if not model.known:
        return []

    own = np.array([model.aircraft.get(int(i), (0.0, 0.0))[:2] for i in icao])
    angle = heading + _RAD * (model.shared[0] + model.shared[1] * x + model.shared[2] * y + own[:, 0])
    ahead = np.stack([np.sin(angle), np.cos(angle)])
    wind = ground - tas * (1 + 0.01 * (model.shared[3] + own[:, 1])) * ahead
    weight = share
    for _ in range(6):
        total = np.bincount(cell, weight)
        mean = np.stack([np.bincount(cell, weight * part) / total for part in wind])
        off = np.hypot(*(wind - mean[:, cell]))
        weight = share / np.maximum(1, off / 8)
    temperature = _median(_temperature(tas, mach), share, cell)
    spread = np.sqrt(np.bincount(cell, share * off ** 2) / aircraft)

    # Where all fly the same way an error in the heading correction would not show, unless
    # aircraft cross close by.
    alike = np.hypot(*(np.bincount(cell, share * part) for part in ahead)) / aircraft
    crossed = {tuple(p) for p in places[(aircraft >= 3) & (alike < 0.9)][:, 1:].tolist()}
    out = []
    for i, (band, row, column) in enumerate(places.tolist()):
        checked = alike[i] < 0.95 or any(
            (row + a, column + b) in crossed for a in (-1, 0, 1) for b in (-1, 0, 1))
        out.append((band, row, column, round(float(mean[0, i]), 1), round(float(mean[1, i]), 1),
                    round(float(temperature[i]), 1), int(aircraft[i]), round(float(spread[i]), 1),
                    int(aircraft[i] < 3 or not checked)))
    return out


class WindRecorder:
    """Gathers the aircraft's values, and works out each half hour when it is over."""

    def __init__(self) -> None:
        self.model: Model | None = None
        self.block: int | None = None
        self.rows: list[tuple] = []
        self.last: dict | None = None  # the half hour finished last: when, aircraft, whether it could be used
        self._since = 0.0

    def start(self, model: Model | None, receiver: tuple[float, float]) -> None:
        """Go on with a saved model, or with nothing learned."""
        self.model, self.rows = model or Model(*receiver), []

    def moved(self, receiver: tuple[float, float]) -> bool:
        """Whether the receiver is too far from where the model was learned."""
        model = self.model
        return max(abs(model.lat - receiver[0]), abs(model.lon - receiver[1])) > _MOVED_DEG

    def collect(self, state, now: float) -> tuple[int, list[tuple]] | None:
        """Add the newest values. Returns the half hour just ended with its values, for finish()."""
        block, done = int(now // BLOCK_S) * BLOCK_S, None
        if self.block is not None and block != self.block:
            done, self.rows = (self.block, self.rows), []
        self.block = block
        self.rows += state.wind_values(self._since, now)
        self._since = now
        return done

    def finish(self, ts: int, rows: list[tuple]) -> list[tuple]:
        cells = process(self.model, rows)
        self.last = {"ts": ts, "aircraft": len({row[1] for row in rows}), "learned": self.model.known}
        return cells

    def status(self) -> dict:
        model = self.model
        return {
            "on": model is not None,
            "learned": model is not None and model.known,
            "heading_error": round(float(model.shared[0]), 1) if model is not None and model.known else None,
            "aircraft_now": len({row[1] for row in list(self.rows)}),
            "ready_ts": None if self.block is None else self.block + BLOCK_S,
            "last": self.last,
        }


recorder = WindRecorder()
