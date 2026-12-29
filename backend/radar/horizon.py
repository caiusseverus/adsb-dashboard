"""How far each located radar has a clear line of sight, by direction and altitude.

For the beams on the live map. Worked out from the elevation tiles of ``terrain.py`` when the
page first asks, one radar at a time on a thread of its own, and kept in a file per place.
Approximate: the antenna's height is assumed, and buildings and trees are left out.
"""

from __future__ import annotations

import gzip
import logging
import math
import os
import re
import threading
import time
from pathlib import Path
from typing import Callable, Iterable, Optional

import numpy as np

import terrain
from utils_geo import _R_NM, bearing_deg, haversine_nm

log = logging.getLogger(__name__)

STEP_FT = 500
ALTITUDES_FT = np.arange(STEP_FT, 45_001, STEP_FT)
_M_PER_NM = 1852.0
_EARTH_M = _R_NM * _M_PER_NM
_BENT_M = _EARTH_M * 4 / 3  # radio waves bend with the air: the usual larger Earth stands for it
_ANTENNA_M = 30.0  # above the ground; the real heights are not known (owner's choice, 28 Dec 2026)
_SAMPLE_M = 100.0
_WALK_NM = 100  # ground farther off almost never sets the limit (0.1 % of directions, 28 Dec 2026)
_SAME_PLACE_NM = 200 / _M_PER_NM
_FLOOR_NM = 250  # as far as the beams are drawn, and as far round the receiver as the floor is given
_FLOOR_CELLS = 168  # along each side: 3 nm a cell
FLOOR_RADARS = 4  # enough ranges for the aircraft locator to give a good place
_RETRY_S = 600.0  # before a radar whose tiles could not be read is tried again
_PREFIX = "radar_horizon_v2_"  # raise when the calculation changes, and add the one before to _EARLIER
_EARLIER = re.compile(r"radar_horizon_v1_-?\d+\.\d{5}_-?\d+\.\d{5}\.bin\.gz")  # v1 had the antenna at 20 m

Place = tuple[float, float]


class TileMissing(Exception):
    """An elevation tile could not be read, so the ground there is not known."""


def read_tile(lat: int, lon: int) -> np.ndarray:
    """One elevation tile in metres, north row first. Not kept in memory: each is 25 MB."""
    path = terrain._download_tile(lat, lon)
    if path is None:
        raise TileMissing(terrain._tile_name(lat, lon))
    try:
        data = np.frombuffer(gzip.decompress(path.read_bytes()), ">i2")
    except (OSError, EOFError, ValueError) as exc:
        raise TileMissing(f"{path.name}: {exc}") from exc
    side = math.isqrt(len(data))
    if side < 2 or side * side != len(data):
        raise TileMissing(f"{path.name}: wrong size")
    return data.reshape(side, side)


def _ground(lat: np.ndarray, lon: np.ndarray, tile: Callable[[int, int], np.ndarray]) -> np.ndarray:
    """Height of the ground at each point, in metres; sea and gaps in the data count as 0."""
    south = np.floor(lat).astype(int)
    west = np.floor(lon).astype(int)
    heights = np.zeros(lat.shape, np.float32)
    keys = (south + 90) * 1000 + west + 180
    for key in np.unique(keys):
        row, col = int(key // 1000 - 90), int(key % 1000 - 180)
        data = tile(row, col)
        last = data.shape[0] - 1
        here = keys == key
        heights[here] = data[np.rint((row + 1 - lat[here]) * last).astype(int),
                             np.rint((lon[here] - col) * last).astype(int)]
    return np.maximum(heights, 0)


def compute(lat: float, lon: float, tile: Callable[[int, int], np.ndarray] = read_tile) -> np.ndarray:
    """The farthest distance in clear sight, in tenths of a nautical mile: [altitude, degree]."""
    far = np.arange(0.0, _WALK_NM * _M_PER_NM + 1, _SAMPLE_M)  # the radar's own ground first
    turn = np.radians(np.arange(360))[:, None]
    arc = far / _EARTH_M
    lat0, lon0 = math.radians(lat), math.radians(lon)
    lats = np.arcsin(math.sin(lat0) * np.cos(arc) + math.cos(lat0) * np.sin(arc) * np.cos(turn))
    lons = lon0 + np.arctan2(np.sin(turn) * np.sin(arc) * math.cos(lat0), np.cos(arc) - math.sin(lat0) * np.sin(lats))
    ground = _ground(np.degrees(lats), (np.degrees(lons) + 180) % 360 - 180, tile)
    antenna = float(ground[0, 0]) + _ANTENNA_M
    far, ground = far[1:], ground[:, 1:]

    # The steepest line of sight that the ground up to each point leaves, and the lowest height in
    # sight there. Slopes, not angles: the difference is far below what the data can tell.
    drop = far / (2 * _BENT_M)
    steepest = np.maximum.accumulate((ground - antenna) / far - drop, axis=1)
    lowest = antenna + far * (steepest + drop)
    # Below the antenna's own height the near ground can hide what is in sight farther out, so the
    # limit is the last point in sight, not the first one out of it.
    lowest = np.minimum.accumulate(lowest[:, ::-1], axis=1)[:, ::-1]

    heights = ALTITUDES_FT * 0.3048
    edge = np.concatenate([[0.0], far])
    limits = np.stack([edge[np.searchsorted(row, heights, side="right")] for row in lowest], axis=1)
    # Past the ground looked at, the last slope and the Earth's curve set the limit.
    slope = steepest[:, -1]
    under_root = slope ** 2 + 2 * (heights[:, None] - antenna) / _BENT_M
    beyond = _BENT_M * (np.sqrt(np.maximum(under_root, 0)) - slope)
    limits = np.where((under_root >= 0) & (beyond > far[-1]), beyond, limits)
    return np.minimum(np.rint(limits / _M_PER_NM * 10), 65535).astype(np.uint16)


def _floor_grid(receiver: Place) -> tuple[dict, np.ndarray, np.ndarray]:
    """The square round the receiver as maps draw it (Web Mercator): its edges in degrees, and the
    latitude of each row, north first, and the longitude of each column, in radians."""
    def up(lat):
        return math.asinh(math.tan(math.radians(lat)))

    north, south = (up(max(-85.0, min(85.0, receiver[0] + side * _FLOOR_NM / 60))) for side in (1, -1))
    half = (north - south) / 2
    middle = (np.arange(_FLOOR_CELLS) + 0.5) / _FLOOR_CELLS
    west = math.radians(receiver[1]) - half
    edges = {"north": math.degrees(math.atan(math.sinh(north))), "south": math.degrees(math.atan(math.sinh(south))),
             "west": math.degrees(west), "east": math.degrees(west + 2 * half)}
    return edges, np.arctan(np.sinh(north - middle * 2 * half)), west + middle * 2 * half


def _from(place: Place, lats: np.ndarray, lons: np.ndarray) -> tuple[np.ndarray, np.ndarray]:
    """Distance in nautical miles and bearing in whole degrees from a place to each point."""
    lat, east = math.radians(place[0]), lons - math.radians(place[1])
    across = np.cos(lats) * np.sin(east)
    ahead = math.cos(lat) * np.sin(lats) - math.sin(lat) * np.cos(lats) * np.cos(east)
    arc = np.arctan2(np.hypot(across, ahead), math.sin(lat) * np.sin(lats) + math.cos(lat) * np.cos(lats) * np.cos(east))
    return arc * _R_NM, np.rint(np.degrees(np.arctan2(across, ahead))).astype(int) % 360


def work_out_floor(tables: Iterable[tuple[Place, np.ndarray]], receiver: Place) -> dict:
    """The lowest altitude at which ``FLOOR_RADARS`` radars have a clear line, in a square of cells
    round the receiver. ``rows``: from the north, in steps of ``step_ft``; 0 is outside the circle
    covered, one step above the highest is no altitude."""
    edges, rows, columns = _floor_grid(receiver)
    lats, lons = np.meshgrid(rows, columns, indexing="ij")
    inside = _from(receiver, lats, lons)[0] <= _FLOOR_NM
    lats, lons = lats[inside], lons[inside]
    none = len(ALTITUDES_FT) + 1
    # The lowest few so far, lowest first: far less memory than a layer for every radar.
    lowest = np.full((FLOOR_RADARS, len(lats)), none, np.uint8)
    for place, table in tables:
        far, bearing = _from(place, lats, lons)
        near = np.flatnonzero(far <= _FLOOR_NM)
        steps = np.full(len(lats), none, np.uint8)
        steps[near] = (table[:, bearing[near]] < far[near] * 10).sum(axis=0) + 1  # a table only rises with altitude
        lowest = np.sort(np.concatenate([lowest, steps[None]]), axis=0)[:-1]
    cells = np.zeros(inside.shape, np.uint8)
    cells[inside] = lowest[-1]
    return {**edges, "radars": FLOOR_RADARS, "step_ft": STEP_FT, "rows": cells.tolist()}


def _near(a: Place, b: Place) -> bool:
    return haversine_nm(*a, *b) <= _SAME_PLACE_NM


class Horizons:
    """The distances of every radar, worked out as they are asked for."""

    def __init__(self, folder: Optional[Path] = None, work_out: Callable[[float, float], np.ndarray] = compute) -> None:
        self._folder = folder
        self._work_out = work_out
        self._lock = threading.Lock()
        self._tables: Optional[dict[Place, np.ndarray]] = None  # read from the files at the first use
        self._failed: dict[Place, float] = {}  # when each was last tried (monotonic)
        self._wanted: list[Place] = []
        self._worker: Optional[threading.Thread] = None
        self._floor: tuple[object, dict] = (None, {})  # the last one, and what it was worked out from
        self._floor_lock = threading.Lock()  # browsers that ask together wait for one calculation

    def _dir(self) -> Path:
        return self._folder or terrain._TERRAIN_DIR

    def _file(self, place: Place) -> Path:
        return self._dir() / f"{_PREFIX}{place[0]:.5f}_{place[1]:.5f}.bin.gz"

    def _load(self) -> dict[Place, np.ndarray]:
        tables = {}
        for path in self._dir().glob(f"{_PREFIX}*.bin.gz"):
            try:
                lat, lon = path.name[len(_PREFIX):-len(".bin.gz")].split("_")
                table = np.frombuffer(gzip.decompress(path.read_bytes()), "<u2").reshape(len(ALTITUDES_FT), 360)
                tables[float(lat), float(lon)] = table
            except (OSError, EOFError, ValueError) as exc:
                log.warning("Radar horizon %s could not be read, so it will be worked out again: %s", path.name, exc)
        return tables

    def _find(self, place: Place) -> Optional[np.ndarray]:
        near = [known for known in self._tables if _near(known, place)]
        return self._tables[min(near, key=lambda known: haversine_nm(*known, *place))] if near else None

    def _next(self) -> Optional[Place]:
        now = time.monotonic()
        for place in self._wanted:
            tried = [at for known, at in self._failed.items() if _near(known, place)]
            if self._find(place) is None and not any(now - at < _RETRY_S for at in tried):
                return place
        return None

    def at(self, radars: Iterable[tuple[int, float, float]], alt_ft: float) -> dict:
        """Each radar's distances at the altitude, rounded down to a step, by whole degrees and in
        nautical miles. ``left``: radars still to be worked out, which this starts; ``failed``: how
        many of those had ground that could not be read."""
        row = int(np.clip(alt_ft // STEP_FT, 1, len(ALTITUDES_FT))) - 1
        ready, left, failed = self._ready(radars)
        ranges = {radar: np.rint(table[row] / 10).astype(int).tolist() for radar, _, table in ready}
        return {"alt_ft": int(ALTITUDES_FT[row]), "ranges": ranges, "left": left, "failed": failed}

    def floor(self, radars: Iterable[tuple[int, float, float]], receiver: Place,
              located: Optional[Iterable[tuple[int, float, float]]] = None) -> dict:
        """The lowest altitudes in clear sight of the radars round the receiver (``work_out_floor``),
        from those worked out so far; ``left`` and ``failed`` as for ``at``. ``located``: all that are to be
        worked out, if more than count here, as ``at`` wants them too."""
        ready, left, failed = self._ready(radars, located)
        key = (receiver, sorted((place, id(table)) for _, place, table in ready))
        with self._floor_lock:
            known, floor = self._floor
            if known != key:
                floor = work_out_floor([(place, table) for _, place, table in ready], receiver)
                self._floor = (key, floor)
        return {**floor, "left": left, "failed": failed}

    def _ready(self, radars: Iterable[tuple[int, float, float]],
               located: Optional[Iterable[tuple[int, float, float]]] = None) -> tuple[list[tuple[int, Place, np.ndarray]], int, int]:
        """The radars worked out, with their place and table, how many are left, and how many of
        those had ground that could not be read. Starts on those left, and on all ``located``."""
        radars = [(radar, (round(lat, 5), round(lon, 5))) for radar, lat, lon in radars]
        wanted = [place for _, place in radars] if located is None else [(round(lat, 5), round(lon, 5)) for _, lat, lon in located]
        ready, left, failed = [], 0, 0
        with self._lock:
            if self._tables is None:
                self._tables = self._load()
            self._wanted = wanted
            for radar, place in radars:
                table = self._find(place)
                if table is not None:
                    ready.append((radar, place, table))
                    continue
                left += 1
                failed += any(_near(known, place) for known in self._failed)
            if self._worker is None and self._next() is not None:
                self._worker = threading.Thread(target=self._run, name="radar-horizons", daemon=True)
                self._worker.start()
        return ready, left, failed

    def seen_from(self, radar: Place, aircraft: dict) -> Optional[list]:
        """Those of the aircraft (key: latitude, longitude, altitude in feet) in clear sight of a radar.
        None if that radar is not worked out; this does not start it."""
        with self._lock:
            if self._tables is None:
                self._tables = self._load()
            table = self._find((round(radar[0], 5), round(radar[1], 5)))
        if table is None:
            return None
        seen = []
        for key, (lat, lon, alt_ft) in aircraft.items():
            row = min(int(alt_ft // STEP_FT), len(ALTITUDES_FT)) - 1
            if row >= 0 and haversine_nm(*radar, lat, lon) * 10 <= table[row, round(bearing_deg(*radar, lat, lon)) % 360]:
                seen.append(key)
        return seen

    def _run(self) -> None:
        done = 0
        while True:
            with self._lock:
                place = self._next()
                if place is None or not terrain.config.TERRAIN_ENABLED:
                    self._worker = None
                    if done:
                        self._forget_unused()
                        log.info("Radar horizons: worked out %d", done)
                    return
            table = None
            try:
                table = self._work_out(*place)
                path = self._file(place)
                part = path.with_suffix(".tmp")
                part.write_bytes(gzip.compress(table.astype("<u2").tobytes()))
                os.replace(part, path)
            except TileMissing as exc:
                log.warning("Radar horizon at %.3f, %.3f waits for elevation data: %s", *place, exc)
            except OSError as exc:
                log.warning("Radar horizon at %.3f, %.3f could not be saved: %s", *place, exc)
            except Exception:
                log.exception("Radar horizon at %.3f, %.3f failed", *place)
            with self._lock:
                if table is None:
                    self._failed[place] = time.monotonic()
                else:
                    done += 1
                    self._tables[place] = table
                    self._failed = {known: at for known, at in self._failed.items() if not _near(known, place)}

    def _forget_unused(self) -> None:
        """Drop the places where no radar stands any more. Call with the lock held."""
        for known in [known for known in self._tables if not any(_near(known, place) for place in self._wanted)]:
            del self._tables[known]
            _remove(self._file(known))
        for path in self._dir().glob("*.bin.gz"):
            if _EARLIER.fullmatch(path.name):
                _remove(path)


def _remove(path) -> None:
    try:
        path.unlink(missing_ok=True)
    except OSError as exc:
        log.warning("%s could not be removed: %s", path.name, exc)


horizons = Horizons()
