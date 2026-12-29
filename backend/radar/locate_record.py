"""The accuracy record: every comparison of a place with a known position, kept RECORD_DAYS.

One row per check, so that any later question can be asked of it. A row has where ADS-B or MLAT had the
aircraft, how far off the place was and how far out that known position may itself be (MLAT's time is not exact), and
never the aircraft's address. Failed tries are kept too, as the
share placed means nothing without them. Aircraft that nothing else can place have only the outcome.
"""
from __future__ import annotations

import hashlib
import math
import sqlite3
import threading
import time
from collections import deque
from itertools import chain
from pathlib import Path

import numpy as np

RECORD_DAYS = 30
WAITING = 20_000           # most checks held for the database: about half a day
COLUMNS = ("ts", "source", "lat", "lon", "altitude_ft", "grade", "reason", "range_radars", "bearing_radars",
           "error_km", "expected_km", "version", "known_error_km")
HEIGHTS = {"low": (-math.inf, 10_000), "middle": (10_000, 25_000), "high": (25_000, math.inf)}  # ft, lower edge in
RANGES = {"0": (0, 0), "1": (1, 1), "2": (2, 2), "3-4": (3, 4), "5+": (5, 99)}  # radars giving range
BASES = "measured", "followed", "carried", "clusters", "combined"  # a placed check's reason; none is measured
CELL_DEG = 0.45  # of latitude, 50 km
METHOD_FILES = ("aircraft_pulses", "pulse_cycle", "aircraft_ranging", "aircraft_solver", "aircraft_clusters",
                "aircraft_combined", "aircraft_locator")


def method_version() -> str:
    """Changes by itself whenever the way places are found does."""
    here = Path(__file__).parent
    source = b"".join((here / f"{name}.py").read_bytes() for name in METHOD_FILES)
    return hashlib.sha1(source).hexdigest()[:8]


class WaitingChecks:
    """Checks on their way to the database. Any thread may add; they outlast the locator that made them."""

    def __init__(self):
        self._rows: deque[dict] = deque(maxlen=WAITING)
        self._lock = threading.Lock()
        self._saving = threading.Lock()

    def append(self, row: dict) -> None:
        with self._lock:
            self._rows.append(row)

    def save(self, write) -> None:
        """Hand those waiting to write(rows). They wait for the next time if it fails."""
        with self._saving:  # a write that shutdown gave up on can still be at work
            with self._lock:
                rows, self._rows = list(self._rows), deque(maxlen=WAITING)
            if not rows:
                return
            try:
                write(rows)
            except BaseException:
                with self._lock:
                    self._rows = deque((*rows, *self._rows), maxlen=WAITING)
                raise


def ensure_schema(conn: sqlite3.Connection) -> None:
    conn.execute("""
        CREATE TABLE IF NOT EXISTS locate_checks (
            ts INTEGER NOT NULL, source TEXT NOT NULL, lat REAL, lon REAL, altitude_ft INTEGER,
            grade TEXT NOT NULL, reason TEXT, range_radars INTEGER NOT NULL, bearing_radars INTEGER NOT NULL,
            error_km REAL, expected_km REAL, version TEXT NOT NULL, known_error_km REAL
        )""")
    if "known_error_km" not in {row[1] for row in conn.execute("PRAGMA table_info(locate_checks)")}:
        conn.execute("ALTER TABLE locate_checks ADD COLUMN known_error_km REAL")
    conn.execute("CREATE INDEX IF NOT EXISTS locate_checks_ts ON locate_checks(ts)")


def save(conn: sqlite3.Connection, rows: list[dict]) -> None:
    conn.executemany(f"INSERT INTO locate_checks ({','.join(COLUMNS)}) VALUES ({','.join('?' * len(COLUMNS))})",
                     [tuple(row.get(c) for c in COLUMNS) for row in rows])


def prune(conn: sqlite3.Connection) -> None:
    conn.execute("DELETE FROM locate_checks WHERE ts < ?", (int(time.time()) - RECORD_DAYS * 86400,))


def _figures(placed, error, expected) -> dict:
    known = error[~np.isnan(error)]
    cuts = np.percentile(known, (50, 90)) if len(known) else (None, None)
    return {"tried": len(placed), "placed": int(placed.sum()), "compared": len(known),
            "median_km": None if cuts[0] is None else round(float(cuts[0]), 3),
            "p90_km": None if cuts[1] is None else round(float(cuts[1]), 3),
            "within_expected": int((error <= expected).sum())}


def accuracy(conn: sqlite3.Connection, source: str, hours: int, height: str | None = None,
             latest_version: bool = False) -> dict:
    """How places compared with source ('adsb', 'mlat') turned out: in all, by hour, height, radars, area and
    what the place rests on."""
    since = int(time.time()) - hours * 3600
    where, args = "ts >= ?", [since]
    if latest_version:
        where += " AND version = (SELECT version FROM locate_checks ORDER BY ts DESC LIMIT 1)"
    if height:
        low, high = HEIGHTS[height]
        where, args = where + " AND altitude_ft >= ? AND altitude_ft < ?", [*args, low, high]
    cursor = conn.cursor()
    cursor.row_factory = None
    kinds = " ".join(f"WHEN '{name}' THEN {i}" for i, name in enumerate(BASES) if i)
    # Missing numbers come as infinity: the array is then filled without a step in Python for each one.
    rows = cursor.execute(f"""
        SELECT ts, lat, lon, IFNULL(altitude_ft, 9e999), grade IN ('good', 'rough'), range_radars,
               IFNULL(error_km, 9e999), IFNULL(expected_km, 9e999), IFNULL(known_error_km, 0),
               CASE reason {kinds} ELSE 0 END
        FROM locate_checks WHERE source = ? AND {where}""", [source, *args])
    table = np.fromiter(chain.from_iterable(rows), dtype=float).reshape(-1, 10)
    table[np.isinf(table)] = np.nan
    ts, lat, lon, feet, placed, ranges, error, expected, known, basis = table.T
    expected = np.hypot(expected, known)
    placed = placed.astype(bool)
    hour = ts // 3600 % 24

    def of(mask):
        return _figures(placed[mask], error[mask], expected[mask])

    south = np.floor(lat / CELL_DEG) * CELL_DEG
    wide = CELL_DEG / np.cos(np.radians(south + CELL_DEG / 2))  # so every cell is a square
    west = np.floor(lon / wide) * wide
    order = np.lexsort((west, south))
    corner = np.stack((south, west))[:, order]
    edges = np.flatnonzero((corner[:, 1:] != corner[:, :-1]).any(axis=0)) + 1
    cells = [{"south": round(south[i := part[0]], 4), "north": round(south[i] + CELL_DEG, 4),
              "west": round(west[i], 4), "east": round(west[i] + wide[i], 4), **of(part)}
             for part in np.split(order, edges) if len(part)]
    unknown = cursor.execute(f"""
        SELECT ts / 3600 % 24, COUNT(*), SUM(grade IN ('good', 'rough'))
        FROM locate_checks WHERE source = 'none' AND {where} GROUP BY 1 ORDER BY 1""", args).fetchall()
    return {
        "source": source, "first": int(ts.min()) if len(ts) else None, "all": of(slice(None)),
        "hours": [{"hour": h, **of(hour == h)} for h in range(24)],
        "heights": [{"height": name, **of((feet >= low) & (feet < high))} for name, (low, high) in HEIGHTS.items()]
        + [{"height": "unknown", **of(np.isnan(feet))}],
        "ranges": [{"radars": name, **of((ranges >= low) & (ranges <= high))} for name, (low, high) in RANGES.items()],
        "bases": [{"basis": name, **of(placed & (basis == i))} for i, name in enumerate(BASES)],
        "cells": cells,
        "unknown": [{"hour": h, "tried": n, "placed": p} for h, n, p in unknown],
    }
