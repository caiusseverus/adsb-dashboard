"""Finished days of coverage, summarised once for the flow map and the Directions graph.

A month is millions of samples, half a minute's reading on a Pi 4, and a finished day hardly
ever changes. A summary says what it was made from: samples that arrive late, a moved receiver
or another range limit leave it unused until it is made again. A day without a usable summary
is read from its samples, so the answers are the same either way.
"""
import json
import math
import sqlite3
import time
import zlib
from collections import defaultdict

import numpy as np

import config
from utils_geo import EARTH_RADIUS_NM

DAY = 86400
KEEP_DAYS = 32         # Directions compares with the 30 days before yesterday
GRID_DEG = 0.05        # the grid the flow map asks for
BANDS = ("all", "low", "high")
_BLOCK_ROWS = 50_000
_COLUMNS = 1 << 20     # more than the cells in a full circle of longitude at any grid size offered


def ensure_schema(conn: sqlite3.Connection) -> None:
    conn.execute("""
        CREATE TABLE IF NOT EXISTS coverage_day_summaries (
            day INTEGER PRIMARY KEY, revision INTEGER NOT NULL, lat REAL, lon REAL,
            max_range_nm REAL NOT NULL, cells BLOB, directions TEXT NOT NULL
        )""")


def prune(conn: sqlite3.Connection) -> None:
    conn.execute("DELETE FROM coverage_day_summaries WHERE day < ?",
                 (int(time.time()) // DAY * DAY - KEEP_DAYS * DAY,))


def _usable(conn, column: str, first: int, end: int) -> dict:
    """The stored column of each day from first up to end whose summary still holds."""
    # Every write of samples raises the revision of its hour.
    return dict(tuple(row) for row in conn.execute(f"""
        SELECT day, {column} FROM coverage_day_summaries AS s
        WHERE day >= ? AND day < ? AND lat IS ? AND lon IS ? AND max_range_nm = ?
          AND revision = (SELECT COALESCE(SUM(revision), 0) FROM coverage_heatmap_revisions
                          WHERE hour_ts >= s.day AND hour_ts < s.day + {DAY})
    """, (first, end, config.RECEIVER_LAT, config.RECEIVER_LON, config.MAX_RANGE_NM)))


# ---- flow map ----

def _merged(key, total, more_key, more_total):
    key, where = np.unique(np.concatenate([key, more_key]), return_inverse=True)
    return key, np.bincount(where, weights=np.concatenate([total, more_total])).astype(np.int64)


def _read_cells(conn, start: int, end: int | None, grid_deg: float):
    """Samples per grid cell. A cell is one number, its row times _COLUMNS plus its column."""
    rlat, rlon = config.RECEIVER_LAT, config.RECEIVER_LON
    sin_rlat, cos_rlat = math.sin(math.radians(rlat)), math.cos(math.radians(rlat))
    key = total = np.empty(0, np.int64)
    cursor = conn.cursor()
    cursor.row_factory = None
    cursor.execute(f"""
        SELECT bearing_deg, range_nm FROM coverage_samples
        WHERE ts >= ? {"" if end is None else "AND ts < ?"} AND range_nm > 0
    """, (start,) if end is None else (start, end))
    while block := cursor.fetchmany(_BLOCK_ROWS):
        bearing, r_nm = np.array(block, dtype=float).T
        # utils_geo.destination_point, for a whole block at once.
        b_rad, angle = np.radians(bearing), r_nm / EARTH_RADIUS_NM
        sin_lat = sin_rlat * np.cos(angle) + cos_rlat * np.sin(angle) * np.cos(b_rad)
        lat = np.degrees(np.arcsin(sin_lat))
        lon = rlon + np.degrees(np.arctan2(np.sin(b_rad) * np.sin(angle) * cos_rlat,
                                           np.cos(angle) - sin_rlat * sin_lat))
        cell = (np.floor(lat / grid_deg).astype(np.int64) * _COLUMNS
                + np.floor(lon / grid_deg).astype(np.int64) + _COLUMNS // 2)
        key, total = _merged(key, total, *np.unique(cell, return_counts=True))
    return key, total


def _packed(key, total) -> bytes:
    return zlib.compress(np.concatenate([np.diff(key, prepend=0), total]).astype("<i8").tobytes())


def _unpacked(blob: bytes):
    steps, total = np.frombuffer(zlib.decompress(blob), "<i8").reshape(2, -1)
    return np.cumsum(steps), total


def flow_cells(conn: sqlite3.Connection, cutoff: int, now: int, grid_deg: float):
    """Rows, columns and sample counts of the grid cells with traffic since cutoff."""
    today = now // DAY * DAY
    with _snapshot(conn):
        stored = _usable(conn, "cells", cutoff, today) if grid_deg == GRID_DEG else {}
        key = total = np.empty(0, np.int64)
        start = cutoff
        for day in sorted(stored):
            if start < day:
                key, total = _merged(key, total, *_read_cells(conn, start, day, grid_deg))
            key, total = _merged(key, total, *_unpacked(stored[day]))
            start = day + DAY
        key, total = _merged(key, total, *_read_cells(conn, start, None, grid_deg))
    rows, columns = np.divmod(key, _COLUMNS)
    return rows, columns - _COLUMNS // 2, total


# ---- Directions ----

def read_directions(conn: sqlite3.Connection, start: int, end: int, band: str) -> list:
    """For each 10 degrees heard: the sector, the distance 95% of its samples are within, and
    how many there are. Network positions are left out."""
    sectors = defaultdict(list)
    for sector, bucket, n in conn.execute("""
        SELECT CAST(bearing_deg / 10 AS INTEGER) AS sector,
               CAST(range_nm / 5 AS INTEGER) AS bucket, COUNT(*) AS n
        FROM coverage_samples
        WHERE ts >= ? AND ts < ? AND mlat = 0 AND range_nm > 0 AND range_nm <= ?
          AND bearing_deg >= 0 AND bearing_deg < 360
          AND (? = 'all' OR (? = 'low' AND altitude < 10000)
               OR (? = 'high' AND altitude >= 25000))
        GROUP BY sector, bucket ORDER BY sector, bucket
    """, (start, end, config.MAX_RANGE_NM, band, band, band)):
        sectors[sector].append((bucket * 5 + 2.5, n))
    result = []
    for sector, hist in sectors.items():
        total = sum(n for _, n in hist)
        cumulative = 0
        for distance, n in hist:
            cumulative += n
            if cumulative * 100 >= total * 95:
                result.append((sector, distance, total))
                break
    return result


def daily_directions(conn: sqlite3.Connection, first: int, end: int, band: str) -> dict:
    """The distance and count of each whole day from first up to end, by sector."""
    result = defaultdict(list)
    with _snapshot(conn):
        stored = _usable(conn, "directions", first, end)
        for day in range(first, end, DAY):
            found = (json.loads(stored[day])[band] if day in stored
                     else read_directions(conn, day, day + DAY, band))
            for sector, distance, count in found:
                result[sector].append((distance, count))
    return result


# ---- making them ----

class _snapshot:
    """Summaries and samples as they were at one moment, also while others write."""

    def __init__(self, conn):
        self.conn, self.opened = conn, not conn.in_transaction

    def __enter__(self):
        if self.opened:
            self.conn.execute("BEGIN")

    def __exit__(self, *_):
        if self.opened:
            self.conn.rollback()  # only read


def prepare_one(conn: sqlite3.Connection) -> bool:
    """Summarise the newest finished day that needs it. False if none does."""
    today = int(time.time()) // DAY * DAY
    oldest = conn.execute("SELECT MIN(ts) FROM coverage_samples").fetchone()[0]
    if oldest is None:
        return False
    first = max(today - KEEP_DAYS * DAY, oldest // DAY * DAY)
    with _snapshot(conn):
        stored = _usable(conn, "revision", first, today)
        day = next((d for d in range(today - DAY, first - 1, -DAY) if d not in stored), None)
        if day is None:
            return False
        lat, lon, limit = config.RECEIVER_LAT, config.RECEIVER_LON, config.MAX_RANGE_NM
        revision = conn.execute("""
            SELECT COALESCE(SUM(revision), 0) FROM coverage_heatmap_revisions
            WHERE hour_ts >= ? AND hour_ts < ?""", (day, day + DAY)).fetchone()[0]
        cells = None
        if lat is not None and lon is not None:
            cells = _packed(*_read_cells(conn, day, day + DAY, GRID_DEG))
        directions = {band: read_directions(conn, day, day + DAY, band) for band in BANDS}
    if (lat, lon, limit) != (config.RECEIVER_LAT, config.RECEIVER_LON, config.MAX_RANGE_NM):
        return True  # changed while reading: the next round makes it
    with conn:
        conn.execute("INSERT OR REPLACE INTO coverage_day_summaries VALUES (?, ?, ?, ?, ?, ?, ?)",
                     (day, revision, lat, lon, limit, cells, json.dumps(directions)))
    return True
