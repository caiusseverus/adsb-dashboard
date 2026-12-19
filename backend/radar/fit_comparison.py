"""Durable shadow series. Fit sequence is authoritative even for equal timestamps."""

import json
import logging
import math
import sqlite3
import time

from .fit_estimators import estimate
from .geo import _haversine_nm_simple

log = logging.getLogger(__name__)
_MAX_POINTS = 3000


def ensure_schema(conn: sqlite3.Connection) -> None:
    conn.execute("""
        CREATE TABLE IF NOT EXISTS radar_fit_comparison (
            track_id INTEGER NOT NULL, model INTEGER NOT NULL, seq INTEGER NOT NULL,
            ts REAL NOT NULL, lat REAL NOT NULL, lon REAL NOT NULL,
            base_lat REAL NOT NULL, base_lon REAL NOT NULL,
            n INTEGER, result TEXT,
            PRIMARY KEY (track_id, model, seq)
        ) WITHOUT ROWID
    """)
    conn.execute("""CREATE INDEX IF NOT EXISTS radar_comparison_pending
                    ON radar_fit_comparison(track_id, model) WHERE result IS NULL""")


def record(conn: sqlite3.Connection, track_id: int, samples: list) -> None:
    """Append in the same transaction as the track, before releasing the pending buffer."""
    if samples:
        conn.executemany("""
            INSERT INTO radar_fit_comparison (track_id, seq, model, ts, lat, lon, base_lat, base_lon)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?) ON CONFLICT(track_id, model, seq) DO NOTHING
        """, ((track_id, *sample) for sample in samples))


def advance(conn: sqlite3.Connection) -> None:
    pending = conn.execute("""SELECT DISTINCT track_id, model FROM radar_fit_comparison
                              WHERE result IS NULL""").fetchall()
    for track_id, model in pending:
        try:
            _advance_series(conn, track_id, model)
        except Exception:
            log.exception("Comparison for radar %s model %s deferred", track_id, model)


def _advance_series(conn: sqlite3.Connection, track_id: int, model: int) -> None:
    # Keep only the latest checkpoint in memory. The geometric median needs
    # every position, but previous iterations and Kalman updates need no replay.
    key = track_id, model
    last = conn.execute("""SELECT seq, result FROM radar_fit_comparison
                           WHERE track_id=? AND model=? AND result IS NOT NULL
                           ORDER BY seq DESC LIMIT 1""", key).fetchone()
    seq, previous = (last[0], json.loads(last[1])) if last else (0, None)
    points = [(lat, lon) for lat, lon in conn.execute(
        """SELECT lat, lon FROM radar_fit_comparison WHERE track_id=? AND model=? AND seq<=?
           ORDER BY seq""", (*key, seq))]
    updates = []
    for number, lat, lon in conn.execute(
        """SELECT seq, lat, lon FROM radar_fit_comparison WHERE track_id=? AND model=? AND seq>?
           ORDER BY seq""", (*key, seq)):
        points.append((lat, lon))
        previous = estimate(points, previous)
        updates.append((len(points), json.dumps(previous, allow_nan=False), *key, number))
    with conn:
        conn.executemany("""UPDATE radar_fit_comparison SET n=?, result=?
                            WHERE track_id=? AND model=? AND seq=? AND result IS NULL""", updates)


def history(conn: sqlite3.Connection, track_id: int, hours: int, reference: tuple | None) -> dict:
    """Score the latest model with one current reference across the whole time range."""
    last = conn.execute("""SELECT model, n FROM radar_fit_comparison
                           WHERE track_id=? AND result IS NOT NULL ORDER BY seq DESC LIMIT 1""",
                        (track_id,)).fetchone()
    model, total = last if last else (None, 0)
    start = time.time() - hours * 3600 if hours else -math.inf
    key = track_id, model, start, total
    count = conn.execute("""SELECT count(*) FROM radar_fit_comparison
                            WHERE track_id=? AND model=? AND ts>=? AND n<=?""", key).fetchone()[0]
    stride = max(1, math.ceil(count / _MAX_POINTS))
    points = []
    for i, (ts, n, lat, lon, result) in enumerate(conn.execute(
        """SELECT ts, n, base_lat, base_lon, result FROM radar_fit_comparison
           WHERE track_id=? AND model=? AND ts>=? AND n<=? ORDER BY ts, seq""", key)):
        if i % stride and i != count - 1:
            continue
        estimates = json.loads(result)
        estimates["roll20"] = (lat, lon)
        origin = reference or estimates["roll20"]
        distances = {name: 1852 * _haversine_nm_simple(*origin, *estimates[name])
                     for name in ("roll20", "roll100", "geomed", "kalman")}
        points.append(dict(ts=ts, n=n, **distances))
    return dict(points=points, total=total, model=model, sampled=stride > 1,
                reference=reference, pinned=reference is not None)
