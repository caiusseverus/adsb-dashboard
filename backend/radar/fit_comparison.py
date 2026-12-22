"""Durable shadow series. Fit sequence is authoritative even for equal timestamps."""

import json
import logging
import math
import sqlite3
import time

from .fit_estimators import estimate
from .hourly_medians import HourlyMedians
from .info_centre import InfoCentre
from .quality_kalman import BLOCK_SECONDS, LOOKBACK, QualityHistory, quality_estimate
from .geo import _haversine_nm_simple

log = logging.getLogger(__name__)
_MAX_POINTS = 3000


def ensure_schema(conn: sqlite3.Connection) -> None:
    conn.execute("""
        CREATE TABLE IF NOT EXISTS radar_fit_comparison (
            track_id INTEGER NOT NULL, model INTEGER NOT NULL, seq INTEGER NOT NULL,
            ts REAL NOT NULL, lat REAL NOT NULL, lon REAL NOT NULL,
            base_lat REAL NOT NULL, base_lon REAL NOT NULL,
            n INTEGER, result TEXT, evidence TEXT,
            PRIMARY KEY (track_id, model, seq)
        ) WITHOUT ROWID
    """)
    if not any(row[1] == "evidence" for row in conn.execute("PRAGMA table_info(radar_fit_comparison)")):
        # Older prefixes have no recoverable native support. Do not infer it from fit timestamps.
        conn.execute("ALTER TABLE radar_fit_comparison ADD COLUMN evidence TEXT")
    conn.execute("""CREATE INDEX IF NOT EXISTS radar_comparison_pending
                    ON radar_fit_comparison(track_id, model) WHERE result IS NULL""")
    conn.execute("""CREATE INDEX IF NOT EXISTS radar_comparison_latest
                    ON radar_fit_comparison(track_id, seq DESC) WHERE result IS NOT NULL""")
    _backfill_hourly(conn)
    _backfill_quality(conn)
    _backfill_info(conn)


def _backfill_info(conn):
    """Add the information-weighted centre to old checkpoints once. Preserve the other estimators."""
    series = conn.execute("""
        SELECT DISTINCT track_id, model FROM radar_fit_comparison
        WHERE result IS NOT NULL AND json_type(result, '$.infoWeighted') IS NULL
    """).fetchall()
    for key in series:
        info = InfoCentre()
        updates = []
        for seq, lat, lon, evidence, result in conn.execute("""
                SELECT seq, lat, lon, evidence, result FROM radar_fit_comparison
                WHERE track_id=? AND model=? AND result IS NOT NULL ORDER BY seq
                """, tuple(key)):
            info.add(lat, lon, json.loads(evidence) if evidence else None)
            saved = json.loads(result)
            if "infoWeighted" not in saved:
                saved["infoWeighted"] = info.position()
                updates.append((json.dumps(saved, allow_nan=False), *key, seq))
        conn.executemany("""UPDATE radar_fit_comparison SET result=?
                            WHERE track_id=? AND model=? AND seq=?""", updates)


def _backfill_quality(conn):
    """Upgrade completed prefixes once. Preserve earlier estimators and pending work."""
    series = conn.execute("""
        SELECT DISTINCT track_id, model FROM radar_fit_comparison
        WHERE result IS NOT NULL AND json_type(result, '$.quality_state') IS NULL
    """).fetchall()
    for key in series:
        history = QualityHistory()
        points = []
        previous = None
        updates = []
        for seq, ts, lat, lon, evidence, result in conn.execute("""
                SELECT seq, ts, lat, lon, evidence, result FROM radar_fit_comparison
                WHERE track_id=? AND model=? AND result IS NOT NULL ORDER BY seq
                """, tuple(key)):
            points.append((lat, lon))
            score = history.score(ts, json.loads(evidence) if evidence else None)
            saved = json.loads(result)
            if "quality_state" not in saved:
                saved.update(quality_estimate(points, score, previous))
                updates.append((json.dumps(saved, allow_nan=False), *key, seq))
            previous = saved
        conn.executemany("""UPDATE radar_fit_comparison SET result=?
                            WHERE track_id=? AND model=? AND seq=?""", updates)


def _backfill_hourly(conn):
    """Enrich old checkpoints without replaying or changing the four existing methods."""
    series = conn.execute("""
        SELECT DISTINCT track_id, model FROM radar_fit_comparison
        WHERE result IS NOT NULL AND json_type(result, '$.hourly') IS NULL
    """).fetchall()
    for key in series:
        hourly = HourlyMedians()
        updates = []
        for seq, ts, lat, lon, result in conn.execute("""
                SELECT seq, ts, lat, lon, result FROM radar_fit_comparison
                WHERE track_id=? AND model=? AND result IS NOT NULL ORDER BY seq
                """, tuple(key)):
            hourly.add(ts, lat, lon)
            saved = json.loads(result)
            if 'hourly' not in saved:
                saved['hourly'] = hourly.position()
                updates.append((json.dumps(saved, allow_nan=False), *key, seq))
        conn.executemany("""UPDATE radar_fit_comparison SET result=?
                            WHERE track_id=? AND model=? AND seq=?""", updates)


def record(conn: sqlite3.Connection, track_id: int, samples: list) -> None:
    """Append in the same transaction as the track, before releasing the pending buffer."""
    if samples:
        conn.executemany("""
            INSERT INTO radar_fit_comparison (track_id, seq, model, ts, lat, lon, base_lat, base_lon, evidence)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?) ON CONFLICT(track_id, model, seq) DO NOTHING
        """, ((track_id, *sample[:-1], json.dumps(sample[-1], allow_nan=False, separators=(",", ":")))
              for sample in samples))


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
    hourly = HourlyMedians()
    quality = QualityHistory()
    info = InfoCentre()
    pending = conn.execute(
        """SELECT seq, ts, lat, lon, evidence FROM radar_fit_comparison
           WHERE track_id=? AND model=? AND seq>? ORDER BY seq""", (*key, seq)).fetchall()
    if not pending:
        return
    # Only the fits within reach of the pending ones count for quality. A clock
    # step can put the earliest timestamp anywhere in this batch.
    since = (min(row[1] for row in pending) // BLOCK_SECONDS - LOOKBACK) * BLOCK_SECONDS
    points = []
    for ts, lat, lon, evidence in conn.execute(
        """SELECT ts, lat, lon, evidence FROM radar_fit_comparison
           WHERE track_id=? AND model=? AND seq<=? ORDER BY seq""", (*key, seq)):
        hourly.add(ts, lat, lon)
        evidence = json.loads(evidence) if evidence else None
        info.add(lat, lon, evidence)
        if evidence and ts >= since:
            quality.add(ts, evidence)
        points.append((lat, lon))
    updates = []
    for number, ts, lat, lon, evidence in pending:
        points.append((lat, lon))
        evidence = json.loads(evidence) if evidence else None
        score = quality.score(ts, evidence)
        extra = quality_estimate(points, score, previous)
        previous = estimate(points, previous)
        previous.update(extra)
        info.add(lat, lon, evidence)
        previous["infoWeighted"] = info.position()
        hourly.add(ts, lat, lon)
        previous["hourly"] = hourly.position()
        updates.append((len(points), json.dumps(previous, allow_nan=False), *key, number))
    with conn:
        conn.executemany("""UPDATE radar_fit_comparison SET n=?, result=?
                            WHERE track_id=? AND model=? AND seq=? AND result IS NULL""", updates)


def _positions(lat: float, lon: float, estimates: dict) -> dict:
    """Expose only estimated coordinates, never internal filter state."""
    methods = ("roll100", "geomed", "kalman", "hourly", "qualityKalman", "infoWeighted")
    return {"roll20": [lat, lon], **{k: estimates[k] for k in methods}}


def latest_positions(conn: sqlite3.Connection) -> list[dict]:
    """One indexed lookup per radar, even for tracks with multiple fit models."""
    rows = conn.execute("""
        SELECT c.track_id, c.n, c.ts, c.base_lat, c.base_lon, c.result
        FROM radar_tracks AS t
        -- Keep the small catalogue as the outer loop, avoiding a history scan.
        CROSS JOIN radar_fit_comparison AS c ON c.track_id = t.id
          AND (c.model, c.seq) = (
              SELECT model, seq FROM radar_fit_comparison
              WHERE track_id = t.id AND result IS NOT NULL
              ORDER BY seq DESC LIMIT 1
          )
    """)
    return [dict(id=track_id, n=n, ts=ts, positions=_positions(lat, lon, json.loads(result)))
            for track_id, n, ts, lat, lon, result in rows]


def history(conn: sqlite3.Connection, track_id: int, hours: int, reference: tuple | None,
            recent: bool = False) -> dict:
    """Score the latest model with one current reference across the whole time range."""
    last = conn.execute("""SELECT model, n FROM radar_fit_comparison
                           WHERE track_id=? AND result IS NOT NULL ORDER BY seq DESC LIMIT 1""",
                        (track_id,)).fetchone()
    model, total = last if last else (None, 0)
    start = time.time() - hours * 3600 if hours else -math.inf
    key = track_id, model, start, total
    query = """SELECT ts, n, base_lat, base_lon, result, lat, lon, evidence FROM radar_fit_comparison
               WHERE track_id=? AND model=? AND ts>=? AND n<=?"""
    if recent:
        # Trail points must stay consecutive even on tracks older than the chart cap.
        rows = reversed(conn.execute(query + " ORDER BY seq DESC LIMIT 20", key).fetchall())
        count, stride = 20, 1
    else:
        count = conn.execute("""SELECT count(*) FROM radar_fit_comparison
                                WHERE track_id=? AND model=? AND ts>=? AND n<=?""", key).fetchone()[0]
        stride = max(1, math.ceil(count / _MAX_POINTS))
        rows = conn.execute(query + " ORDER BY ts, seq", key)
    points = []
    for i, (ts, n, lat, lon, result, fit_lat, fit_lon, evidence) in enumerate(rows):
        if i % stride and i != count - 1:
            continue
        saved = json.loads(result)
        estimates = _positions(lat, lon, saved)
        origin = reference or estimates["roll20"]
        distances = {name: 1852 * _haversine_nm_simple(*origin, *estimates[name])
                     for name in estimates}
        points.append(dict(ts=ts, n=n, positions=estimates, fit=[fit_lat, fit_lon],
                           quality=saved["quality"], evidence=json.loads(evidence) if evidence else None,
                           **distances))
    return dict(points=points, total=total, model=model, sampled=stride > 1,
                reference=reference, pinned=reference is not None)
