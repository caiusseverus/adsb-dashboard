"""Durable shadow series. Fit sequence is authoritative even for equal timestamps."""

import heapq
import json
import logging
import math
import sqlite3
import time

from .fit_estimators import estimate
from .hourly_medians import HourlyMedians
from .info_centre import EVIDENCE_FIELDS, RULE, InfoCentre
from .quality_kalman import BLOCK_SECONDS, LOOKBACK, QualityHistory, quality_estimate
from .geo import _haversine_nm_simple

log = logging.getLogger(__name__)
_MAX_POINTS = 3000
WHOLE_DAYS = 90
_WHOLE_FITS = 101   # of each series, however old: what the filters look back over


# What the next fit's filters start from, and the rule its infoWeighted places follow. Only a series'
# newest completed row needs it.
_STATE = ("site_m", "kalman_p", "quality_state", "info_rule")

_COLUMNS = """
    track_id INTEGER NOT NULL, model INTEGER NOT NULL, seq INTEGER NOT NULL,
    ts REAL NOT NULL, lat REAL NOT NULL, lon REAL NOT NULL,
    base_lat REAL NOT NULL, base_lon REAL NOT NULL,
    n INTEGER, result TEXT, evidence TEXT,
    PRIMARY KEY (track_id, model, seq)
"""


def _dumps(value: dict) -> str:
    return json.dumps(value, allow_nan=False, separators=(",", ":"))


def _without_state(result: dict) -> dict:
    return {k: v for k, v in result.items() if k not in _STATE}


def ensure_schema(conn: sqlite3.Connection) -> None:
    # An ordinary table: rows of over 1 kB in a WITHOUT ROWID one left half of every page empty.
    conn.execute(f"CREATE TABLE IF NOT EXISTS radar_fit_comparison ({_COLUMNS})")
    if not any(row[1] == "evidence" for row in conn.execute("PRAGMA table_info(radar_fit_comparison)")):
        # Older prefixes have no recoverable native support. Do not infer it from fit timestamps.
        conn.execute("ALTER TABLE radar_fit_comparison ADD COLUMN evidence TEXT")
    # Fits past WHOLE_DAYS that the charts no longer show. The averages still count every one.
    conn.execute(f"""CREATE TABLE IF NOT EXISTS radar_fit_old (
        track_id INTEGER NOT NULL, model INTEGER NOT NULL, seq INTEGER NOT NULL,
        ts REAL NOT NULL, lat REAL NOT NULL, lon REAL NOT NULL, {", ".join(EVIDENCE_FIELDS)},
        PRIMARY KEY (track_id, model, seq)) WITHOUT ROWID""")
    _ensure_indexes(conn)
    _backfill(conn)


def _ensure_indexes(conn: sqlite3.Connection) -> None:
    conn.execute("""CREATE INDEX IF NOT EXISTS radar_comparison_pending
                    ON radar_fit_comparison(track_id, model) WHERE result IS NULL""")
    conn.execute("""CREATE INDEX IF NOT EXISTS radar_comparison_latest
                    ON radar_fit_comparison(track_id, seq DESC) WHERE result IS NOT NULL""")


def compact(conn: sqlite3.Connection) -> None:
    """Rebuild a table written before the filter state was kept on the newest row only."""
    conn.execute(f"CREATE TABLE radar_fit_comparison_new ({_COLUMNS})")
    paths = ", ".join(f"'$.{key}'" for key in _STATE)
    conn.execute(f"""
        INSERT INTO radar_fit_comparison_new
        SELECT track_id, model, seq, ts, lat, lon, base_lat, base_lon, n,
               CASE WHEN result IS NULL THEN NULL
                    WHEN seq = newest THEN json(result)
                    ELSE json_remove(result, {paths}) END,
               evidence
        FROM radar_fit_comparison JOIN (
            SELECT track_id, model, MAX(CASE WHEN result IS NOT NULL THEN seq END) AS newest
            FROM radar_fit_comparison GROUP BY track_id, model
        ) USING (track_id, model)
        ORDER BY track_id, model, seq
    """)
    conn.execute("DROP TABLE radar_fit_comparison")
    conn.execute("ALTER TABLE radar_fit_comparison_new RENAME TO radar_fit_comparison")
    _ensure_indexes(conn)


def _fits(conn: sqlite3.Connection, key: tuple, last: int = 2**62, after: int = 0):
    """(seq, ts, lat, lon, evidence, result) of a series' fits ``after`` one and up to ``last``, in sequence. Of an old
    fit the result is None and the evidence is what infoWeighted uses."""
    old = ((*row[:4], dict(zip(EVIDENCE_FIELDS, row[4:])), None) for row in conn.execute(
        f"""SELECT seq, ts, lat, lon, {", ".join(EVIDENCE_FIELDS)} FROM radar_fit_old
            WHERE track_id=? AND model=? AND seq>? AND seq<=? ORDER BY seq""", (*key, after, last)))
    whole = ((*row[:4], json.loads(row[4]) if row[4] else None, row[5]) for row in conn.execute(
        """SELECT seq, ts, lat, lon, evidence, result FROM radar_fit_comparison
           WHERE track_id=? AND model=? AND seq>? AND seq<=? ORDER BY seq""", (*key, after, last)))
    return heapq.merge(old, whole, key=lambda fit: fit[0])


def thin(conn: sqlite3.Connection) -> None:
    """Keep the last fit of each hour whole once it is WHOLE_DAYS old, and only the position and
    evidence that the averages need of the others."""
    now = time.time()
    cutoff = (now // 3600 - WHOLE_DAYS * 24) * 3600
    fields = ", ".join(EVIDENCE_FIELDS)
    for key in conn.execute("SELECT DISTINCT track_id, model FROM radar_fit_comparison").fetchall():
        key = tuple(key)
        done = conn.execute("SELECT MAX(seq) FROM radar_fit_old WHERE track_id=? AND model=?", key).fetchone()[0] or 0
        newest = conn.execute("""SELECT seq FROM radar_fit_comparison
                                 WHERE track_id=? AND model=? AND result IS NOT NULL
                                 ORDER BY seq DESC LIMIT 1 OFFSET ?""", (*key, _WHOLE_FITS - 1)).fetchone()
        if newest is None:
            continue
        hours: dict = {}
        for seq, ts in conn.execute("""SELECT seq, ts FROM radar_fit_comparison
                                       WHERE track_id=? AND model=? AND seq>? AND seq<? ORDER BY seq""",
                                    (*key, done, newest[0])):
            if cutoff <= ts <= now:
                break
            if ts < cutoff:  # one from the future had a wrong clock, and stays whole
                hours.setdefault(ts // 3600, []).append(seq)
        moving = [(*key, seq) for seqs in hours.values() for seq in seqs[:-1]]
        fits = []
        for row in moving:
            seq, ts, lat, lon, evidence = conn.execute(
                """SELECT seq, ts, lat, lon, evidence FROM radar_fit_comparison
                   WHERE track_id=? AND model=? AND seq=?""", row).fetchone()
            evidence = json.loads(evidence) if evidence else {}
            fits.append((*key, seq, ts, lat, lon, *map(evidence.get, EVIDENCE_FIELDS)))
        conn.executemany(f"""INSERT INTO radar_fit_old (track_id, model, seq, ts, lat, lon, {fields})
                             VALUES ({", ".join("?" * (6 + len(EVIDENCE_FIELDS)))})""", fits)
        conn.executemany("DELETE FROM radar_fit_comparison WHERE track_id=? AND model=? AND seq=?", moving)


def drop(conn: sqlite3.Connection, track_ids: list[int]) -> None:
    for table in ("radar_fit_comparison", "radar_fit_old"):
        conn.executemany(f"DELETE FROM {table} WHERE track_id = ?", [(i,) for i in track_ids])


def _newest(conn: sqlite3.Connection, key: tuple) -> tuple[int, dict] | None:
    """(seq, result) of a series' newest completed row."""
    row = conn.execute("""SELECT seq, result FROM radar_fit_comparison
                          WHERE track_id=? AND model=? AND result IS NOT NULL
                          ORDER BY seq DESC LIMIT 1""", key).fetchone()
    return (row[0], json.loads(row[1])) if row else None


def _backfill(conn: sqlite3.Connection) -> None:
    """Add estimators to rows completed before they existed, and redo infoWeighted places that follow
    an earlier rule. Preserve the others and pending work.

    A series is always filled in one go, so its newest completed row tells whether anything is missing.
    """
    keys = [tuple(row) for row in conn.execute("SELECT DISTINCT track_id, model FROM radar_fit_comparison")]
    for key in keys:
        newest = _newest(conn, key)
        if newest is None:
            continue
        missing = {"hourly", "infoWeighted", "quality", "qualityKalman", "quality_state"} - newest[1].keys()
        if newest[1].get("info_rule") != RULE:
            missing.add("infoWeighted")
        if missing:
            _backfill_series(conn, key, newest[0], missing)


def _backfill_series(conn: sqlite3.Connection, key: tuple, last: int, missing: set) -> None:
    hourly, history, info = HourlyMedians(), QualityHistory(), InfoCentre()
    points = []
    previous = None
    updates = []
    for seq, ts, lat, lon, evidence, result in _fits(conn, key, last):
        saved = json.loads(result) if result else {}
        found = {}
        if "hourly" in missing:
            hourly.add(ts, lat, lon)
            if "hourly" not in saved:
                found["hourly"] = hourly.position()
        if "infoWeighted" in missing:
            info.add(lat, lon, evidence)
            found.update(infoWeighted=info.position(), info_rule=RULE)
        if missing & {"quality", "qualityKalman", "quality_state"}:
            # Each step needs the state left by the one before, which rows do not keep.
            points.append((lat, lon))
            previous = quality_estimate(points, history.score(ts, evidence), previous)
            found.update((k, v) for k, v in previous.items() if k not in saved)
        if found and result:
            saved.update(found)
            updates.append((_dumps(saved if seq == last else _without_state(saved)), *key, seq))
    conn.executemany("""UPDATE radar_fit_comparison SET result=?
                        WHERE track_id=? AND model=? AND seq=?""", updates)


def record(conn: sqlite3.Connection, track_id: int, samples: list) -> None:
    """Append in the same transaction as the track, before releasing the pending buffer."""
    if samples:
        conn.executemany("""
            INSERT INTO radar_fit_comparison (track_id, seq, model, ts, lat, lon, base_lat, base_lon, evidence)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?) ON CONFLICT(track_id, model, seq) DO NOTHING
        """, ((track_id, *sample[:-1], _dumps(sample[-1]))
              for sample in samples))


def found_times(conn: sqlite3.Connection) -> dict[int, list[float]]:
    """When each radar's stored fits were made, by radar."""
    found: dict[int, list[float]] = {}
    for track_id, ts in conn.execute("SELECT track_id, ts FROM radar_fit_comparison "
                                     "UNION SELECT track_id, ts FROM radar_fit_old ORDER BY 1, 2"):
        found.setdefault(track_id, []).append(ts)
    return found


def join(conn: sqlite3.Connection, track_id: int, gone: list[int], last: int) -> None:
    """Give the fits of radars merged into this one to it, in the order they were heard.

    ``last`` is how many fits the radar now has: the next one is numbered from there. The estimates
    are worked out again over all of them (``advance``).
    """
    def numbered(track: int, table: str):
        return conn.execute(f"SELECT ts, model, seq FROM {table} WHERE track_id=? ORDER BY seq", (track,)).fetchall()

    tables = ("radar_fit_comparison", "radar_fit_old")
    # Each radar's own sequence holds, even where its times do not.
    fits = list(heapq.merge(*(
        heapq.merge(*([(seq, ts, model, track, table) for ts, model, seq in numbered(track, table)] for table in tables))
        for track in (track_id, *gone)
    ), key=lambda fit: fit[1]))
    first = max(last, len(fits)) - len(fits) + 1
    for table in tables:
        # Negative until all have moved, as two radars' numbers overlap.
        conn.executemany(f"UPDATE {table} SET track_id=?, seq=? WHERE track_id=? AND model=? AND seq=?", (
            (track_id, -n, track, model, seq)
            for n, (seq, _, model, track, name) in enumerate(fits, first) if name == table))
        conn.execute(f"UPDATE {table} SET seq=-seq WHERE track_id=? AND seq<0", (track_id,))
    conn.execute("UPDATE radar_fit_comparison SET n=NULL, result=NULL WHERE track_id=?", (track_id,))


class _Series:
    """One radar's completed fits of one model, as the estimators need them for the next fit."""

    def __init__(self, conn: sqlite3.Connection, key: tuple, seq: int, previous: dict | None, since: float) -> None:
        self.seq = seq            # newest completed fit
        self.previous = previous  # its result
        self.since = since        # fits heard before this are left out of the quality history
        self.points: list[tuple[float, float]] = []
        self.hourly = HourlyMedians()
        self.quality = QualityHistory()
        self.info = InfoCentre()
        for _, ts, lat, lon, evidence, _ in _fits(conn, key, seq):
            self.hourly.add(ts, lat, lon)
            self.info.add(lat, lon, evidence)
            if evidence and ts >= since:
                self.quality.add(ts, evidence)
            self.points.append((lat, lon))

    def add(self, seq: int, ts: float, lat: float, lon: float, evidence: str | None) -> dict:
        evidence = json.loads(evidence) if evidence else None
        self.points.append((lat, lon))
        extra = quality_estimate(self.points, self.quality.score(ts, evidence), self.previous)
        result = estimate(self.points, self.previous)
        result.update(extra)
        self.info.add(lat, lon, evidence)
        result.update(infoWeighted=self.info.position(), info_rule=RULE)
        self.hourly.add(ts, lat, lon)
        result["hourly"] = self.hourly.position()
        self.seq, self.previous = seq, result
        return result


def advance(conn: sqlite3.Connection, running: dict | None = None) -> None:
    """Complete the pending fits. ``running`` keeps each series between calls, so that a new fit
    does not read back all the earlier ones; pass the same dict every time, for one database."""
    running = {} if running is None else running
    pending = conn.execute("""SELECT DISTINCT track_id, model FROM radar_fit_comparison
                              WHERE result IS NULL""").fetchall()
    for track_id, model in pending:
        try:
            _advance_series(conn, (track_id, model), running)
        except Exception:
            log.exception("Comparison for radar %s model %s deferred", track_id, model)


def _advance_series(conn: sqlite3.Connection, key: tuple, running: dict) -> None:
    # Out of the dict until its results are saved: a failure part way must start from the table.
    series = running.pop(key, None)
    newest = conn.execute("""SELECT MAX(seq) FROM radar_fit_comparison
                             WHERE track_id=? AND model=? AND result IS NOT NULL""", key).fetchone()[0] or 0
    # With old fits among them after a join: they count too.
    pending = [(*row[:4], _dumps(row[4]) if row[4] else None) for row in _fits(conn, key, after=newest)]
    if not pending:
        return
    # Only the fits within reach of the pending ones count for quality. A clock
    # step can put the earliest timestamp anywhere in this batch.
    since = (min(row[1] for row in pending) // BLOCK_SECONDS - LOOKBACK) * BLOCK_SECONDS
    if series is None or series.seq != newest or since < series.since:
        series = _Series(conn, key, *(_newest(conn, key) or (0, None)), since)
    before = series.seq, series.previous
    updates = []
    for number, ts, lat, lon, evidence in pending:
        result = series.add(number, ts, lat, lon, evidence)
        updates.append((len(series.points), result, *key, number))
    with conn:
        conn.executemany("""UPDATE radar_fit_comparison SET n=?, result=?
                            WHERE track_id=? AND model=? AND seq=? AND result IS NULL""",
                         ((n, _dumps(result if number == series.seq else _without_state(result)), *key, number)
                          for n, result, *_, number in updates))
        if before[1] is not None:
            conn.execute("UPDATE radar_fit_comparison SET result=? WHERE track_id=? AND model=? AND seq=?",
                         (_dumps(_without_state(before[1])), *key, before[0]))
    running[key] = series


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
