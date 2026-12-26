"""The winds worked out by wind.py in the database: one row for each cell and half hour, kept for 30 days."""
from __future__ import annotations

import json
import sqlite3
import time

RETENTION_DAYS = 30
_AIRCRAFT_DAYS = 90  # what was learned about an aircraft that is not heard again

_COLUMNS = ("band", "lat", "lon", "east", "north", "temperature", "aircraft", "spread", "weak")


def ensure_schema(conn: sqlite3.Connection) -> None:
    conn.execute("""
        CREATE TABLE IF NOT EXISTS wind_cells (
            ts INTEGER NOT NULL, band INTEGER NOT NULL, lat INTEGER NOT NULL, lon INTEGER NOT NULL,
            east REAL NOT NULL, north REAL NOT NULL, temperature REAL NOT NULL,
            aircraft INTEGER NOT NULL, spread REAL NOT NULL, weak INTEGER NOT NULL,
            PRIMARY KEY (ts, band, lat, lon)
        ) WITHOUT ROWID""")
    conn.execute("""
        CREATE TABLE IF NOT EXISTS wind_aircraft (
            icao INTEGER PRIMARY KEY, heading REAL NOT NULL, airspeed REAL NOT NULL,
            heading_var REAL NOT NULL, airspeed_var REAL NOT NULL, ts REAL NOT NULL
        )""")
    conn.execute("CREATE TABLE IF NOT EXISTS wind_shared (id INTEGER PRIMARY KEY CHECK (id = 1), model TEXT NOT NULL)")


def save(conn: sqlite3.Connection, ts: int, cells: list[tuple], model) -> None:
    """model holds the aircraft learned from in this half hour; None saves only the winds. After a restart or a
    change of the clock a half hour comes in parts: each cell keeps the one with more aircraft."""
    conn.executemany(f"""
        INSERT INTO wind_cells VALUES ({', '.join('?' * 10)}) ON CONFLICT DO UPDATE SET
            {', '.join(f'{name} = excluded.{name}' for name in _COLUMNS[3:])}
        WHERE excluded.aircraft >= wind_cells.aircraft""", [(ts, *cell) for cell in cells])
    if model is None:
        return
    conn.executemany("REPLACE INTO wind_aircraft VALUES (?, ?, ?, ?, ?, ?)",
                     [(i, *known) for i, known in model.aircraft.items()])
    conn.execute("REPLACE INTO wind_shared VALUES (1, ?)", (json.dumps({
        "lat": model.lat, "lon": model.lon, "shared": list(model.shared), "shared_cov": model.shared_cov.tolist()}),))


def load(conn: sqlite3.Connection):
    from wind import Model
    import numpy as np
    row = conn.execute("SELECT model FROM wind_shared").fetchone()
    saved = json.loads(row[0]) if row else {}
    if "shared_cov" not in saved:  # nothing yet, or from the first two builds
        return None
    aircraft = {r[0]: r[1:] for r in conn.execute(
        "SELECT icao, heading, airspeed, heading_var, airspeed_var, ts FROM wind_aircraft").fetchall()}
    return Model(saved["lat"], saved["lon"], np.array(saved["shared"]), np.array(saved["shared_cov"]), aircraft)


def clear_learned(conn: sqlite3.Connection) -> None:
    conn.execute("DELETE FROM wind_aircraft")
    conn.execute("DELETE FROM wind_shared")


def times(conn: sqlite3.Connection) -> list[int]:
    """The half hours with a wind, oldest first, stepping through the key instead of reading every row."""
    return [r[0] for r in conn.execute("""
        WITH RECURSIVE t(ts) AS (
            SELECT MIN(ts) FROM wind_cells
            UNION ALL SELECT (SELECT MIN(ts) FROM wind_cells WHERE ts > t.ts) FROM t WHERE t.ts IS NOT NULL
        ) SELECT ts FROM t WHERE ts IS NOT NULL""")]


def cells(conn: sqlite3.Connection, ts: int | None) -> tuple[int | None, list[dict]]:
    """One half hour, the latest without ts."""
    if ts is None:
        ts = conn.execute("SELECT MAX(ts) FROM wind_cells").fetchone()[0]
    rows = conn.execute(f"SELECT {', '.join(_COLUMNS)} FROM wind_cells WHERE ts = ?", (ts,)).fetchall()
    return ts, [dict(zip(_COLUMNS, row)) for row in rows]


def prune(conn: sqlite3.Connection) -> None:
    now = int(time.time())
    conn.execute("DELETE FROM wind_cells WHERE ts < ?", (now - RETENTION_DAYS * 86400,))
    conn.execute("DELETE FROM wind_aircraft WHERE ts < ?", (now - _AIRCRAFT_DAYS * 86400,))
