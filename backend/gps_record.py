"""The losses of GPS that gps_watch.py found, in the database, kept as long as the other events."""
from __future__ import annotations

import sqlite3
import time

import config
from gps_watch import EVENT_S, Drop

_COLUMNS = ("icao", "ts", "ts_last", "kind", "lat", "lon", "altitude", "recovered", "over", "event")


def ensure_schema(conn: sqlite3.Connection) -> None:
    conn.execute("""
        CREATE TABLE IF NOT EXISTS gps_drops (
            icao INTEGER NOT NULL, ts INTEGER NOT NULL, ts_last INTEGER NOT NULL, kind TEXT NOT NULL,
            lat REAL NOT NULL, lon REAL NOT NULL, altitude INTEGER,
            recovered INTEGER NOT NULL, over INTEGER NOT NULL, event INTEGER,
            PRIMARY KEY (icao, ts)
        ) WITHOUT ROWID""")
    conn.execute("CREATE INDEX IF NOT EXISTS idx_gps_drops_event ON gps_drops(event) WHERE event IS NOT NULL")
    conn.execute("""
        CREATE TABLE IF NOT EXISTS gps_hours (
            ts INTEGER PRIMARY KEY, sure INTEGER NOT NULL, unsure INTEGER NOT NULL, lost INTEGER NOT NULL,
            first INTEGER
        )""")
    if "first" not in {r[1] for r in conn.execute("PRAGMA table_info(gps_hours)").fetchall()}:
        conn.execute("ALTER TABLE gps_hours ADD COLUMN first INTEGER")


def save(conn: sqlite3.Connection, drops: list[tuple], hours: list[tuple]) -> None:
    conn.executemany(f"REPLACE INTO gps_drops ({', '.join(_COLUMNS)}) VALUES ({', '.join('?' * 10)})", drops)
    conn.executemany("""
        INSERT INTO gps_hours (ts, sure, unsure, lost, first) VALUES (?, ?, ?, ?, ?) ON CONFLICT DO UPDATE SET
            sure = sure + excluded.sure, unsure = unsure + excluded.unsure, lost = lost + excluded.lost,
            first = COALESCE(first, excluded.first)""", hours)


def row(drop: Drop) -> tuple:
    return tuple(getattr(drop, name) for name in _COLUMNS)


def load(conn: sqlite3.Connection, now: float) -> tuple[list[Drop], int]:
    """What a restart goes on with: the losses of a moment ago, all those of an event still on, and the number of
    the last event."""
    drops = [Drop(**{**dict(zip(_COLUMNS, r)), "recovered": bool(r[7]), "over": bool(r[8])}) for r in conn.execute(
        f"""SELECT {', '.join(_COLUMNS)} FROM gps_drops WHERE ts_last BETWEEN :since AND :now OR event IN (
                SELECT event FROM gps_drops WHERE event IS NOT NULL AND NOT over AND ts_last BETWEEN :since AND :now)
            ORDER BY ts, icao""", {"since": now - EVENT_S, "now": now}).fetchall()]
    return drops, conn.execute("SELECT COALESCE(MAX(event), 0) FROM gps_drops").fetchone()[0]


def events(conn: sqlite3.Connection, start: float, end: float) -> tuple[int | None, list[dict]]:
    """When watching began, and the losses of each event that was on in the period, the earliest first."""
    rows = conn.execute(f"""
        SELECT {', '.join('d.' + name for name in _COLUMNS)}, r.registration, r.type_code, r.operator
        FROM gps_drops d LEFT JOIN aircraft_registry r ON r.icao = printf('%06X', d.icao)
        WHERE d.event IN (SELECT event FROM gps_drops WHERE event IS NOT NULL
                          GROUP BY event HAVING MAX(ts_last) >= ? AND MIN(ts) < ?)
        ORDER BY d.ts, d.icao""", (start, end)).fetchall()
    names = (*_COLUMNS, "registration", "type_code", "operator")
    return (_since(conn), [dict(zip(names, r)) for r in rows])


def _since(conn: sqlite3.Connection) -> int | None:
    row = conn.execute("SELECT COALESCE(first, ts) FROM gps_hours ORDER BY ts LIMIT 1").fetchone()
    return row and row[0]


def prune(conn: sqlite3.Connection) -> None:
    if config.EVENT_RETENTION_DAYS > 0:
        cutoff = int(time.time()) - config.EVENT_RETENTION_DAYS * 86400
        # An event goes as a whole, when its last aircraft is old enough.
        conn.execute("""
            DELETE FROM gps_drops WHERE ts_last < :cutoff AND (event IS NULL OR event NOT IN (
                SELECT event FROM gps_drops WHERE event IS NOT NULL AND ts_last >= :cutoff))""", {"cutoff": cutoff})
        conn.execute("DELETE FROM gps_hours WHERE ts + 3600 <= ?", (cutoff,))
