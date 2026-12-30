"""How late each MLAT network's fixes come, kept in the database: learning it again after a restart takes several aircraft."""
from __future__ import annotations

import sqlite3
import time

KEPT_DAYS = 7  # a network not learned from for this long may have changed


def ensure_schema(conn: sqlite3.Connection) -> None:
    conn.execute("CREATE TABLE IF NOT EXISTS mlat_delays (source TEXT PRIMARY KEY, delay_s REAL NOT NULL, ts REAL NOT NULL)")


def save(conn: sqlite3.Connection, delays: dict[str, tuple[float, float]]) -> None:
    """delays: by network, the seconds and when they were last learned."""
    conn.executemany("REPLACE INTO mlat_delays VALUES (?, ?, ?)", [(s, *known) for s, known in delays.items()])


def load(conn: sqlite3.Connection) -> dict[str, tuple[float, float]]:
    return {source: (delay, ts) for source, delay, ts in conn.execute(
        "SELECT source, delay_s, ts FROM mlat_delays WHERE ts > ?", (time.time() - KEPT_DAYS * 86400,))}
