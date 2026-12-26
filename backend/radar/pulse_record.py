"""The radars' pulse sequences (aircraft_pulses.py) in the database, so that a restart need not learn them again."""
from __future__ import annotations

import json
import sqlite3
import time


def ensure_schema(conn: sqlite3.Connection) -> None:
    conn.execute("""
        CREATE TABLE IF NOT EXISTS radar_pulse_sequences (
            radar_id INTEGER PRIMARY KEY, code INTEGER NOT NULL, lat REAL NOT NULL, lon REAL NOT NULL,
            cycle_us REAL NOT NULL, slots TEXT NOT NULL, updated_ts INTEGER NOT NULL
        )""")


def save(conn: sqlite3.Connection, rows: list[dict], without=()) -> None:
    """without: ids of radars that have no sequence now; what was saved for them goes."""
    now = int(time.time())
    conn.executemany("REPLACE INTO radar_pulse_sequences VALUES (?, ?, ?, ?, ?, ?, ?)",
                     [(r["radar_id"], r["code"], r["lat"], r["lon"], r["cycle_us"], json.dumps(r["slots"]), now)
                      for r in rows])
    conn.executemany("DELETE FROM radar_pulse_sequences WHERE radar_id = ?", [(i,) for i in without])
    conn.execute("DELETE FROM radar_pulse_sequences WHERE radar_id NOT IN (SELECT id FROM radar_tracks)")


def load(conn: sqlite3.Connection) -> list[dict]:
    rows = conn.execute("SELECT radar_id, code, lat, lon, cycle_us, slots FROM radar_pulse_sequences")
    return [{**dict(zip(("radar_id", "code", "lat", "lon", "cycle_us"), row)), "slots": json.loads(row[5])}
            for row in rows]
