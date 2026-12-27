"""The blocks radars are placed by from their pulses (pulse_place.py) in the database."""
from __future__ import annotations

import sqlite3
import time

import numpy as np

# Kept by number: a radar heard seldom keeps its place, and one heard all day adds no work. Blocks end after half an
# hour when it is busy, else after up to 90 minutes, and at night many tell too little.
KEPT, KEPT_DAYS = 60, 90
COLUMNS = ("ts", "radar_id", "code", "lat", "lon", "from_listed_km", "length_s", "replies", "aircraft", "directions_deg",
           "in_step", "turn_s", "turn_off", "cycle_us", "pulses", "left_us", "rx_lat", "rx_lon")
_UPPER = np.triu_indices(8)              # the equations are symmetric
_NUMBERED = "SELECT rowid, ROW_NUMBER() OVER (PARTITION BY radar_id ORDER BY ts DESC) AS n FROM radar_pulse_blocks"


def ensure_schema(conn: sqlite3.Connection) -> None:
    conn.execute("""
        CREATE TABLE IF NOT EXISTS radar_pulse_blocks (
            ts INTEGER NOT NULL, radar_id INTEGER NOT NULL, code INTEGER NOT NULL, lat REAL NOT NULL, lon REAL NOT NULL,
            from_listed_km REAL NOT NULL, length_s INTEGER NOT NULL, replies INTEGER NOT NULL,
            aircraft INTEGER NOT NULL, directions_deg INTEGER NOT NULL, in_step REAL NOT NULL, turn_s REAL NOT NULL,
            turn_off REAL, cycle_us REAL NOT NULL, pulses INTEGER NOT NULL, left_us REAL NOT NULL,
            rx_lat REAL NOT NULL, rx_lon REAL NOT NULL, equations BLOB NOT NULL
        )""")
    conn.execute("CREATE INDEX IF NOT EXISTS radar_pulse_blocks_ts ON radar_pulse_blocks(ts)")


def save(conn: sqlite3.Connection, rows: list[dict]) -> None:
    conn.executemany(f"INSERT INTO radar_pulse_blocks VALUES ({','.join('?' * (len(COLUMNS) + 1))})",
                     [(*(r[c] for c in COLUMNS), r["equations"][:, *_UPPER].astype("<f8").tobytes()) for r in rows])


def prune(conn: sqlite3.Connection) -> None:
    conn.execute("DELETE FROM radar_pulse_blocks WHERE ts < ? OR radar_id NOT IN (SELECT id FROM radar_tracks)",
                 (int(time.time()) - KEPT_DAYS * 86400,))
    conn.execute(f"DELETE FROM radar_pulse_blocks WHERE rowid IN (SELECT rowid FROM ({_NUMBERED}) WHERE n > ?)", (KEPT,))


def load(conn: sqlite3.Connection, receiver: tuple[float, float]) -> list[dict]:
    """The newest of each radar on the code it has now, oldest first, solved around this receiver position: one from
    elsewhere says nothing beside them."""
    out = []
    for *row, blob in conn.execute(
            f"SELECT {','.join(COLUMNS)}, equations FROM radar_pulse_blocks WHERE rx_lat = ? AND rx_lon = ? "
            f"AND rowid IN (SELECT rowid FROM ({_NUMBERED}) WHERE n <= ?) "
            "AND code = (SELECT iid FROM radar_tracks WHERE id = radar_id) ORDER BY ts", (*receiver, KEPT)):
        equations = np.zeros((3, 8, 8))
        equations[:, *_UPPER] = np.frombuffer(blob, "<f8").reshape(3, -1)
        out.append({**dict(zip(COLUMNS, row)),
                    "equations": equations + np.triu(equations, 1).transpose(0, 2, 1)})
    return out
