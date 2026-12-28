"""The blocks radars are placed by from shared pulses (pair_place.py) in the database."""
from __future__ import annotations

import sqlite3
import time

import numpy as np

KEPT, KEPT_DAYS = 60, 90                 # of each radar, as in pulse_place_record.py
COLUMNS = ("ts", "radar_id", "code", "lat", "lon", "from_listed_km", "length_s", "pairs", "kept", "aircraft",
           "turn_s", "turn_off", "near", "near_mine", "left_km", "alike", "rx_lat", "rx_lon")
_UPPER = np.triu_indices(6)              # the equations are symmetric
_NUMBERED = "SELECT rowid, ROW_NUMBER() OVER (PARTITION BY radar_id ORDER BY ts DESC) AS n FROM radar_pair_blocks"


def ensure_schema(conn: sqlite3.Connection) -> None:
    conn.execute("""
        CREATE TABLE IF NOT EXISTS radar_pair_blocks (
            ts INTEGER NOT NULL, radar_id INTEGER NOT NULL, code INTEGER NOT NULL, lat REAL NOT NULL, lon REAL NOT NULL,
            from_listed_km REAL NOT NULL, length_s INTEGER NOT NULL, pairs INTEGER NOT NULL, kept INTEGER NOT NULL,
            aircraft INTEGER NOT NULL, turn_s REAL NOT NULL, turn_off REAL, near INTEGER NOT NULL,
            near_mine INTEGER NOT NULL, left_km REAL NOT NULL, alike INTEGER, rx_lat REAL NOT NULL,
            rx_lon REAL NOT NULL, equations BLOB NOT NULL
        )""")
    conn.execute("CREATE INDEX IF NOT EXISTS radar_pair_blocks_ts ON radar_pair_blocks(ts)")


def save(conn: sqlite3.Connection, rows: list[dict]) -> None:
    """Each once, even if given twice, as when the server stops while it saves."""
    values = [(*(r[c] for c in COLUMNS), r["equations"][:, *_UPPER].astype("<f8").tobytes()) for r in rows]
    conn.executemany(f"INSERT INTO radar_pair_blocks SELECT {','.join('?' * (len(COLUMNS) + 1))} WHERE NOT EXISTS "
                     "(SELECT 1 FROM radar_pair_blocks WHERE ts = ? AND radar_id = ? AND equations = ?)",
                     [(*v, v[0], v[1], v[-1]) for v in values])


def prune(conn: sqlite3.Connection) -> None:
    conn.execute("DELETE FROM radar_pair_blocks WHERE ts < ? OR radar_id NOT IN (SELECT id FROM radar_tracks)",
                 (int(time.time()) - KEPT_DAYS * 86400,))
    conn.execute(f"DELETE FROM radar_pair_blocks WHERE rowid IN (SELECT rowid FROM ({_NUMBERED}) WHERE n > ?)", (KEPT,))


def load(conn: sqlite3.Connection, receiver: tuple[float, float]) -> list[dict]:
    """The newest of each radar on the code it has now, oldest first, solved around this receiver position. Not those that
    may be of a radar no longer listed: nobody can tell where that one stood."""
    out = []
    for *row, blob in conn.execute(
            f"SELECT {','.join(COLUMNS)}, equations FROM radar_pair_blocks WHERE rx_lat = ? AND rx_lon = ? "
            f"AND rowid IN (SELECT rowid FROM ({_NUMBERED}) WHERE n <= ?) "
            "AND code = (SELECT iid FROM radar_tracks WHERE id = radar_id) "
            "AND (alike IS NULL OR alike IN (SELECT id FROM radar_tracks)) ORDER BY ts", (*receiver, KEPT)):
        equations = np.zeros((3, 6, 6))
        equations[:, *_UPPER] = np.frombuffer(blob, "<f8").reshape(3, -1)
        out.append({**dict(zip(COLUMNS, row)),
                    "equations": equations + np.triu(equations, 1).transpose(0, 2, 1)})
    return out
