"""How much of what aircraft say is up to date here, sampled every few seconds.

The tracker keeps when each value was last heard, so nothing is done per message. Every sample counts
each airborne aircraft heard from in the last seconds once. Aircraft that send ADS-B are kept apart from the
others, which never give a place of their own.
"""
from __future__ import annotations

from bisect import bisect_left
from collections import deque
import sqlite3
from threading import Lock
import time

import msgpack

SAMPLE_S = 10
HEARD_S = 10.0           # an aircraft silent for longer has gone, or is out of reach
PLACE_S = 60.0           # its distance is taken from a place of its own this recent
# Value: how old it may be, in seconds. Kept apart from the settings for the map, so that history stays comparable.
LIMITS = {
    "position": 15, "altitude": 15, "gs": 15, "track": 15, "vertical_rate_fpm": 15,
    "heading_deg": 30, "airspeed_kts": 30, "selected_alt": 30, "callsign": 60, "squawk": 60,
}
VALUES = tuple(LIMITS)
COMPLETE = 4             # an aircraft with the first four up to date is complete
BANDS_NM = (50, 100, 150)
BANDS = len(BANDS_NM) + 2  # the last one: distance not known
_AGES = (0.5, 1, 1.5, 2, 3, 4, 5, 7, 10, 15, 20, 30, 45, 60)  # upper edges; older and never heard come after
KEEP_DAYS = 30           # as far back as Receiver > History goes
KEEP_TOTALS_DAYS = 365
VERSION = 1
_RECENT = 10             # minutes shown on Receiver > Now
_CLOCK_STEP_S = 5


class Group:
    """Counts of aircraft samples, by distance."""
    __slots__ = ("n", "complete", "fresh", "ages")

    def __init__(self):
        self.n = [0] * BANDS
        self.complete = [0] * BANDS
        self.fresh = [[0] * BANDS for _ in VALUES]
        self.ages = [[0] * (len(_AGES) + 1) for _ in VALUES]

    def add(self, band, ages):
        self.n[band] += 1
        complete = True
        for i, (age, limit) in enumerate(zip(ages, LIMITS.values())):
            self.ages[i][len(_AGES) if age is None else bisect_left(_AGES, age)] += 1
            if age is not None and age <= limit:
                self.fresh[i][band] += 1
            elif i < COMPLETE:
                complete = False
        self.complete[band] += complete

    def packed(self):
        return [self.n, self.complete, self.fresh]


class Minute:
    __slots__ = ("ts", "samples", "groups")

    def __init__(self, ts):
        self.ts = ts
        self.samples = 0
        self.groups = Group(), Group()  # sends ADS-B, does not


def band(distance):
    return BANDS - 1 if distance is None else bisect_left(BANDS_NM, distance)


def _typical(counts):
    """Median age, None where half the aircraft had nothing within the last edge."""
    half, before = sum(counts) / 2, 0
    if not half:
        return None
    for i, n in enumerate(counts[:-1]):
        if before + n >= half:
            low = _AGES[i - 1] if i else 0
            return round(low + (_AGES[i] - low) * (half - before) / n, 1)
        before += n
    return None


class Sampler:
    """One writer, the sampling loop. The page and the database read finished minutes only."""

    def __init__(self):
        self._open = None
        self._offset = None
        self._last = -1
        self._waiting = deque(maxlen=5)
        self._recent = deque(maxlen=_RECENT)
        self._lock = Lock()

    def add(self, values, now, mono):
        """``values``: for each aircraft whether it sends ADS-B, its distance or None, and its ages."""
        ts = int(now) // 60 * 60
        if self._offset is not None and abs(now - mono - self._offset) > _CLOCK_STEP_S:
            self._open = None  # its samples belong to another time
        self._offset = now - mono
        if self._open is not None and self._open.ts != ts:
            self.close()
        if ts <= self._last:
            return  # the clock was set back: this minute is counted already
        if self._open is None:
            self._open = Minute(ts)
        self._open.samples += 1
        for adsb, distance, ages in values:
            self._open.groups[not adsb].add(band(distance), ages)

    def close(self):
        minute, self._open = self._open, None
        if minute is not None:
            self._last = minute.ts
            with self._lock:
                self._waiting.append(minute)
                self._recent.append(minute)

    def save(self, write):
        """Hand each finished minute to ``write``; one that fails stays for the next time."""
        with self._lock:
            waiting = list(self._waiting)
        for minute in waiting:
            write(minute)
            with self._lock:
                if self._waiting and self._waiting[0] is minute:
                    self._waiting.popleft()

    def recent(self, now):
        """The last finished minutes together, None before the first."""
        with self._lock:
            minutes = [m for m in self._recent if now - 60 * (_RECENT + 1) <= m.ts <= now]
        if not minutes:
            return None
        samples = sum(m.samples for m in minutes)
        groups = []
        for which in (0, 1):
            parts = [m.groups[which] for m in minutes]
            groups.append({
                "n": _sum(p.n for p in parts), "complete": _sum(p.complete for p in parts),
                "values": {name: {
                    "fresh": _sum(p.fresh[i] for p in parts),
                    "age_s": _typical(_sum(p.ages[i] for p in parts)),
                } for i, name in enumerate(VALUES)},
            })
        return {"start": minutes[0].ts, "end": minutes[-1].ts + 60, "minutes": len(minutes),
                "samples": samples, "expected": len(minutes) * (60 // SAMPLE_S), "adsb": groups[0], "other": groups[1]}


sampler = Sampler()


def _sum(rows):
    return [sum(column) for column in zip(*rows)]


# ---- database ----

def ensure_schema(conn: sqlite3.Connection) -> None:
    # The totals are kept for a year, for the usual range; the counts by value and distance for a month.
    conn.execute("""
        CREATE TABLE IF NOT EXISTS freshness_minutes (
            ts INTEGER PRIMARY KEY, samples INTEGER NOT NULL, heard INTEGER NOT NULL,
            complete INTEGER NOT NULL, counts BLOB, version INTEGER NOT NULL
        )""")


def write(conn: sqlite3.Connection, minute: Minute) -> None:
    adsb = minute.groups[0]
    # A restart can split a minute. The part with more samples stands for it.
    conn.execute("""
        INSERT INTO freshness_minutes VALUES (?, ?, ?, ?, ?, ?)
        ON CONFLICT(ts) DO UPDATE SET samples = excluded.samples, heard = excluded.heard,
            complete = excluded.complete, counts = excluded.counts, version = excluded.version
        WHERE excluded.samples > samples
    """, (minute.ts, minute.samples, sum(adsb.n), sum(adsb.complete),
          msgpack.packb([g.packed() for g in minute.groups]), VERSION))


def prune(conn: sqlite3.Connection) -> None:
    now = int(time.time())
    conn.execute("DELETE FROM freshness_minutes WHERE ts < ?", (now - KEEP_TOTALS_DAYS * 86400,))
    conn.execute("UPDATE freshness_minutes SET counts = NULL WHERE ts < ? AND counts IS NOT NULL",
                 (now - KEEP_DAYS * 86400,))


def history(conn: sqlite3.Connection, start: int, end: int, step: int) -> list[dict]:
    """Counts of aircraft that send ADS-B, added up over each step. Steps without a recording have no counts."""
    points = [{"ts": ts, "minutes": 0} for ts in range(start, end, step)]
    for ts, blob in conn.execute(
            "SELECT ts, counts FROM freshness_minutes WHERE ts >= ? AND ts < ? AND counts IS NOT NULL AND version = ?",
            (start, end, VERSION)):
        n, complete, _ = msgpack.unpackb(blob)[0]
        point = points[(ts - start) // step]
        point["n"] = _sum((point["n"], n)) if point["minutes"] else n
        point["complete"] = _sum((point["complete"], complete)) if point["minutes"] else complete
        point["minutes"] += 1
    return points
