"""How much of what aircraft say is up to date here, sampled every few seconds.

The tracker keeps when each value was last heard, so nothing is done per message. Every sample counts
each airborne aircraft heard from in the last seconds once. Aircraft that send ADS-B are kept apart from the
others, which never give a place of their own.

It also tells how many of the places sent are received. In the air a place is sent about every half second, so the
share of aircraft whose last one is at most JUST_S old, over the places sent in that time, is the share received.
That age is taken on the receiver's clock: a feed can arrive in bunches, up to seconds late.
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
VERSION = 2              # 1: without the places just received
JUST_S = 0.4             # the shortest time between two places
SENT_PER_S = 2
TRAFFIC_STEP = 20        # aircraft
MIN_TIMED = 100          # with fewer samples the share received says little
MIN_TRAFFIC_TIMED, MIN_TRAFFIC_MINUTES = 200, 10
MIN_SHARED_MINUTES = 60  # at the same traffic, for a comparison of two periods
_KNOWN = range(BANDS - 1)
FIGURES = ("range", "signal", "weak", "p90", "noise", "strong_pct", "per_aircraft", "rejected")  # of receiver_minutes
_RECENT = 10             # minutes shown on Receiver > Now
_CLOCK_STEP_S = 5


class Group:
    """Counts of aircraft samples, by distance."""
    __slots__ = ("n", "complete", "fresh", "ages", "timed", "just")

    def __init__(self):
        self.n = [0] * BANDS
        self.complete = [0] * BANDS
        self.fresh = [[0] * BANDS for _ in VALUES]
        self.ages = [[0] * (len(_AGES) + 1) for _ in VALUES]
        self.timed = [0] * BANDS
        self.just = [0] * BANDS

    def add(self, band, ages, since_place=None):
        self.n[band] += 1
        if since_place is not None:
            self.timed[band] += 1
            self.just[band] += since_place <= JUST_S
        complete = True
        for i, (age, limit) in enumerate(zip(ages, LIMITS.values())):
            self.ages[i][len(_AGES) if age is None else bisect_left(_AGES, age)] += 1
            if age is not None and age <= limit:
                self.fresh[i][band] += 1
            elif i < COMPLETE:
                complete = False
        self.complete[band] += complete

    def packed(self):
        return [self.n, self.complete, self.fresh, self.timed, self.just]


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
        """``values``: for each aircraft whether it sends ADS-B, its distance or None, its ages, and the
        receiver's time since its last place or None."""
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
        for adsb, distance, ages, since_place in values:
            self._open.groups[not adsb].add(band(distance), ages, since_place)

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
            "SELECT ts, counts FROM freshness_minutes WHERE ts >= ? AND ts < ? AND counts IS NOT NULL AND version <= ?",
            (start, end, VERSION)):
        n, complete, _, *places = msgpack.unpackb(blob)[0]
        point = points[(ts - start) // step]
        point["minutes"] += 1
        for name, counts in zip(("n", "complete", "timed", "just"), (n, complete, *places)):
            point[name] = _sum((point[name], counts)) if name in point else counts
    for point in points:
        if "timed" in point:
            point["received"] = received(point.pop("just"), point["timed"])
    return points


def received(just, timed, least=MIN_TIMED):
    """Percentage of the places sent that were received, for each distance; None with too little to go on."""
    return [round(min(100, 100 * j / n / (JUST_S * SENT_PER_S)), 1) if n >= least else None
            for j, n in zip(just[:-1], timed[:-1])]


def _traffic(conn: sqlite3.Connection, start: int, end: int) -> dict:
    """The minutes and counts of a period for each step of aircraft in the air, all that were heard."""
    steps = {}
    for ts, samples, blob in conn.execute(
            "SELECT ts, samples, counts FROM freshness_minutes WHERE ts >= ? AND ts < ? AND counts IS NOT NULL AND version = ?",
            (start, end, VERSION)):
        adsb, other = msgpack.unpackb(blob)
        step = steps.setdefault(int((sum(adsb[0]) + sum(other[0])) / samples // TRAFFIC_STEP),
                                {"ts": [], **{name: [0] * BANDS for name in ("n", "complete", "timed", "just")}})
        step["ts"].append(ts)
        for name, counts in (("n", adsb[0]), ("complete", adsb[1]), ("timed", adsb[3]), ("just", adsb[4])):
            step[name] = _sum((step[name], counts))
    return steps


def by_traffic(conn: sqlite3.Connection, start: int, end: int) -> list[dict]:
    """The share of places received against how many aircraft were in the air."""
    return [{"aircraft": i * TRAFFIC_STEP, "minutes": len(step["ts"]), "timed": step["timed"],
             "received": received(step["just"], step["timed"], MIN_TRAFFIC_TIMED)}
            for i, step in sorted(_traffic(conn, start, end).items()) if len(step["ts"]) >= MIN_TRAFFIC_MINUTES]


def _matched(cells, scale=1.0):
    """Both means over cells of (before, after, weight), each cell counting the same on either side."""
    weight = sum(w for *_, w in cells)
    return None if not weight else {
        side: round(scale * sum(cell[k] * cell[2] for cell in cells) / weight, 2) for k, side in enumerate(("before", "after"))}


def compare(conn: sqlite3.Connection, before: tuple[int, int], after: tuple[int, int]) -> dict:
    """Two periods at the same number of aircraft and, for what is counted by distance, the same distance.

    Traffic alone moves these figures by more than most changes to a receiver do. So only what both periods have is
    compared, and the smaller count of the two is the weight on both sides.
    """
    periods = [_traffic(conn, *period) for period in (before, after)]
    figures, figure_minutes = _figures(conn, before, after)
    answer = {"minutes": [sum(len(step["ts"]) for step in steps.values()) for steps in periods],
              "figure_minutes": figure_minutes, "figures": figures, "positions_since": None,
              "points": [], "bands": [None] * len(_KNOWN), "overall": None, "compared": 0}
    if not all(answer["minutes"]):
        first = conn.execute("SELECT ts FROM freshness_minutes WHERE counts IS NOT NULL AND version = ? ORDER BY ts LIMIT 1",
                             (VERSION,)).fetchone()
        answer["positions_since"] = first and first[0]
    shared = {i: [steps[i] for steps in periods] for i in sorted(periods[0].keys() & periods[1].keys())
              if all(len(steps[i]["ts"]) >= MIN_TRAFFIC_MINUTES for steps in periods)}
    if sum(min(len(step["ts"]) for step in pair) for pair in shared.values()) < MIN_SHARED_MINUTES:
        return answer

    def cells(count, of, band):
        return [(a[count][band] / a[of][band], b[count][band] / b[of][band], min(a[of][band], b[of][band]))
                for a, b in shared.values() if min(a[of][band], b[of][band]) >= MIN_TRAFFIC_TIMED]

    places = [cells("just", "timed", band) for band in _KNOWN]
    scale = 100 / (JUST_S * SENT_PER_S)
    answer["bands"] = [_matched(band, scale) for band in places]
    answer["overall"] = _matched(sum(places, []), scale)
    checks = min(sum(sum(step["timed"]) for step in steps.values()) for steps in periods)
    answer["compared"] = round(100 * sum(w for band in places for *_, w in band) / checks) if checks else 0
    answer["points"] = [{"aircraft": i * TRAFFIC_STEP, **{
        side: received(step["just"], step["timed"], MIN_TRAFFIC_TIMED) for side, step in zip(("before", "after"), pair)}}
        for i, pair in shared.items()]
    complete = _matched(sum((cells("complete", "n", band) for band in _KNOWN), []), 100)
    if complete:
        figures["complete"] = complete
    return answer


def _figures(conn, *periods):
    """What the receiver's own minutes say, at the same number of aircraft. These go further back than the counts."""
    sides = [{step: (minutes, values) for step, minutes, *values in conn.execute(
        f"""SELECT CAST(aircraft / {TRAFFIC_STEP} AS INTEGER), COUNT(*), {", ".join(f"COUNT({k}), AVG({k})" for k in FIGURES)}
            FROM receiver_minutes WHERE ts >= ? AND ts < ? AND aircraft IS NOT NULL GROUP BY 1""", period)} for period in periods]
    figures = {}
    for k, name in enumerate(FIGURES):
        cells = []
        for step in sides[0].keys() & sides[1].keys():
            (n, a), (m, b) = (side[step][1][2 * k:2 * k + 2] for side in sides)
            if min(n, m) >= MIN_TRAFFIC_MINUTES:
                cells.append((a, b, min(n, m)))
        if sum(w for *_, w in cells) >= MIN_SHARED_MINUTES:
            figures[name] = _matched(cells)
    return figures, [sum(minutes for minutes, _ in side.values()) for side in sides]
