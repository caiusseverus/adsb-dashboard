"""Bounded Comm-B history. Only today's working set has individual addresses."""
from __future__ import annotations

import sqlite3
import threading
import time
from functools import lru_cache
from uuid import uuid4

import msgpack

import config
from commb_metrics import COMPARABLE_BITS

DAY = 86400
RETENTION_DAYS = 30
MAX_ADDRESSES = 32768
VERSION = 1


def ensure_schema(conn: sqlite3.Connection) -> None:
    conn.execute("""
        CREATE TABLE IF NOT EXISTS commb_minutes (
            ts INTEGER, df INTEGER, elapsed INTEGER NOT NULL, counts BLOB NOT NULL,
            run TEXT NOT NULL, version INTEGER NOT NULL, PRIMARY KEY (ts, df)
        ) WITHOUT ROWID""")
    conn.execute("""
        CREATE TABLE IF NOT EXISTS commb_current (
            day INTEGER, addr INTEGER, reports INTEGER NOT NULL, ever INTEGER NOT NULL,
            always INTEGER NOT NULL, heard INTEGER NOT NULL, PRIMARY KEY (day, addr)
        ) WITHOUT ROWID""")
    conn.execute("""
        CREATE TABLE IF NOT EXISTS commb_days (
            day INTEGER PRIMARY KEY, summary BLOB NOT NULL, version INTEGER NOT NULL
        )""")


def prune(conn: sqlite3.Connection) -> None:
    today = int(time.time()) // DAY * DAY
    cutoff = today - (RETENTION_DAYS - 1) * DAY
    conn.execute("DELETE FROM commb_minutes WHERE ts < ?", (cutoff,))
    conn.execute("DELETE FROM commb_days WHERE day < ?", (cutoff,))
    # With no new minutes to trigger rollover, expire yesterday's working set here.
    # An active writer may still have the last minute of yesterday queued.
    if not config.COMMB_DIAGNOSTICS or config.INGEST_MODE == "readsb":
        conn.execute("DELETE FROM commb_current WHERE day < ?", (today,))


def _summary() -> dict:
    rows = []
    for bit in range(1, 25):
        comparable = bit in COMPARABLE_BITS
        n = 0 if comparable else None
        rows.append(dict(bit=bit, comparable=comparable, advertised=0, changed=0,
                         heard=n, both=n, heard_without_report=n))
    return dict(addresses=0, with_report=0, repeated=0, changed=0, reports=0, rows=rows,
                through=None, elapsed=0, missing=0, overflow=False)


def _contribute(summary, address, sign):
    reports, ever, always, heard = address
    summary["addresses"] += sign
    summary["reports"] += sign * reports
    summary["with_report"] += sign * bool(reports)
    summary["repeated"] += sign * (reports > 1)
    change = ever ^ always
    summary["changed"] += sign * bool(change)
    mask = ever | heard
    while mask:
        # Walk only set bits, from the MSB (bit 1, row 0) down.
        index = 24 - mask.bit_length()
        flag = 1 << (23 - index)
        mask ^= flag
        row = summary["rows"][index]
        if ever & flag:
            row["advertised"] += sign
        if change & flag:
            row["changed"] += sign
        if heard & flag:
            if reports:
                row["heard"] += sign
                if ever & flag:
                    row["both"] += sign
            else:
                row["heard_without_report"] += sign


def _read_day(conn, day):
    row = conn.execute("SELECT summary FROM commb_days WHERE day = ?", (day,)).fetchone()
    return msgpack.unpackb(row[0]) if row else _summary()


def _write_day(conn, day, summary):
    conn.execute("REPLACE INTO commb_days VALUES (?, ?, ?)", (day, msgpack.packb(summary), VERSION))


def _update_addresses(conn, day, summary, addresses):
    # Limit placeholders even with SQLite builds that allow only 999 parameters.
    keys = list(addresses)
    changed = []
    for i in range(0, len(keys), 500):
        batch = keys[i:i + 500]
        params = ",".join("?" * len(batch))
        old = {r[0]: r[1:] for r in conn.execute(
            f"SELECT addr, reports, ever, always, heard FROM commb_current WHERE day=? AND addr IN ({params})",
            (day, *batch))}
        for addr in batch:
            reports, ever, always, heard = addresses[addr]
            previous = old.get(addr)
            if previous:
                n, union, intersection, seen = previous
                if not reports and heard | seen == seen:
                    continue
                if n:
                    always = intersection & always if reports else intersection
                reports += n
                ever |= union
                heard |= seen
                _contribute(summary, previous, -1)
            elif summary["addresses"] >= MAX_ADDRESSES:
                summary["overflow"] = True
                continue
            current = (reports, ever, always, heard)
            _contribute(summary, current, 1)
            changed.append((day, addr, *current))
    conn.executemany("REPLACE INTO commb_current VALUES (?,?,?,?,?,?)", changed)


def _bucket(ts):
    return dict(ts=ts, elapsed=0, missing=0, outcomes=[0]*6, wins=[0]*8, skips=[0]*3, pairs={})


def _add(bucket, counts):
    outcomes, wins, skips, missing, pairs = counts
    for name, values in (("outcomes", outcomes), ("wins", wins), ("skips", skips)):
        for i, count in enumerate(values):
            bucket[name][i] += count
    bucket["missing"] += missing
    for a, b, matches, ties in pairs:
        pair = bucket["pairs"].setdefault((a, b), [a, b, 0, 0])
        pair[2] += matches
        pair[3] += ties


def _merge_minute(conn, minute, run):
    """The run ID and minute are the retry key. Other runs can share a partial minute."""
    prior = {df: (elapsed, counts, previous) for df, elapsed, counts, previous in conn.execute(
        "SELECT df, elapsed, counts, run FROM commb_minutes WHERE ts=?", (minute.ts,))}
    if prior and prior[20][2] == run:
        return
    day = minute.ts // DAY * DAY
    conn.execute("DELETE FROM commb_current WHERE day < ?", (day,))
    summary = _read_day(conn, day)
    _update_addresses(conn, day, summary, minute.addresses)
    summary["overflow"] |= minute.overflow
    elapsed = prior[20][0] if prior else 0
    coverage = min(60, elapsed + minute.elapsed)
    summary["elapsed"] += coverage - elapsed
    summary["through"] = max(summary["through"] or 0, minute.ts + 60)
    for df in (20, 21):
        counts = minute.by_df[df]
        summary["missing"] += counts.missing
        payload = (counts.outcomes, counts.wins, counts.skips, counts.missing,
                   [[a, b, n, ties] for (a, b), (n, ties) in counts.pairs.items()])
        if prior:
            merged = _bucket(minute.ts)
            _add(merged, msgpack.unpackb(prior[df][1]))
            _add(merged, payload)
            payload = (merged["outcomes"], merged["wins"], merged["skips"], merged["missing"],
                       list(merged["pairs"].values()))
        conn.execute("REPLACE INTO commb_minutes VALUES (?, ?, ?, ?, ?, ?)",
                     (minute.ts, df, coverage, msgpack.packb(payload), run, VERSION))
    _write_day(conn, day, summary)


class Store:
    def __init__(self, connect):
        self._connect = connect
        self._run = uuid4().hex
        self._lock = threading.Lock()
        self.revision = 0
        # After a restart, all earlier days have drained. Verify today's incremental
        # totals once from the compact working set, never on a page read.
        day = int(time.time()) // DAY * DAY
        with connect() as conn:
            conn.execute("DELETE FROM commb_current WHERE day < ?", (day,))
            saved = _read_day(conn, day)
            if saved["through"] is not None:
                rebuilt = _summary()
                for key in ("through", "elapsed", "missing", "overflow"):
                    rebuilt[key] = saved[key]
                for row in conn.execute(
                        "SELECT reports, ever, always, heard FROM commb_current WHERE day=?", (day,)):
                    _contribute(rebuilt, row, 1)
                if rebuilt != saved:
                    _write_day(conn, day, rebuilt)

    def flush(self, collector, shutdown=False):
        # A cancelled asyncio.to_thread may still be finishing a commit during shutdown.
        with self._lock:
            self._drain(collector)
            if shutdown:
                # Make room first, even after a backlog of five minutes.
                collector.close_for_shutdown()
                self._drain(collector)

    def _drain(self, collector):
        while (minute := collector.peek()) is not None:
            with self._connect() as conn:
                _merge_minute(conn, minute, self._run)
            self.revision += 1
            collector.ack(minute)

    @lru_cache(maxsize=8)
    def census(self, day, revision):
        return _read_day(self._connect(), day)

    @lru_cache(maxsize=12)
    def history(self, start, end, step, df, revision):
        bins = [_bucket(ts) for ts in range(start, end, step)]
        through = None
        totals = {20: 0, 21: 0}
        sql = "SELECT ts, df, elapsed, counts FROM commb_minutes WHERE ts >= ? AND ts < ?"
        args = (start, end)
        if df:
            sql += " AND df = ?"
            args += (df,)
        for ts, fmt, elapsed, data in self._connect().execute(sql, args):
            counts = msgpack.unpackb(data)
            totals[fmt] += sum(counts[0]) + counts[3]
            bucket = bins[(ts-start)//step]
            # Coverage is shared by both DFs, regardless of traffic.
            if fmt == (df or 20):
                bucket["elapsed"] += elapsed
            through = max(through or 0, ts + 60)
            _add(bucket, counts)
        for bucket in bins:
            bucket["pairs"] = list(bucket["pairs"].values())
        return dict(step=step, bins=bins, through=through, df_totals=totals,
                    elapsed=sum(b["elapsed"] for b in bins), missing=sum(b["missing"] for b in bins),
                    overflow=False)
