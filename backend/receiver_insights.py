"""Receiver comparisons. UTC, with legacy combined traffic kept separate."""
from collections import defaultdict
from functools import lru_cache
from statistics import median
import time
from typing import Literal

from fastapi import APIRouter, HTTPException, Request, Response

from db import stats_db
import config
import freshness
import page_queries
from receiver_raster import _events

router = APIRouter(prefix="/receiver")
_DAY = 86400
_WINDOWS = {1: 60, 6: 60, 24: 300, 168: 1800, 720: 7200}


@router.get("/quality")
async def quality(request: Request, response: Response):
    response.headers["Cache-Control"] = "no-store"
    metrics = request.app.state.receiver_metrics
    # The collector publishes a fresh object only after the minute closes.
    return metrics.completed_quality or {
        "ts": None, "mode": config.INGEST_MODE,
        "available": config.INGEST_MODE != "readsb",
        "altitude_available": config.INGEST_MODE != "readsb" and metrics.native,
    }


@router.get("/freshness")
async def freshness_now(response: Response):
    response.headers["Cache-Control"] = "no-store"
    return {
        # readsb gives finished values without saying when each was heard; only places have a time.
        "position_only": config.INGEST_MODE == "readsb", "limits_s": freshness.LIMITS,
        "bands_nm": freshness.BANDS_NM, "recent": freshness.sampler.recent(time.time()),
    }


def _freshness_history(db, now: int, hours: int) -> dict:
    step = _WINDOWS[hours]
    end = now // 60 * 60
    start = end - hours * 3600
    with db._connect() as conn:
        points = freshness.history(conn, start, end, step)
        for event in _events(conn, start, end - 1):
            points[(event["ts"] - start) // step].setdefault("events", []).append(event)
    return {"step": step, "points": points, "minutes": sum(p["minutes"] for p in points),
            "bands_nm": freshness.BANDS_NM}


@router.get("/freshness/history")
async def freshness_history(response: Response, hours: int = 24):
    if hours not in _WINDOWS:
        raise HTTPException(422, "Choose 1, 6, 24, 168 or 720 hours")
    response.headers["Cache-Control"] = "private, max-age=30"
    return await page_queries.run(_at_now, _freshness_history, hours)


def _reception(db, now: int, days: int) -> dict:
    end = now // 60 * 60
    with db._connect() as conn:
        points = freshness.by_traffic(conn, end - days * _DAY, end)
    return {"step": freshness.TRAFFIC_STEP, "bands_nm": freshness.BANDS_NM, "points": points,
            "timed": config.INGEST_MODE == "beast"}  # in the others, places come from readsb's file


@router.get("/reception")
async def reception(response: Response, days: int = 7):
    if days not in (1, 3, 7, 14, 30):
        raise HTTPException(422, "Invalid traffic period")
    response.headers["Cache-Control"] = "private, max-age=60"
    return await page_queries.run(_at_now, _reception, days)


_CHANGE_S = 600  # left out on either side of a change, which takes a while and is noted by hand


def _comparison(db, now: int, at: int, days: int) -> dict:
    """The days before and after a change to the receiver, up to the change next to it."""
    first = at - days * _DAY
    last = min(at + days * _DAY, now)
    with db._connect() as conn:
        notes = [e for e in _events(conn, first, last) if abs(e["ts"] - at) > _CHANGE_S]
        earlier = next((e for e in reversed(notes) if e["ts"] < at), None)
        later = next((e for e in notes if e["ts"] > at), None)
        # Whole minutes only.
        before = (-(-(earlier["ts"] + _CHANGE_S if earlier else first) // 60) * 60, (at - _CHANGE_S) // 60 * 60)
        after = (-(-(at + _CHANGE_S) // 60) * 60, (later["ts"] - _CHANGE_S if later else last) // 60 * 60)
        result = _compared(conn, before, after)
    result["before"]["note"], result["after"]["note"] = earlier, later
    return {"at": at, **result}


def _compared(conn, before, after) -> dict:
    result = freshness.compare(conn, before, after)
    minutes = zip(result.pop("minutes"), result.pop("figure_minutes"))
    return {"step": freshness.TRAFFIC_STEP, "bands_nm": freshness.BANDS_NM, "timed": config.INGEST_MODE == "beast",
            **{side: {"start": start, "end": max(start, end), "minutes": n, "figure_minutes": m}
               for side, (start, end), (n, m) in zip(("before", "after"), (before, after), minutes)},
            **result}


def _periods(db, now: int, first: tuple[int, int], second: tuple[int, int]) -> dict:
    """Any two periods, in either order; the first is called before. Whole minutes only."""
    kept = now - freshness.KEEP_DAYS * _DAY
    with db._connect() as conn:
        return _compared(conn, *((-(-max(start, kept) // 60) * 60, min(end or now, now) // 60 * 60) for start, end in (first, second)))


@router.get("/reception/periods")
async def compare_periods(response: Response, start1: int, start2: int, end1: int = 0, end2: int = 0):
    """Without an end, a period goes on until now. A start before the records means from their beginning."""
    now = int(time.time())
    first, second = ((start, end or now) for start, end in ((start1, end1), (start2, end2)))
    if any(end <= start for start, end in (first, second)):
        raise HTTPException(422, "A period must end after it starts.")
    if any(end <= now - freshness.KEEP_DAYS * _DAY for _, end in (first, second)):
        raise HTTPException(422, f"Choose periods in the last {freshness.KEEP_DAYS} days.")
    if first[0] < second[1] and second[0] < first[1]:
        raise HTTPException(422, "The periods overlap.")
    response.headers["Cache-Control"] = "private, max-age=60"
    return await page_queries.run(_at_now, _periods, (start1, end1), (start2, end2))


@router.get("/reception/compare")
async def compare_reception(response: Response, at: int, days: int = 3):
    if days not in (1, 3, 7, 14):
        raise HTTPException(422, "Choose 1, 3, 7 or 14 days")
    now = int(time.time())
    if at > now:
        raise HTTPException(422, "Time is in the future.")
    if at < now - freshness.KEEP_DAYS * _DAY:
        raise HTTPException(422, f"Choose a time in the last {freshness.KEEP_DAYS} days.")
    response.headers["Cache-Control"] = "private, max-age=60"
    return await page_queries.run(_at_now, _comparison, at, days)


_QUALITY_COLUMNS = """
    , SUM(r.signal_measured) AS signal_measured, SUM(r.signal_missing) AS signal_missing,
      SUM(r.signal_zero) AS signal_zero, SUM(r.signal_max) AS signal_max,
      AVG(CASE WHEN r.signal_measured > 0 THEN r.signal_levels END) AS signal_levels,
      COUNT(r.signal_measured) AS signal_minutes,
      SUM(r.alt25) AS alt25, SUM(r.alt100) AS alt100, COUNT(r.alt25) AS alt_minutes
"""


def _timeline(db, now: int, hours: int, quality: bool = False) -> dict:
    step = _WINDOWS[hours]
    end = now // 60 * 60
    start = end - hours * 3600
    # Preserve missing intervals. Never splice a historical all-feed rate
    # into the curve for the primary receiver.
    with db._connect() as conn:
        rows = conn.execute(f"""
            WITH minutes AS (
                SELECT ts FROM minute_stats WHERE ts >= :start AND ts < :end
                UNION SELECT ts FROM receiver_minutes WHERE ts >= :start AND ts < :end
            )
            SELECT (ts - :start) / :step AS slot, COUNT(*) AS n,
                   AVG(r.msgs) AS msgs, AVG(r.per_aircraft) AS per_aircraft,
                   AVG(COALESCE(r.aircraft, m.ac_total)) AS aircraft,
                   AVG(CASE WHEN r.msgs IS NULL THEN m.msg_mean END) AS combined,
                   AVG(r.fresh_adsb) AS fresh_adsb, AVG(r.fresh_mlat) AS fresh_mlat,
                   AVG(r.range) AS range, AVG(r.weak) AS weak, AVG(r.signal) AS signal,
                   AVG(r.p90) AS p90, AVG(r.noise) AS noise, AVG(r.strong_pct) AS strong_pct,
                   AVG(r.rejected) AS rejected, SUM(r.drops) AS drops,
                   100.0 * SUM(f.complete) / SUM(f.heard) AS complete
                   {_QUALITY_COLUMNS if quality else ""}
            FROM minutes LEFT JOIN receiver_minutes r USING (ts)
                         LEFT JOIN minute_stats m USING (ts)
                         LEFT JOIN freshness_minutes f USING (ts)
            GROUP BY slot
        """, {"start": start, "end": end, "step": step}).fetchall()
        events = _events(conn, start, end - 1) if quality else []
    points = [{"ts": ts, "n": 0} for ts in range(start, end, step)]
    for event in events:
        points[(event["ts"] - start) // step].setdefault("events", []).append(event)
    for row in rows:
        point = points[row["slot"]]
        for k, v in dict(row).items():
            if v is not None and k != "slot":
                point[k] = round(v, 2)
    return {"step": step, "points": points, "minutes": sum(p["n"] for p in points)}


def _at_now(fn, *args):
    """Read the clock when the read starts, so requests a second apart can share it."""
    return fn(stats_db, int(time.time()), *args)


@router.get("/timeline")
async def timeline(response: Response, hours: int = 24, quality: bool = False):
    if hours not in _WINDOWS:
        raise HTTPException(422, "Choose 1, 6, 24, 168 or 720 hours")
    response.headers["Cache-Control"] = "private, max-age=30"
    return await page_queries.run(_at_now, _timeline, hours, quality)


def _reference(db, now: int) -> dict:
    """Compare one mean per day so longer sessions don't dominate the band."""
    day = now // _DAY
    hour = now // 3600 % 24
    with db._connect() as conn:
        rows = conn.execute("""
            SELECT ts / 86400 AS day, AVG(msgs) AS msgs, AVG(aircraft) AS aircraft,
                   AVG(per_aircraft) AS per_aircraft, AVG(fresh_adsb) AS fresh_adsb,
                   AVG(fresh_mlat) AS fresh_mlat, AVG(range) AS range, AVG(weak) AS weak,
                   AVG(rejected) AS rejected, 100.0 * SUM(complete) / SUM(heard) AS complete
            FROM receiver_minutes LEFT JOIN freshness_minutes USING (ts) WHERE ts >= ? AND ts < ? AND ts / 3600 % 24 = ?
            GROUP BY day
        """, ((day - 30) * _DAY, day * _DAY, hour)).fetchall()
    # Epoch day zero was Thursday.
    def weekend(d):
        return (d + 3) % 7 >= 5

    matched = [r for r in rows if weekend(r["day"]) == weekend(day)]
    split = len(matched) >= 4
    if split:
        rows = matched
    bands = {}
    for name in rows[0].keys() if rows else ():
        if name == "day":
            continue
        vals = sorted(r[name] for r in rows if r[name] is not None)
        if vals:
            bands[name] = dict(median=round(median(vals), 2), n=len(vals),
                               low=round(vals[len(vals) // 10], 2),
                               high=round(vals[-1 - len(vals) // 10], 2))
    trend = _timeline(db, now, 1)["points"]
    return {"hour": hour, "days": len(rows), "split": split, "bands": bands, "trend": trend,
            "antenna_ft": config.RECEIVER_ALT_FT}


@router.get("/reference")
async def reference(response: Response):
    response.headers["Cache-Control"] = "private, max-age=30"
    return await page_queries.run(_at_now, _reference)


def _direction_bins(db, start, end, band):
    """5 nm histograms by 24-hour period from start and bearing, excluding network positions."""
    bins = defaultdict(list)
    with db._connect() as conn:
        # SQLite sorts what it groups in memory: a day at a time takes 7 MB, a month at once 200.
        for day in range(start, end, _DAY):
            for sector, bucket, n in conn.execute("""
                SELECT CAST(bearing_deg / 10 AS INTEGER) AS sector,
                       CAST(range_nm / 5 AS INTEGER) AS bucket, COUNT(*) AS n
                FROM coverage_samples
                WHERE ts >= ? AND ts < ? AND mlat = 0 AND range_nm > 0 AND range_nm <= ?
                  AND bearing_deg >= 0 AND bearing_deg < 360
                  AND (? = 'all' OR (? = 'low' AND altitude < 10000)
                       OR (? = 'high' AND altitude >= 25000))
                GROUP BY sector, bucket ORDER BY sector, bucket
            """, (day, min(day + _DAY, end), config.MAX_RANGE_NM, band, band, band)):
                bins[day, sector].append((bucket * 5 + 2.5, n))
    result = defaultdict(list)
    for (_, sector), hist in bins.items():
        total = sum(n for _, n in hist)
        cumulative = 0
        for distance, n in hist:
            cumulative += n
            if cumulative * 100 >= total * 95:
                result[sector].append((distance, total))
                break
    return result


@lru_cache(maxsize=6)
def _prior_directions(db, midnight, band):
    return _direction_bins(db, midnight - 30 * _DAY, midnight, band)


@lru_cache(maxsize=6)
def _directions(db, end, band):
    # Whole periods only: part of today against full days looks like a loss of range every
    # morning. The earlier days end where the last 24 hours cannot reach them.
    start = end - _DAY
    previous = _prior_directions(db, start // _DAY * _DAY, band)
    current = _direction_bins(db, start, end, band)
    result = []
    for sector in range(36):
        value, samples = current.get(sector, [(None, 0)])[0]
        history = [distance for distance, count in previous.get(sector, []) if count >= 20]
        base = median(history) if history else None
        delta = value - base if samples >= 20 and len(history) >= 3 else None
        result.append(dict(bearing=sector * 10, p95=value, count=samples,
                           baseline=base, days=len(history), change=delta))
    return result


@router.get("/directions")
async def directions(response: Response, band: Literal["all", "low", "high"] = "all"):
    response.headers["Cache-Control"] = "private, max-age=60"
    return await page_queries.run(_directions, stats_db, int(time.time()) // 60 * 60, band)


def _traffic(db, now: int, days: int) -> list[dict]:
    with db._connect() as conn:
        return [dict(r) for r in conn.execute("""
            SELECT ts, aircraft AS ac, ROUND(msgs, 1) AS msgs, signal
            FROM receiver_minutes WHERE ts >= ? AND msgs IS NOT NULL ORDER BY ts
        """, (now - days * _DAY,))]


@router.get("/traffic")
async def traffic(response: Response, days: int = 1):
    """Return aligned local samples; pre-upgrade data uses the legacy scatter route."""
    if days not in (1, 3, 7, 14, 30):
        raise HTTPException(422, "Invalid traffic period")
    response.headers["Cache-Control"] = "private, max-age=60"
    return await page_queries.run(_at_now, _traffic, days)


@router.get("/reply-conflicts")
async def reply_conflicts(request: Request, response: Response):
    response.headers["Cache-Control"] = "no-store"
    monitor = request.app.state.aircraft_state.reply_monitor
    if monitor is None:
        return {"enabled": False, "running": False, "automatic_rejection": False}
    return monitor.snapshot()
