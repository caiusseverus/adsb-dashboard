"""UTC rows of completed receiver minutes and user-supplied receiver annotations."""
import gzip
from datetime import datetime, timezone
from statistics import median
import time
from typing import Annotated

import orjson
from fastapi import APIRouter, HTTPException, Path, Query, Request, Response
from pydantic import BaseModel, Field, StrictInt, StringConstraints

from db import RECEIVER_METRICS, stats_db
import page_queries
from signal_utils import raw_signal_to_dbfs

router = APIRouter(prefix="/receiver")
_DAY = 86400
# Earlier installations had no separate local receiver counters. Preserve
# comparable values and identify their origin instead of filling unknowns.
_LEGACY = {
    "msgs": "msg_mean",
    "aircraft": "ac_total",
    "per_aircraft": "msg_mean / NULLIF(ac_total, 0)",
    "signal": "signal_avg",
    "noise": "noise_dbfs",
}


def _events(conn, start: int, now: int) -> list[dict]:
    return [dict(row) for row in conn.execute("""
        SELECT id, ts, label FROM receiver_annotations
        WHERE ts BETWEEN ? AND ? ORDER BY ts, id
    """, (start, now))]


def _samples(conn, metric: str, step: int, start: int, end: int, local_from: int | None):
    # Local data wins for the entire bin straddling the transition, even
    # when its measurement is unavailable. Don't silently backfill outages.
    legacy_end = end if local_from is None else min(end, local_from // step * step)
    if start < legacy_end and metric.startswith("df"):
        yield from conn.execute("""
            SELECT ts / ? * ?, SUM(CASE WHEN df = ? THEN count ELSE 0 END)
                   / (60.0 * COUNT(DISTINCT ts))
            FROM minute_df_counts WHERE ts >= ? AND ts < ? GROUP BY 1
        """, (step, step, int(metric[2:]), start, legacy_end))
    elif start < legacy_end and metric in _LEGACY:
        for ts, value in conn.execute(f"""
            SELECT ts / ? * ?, AVG({_LEGACY[metric]})
            FROM minute_stats WHERE ts >= ? AND ts < ? GROUP BY 1
        """, (step, step, start, legacy_end)):
            yield ts, raw_signal_to_dbfs(value) if metric == "signal" else value
    if local_from is None:
        return
    # metric comes exclusively from the RECEIVER_METRICS whitelist.
    if step == 60:
        yield from conn.execute(f"SELECT ts, {metric} FROM receiver_minutes WHERE ts >= ? AND ts < ?",
                                (start, end))
    else:
        yield from conn.execute(f"""
            SELECT ts / ? * ?, AVG({metric}) FROM receiver_minutes
            WHERE ts >= ? AND ts < ? GROUP BY 1
        """, (step, step, start, end))


def _summarise(rows, width, step, today, local_from):
    """Use only prior days from the same measurement era, including actual zeroes."""
    summary = {}
    for source in ("local", "legacy"):
        columns = [[] for _ in range(width)]
        observed = prior = 0
        for d, row in enumerate(rows):
            boundary = width if local_from is None else (local_from - today + d * _DAY) // step
            boundary = min(width, max(0, boundary))
            slots = range(boundary, width) if source == "local" else range(boundary)
            if not any(row[i] is not None for i in slots):
                continue
            observed += 1
            if d:
                prior += 1
                for i in slots:
                    if row[i] is not None:
                        columns[i].append(row[i])
        summary[source + "_days"] = observed
        summary[source + "_baseline_days"] = prior
        summary[source + "_baseline"] = [round(median(c), 3) if c else None for c in columns]
    current = "local" if local_from is not None else "legacy"
    summary["baseline"] = summary[current + "_baseline"]
    summary["baseline_days"] = summary[current + "_baseline_days"]
    return summary


def build_raster(db, days: int, metric: str, bucket: int, now: int,
                 since: int | None = None, event_version: str | None = None) -> dict:
    """Return a complete calendar or replacements for bins since a saved minute.

    The exclusive cursor follows committed data, not the browser clock. Reading
    it and the bins in the same SQLite snapshot prevents skipping a late write.
    """
    if metric not in RECEIVER_METRICS or bucket not in (1, 2, 5, 10, 15):
        raise HTTPException(422, "Unknown receiver metric or bucket size")
    today = now // _DAY * _DAY
    start = today - (days - 1) * _DAY
    end = now // 60 * 60
    step = bucket * 60
    width = _DAY // step
    with db._connect() as conn:
        if not conn.in_transaction:
            conn.execute("BEGIN")
        # Separate MIN and MAX let SQLite use both ends of the primary key.
        local_from = conn.execute("SELECT MIN(ts) FROM receiver_minutes").fetchone()[0]
        table = "receiver_minutes" if local_from is not None else "minute_stats"
        latest = conn.execute(f"SELECT MAX(ts) FROM {table} WHERE ts < ?", (end,)).fetchone()[0]
        cursor = max(start, latest + 60 if latest is not None else start)
        result = dict(metric=metric, bucket=bucket, local_from_ts=local_from, cursor=cursor, now=now)

        # Annotations are insert/delete only and IDs are never reused.
        count, last = conn.execute("""
            SELECT COUNT(*), MAX(id) FROM receiver_annotations WHERE ts BETWEEN ? AND ?
        """, (start, now)).fetchone()
        version = f"{count}-{last or 0}"
        result["event_version"] = version
        if since is None or not start <= since <= cursor or event_version != version:
            result["events"] = _events(conn, start, now)

        if since is not None and start <= since <= cursor:
            # readsb health can arrive after the initial write. Revisit the
            # short hardware window only for noise. Always replace the whole
            # containing bin so aggregated means stay correct as it fills.
            overlap = 5 * 60 if metric == "noise" else 0
            first = max(start, (since - overlap) // step * step)
            result["changes"] = []
            if cursor > since or overlap:
                result["changes"] = [
                    [ts, round(value, 3) if value is not None else None]
                    for ts, value in _samples(conn, metric, step, first, cursor, local_from)
                ]
            return result

        rows = [[None] * width for _ in range(days)]
        for ts, value in _samples(conn, metric, step, start, end, local_from):
            if value is not None:
                rows[today // _DAY - ts // _DAY][ts % _DAY // step] = round(value, 3)
    dates = [datetime.fromtimestamp(today - d * _DAY, timezone.utc).date().isoformat()
             for d in range(days)]
    result.update(dates=dates, rows=rows, **_summarise(rows, width, step, today, local_from))
    return result


def _raster_body(compress: bool, days, metric, bucket, since, event_version) -> tuple[bytes, bool]:
    # Encode here, in the worker thread. A 365-day response can contain 525,600 cells.
    body = orjson.dumps(build_raster(stats_db, days, metric, bucket, int(time.time()), since, event_version))
    compress = compress and len(body) > 4096
    return (gzip.compress(body, compresslevel=1) if compress else body), compress


@router.get("/raster")
async def receiver_raster(request: Request, days: int = Query(90, ge=1, le=365),
                    metric: str = "msgs", bucket: int = 1,
                    since: int | None = Query(None, ge=0),
                    event_version: str | None = Query(None, max_length=50)) -> Response:
    headers = {"Vary": "Accept-Encoding", "Cache-Control": "private, no-store"}
    encodings = {v.strip().lower() for v in request.headers.get("accept-encoding", "").split(",")}
    body, compressed = await page_queries.run(
        _raster_body, "gzip" in encodings, days, metric, bucket, since, event_version)
    if compressed:
        headers["Content-Encoding"] = "gzip"
    return Response(body, media_type="application/json", headers=headers)


class ReceiverAnnotation(BaseModel):
    ts: StrictInt = Field(gt=0)
    label: Annotated[str, StringConstraints(strip_whitespace=True, min_length=1, max_length=120)]


@router.get("/annotations")
def receiver_annotations(days: int = Query(90, ge=1, le=365)) -> list[dict]:
    now = int(time.time())
    with stats_db._connect() as conn:
        return _events(conn, (now // _DAY - days + 1) * _DAY, now)


@router.post("/annotations", status_code=201)
def add_receiver_annotation(annotation: ReceiverAnnotation) -> dict:
    if annotation.ts > int(time.time()):
        raise HTTPException(422, "Time is in the future.")
    with stats_db._connect() as conn:
        cursor = conn.execute("INSERT INTO receiver_annotations (ts, label) VALUES (?, ?)",
                              (annotation.ts, annotation.label))
        return {"id": cursor.lastrowid, **annotation.model_dump()}


@router.delete("/annotations/{annotation_id}")
def delete_receiver_annotation(annotation_id: int = Path(gt=0, le=2**63 - 1)) -> dict:
    with stats_db._connect() as conn:
        cursor = conn.execute("DELETE FROM receiver_annotations WHERE id = ?", (annotation_id,))
        if not cursor.rowcount:
            raise HTTPException(404, "Already deleted.")
    return {"deleted": True}
