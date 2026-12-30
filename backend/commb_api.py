"""Page-only Comm-B reads. Summaries and sampled interpretations never include ICAOs."""
from datetime import date, datetime, timezone
import time
from typing import Literal

from fastapi import APIRouter, HTTPException, Query

import config
import page_queries
from commb_examples import KEEP_SECONDS, MAX_AGE
from commb_store import DAY, RETENTION_DAYS, VERSION

_RANGES = {"1h": (3600, 60), "6h": (21600, 300), "24h": (DAY, 900)}


def _iso(ts):
    return datetime.fromtimestamp(ts, timezone.utc).date().isoformat()


def _window(day, period):
    now = int(time.time()) // 60 * 60
    today = now // DAY * DAY
    earliest = today - (RETENTION_DAYS - 1) * DAY
    if day is not None:
        if period:
            raise HTTPException(422, "Select either a UTC day or a rolling range.")
        try:
            parsed = date.fromisoformat(day)
        except ValueError:
            raise HTTPException(422, "Use YYYY-MM-DD for the UTC day.") from None
        if parsed.isoformat() != day or not _iso(earliest) <= day <= _iso(today):
            raise HTTPException(422, "Choose a UTC day within the retention window.")
        start = (parsed - date(1970, 1, 1)).days * DAY
        end, step = min(start + DAY, now), 900
    else:
        length, step = _RANGES[period or "1h"]
        start, end = now - length, now
    return dict(start=start, end=end, today=_iso(today), earliest=_iso(earliest)), step


def _response(collector, window, data):
    if config.INGEST_MODE == "readsb":
        status = "summary_only"
    elif not config.COMMB_DIAGNOSTICS:
        status = "disabled"
    else:
        status = "active" if collector.available else "unsupported"
    partial = (not data["elapsed"] or data["elapsed"] < window["end"] - window["start"]
               or data["missing"] or data["overflow"])
    return {**window, **data, "available": status == "active", "status": status,
            "lost_minutes": collector.lost_minutes, "version": VERSION, "partial": bool(partial)}


def make_router(store, collector):
    router = APIRouter(prefix="/api/commb", tags=["commb"])

    @router.get("")
    async def history(day: str | None = None, df: Literal["all", "20", "21"] = "all",
                      period: Literal["1h", "6h", "24h"] | None = Query(None, alias="range")):
        window, step = _window(day, period)
        selected = None if df == "all" else int(df)
        data = await page_queries.run(store.history, window["start"], window["end"], step,
                                      selected, store.revision)
        return _response(collector, window, data)

    @router.get("/capabilities")
    async def capabilities(day: str | None = None):
        window, _ = _window(day if day is not None else _iso(time.time()), None)
        data = await page_queries.run(store.census, window["start"], store.revision)
        return {**_response(collector, window, data), "day": _iso(window["start"])}

    @router.get("/examples")
    async def examples(start: int, end: int, pair: str = Query(pattern=r"^[0-8]-[0-8]$"),
                       df: Literal["all", "20", "21"] = "all"):
        a, b = int(pair[0]), int(pair[2])
        if a >= b or start < 0 or not 0 < end - start <= DAY:
            raise HTTPException(422, "Select a valid register pair and interval of up to one day.")
        samples = collector.examples
        available = samples is not None and collector.available
        rows = []
        if available:
            from decode_cffi import inspect_commb
            rows = await page_queries.run(samples.read, start, end, None if df == "all" else int(df),
                                          (1 << a) | (1 << b), inspect_commb)
        return dict(available=available, retention_s=KEEP_SECONDS, max_age_s=MAX_AGE, examples=rows)

    return router
