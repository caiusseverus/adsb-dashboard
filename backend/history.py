"""
History API router — serves aggregated historical stats from SQLite.
All DB calls are dispatched via asyncio.to_thread() to avoid blocking the event loop.
"""

import asyncio
from datetime import date, datetime, timezone
from typing import Optional
from fastapi import APIRouter, HTTPException, Query, Response
from fastapi.responses import JSONResponse

from db import StatsDB, stats_db
import enrichment
from receiver_insights import router as insights_router
from receiver_raster import router as raster_router

router = APIRouter(prefix="/api/history")
router.include_router(insights_router)
router.include_router(raster_router)

# Whitelists prevent SQL injection via dynamic column names
_HEATMAP_METRICS = {
    "ac_total":    "ac_total",
    "ac_civil":    "ac_civil",
    "ac_military": "ac_military",
}
_CALENDAR_METRICS = {
    "ac_peak":           "ac_peak",
    "ac_civil_peak":     "ac_civil_peak",
    "ac_military_peak":  "ac_military_peak",
    "msg_total":         "msg_total",
    "msg_max":           "msg_max",
    "unique_aircraft":   "unique_aircraft",
}
_VALID_FLAGS = frozenset(StatsDB._NOTABLE_FLAGS)
_NOTABLE_SORT_COLS = frozenset(StatsDB._NOTABLE_SORT_MAP)

_VALID_BUCKETS = {15, 60}


@router.get("/live-rates")
async def live_rates(
    end_minute: int = Query(..., ge=0, le=1_000_000_000),
    minutes: int = Query(60),
) -> list[dict]:
    if minutes not in (15, 60, 360, 1440):
        raise HTTPException(422, "Choose 15, 60, 360 or 1440 minutes")
    return await asyncio.to_thread(stats_db.query_live_rates, end_minute, minutes)


@router.get("/profile")
async def traffic_profile(day: date) -> list[dict]:
    start = int(datetime.combine(day, datetime.min.time(), tzinfo=timezone.utc).timestamp())
    return await asyncio.to_thread(stats_db.query_traffic_profile, start)


@router.get("/heatmap")
async def heatmap(
    metric: str = Query("ac_total"),
    days: int = Query(30, ge=7, le=30),
    bucket: int = Query(15),
) -> list[dict]:
    if metric not in _HEATMAP_METRICS:
        raise HTTPException(400, f"Unknown metric. Valid: {sorted(_HEATMAP_METRICS)}")
    if bucket not in _VALID_BUCKETS:
        raise HTTPException(400, f"Invalid bucket. Valid: {sorted(_VALID_BUCKETS)}")
    col = _HEATMAP_METRICS[metric]
    return await asyncio.to_thread(stats_db.query_heatmap, col, days, bucket)


@router.get("/heatmap/group")
async def heatmap_group(
    types: Optional[str] = Query(None),
    category: Optional[str] = Query(None),
    days: int = Query(30, ge=7, le=30),
    bucket: int = Query(15),
) -> list[dict]:
    if bucket not in _VALID_BUCKETS:
        raise HTTPException(400, f"Invalid bucket. Valid: {sorted(_VALID_BUCKETS)}")
    type_codes = [t.strip().upper() for t in types.split(',') if t.strip()] if types else None
    cat_prefix = category.strip().upper() if category else None
    return await asyncio.to_thread(
        stats_db.query_heatmap_group, type_codes, cat_prefix, days, bucket
    )


@router.get("/heatmap/type")
async def heatmap_type(
    type_code: str = Query(...),
    days: int = Query(30, ge=7, le=30),
    bucket: int = Query(15),
) -> list[dict]:
    if bucket not in _VALID_BUCKETS:
        raise HTTPException(400, f"Invalid bucket. Valid: {sorted(_VALID_BUCKETS)}")
    return await asyncio.to_thread(
        stats_db.query_heatmap_type, type_code.upper(), days, bucket
    )


@router.get("/heatmap/operator")
async def heatmap_operator(
    operator: str = Query(...),
    days: int = Query(30, ge=7, le=30),
    bucket: int = Query(15),
) -> list[dict]:
    if bucket not in _VALID_BUCKETS:
        raise HTTPException(400, f"Invalid bucket. Valid: {sorted(_VALID_BUCKETS)}")
    return await asyncio.to_thread(
        stats_db.query_heatmap_operator, operator, days, bucket
    )


@router.get("/calendar")
async def calendar(
    metric: str = Query("ac_peak"),
    months: int = Query(12, ge=1, le=24),
) -> list[dict]:
    if metric not in _CALENDAR_METRICS:
        raise HTTPException(400, f"Unknown metric. Valid: {sorted(_CALENDAR_METRICS)}")
    col = _CALENDAR_METRICS[metric]
    return await asyncio.to_thread(stats_db.query_calendar, col, months)


@router.get("/trend")
async def trend(
    days: int = Query(90, ge=7, le=365),
) -> list[dict]:
    return await asyncio.to_thread(stats_db.query_trend, days)


@router.get("/heatmap/options")
async def heatmap_options() -> dict:
    return await asyncio.to_thread(stats_db.query_heatmap_options)


@router.get("/heatmap/df")
async def heatmap_df(
    df: Optional[int] = Query(None),
    days: int = Query(30, ge=7, le=30),
    bucket: int = Query(60),
) -> list[dict]:
    if bucket not in _VALID_BUCKETS:
        raise HTTPException(400, f"Invalid bucket. Valid: {sorted(_VALID_BUCKETS)}")
    return await asyncio.to_thread(stats_db.query_heatmap_df, df, days, bucket)


@router.get("/calendar/new_aircraft")
async def calendar_new_aircraft(
    months: int = Query(12, ge=1, le=24),
) -> list[dict]:
    return await asyncio.to_thread(stats_db.query_new_aircraft_per_day, months)


@router.get("/calendar/military_aircraft")
async def calendar_military_aircraft(
    months: int = Query(12, ge=1, le=24),
) -> list[dict]:
    return await asyncio.to_thread(stats_db.query_military_aircraft_per_day, months)


@router.get("/calendar/notable_sightings")
async def calendar_notable_sightings(
    months: int = Query(12, ge=1, le=24),
) -> list[dict]:
    return await asyncio.to_thread(stats_db.query_notable_sightings_per_day, months)


@router.get("/calendar/group")
async def calendar_group(
    months: int = Query(12, ge=1, le=24),
    types: Optional[str] = Query(None),
    category: Optional[str] = Query(None),
) -> list[dict]:
    type_codes = [t.strip().upper() for t in types.split(',') if t.strip()] if types else None
    cat_prefix = category.strip().upper() if category else None
    return await asyncio.to_thread(
        stats_db.query_calendar_group, months, type_codes, cat_prefix
    )


@router.get("/receiver/scatter")
async def receiver_scatter(days: int = Query(7, ge=1, le=30)) -> list[dict]:
    return await asyncio.to_thread(stats_db.query_receiver_scatter, days)


@router.get("/receiver/signal")
async def receiver_signal(days: int = Query(14, ge=1, le=90)) -> list[dict]:
    return await asyncio.to_thread(stats_db.query_signal_percentiles, days)


@router.get("/receiver/df")
async def receiver_df(days: int = Query(30, ge=1, le=90)) -> list[dict]:
    return await asyncio.to_thread(stats_db.query_df_breakdown, days)


@router.get("/receiver/baseline")
async def receiver_baseline() -> list[dict]:
    return await asyncio.to_thread(stats_db.query_receiver_baseline)


@router.get("/receiver/distributions")
async def receiver_distributions(response: Response) -> dict:
    response.headers["Cache-Control"] = "private, max-age=15"
    return await asyncio.to_thread(stats_db.query_distributions)


@router.get("/receiver/unique_aircraft")
async def receiver_unique_aircraft(days: int = Query(90, ge=7, le=365)) -> list[dict]:
    return await asyncio.to_thread(stats_db.query_unique_aircraft_per_day, days)


@router.get("/receiver/completeness")
async def receiver_completeness(days: int = Query(90, ge=7, le=365)) -> list[dict]:
    return await asyncio.to_thread(stats_db.query_completeness, days)


@router.get("/receiver/position_decode_rate")
async def receiver_position_decode_rate(response: Response, days: int = Query(30, ge=7, le=365)) -> list[dict]:
    rows, warming = await asyncio.to_thread(stats_db.query_position_decode_rate, days, include_warming=True)
    if warming:
        response.headers["X-History-Warming"] = "true"
    return rows


@router.get("/alt_heatmap")
async def alt_heatmap(hours: int = Query(24, ge=1, le=168)) -> dict:
    return await asyncio.to_thread(stats_db.query_alt_heatmap, hours)


@router.get("/range_heatmap")
async def range_heatmap(hours: int = Query(24, ge=1, le=168)) -> dict:
    return await asyncio.to_thread(stats_db.query_range_heatmap, hours)


@router.get("/signal_heatmap")
async def signal_heatmap(hours: int = Query(24, ge=1, le=168)) -> dict:
    return await asyncio.to_thread(stats_db.query_signal_heatmap, hours)


@router.get("/skyview")
async def skyview_history(hours: int = Query(24, ge=1, le=168)) -> dict:
    """Azimuth × elevation heatmap from coverage_samples for Sky View history mode."""
    return await asyncio.to_thread(stats_db.query_skyview_history, hours)


@router.get("/skyview/points")
async def skyview_history_points(hours: int = Query(24, ge=1, le=168)) -> dict:
    """Individual coverage_samples points for Sky View history dot mode.

    Returns points as [bearing_deg, range_nm, altitude_ft, signal_dbfs] for the
    last N hours. Downsampled to at most 20,000 points to keep payload manageable.
    """
    return await asyncio.to_thread(stats_db.query_skyview_points, hours)


@router.get("/notable/options")
async def notable_options() -> dict:
    return await asyncio.to_thread(stats_db.query_notable_options)


@router.get("/notable/visits")
async def notable_visits(
    icao: str = Query(..., min_length=1, max_length=16),
    limit: int = Query(50, ge=1, le=500),
    offset: int = Query(0, ge=0),
) -> dict:
    return await asyncio.to_thread(stats_db.query_notable_visits, icao, limit, offset)


@router.get("/notable")
async def notable(
    limit: int = Query(100, ge=1, le=500),
    offset: int = Query(0, ge=0),
    flag: str = Query("all"),
    days: Optional[int] = Query(None, ge=1, le=365),
    type_code: Optional[str] = Query(None),
    sort_col: Optional[str] = Query(None),
    sort_dir: str = Query("desc"),
    search: Optional[str] = Query(None, max_length=150),
    military: Optional[int] = Query(None, ge=0, le=1),
    operator: Optional[str] = Query(None, max_length=500),
    country: Optional[str] = Query(None, max_length=100),
    type_category: Optional[str] = Query(None, max_length=50),
    year: Optional[str] = Query(None, max_length=10),
    origin: Optional[str] = Query(None, max_length=10),
    dest: Optional[str] = Query(None, max_length=10),
    export: bool = Query(False),
) -> Response:
    if flag not in _VALID_FLAGS:
        raise HTTPException(400, f"Unknown flag. Valid: {sorted(_VALID_FLAGS)}")
    if sort_col and sort_col not in _NOTABLE_SORT_COLS:
        raise HTTPException(400, "Invalid sort column")
    if sort_dir not in ("asc", "desc"):
        sort_dir = "desc"
    rows, total = await asyncio.to_thread(
        stats_db.query_notable, flag, -1 if export else limit, 0 if export else offset,
        days, type_code, sort_col, sort_dir, search=search, military=military,
        operator=operator, country=country, type_category=type_category,
        year=year, origin=origin, dest=dest,
    )
    result = {"total": total, "items": rows}
    if export:
        # Read all matching rows in one query so live updates cannot shift
        # page boundaries. Avoid blocking the event loop on large exports.
        return await asyncio.to_thread(JSONResponse, result)
    # Keep registry operator and year aligned with filters and ordering.
    for row in rows:
        icao = row["icao"]
        adsbx = enrichment.db.get_adsbx(icao)
        hexdb = enrichment.db.get_hexdb_cached(icao)
        mfr   = (adsbx and adsbx.get("manufacturer")) or (hexdb and hexdb.get("Manufacturer")) or ""
        model = (adsbx and adsbx.get("model")) or (hexdb and hexdb.get("Type")) or ""
        type_desc = (f"{mfr} {model}".strip()) or None
        row["type_desc"] = type_desc or row.get("manufacturer") or None
    return JSONResponse(result)


@router.post("/visits/cleanup")
async def visits_cleanup(max_gap_mins: int = 10) -> dict:
    """Merge adjacent visit records for the same aircraft that were split by a
    backend restart or brief signal loss.  max_gap_mins: maximum gap (minutes)
    between end of one visit and start of the next to consider them the same flight."""
    max_gap_secs = max(1, min(max_gap_mins, 60)) * 60  # clamp 1–60 minutes
    merged = await asyncio.to_thread(stats_db.merge_short_visits, max_gap_secs)
    return {"merged": merged, "max_gap_mins": max_gap_mins}
