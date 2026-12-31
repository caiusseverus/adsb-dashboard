"""
Coverage API router.

GET /api/coverage/polar?days=30       — scatter points for polar plot
GET /api/coverage/max_range?days=30   — max range per bearing sector
GET /api/coverage/coastline           — coastlines + borders projected to bearing/range
"""

import functools
import itertools
import json
from pathlib import Path

import orjson
from fastapi import APIRouter, HTTPException, Query, Response
from db import stats_db
import config
import hires_buffer
import page_queries
from utils_geo import haversine_nm as _haversine_nm, bearing_deg as _bearing_deg

# ── Coastline helpers ────────────────────────────────────────────────────────

_COASTLINE_PATH = config.static_data("coastline.json")


def _load_coastline() -> list:
    """The whole world's: some 80 MB once read, so it is not kept. The finished outlines are."""
    with open(_COASTLINE_PATH) as f:
        return json.load(f)


def _project_coastline(range_nm: float) -> dict:
    if config.RECEIVER_LAT is None or config.RECEIVER_LON is None:
        return {"segments": []}
    rlat, rlon = config.RECEIVER_LAT, config.RECEIVER_LON
    segments = []
    for line in _load_coastline():
        projected = [
            (_bearing_deg(rlat, rlon, lat, lon), _haversine_nm(rlat, rlon, lat, lon))
            for lat, lon in line
        ]
        for i in range(len(projected) - 1):
            b1, r1 = projected[i]
            b2, r2 = projected[i + 1]
            # Keep segment if at least one endpoint is within range
            if r1 > range_nm and r2 > range_nm:
                continue
            segments.append([round(b1, 1), round(r1, 1), round(b2, 1), round(r2, 1)])
    return {"segments": segments}


@functools.lru_cache(maxsize=8)
def _coastline_body(receiver: tuple, range_nm: float) -> bytes:
    """The finished response. It depends only on these arguments and takes seconds on a Pi."""
    return orjson.dumps(_project_coastline(range_nm))


# ── Airport helpers ──────────────────────────────────────────────────────────

_AIRPORTS_PATH = config.static_data("airports.json")
_airports_cache: list | None = None


def _load_airports() -> list:
    global _airports_cache
    if _airports_cache is None:
        if _AIRPORTS_PATH.exists():
            with open(_AIRPORTS_PATH) as f:
                _airports_cache = json.load(f)
        else:
            _airports_cache = []
    return _airports_cache


def _project_airports(range_nm: float, types: str) -> dict:
    if config.RECEIVER_LAT is None or config.RECEIVER_LON is None:
        return {"airports": []}
    rlat, rlon = config.RECEIVER_LAT, config.RECEIVER_LON
    allowed = set(t.strip() for t in types.split(","))
    result = []
    for ap in _load_airports():
        if ap["type"] not in allowed:
            continue
        r = _haversine_nm(rlat, rlon, ap["lat"], ap["lon"])
        if r > range_nm:
            continue
        b = _bearing_deg(rlat, rlon, ap["lat"], ap["lon"])
        result.append({
            "name":     ap["name"],
            "iata":     ap["iata"],
            "icao":     ap["icao"],
            "bearing":  round(b, 1),
            "range_nm": round(r, 1),
            "type":     ap["type"],
        })
    return {"airports": result}


@functools.lru_cache(maxsize=16)
def _airports_body(receiver: tuple, range_nm: float, types: str) -> bytes:
    return orjson.dumps(_project_airports(range_nm, types))


def _receiver() -> tuple:
    return config.RECEIVER_LAT, config.RECEIVER_LON


router = APIRouter(prefix="/api/coverage")


@router.get("/polar")
async def coverage_polar(days: int = Query(default=30, ge=1, le=90)) -> list[dict]:
    return await page_queries.run(stats_db.query_polar, days)


@router.get("/polar_bins")
async def coverage_polar_bins(
    days: int = Query(default=30, ge=1, le=90),
    sectors: int = Query(default=32, ge=8, le=360),
) -> dict:
    return await page_queries.run(stats_db.query_polar_bins, days, sectors)



@router.get("/max_range")
async def coverage_max_range(days: int = Query(default=30, ge=1, le=90)) -> list[dict]:
    return await page_queries.run(stats_db.query_max_range_by_bearing, days)


@router.get("/range_percentiles")
async def coverage_range_percentiles(days: int = Query(default=30, ge=1, le=90)) -> list[dict]:
    return await page_queries.run(stats_db.query_range_percentiles, days)


@router.get("/azimuth_elevation")
async def coverage_azimuth_elevation(days: int = Query(default=30, ge=1, le=90)) -> list[dict]:
    return await page_queries.run(stats_db.query_azimuth_elevation, days)


@router.get("/range_trend")
async def coverage_range_trend(response: Response, days: int = Query(default=90, ge=7, le=365)) -> list[dict]:
    """Daily P95, P99, mean and sample count for the receiver range trend."""
    rows, warming = await page_queries.run(
        stats_db.query_coverage_range_trend, days, include_warming=True, include_counts=True,
    )
    if warming:
        response.headers["X-History-Warming"] = "true"
    return rows


@router.get("/flow")
async def coverage_flow(
    days:     int   = Query(default=7,    ge=1,   le=30),
    grid_deg: float = Query(default=0.05, ge=0.01, le=0.5),
) -> Response:
    """Grid-binned traffic density map.
    Reconstructs lat/lon from bearing_deg + range_nm + receiver coords.
    Returns {cells: [[lat, lon, count], ...], max_count, grid_deg,
             receiver_lat, receiver_lon}"""
    return await page_queries.answer(stats_db.query_coverage_flow, days, grid_deg)


def _points_body(*args, **kwargs) -> bytes:
    return _in_parts({**stats_db.query_coverage_points(*args, **kwargs),
                      "receiver_alt_ft": config.RECEIVER_ALT_FT}, "points", 1000)


@router.get("/points")
async def coverage_points(
    days:                 int        = Query(default=30,     ge=1,    le=365),
    max_points:           int        = Query(default=100000, ge=10000, le=500000),
    military:             bool       = Query(default=False),
    mlat:                 bool       = Query(default=False),
    operator:             str | None = Query(default=None),
    type_codes:           str | None = Query(default=None),   # comma-separated
    type_category_prefix: str | None = Query(default=None),   # e.g. "H" for rotary
    icao:                 str | None = Query(default=None),
    direct:               bool       = Query(default=False),
    min_alt:              int | None = Query(default=None),
    max_alt:              int | None = Query(default=None),
    min_range:          float | None = Query(default=None, ge=0, allow_inf_nan=False),
    max_range:          float | None = Query(default=None, ge=0, allow_inf_nan=False),
    bearing_from:       float | None = Query(default=None, ge=0, le=360),
    bearing_to:         float | None = Query(default=None, ge=0, le=360),
    offset_days:          int        = Query(default=0, ge=0, le=365),
    anchor_ts:            int | None = Query(default=None, ge=0, le=253402300799),
    sectors:              bool       = Query(default=False),
) -> Response:
    """Bounded positions and total matches in (anchor - offset - days, anchor - offset].

    Altitude bounds are in feet and range bounds are in nautical miles.
    Bearing bounds are inclusive degrees clockwise from north and may wrap.
    ``sectors`` adds counts and furthest ranges of every match, by direction, source and height.
    """
    if direct and mlat:
        raise HTTPException(status_code=422, detail="Choose either direct or MLAT positions")
    if min_alt is not None and max_alt is not None and min_alt > max_alt:
        raise HTTPException(status_code=422, detail="Minimum altitude exceeds maximum")
    if min_range is not None and max_range is not None and min_range > max_range:
        raise HTTPException(status_code=422, detail="Minimum range exceeds maximum")
    tc_list = [c.strip() for c in type_codes.split(",") if c.strip()] if type_codes else None
    body = await page_queries.run(
        _points_body, days, max_points,
        True if military else None,
        operator or None,
        tc_list or None,
        type_category_prefix or None,
        mlat,
        icao.strip().upper() if icao else None,
        direct=direct, min_alt=min_alt, max_alt=max_alt,
        min_range=min_range, max_range=max_range,
        bearing_from=bearing_from, bearing_to=bearing_to,
        offset_days=offset_days, anchor_ts=anchor_ts, sectors=sectors,
    )
    return Response(body, media_type="application/json")


@router.get("/coastline")
async def coverage_coastline(
    range_nm: float = Query(default=400, ge=100, le=1000),
) -> Response:
    """Coastline + country borders projected to bearing/range from receiver.
    Returns {segments: [[bearing1, range1, bearing2, range2], ...]}
    Returns empty segments if receiver location is not configured or data file is missing."""
    try:
        body = await page_queries.run(_coastline_body, _receiver(), range_nm)
    except FileNotFoundError:   # not remembered: the file may be back next time
        body = b'{"segments":[]}'
    return Response(body, media_type="application/json")


@router.get("/airports")
async def coverage_airports(
    range_nm: float = Query(default=400, ge=50,  le=1000),
    types:    str   = Query(default="large_airport"),
) -> Response:
    """Airports projected to bearing/range from receiver.
    types: comma-separated — large_airport and/or medium_airport"""
    body = await page_queries.run(_airports_body, _receiver(), range_nm, types)
    return Response(body, media_type="application/json")


def _in_parts(answer: dict, name: str, size: int) -> bytes:
    """The answer encoded, with its long list ``name``, an iterator, taken ``size`` items at a time.

    All of it at once takes 40 MB as Python objects, and leaves memory in small pieces that
    cannot be given back."""
    items, parts = iter(answer.pop(name)), []
    while part := list(itertools.islice(items, size)):
        parts.append(orjson.dumps(part)[1:-1])
    return b'%b,"%b":[%b]}' % (orjson.dumps(answer)[:-1], name.encode(), b",".join(parts))


def _tracks_body(answer: dict) -> bytes:
    return _in_parts({**answer, "max_range_nm": config.MAX_RANGE_NM}, "tracks", 1)


def _hires_body(start_ts: int, end_ts: int) -> bytes:
    return _tracks_body(hires_buffer.query_tracks(start_ts, end_ts))


@router.get("/timelapse_hires")
async def coverage_timelapse_hires(
    start_ts: int = Query(..., ge=0, le=2**32, description="Unix timestamp — window start"),
    end_ts:   int = Query(..., ge=0, le=2**32, description="Unix timestamp — window end"),
) -> Response:
    """High-resolution replay from the in-memory buffer with policy-dependent retention.
    Falls back gracefully to sparse data if the server recently restarted.
    Same response format as /timelapse."""
    if end_ts - start_ts > 90_000:
        raise HTTPException(status_code=400, detail="Window exceeds 25 hours")
    if end_ts - start_ts < 300:
        raise HTTPException(status_code=400, detail="Window too short (min 5 min)")
    return Response(await page_queries.run(_hires_body, start_ts, end_ts), media_type="application/json")  # as below


def _timelapse_body(start_ts: int, end_ts: int) -> bytes:
    return _tracks_body(stats_db.query_timelapse_tracks(start_ts, end_ts))


@router.get("/timelapse")
async def coverage_timelapse(
    start_ts: int = Query(..., description="Unix timestamp — window start"),
    end_ts:   int = Query(..., description="Unix timestamp — window end"),
) -> Response:
    """Per-aircraft position tracks for the timelapse player and flight paths.
    Maximum window: 25 hours.  Minimum: 5 minutes."""
    if end_ts - start_ts > 90_000:
        raise HTTPException(status_code=400, detail="Window exceeds 25 hours")
    if end_ts - start_ts < 300:
        raise HTTPException(status_code=400, detail="Window too short (min 5 min)")

    # A day holds about a million values. Encode them in the worker thread:
    # FastAPI's own conversion runs on the event loop and stalls live updates.
    return Response(await page_queries.run(_timelapse_body, start_ts, end_ts), media_type="application/json")
