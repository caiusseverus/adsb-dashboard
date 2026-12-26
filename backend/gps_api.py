"""Events in which several aircraft near each other lost their GPS (gps_watch.py)."""
import time

from fastapi import APIRouter, Query

import config
import page_queries
from db import stats_db
from gps_watch import EVENT_S
from utils_geo import bearing_deg, haversine_nm

router = APIRouter(prefix="/api/gps", tags=["gps"])


def _on(drop: dict, now: float) -> bool:
    return not drop["over"] and 0 <= now - drop["ts_last"] <= EVENT_S


def _event(number: int, drops: list[dict], now: float) -> dict:
    # East and west of 180 degrees are counted on from the first aircraft.
    lon0 = drops[0]["lon"]
    lat = sum(d["lat"] for d in drops) / len(drops)
    lon = lon0 + sum((d["lon"] - lon0 + 180) % 360 - 180 for d in drops) / len(drops)
    lon = (lon + 180) % 360 - 180
    here = config.RECEIVER_LAT, config.RECEIVER_LON
    known = None not in here
    return {
        "id": number, "ts": min(d["ts"] for d in drops), "ts_last": max(d["ts_last"] for d in drops),
        "active": any(_on(d, now) for d in drops),
        "aircraft": len({d["icao"] for d in drops}), "lat": round(lat, 2), "lon": round(lon, 2),
        "range_nm": round(haversine_nm(*here, lat, lon)) if known else None,
        "bearing_deg": round(bearing_deg(*here, lat, lon)) % 360 if known else None,
        "drops": [{**{k: d[k] for k in ("ts", "ts_last", "kind", "altitude", "registration", "type_code", "operator")},
                   "icao": f"{d['icao']:06X}", "lat": round(d["lat"], 2), "lon": round(d["lon"], 2),
                   "recovered": bool(d["recovered"]), "active": _on(d, now)} for d in drops],
    }


@router.get("/events")
async def gps_events(
    days: int = Query(30, ge=1, le=365),
    start: float | None = Query(None, description="Unix time; used instead of days"),
    end: float | None = Query(None, description="Unix time"),
) -> dict:
    now = time.time()
    since, drops = await page_queries.run(
        stats_db.gps_events, now - days * 86400 if start is None else start, now + 1 if end is None else end)
    grouped: dict[int, list[dict]] = {}
    for drop in drops:
        grouped.setdefault(drop["event"], []).append(drop)
    return {"recording": config.INGEST_MODE == "beast", "since": since,
            "events": [_event(number, each, now) for number, each in grouped.items()][::-1]}
