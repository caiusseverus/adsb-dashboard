"""
Emergency squawk events router.

GET /api/squawks/events?days=30  — recent 7700/7600/7500 events
"""
import asyncio
from fastapi import APIRouter, Query
from db import stats_db

router = APIRouter(prefix="/api/squawks")


@router.get("/events")
async def squawk_events(
    days:  int = Query(default=30, ge=1, le=365),
    limit: int = Query(default=500, ge=1, le=2000),
    offset: int = Query(0, ge=0),
    search: str = Query("", max_length=100),
    filter: str = Query("", pattern=r"^(all|confirmed|unconfirmed|active|7500|7600|7700)?$"),
    start: float | None = Query(None, description="Unix time; used instead of days"),
    end: float | None = Query(None, description="Unix time"),
    since: float | None = Query(None, description="Only events written at or after this updated_ts"),
) -> list[dict]:
    return await asyncio.to_thread(stats_db.query_squawk_events, days, limit, offset, search, filter,
                                   start=start, end=end, since=since)


@router.get("/context/{event_id}")
async def get_squawk_context(event_id: int) -> dict:
    return await asyncio.to_thread(stats_db.query_squawk_context, event_id)
