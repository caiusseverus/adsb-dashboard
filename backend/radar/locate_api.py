"""Routes of the Localise page: aircraft that send no position, placed from their radar replies."""
import asyncio
from typing import Literal

from fastapi import APIRouter, HTTPException, Query, Request
from pydantic import BaseModel

import config
from db import stats_db

from .locate_record import RECORD_DAYS

router = APIRouter(prefix="/api/localise", tags=["localise"])


class Mode(BaseModel):
    enabled: bool


def _unavailable() -> str:
    if not config.LOCALISE_OBSERVATION_SOCKET:
        return "not_configured"
    if config.RECEIVER_LAT is None or config.RECEIVER_LON is None:
        return "no_receiver_position"
    return "no_radar_worker"


def _locator(request: Request):
    locator = getattr(request.app.state, "aircraft_locator", None)
    if locator is None:
        raise HTTPException(409, _unavailable())
    return locator


@router.get("")
def get_localise(request: Request):
    locator = getattr(request.app.state, "aircraft_locator", None)
    if locator is None:
        return {"status": {"state": "unavailable", "enabled": False, "reason": _unavailable()}, "aircraft": [],
                "checks": []}
    return {"status": locator.status(), "aircraft": locator.aircraft(), "checks": locator.checks()}


@router.get("/accuracy")
async def get_accuracy(source: Literal["adsb", "mlat"] = "adsb", hours: int = Query(24, ge=1, le=RECORD_DAYS * 24),
                       height: Literal["low", "middle", "high"] | None = None, latest_version: bool = False):
    """How far off places were, from the record. It can be read with aircraft location off."""
    return await asyncio.to_thread(stats_db.locate_accuracy, source, hours, height, latest_version)


@router.get("/aircraft/{icao}")
def get_localised_aircraft(icao: str, request: Request):
    locator = _locator(request)
    try:
        found = locator.detail(int(icao, 16))
    except ValueError:
        raise HTTPException(422, "not an aircraft address") from None
    if found is None:
        raise HTTPException(404, "not being located")
    return found


@router.put("/mode")
def set_localise_mode(mode: Mode, request: Request):
    """Pause or resume until the next restart."""
    locator = _locator(request)
    locator.set_enabled(mode.enabled)
    return locator.status()
