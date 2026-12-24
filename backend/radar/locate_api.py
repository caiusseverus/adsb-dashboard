"""Routes of the Localise page: aircraft that send no position, placed from their radar replies."""
from typing import Literal

from fastapi import APIRouter, HTTPException, Query, Request
from pydantic import BaseModel

from db import stats_db
import page_queries

from .locate_record import RECORD_DAYS

router = APIRouter(prefix="/api/localise", tags=["localise"])


class Mode(BaseModel):
    enabled: bool


def _switch(service) -> dict:
    return {"enabled": service.enabled, "reason": service.reason()}


@router.get("")
def get_localise(request: Request):
    service = request.app.state.locate_service
    locator = service.locator
    if locator is None:
        return {"status": {"state": "unavailable", "reason": service.reason()}, "aircraft": [], "checks": []}
    return {"status": locator.status(), "aircraft": locator.aircraft(), "checks": locator.checks()}


@router.get("/accuracy")
async def get_accuracy(source: Literal["adsb", "mlat"] = "adsb", hours: int = Query(24, ge=1, le=RECORD_DAYS * 24),
                       height: Literal["low", "middle", "high"] | None = None, latest_version: bool = False):
    """How far off places were, from the record. It can be read with aircraft location off."""
    return await page_queries.run(stats_db.locate_accuracy, source, hours, height, latest_version)


@router.get("/aircraft/{icao}")
def get_localised_aircraft(icao: str, request: Request):
    service = request.app.state.locate_service
    locator = service.locator
    if locator is None:
        raise HTTPException(409, service.reason())
    try:
        found = locator.detail(int(icao, 16))
    except ValueError:
        raise HTTPException(422, "not an aircraft address") from None
    if found is None:
        raise HTTPException(404, "not being located")
    return found


@router.get("/mode")
def get_localise_mode(request: Request):
    return _switch(request.app.state.locate_service)


@router.put("/mode")
def set_localise_mode(mode: Mode, request: Request):
    """The switch in Settings. It is saved, and takes effect at once."""
    service = request.app.state.locate_service
    service.set_enabled(mode.enabled)
    return _switch(service)
