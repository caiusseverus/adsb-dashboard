"""Where the receiver is: the place saved in Settings, or else RECEIVER_LAT and RECEIVER_LON.

Everything reads config.RECEIVER_LAT and config.RECEIVER_LON when it needs them, so a new place
takes effect at once. What keeps a copy, the radar worker and aircraft location, is told by on_change.
"""
import asyncio
import json
import logging
from threading import Lock
from typing import Callable, Optional

from fastapi import APIRouter, BackgroundTasks
from pydantic import BaseModel, Field

import config
import terrain
from db import stats_db

log = logging.getLogger(__name__)
router = APIRouter(prefix="/api/receiver-location", tags=["settings"])

_KEY = "receiver_location"
_lock = Lock()
on_change: Optional[Callable[[float, float], None]] = None  # set by main.py


class Place(BaseModel):
    lat: float = Field(..., ge=-90, le=90, allow_inf_nan=False)
    lon: float = Field(..., ge=-180, le=180, allow_inf_nan=False)


def load() -> None:
    """Use the saved place, if there is one, instead of the server's configuration."""
    saved = stats_db.get_saved_setting(_KEY)
    if saved:
        place = Place(**json.loads(saved))
        config.RECEIVER_LAT, config.RECEIVER_LON = place.lat, place.lon


def save(place: Place) -> bool:
    """Save and use a place. True if it differs from the one in use."""
    with _lock:  # two at once must be saved and passed on in the same order
        stats_db.set_notify_pref(_KEY, place.model_dump_json())
        if (place.lat, place.lon) == (config.RECEIVER_LAT, config.RECEIVER_LON):
            return False
        config.RECEIVER_LAT, config.RECEIVER_LON = place.lat, place.lon
        log.info("The receiver location was changed in Settings")
        if on_change is not None:
            on_change(place.lat, place.lon)
        return True


@router.get("")
def get_receiver_location() -> dict:
    return {"lat": config.RECEIVER_LAT, "lon": config.RECEIVER_LON}


@router.put("")
async def set_receiver_location(place: Place, background: BackgroundTasks) -> dict:
    if await asyncio.to_thread(save, place):
        background.add_task(terrain.prewarm_cache, place.lat, place.lon)
    return get_receiver_location()
