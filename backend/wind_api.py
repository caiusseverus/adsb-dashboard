"""The Wind page's readings: the half hours on record, and the wind and temperature in one of them."""
from __future__ import annotations

import math

from fastapi import APIRouter, Query

import config
import page_queries
from aircraft_state import _NATIVE_DECODE
from db import stats_db
from wind import BAND_FT, BLOCK_S, CELL_LAT, CELL_LON, recorder

router = APIRouter(prefix="/api/wind", tags=["wind"])


def _public(cell: dict) -> dict:
    east, north = cell["east"], cell["north"]
    return {
        "height": cell["band"] * BAND_FT,
        "lat": cell["lat"] * CELL_LAT, "lon": cell["lon"] * CELL_LON,
        "from": round(math.degrees(math.atan2(-east, -north))) % 360,
        "speed": round(math.hypot(east, north)),
        "temperature": cell["temperature"], "aircraft": cell["aircraft"],
        "spread": cell["spread"], "weak": bool(cell["weak"]),
    }


@router.get("")
async def wind(ts: int | None = Query(None, ge=0)) -> dict:
    found, cells = await page_queries.run(stats_db.wind_cells, ts)
    return {
        "ts": found, "length_s": BLOCK_S, "band_ft": BAND_FT, "cell": [CELL_LAT, CELL_LON],
        "receiver": [config.RECEIVER_LAT, config.RECEIVER_LON] if config.RECEIVER_LAT is not None else None,
        "beast": config.INGEST_MODE == "beast", "decoder": _NATIVE_DECODE,
        "cells": [_public(cell) for cell in cells], "status": recorder.status(),
    }


@router.get("/times")
async def wind_times() -> dict:
    return {"times": await page_queries.run(stats_db.wind_times)}
