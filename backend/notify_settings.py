"""
Notification settings API.

GET  /api/notify/prefs              — all prefs
POST /api/notify/prefs              — set one pref {key, value}
GET  /api/notify/watchlist          — full watchlist
GET  /api/notify/watchlist/{icao}   — is this ICAO watched?
POST /api/notify/watchlist/{icao}   — add to watchlist {label?, max_range_nm?}
DELETE /api/notify/watchlist/{icao} — remove from watchlist
POST /api/notify/test               — send a test alert over each channel
POST /api/notify/backup             — trigger manual backup now
PUT  /api/notify/backup             — save the backup folder and number to keep
"""
import asyncio
import math
import re

from fastapi import APIRouter, HTTPException
from pydantic import BaseModel, Field

import config
import notifications
from db import BackupError, stats_db

router = APIRouter(prefix="/api/notify")


@router.get("/prefs")
async def get_prefs() -> dict:
    """The saved preferences, and which channels are set up. Without a channel nothing is sent."""
    prefs = await asyncio.to_thread(stats_db.get_notify_prefs)
    return prefs | {"channels": {"ntfy": bool(config.NTFY_URL), "email": bool(config.NOTIFY_EMAIL_TO)}}


def _check_range(value: float | None) -> None:
    if value is not None and not (math.isfinite(value) and value > 0):
        raise HTTPException(400, "The range must be more than 0")


class PrefUpdate(BaseModel):
    key: str
    value: str

@router.post("/prefs")
async def set_pref(body: PrefUpdate) -> dict:
    if body.key in {"notify_emergency", "notify_acas", "notify_military", "notify_interesting"}:
        if body.value not in ("true", "false"):
            raise HTTPException(400, "A switch must be true or false")
    elif body.key in {"military_max_range_nm", "interesting_max_range_nm", "acas_max_range_nm"}:
        try:
            _check_range(float(body.value) if body.value else None)
        except ValueError:
            raise HTTPException(400, "The range must be a number") from None
    else:
        raise HTTPException(400, f"Unknown pref key: {body.key}")
    await asyncio.to_thread(stats_db.set_notify_pref, body.key, body.value)
    return {"ok": True}


@router.get("/watchlist")
async def get_watchlist() -> list[dict]:
    return await asyncio.to_thread(stats_db.get_notify_watchlist)


@router.get("/watchlist/{icao}")
async def get_watched(icao: str) -> dict:
    icao = icao.upper()
    watched = await asyncio.to_thread(stats_db.is_watched, icao)
    return {"icao": icao, "watched": watched}


class WatchBody(BaseModel):
    label: str | None = None
    max_range_nm: float | None = None

@router.post("/watchlist/{icao}")
async def add_watch(icao: str, body: WatchBody = WatchBody()) -> dict:
    icao = icao.upper()
    if not re.fullmatch(r"[0-9A-F]{6}", icao):
        raise HTTPException(400, "Enter 6 characters, 0–9 and A–F")
    _check_range(body.max_range_nm)
    await asyncio.to_thread(stats_db.add_to_watchlist, icao, body.label, body.max_range_nm)
    return {"ok": True, "icao": icao}


@router.delete("/watchlist/{icao}")
async def remove_watch(icao: str) -> dict:
    icao = icao.upper()
    await asyncio.to_thread(stats_db.remove_from_watchlist, icao)
    return {"ok": True, "icao": icao}


class TestRequest(BaseModel):
    """Empty, but it makes the request JSON, which a page of another site cannot send here."""


_test_running = asyncio.Lock()


@router.post("/test")
async def send_test(_: TestRequest) -> dict:
    if not notifications.any_channel():
        raise HTTPException(400, "Neither ntfy nor email is set up")
    if _test_running.locked():
        raise HTTPException(409, "A test is already being sent")
    async with _test_running:
        return {"results": await asyncio.to_thread(notifications.send_test)}


class BackupSettings(BaseModel):
    path: str
    retain: int = Field(ge=0)


@router.put("/backup")
async def set_backup(body: BackupSettings) -> dict:
    try:
        await asyncio.to_thread(stats_db.set_backup_config, body.path, body.retain)
    except BackupError as exc:
        raise HTTPException(400, str(exc)) from exc
    return {"ok": True}


@router.post("/backup")
async def trigger_backup() -> dict:
    try:
        path = await asyncio.to_thread(stats_db.run_backup)
    except BackupError as exc:
        raise HTTPException(500, str(exc)) from exc
    if path is None:
        raise HTTPException(400, "Backups are off")
    return {"ok": True, "path": str(path)}
