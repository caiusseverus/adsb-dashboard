"""Settings and the first-run screen.

GET  /api/settings          values, which secrets are set, what waits for a restart, ignored environment
PUT  /api/settings          {"changes": {NAME: value}}; an empty value goes back to the default
POST /api/settings/restart  restarts the dashboard, where something starts it again
GET  /api/setup             whether the first-run screen is due
GET  /api/setup/find        looks for a receiver on this computer
POST /api/setup/test        tests a receiver address
POST /api/setup             saves the first-run answers together
"""
import asyncio
import os
import signal
import threading
from typing import Any, Callable, Optional

from fastapi import APIRouter, HTTPException
from pydantic import BaseModel, Field

import admin
import config
import enrichment
import receiver_location
import receiver_probe
import settings_store
from db import stats_db

router = APIRouter(prefix="/api", tags=["settings"])
on_change: Optional[Callable[[set[str]], None]] = None  # set by main.py
_setup_lock = threading.Lock()
_FIND = ("localhost", "host.docker.internal")


def countries() -> list[str]:
    return sorted(set(enrichment._CR_NAME))


def _changed(names: set[str]) -> None:
    if names and on_change is not None:
        on_change(names)


class Changes(BaseModel):
    changes: dict[str, Any]


@router.get("/settings")
async def get_settings() -> dict:
    current, ignored = await asyncio.gather(
        asyncio.to_thread(settings_store.current, stats_db), asyncio.to_thread(settings_store.ignored_environment))
    return current | {"ignored": ignored, "can_restart": bool(config.INSTALLED_AS), "countries": countries()}


@router.put("/settings")
async def put_settings(body: Changes) -> dict:
    _check_country(body.changes.get("HOME_COUNTRY"))
    try:
        changed = await asyncio.to_thread(settings_store.save, stats_db, body.changes)
    except ValueError as exc:
        raise HTTPException(400, str(exc)) from exc
    _changed(changed)
    return await get_settings()


def _check_country(name) -> None:
    # Aircraft countries come from this list, so another spelling would never match.
    if name and str(name).strip().lower() not in {country.lower() for country in countries()}:
        raise HTTPException(400, "Choose a country from the list")


class Empty(BaseModel):
    """Makes the request JSON, which a page of another site cannot send here."""


@router.post("/settings/restart")
async def restart(_: Empty) -> dict:
    if not config.INSTALLED_AS:
        raise HTTPException(409, "Restart the dashboard on the server")
    asyncio.get_running_loop().call_later(0.5, os.kill, os.getpid(), signal.SIGTERM)
    return {"ok": True}


class Receiver(BaseModel):
    host: str = Field(max_length=253)
    port: int = Field(ge=1, le=65535)

    def checked(self) -> tuple[str, int]:
        try:
            return settings_store.host(self.host.strip()), self.port
        except ValueError as exc:
            raise HTTPException(400, f"The receiver address {exc}") from exc


class Setup(Receiver):
    lat: float | None = Field(None, ge=-90, le=90, allow_inf_nan=False)
    lon: float | None = Field(None, ge=-180, le=180, allow_inf_nan=False)
    country: str = Field("", max_length=80)
    password: str = Field("", max_length=admin.LONGEST)


@router.get("/setup")
async def get_setup() -> dict:
    needed = await asyncio.to_thread(settings_store.setup_needed, stats_db)
    return {"needed": needed, "countries": countries() if needed else []}


@router.get("/setup/find")
async def find_receiver() -> dict:
    results = await asyncio.gather(*(receiver_probe.test(host, 30005) for host in _FIND))
    for wanted in ("messages", "silent"):
        for host, result in zip(_FIND, results):
            if result == wanted:
                return {"host": host, "port": 30005, "result": result}
    return {"host": None}


@router.post("/setup/test")
async def test_receiver(body: Receiver) -> dict:
    return {"result": await receiver_probe.test(*body.checked())}


def _save_setup(body: Setup) -> None:
    with _setup_lock:  # of two at once, the second must find it done
        if not settings_store.setup_needed(stats_db):
            raise HTTPException(409, "The dashboard is already set up. Use Settings")
        host, port = body.checked()
        _check_country(body.country)
        if (body.lat is None) != (body.lon is None):
            raise HTTPException(400, "Enter both latitude and longitude, or neither")
        if body.password:
            try:
                admin.set_first_password(body.password)
            except admin.Refused as exc:
                raise HTTPException(400, str(exc)) from exc
        settings_store.save(stats_db, {"BEAST_HOST": host, "BEAST_PORT": port, "HOME_COUNTRY": body.country})
        if body.lat is not None:
            receiver_location.save(receiver_location.Place(lat=body.lat, lon=body.lon))
        settings_store.finish_setup(stats_db)


@router.post("/setup")
async def finish_setup(body: Setup) -> dict:
    await asyncio.to_thread(_save_setup, body)
    _changed({"BEAST_HOST", "HOME_COUNTRY", "RECEIVER_PLACE"})
    return {"ok": True}
