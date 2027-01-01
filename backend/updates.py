"""Versions: the check for a new release, the administrator's sign-in, and asking for an update.

This process cannot install anything. It leaves an empty file in the request folder; a separate
helper installs the newest official release, or the newest test version if the file is named "test".
It finds that version itself, reads nothing else from here, and writes its progress in the status folder.

GET  /api/ready              whether this version works; an updater waits for it
GET  /api/update             version, last check, progress of an update, and how this copy is updated
POST /api/update/check       asks GitHub now, at most once a minute
PUT  /api/update/daily       {"enabled": bool} the daily check
PUT  /api/update/tests       (administrator) {"enabled": bool} also offer test versions, then asks GitHub
POST /api/update/start       (administrator) asks the helper for the update
POST /api/admin/password     sets the first password, or changes it with the old one
POST /api/admin/sign-in, /api/admin/sign-out
"""
import asyncio
import json
import logging
import os
import re
import time
import urllib.error
import urllib.request
from pathlib import Path
from typing import Callable

from fastapi import APIRouter, HTTPException, Request, Response
from pydantic import BaseModel, Field

import admin
import aircraft_state
import config
import pre_update
import version
from db import stats_db

log = logging.getLogger(__name__)
router = APIRouter(prefix="/api", tags=["updates"])

LATEST = "https://api.github.com/repos/caiusseverus/adsb-dashboard/releases/latest"
RELEASES = "https://api.github.com/repos/caiusseverus/adsb-dashboard/releases?per_page=30"
_TIMEOUT_S = 5
_LARGEST = 2_000_000
_DAY_S = 86400
_PAGES = Path(__file__).resolve().parents[1] / "frontend" / "dist" / "index.html"

radar_connected: Callable[[], bool] = lambda: False   # set by main.py
_checking = asyncio.Lock()
_last_asked = 0.0


# ── Is this version working? ──

def problems() -> list[str]:
    """What keeps this version from working. A receiver that is off is no fault of the version."""
    found = []
    if not stats_db.can_write():
        found.append("the database cannot be written")
    if not _PAGES.is_file():
        found.append("the pages are missing")
    if config.INGEST_MODE != "readsb" and not aircraft_state._NATIVE_DECODE:
        found.append("the native decoder did not load")
    if config.RADAR_CORE_ENABLED and not radar_connected():
        found.append("the radar service is not connected")
    return found


@router.get("/ready")
async def ready(response: Response) -> dict:
    found = await asyncio.to_thread(problems)
    if found:
        response.status_code = 503
    return {"ready": not found, "version": version.VERSION, "problems": found}


# ── Is there a newer version? ──

def _parts(text: str) -> tuple | None:
    """In order of age. packaging/manager.py has the same rule, and one test for both."""
    match = re.fullmatch(r"v?(\d{1,6})\.(\d{1,6})\.(\d{1,6})(?:-(rc|dev)\.(\d{1,9})((?:\.[0-9A-Za-z]+)*))?(?:\+\S*)?", text)
    if not match:
        return None
    *numbers, kind, count, more = match.groups()
    # A development build is named after the release before it, so it is newer than that release. A build
    # made by hand adds words to the name of the one it was made from, and is newer than that one only.
    words = tuple((0, int(w), "") if w.isdigit() else (1, 0, w) for w in (more or "").split(".")[1:])
    return *map(int, numbers), {"rc": -1, None: 0, "dev": 1}[kind], int(count or 0), words


def is_newer(offered: str, installed: str) -> bool:
    new, old = _parts(offered), _parts(installed)
    return new is not None and (old is None or new > old)


def _fetch_latest(tests: bool) -> dict:
    """The newest release; with `tests`, the newest of releases and release candidates."""
    request = urllib.request.Request(RELEASES if tests else LATEST, headers={
        "Accept": "application/vnd.github+json", "User-Agent": "adsb-dashboard"})
    with urllib.request.urlopen(request, timeout=_TIMEOUT_S) as answer:
        found = json.loads(answer.read(_LARGEST))
    tag = r"v\d+\.\d+\.\d+" + (r"(-rc\.\d+)?" if tests else "")
    offered = [r for r in (found if tests else [found]) if re.fullmatch(tag, str(r["tag_name"]))
               and not r.get("draft") and (tests or not r.get("prerelease"))]
    if not offered:
        raise ValueError("not a release")
    found = max(offered, key=lambda r: _parts(r["tag_name"]))
    return {"version": found["tag_name"][1:], "notes": str(found.get("body") or "")[:50_000],
            "published": str(found.get("published_at") or "")}


def _why(exc: Exception) -> str:
    if isinstance(exc, urllib.error.HTTPError):
        if exc.code in (403, 429):
            return "GitHub is limiting requests from your address. Try again in an hour"
        if exc.code == 404:
            return "no release has been published"
        return f"GitHub answered with error {exc.code}"
    if isinstance(exc, (OSError, TimeoutError)):
        return "GitHub could not be reached"
    return "GitHub's answer could not be read"


def _last_check() -> dict:
    try:
        return json.loads(stats_db.get_saved_setting("update_check") or "{}")
    except ValueError:
        return {}


def _daily() -> bool:
    return stats_db.get_saved_setting("update_check_daily") != "false"


def _can_test() -> bool:
    """Whether the helper knows test versions. The one of a package always fits this version of the
    dashboard; Docker's is a file of its own, which may be older and says so itself."""
    if _method() != "button":
        return False
    try:
        return config.INSTALLED_AS == "package" or "test" in (config.UPDATE_DIR / "status" / "updater").read_text()
    except (OSError, ValueError):
        return False


def _tests() -> bool:
    return stats_db.get_saved_setting("update_tests") == "true" and _can_test()


async def check(*, afresh: bool = False) -> dict:
    """Ask GitHub. A failure keeps the last answer, unless `afresh`: then that was to another question."""
    global _last_asked
    async with _checking:
        if time.monotonic() - _last_asked < 60 and _last_asked and not afresh:
            return await asyncio.to_thread(_last_check)
        _last_asked = time.monotonic()
        kept = {} if afresh else await asyncio.to_thread(_last_check)
        try:
            tests = await asyncio.to_thread(_tests)
            latest = await asyncio.wait_for(asyncio.to_thread(_fetch_latest, tests), _TIMEOUT_S * 3)
            kept = {"latest": latest, "at": time.time(), "tried": time.time(), "error": None}
        except Exception as exc:
            log.info("The check for a new version failed: %s", exc)
            kept |= {"tried": time.time(), "error": _why(exc)}
        await asyncio.to_thread(stats_db.set_notify_pref, "update_check", json.dumps(kept))
        return kept


async def daily_check() -> None:
    """At most one request a day, also over restarts."""
    await asyncio.sleep(60)
    while True:
        try:
            due = (await asyncio.to_thread(_last_check)).get("tried", 0) + _DAY_S - time.time()
            if due <= 0 or due > _DAY_S:
                if await asyncio.to_thread(_daily):
                    await check()
                due = _DAY_S
        except Exception:
            log.exception("The daily check for a new version failed")
            due = _DAY_S
        await asyncio.sleep(min(due, 3600))


# ── Updating ──

def _progress() -> dict | None:
    if config.UPDATE_DIR is None:
        return None
    try:
        return json.loads((config.UPDATE_DIR / "status" / "update.json").read_text())
    except (OSError, ValueError):
        return None


def _method() -> str:
    """How this copy is updated: with the button, or by steps shown for this kind of install."""
    if config.UPDATE_DIR is not None and os.access(config.UPDATE_DIR / "request", os.W_OK) \
            and (config.UPDATE_DIR / "status" / "updater").exists():
        return "button"
    return {"docker": "docker", "package": "command"}.get(config.INSTALLED_AS, "source")


def _overview(token: str | None) -> dict:
    checked = _last_check()
    latest = checked.get("latest")
    return {
        **version.BUILD, "release": version.IS_RELEASE,
        "latest": latest, "newer": bool(latest and is_newer(latest["version"], version.VERSION)),
        "checked": checked.get("at"), "tried": checked.get("tried"), "error": checked.get("error"),
        "daily": _daily(), "tests": _tests(), "can_test": _can_test(),
        "method": _method(), "progress": _progress(),
        "previous": pre_update.about().get("from"),
        "password_set": admin.is_set(), "signed_in": admin.signed_in(token),
    }


@router.get("/update")
async def get_update(request: Request) -> dict:
    return await asyncio.to_thread(_overview, request.cookies.get(admin.COOKIE))


class Empty(BaseModel):
    """Makes the request JSON, which a page of another site cannot send here."""


@router.post("/update/check")
async def check_now(_: Empty, request: Request) -> dict:
    await check()
    return await get_update(request)


class Switch(BaseModel):
    enabled: bool


@router.put("/update/daily")
async def set_daily(body: Switch) -> dict:
    await asyncio.to_thread(stats_db.set_notify_pref, "update_check_daily", "true" if body.enabled else "false")
    return {"enabled": body.enabled}


async def _administrator(request: Request) -> None:
    if not await asyncio.to_thread(admin.signed_in, request.cookies.get(admin.COOKIE)):
        raise HTTPException(401, "Sign in first")


@router.put("/update/tests")
async def set_tests(body: Switch, request: Request) -> dict:
    await _administrator(request)
    if body.enabled and not await asyncio.to_thread(_can_test):
        raise HTTPException(409, "This installation cannot install test versions from here")
    await asyncio.to_thread(stats_db.set_notify_pref, "update_tests", "true" if body.enabled else "false")
    await check(afresh=True)
    return await get_update(request)


@router.post("/update/start")
async def start(_: Empty, request: Request) -> dict:
    await _administrator(request)
    overview = await get_update(request)
    if overview["method"] != "button":
        raise HTTPException(409, "This installation is updated on the server")
    if (overview["progress"] or {}).get("state") == "running":
        raise HTTPException(409, "An update is already running")
    if not overview["newer"]:
        raise HTTPException(409, "This is the newest version")
    short = await asyncio.to_thread(pre_update.missing_space)
    if short:
        raise HTTPException(409, f"{short // 1_000_000 + 1} MB more free space is needed for a copy of the database")
    try:
        # Empty on purpose: the helper takes nothing from here but which of the two it was asked for.
        (config.UPDATE_DIR / "request" / ("test" if overview["tests"] else "update")).touch()
    except OSError as exc:
        raise HTTPException(500, "The update could not be asked for") from exc
    log.warning("An administrator asked for the update to %s", overview["latest"]["version"])
    return {"ok": True}


# ── Administrator ──

class SignIn(BaseModel):
    password: str = Field(max_length=admin.LONGEST)


class NewPassword(BaseModel):
    new: str = Field(max_length=admin.LONGEST)
    old: str | None = Field(None, max_length=admin.LONGEST)


def _refusal(exc: admin.Refused) -> HTTPException:
    return HTTPException(429 if isinstance(exc, admin.Wait) else 403, str(exc))


def _give_session(response: Response, token: str) -> None:
    response.set_cookie(admin.COOKIE, token, max_age=admin.SESSION_S, httponly=True, samesite="strict", path="/api")


@router.post("/admin/password")
async def set_password(body: NewPassword, response: Response) -> dict:
    try:
        if body.old is None:
            await asyncio.to_thread(admin.set_first_password, body.new)
        else:
            await asyncio.to_thread(admin.change_password, body.old, body.new)
        _give_session(response, await asyncio.to_thread(admin.sign_in, body.new))
    except admin.Refused as exc:
        raise _refusal(exc) from exc
    return {"ok": True}


@router.post("/admin/sign-in")
async def sign_in(body: SignIn, response: Response) -> dict:
    try:
        _give_session(response, await asyncio.to_thread(admin.sign_in, body.password))
    except admin.Refused as exc:
        raise _refusal(exc) from exc
    return {"ok": True}


@router.post("/admin/sign-out")
async def sign_out(_: Empty, request: Request, response: Response) -> dict:
    admin.sign_out(request.cookies.get(admin.COOKIE))
    response.delete_cookie(admin.COOKIE, path="/api")
    return {"ok": True}
