"""
radar/api.py — FastAPI router for passive radar endpoints.

All endpoints are independent — each stage's data is queryable regardless
of whether later stages have converged.
"""

from __future__ import annotations

import asyncio
import logging
from threading import Lock
from typing import Annotated, Callable, Optional, TYPE_CHECKING

from fastapi import APIRouter, HTTPException, Query
from pydantic import BaseModel, Field, StrictBool

import config
import page_queries
from . import pulse_pattern, pulse_waits
from .codes import summarise_codes
from .contacts import WINDOW_US
from .horizon import haversine_nm, horizons
from .tracks import Pin

if TYPE_CHECKING:
    from .radar_timing import RadarTiming
    from .activity import CodeActivity
    from .search_status import SearchStatus
    from .code_models import CodeModels
    from .locate_service import LocateService
    from .tracks import RadarTracks

log = logging.getLogger(__name__)
_SAME_RADAR_NM = 3.0  # rows of one radar on two codes lie nearer than this; as SAME_PLACE_NM of the page

router = APIRouter(prefix="/api/radar", tags=["radar"])

# Populated by main.py after instantiation
_state: Optional["CodeModels"] = None  # each code's stored row (a copy of its radar's pin)
_tracks: Optional["RadarTracks"] = None
_radar_timing: Optional["RadarTiming"] = None  # each radar's own sync history, misses and frames
_locate_service: Optional["LocateService"] = None  # its locator learns the pulses
_code_activity: Optional["CodeActivity"] = None
_search_status: Optional["SearchStatus"] = None
_on_pins_changed: Optional[Callable[[int], object]] = None  # refreshes each code's copy of its radar's pin, given the code edited
_radar_core_stats_provider: Optional[Callable[[], dict]] = None

_fit_schedule_notify: Optional[Callable[[str, str], None]] = None
_fit_schedule_lock = Lock()


pulse_places_lock = Lock()


class FitSchedulingPayload(BaseModel):
    enabled: StrictBool


class PulsePlacesPayload(BaseModel):
    enabled: StrictBool


@router.get("/pulse-places")
def get_pulse_places_mode():
    """Whether radars without a pin stand where the timing of their pulses puts them."""
    from db import stats_db

    return {"enabled": stats_db.get_pulse_places_enabled()}


@router.put("/pulse-places")
def set_pulse_places_mode(payload: PulsePlacesPayload):
    """The switch in Settings. The page follows at once, the worker within a minute."""
    from db import stats_db

    with pulse_places_lock:  # two requests at once must be saved and used in the same order
        stats_db.set_pulse_places_enabled(payload.enabled)
        if _tracks is not None:
            _tracks.set_pulses_in_use(payload.enabled)
    return {"enabled": payload.enabled}


@router.get("/fit-scheduling")
def get_fit_scheduling():
    from db import stats_db

    return {"enabled": stats_db.get_radar_fit_as_soon_as_eligible(), "configurable": _fit_schedule_notify is not None}


@router.put("/fit-scheduling")
def set_fit_scheduling(payload: FitSchedulingPayload):
    from db import stats_db

    if _fit_schedule_notify is None:
        raise HTTPException(409, "Radar is off")
    # Two concurrent requests must persist and enqueue in the same order.
    with _fit_schedule_lock:
        stats_db.set_radar_fit_as_soon_as_eligible(payload.enabled)
        _fit_schedule_notify("FIT_AS_SOON_AS_ELIGIBLE", "true" if payload.enabled else "false")
    return {"enabled": payload.enabled, "configurable": True}


def register_radar_core_stats_provider(provider: Callable[[], dict]) -> None:
    """Injected by main.py so radar endpoints can include live radar-core stats."""
    global _radar_core_stats_provider
    _radar_core_stats_provider = provider


class ManualPositionPayload(BaseModel):
    lat: float = Field(..., ge=-90.0, le=90.0)
    lon: float = Field(..., ge=-180.0, le=180.0)
    note: Optional[str] = Field(default=None, max_length=500)


# ---------------------------------------------------------------------------
# Stage 1: IID activity and rotation
# ---------------------------------------------------------------------------
# Until 15 Dec 2026 GET /iids listed each code's replies, period and place from the code-level
# model; nothing read it once the radar page moved to /codes, and the model is gone (stage 4b-4d).

@router.get("/events")
async def get_radar_events(
    since: Optional[float] = Query(None, description="Only events at or after this time (Unix seconds)"),
    radar: Optional[int] = Query(None, ge=1, le=2**63 - 1, description="Only this radar's events"),
    limit: int = Query(100, ge=1, le=200),
):
    """The radar change history (radar/history.py), newest first."""
    from db import stats_db
    return {"events": await asyncio.to_thread(stats_db.load_radar_events, since, radar, limit)}


@router.get("/tracks")
async def get_tracks():
    """Every radar found by the site fit; several can share an IID. Until 15 Dec 2026 ``timing`` marked
    the radar each code's timing followed; each radar now has its own sync."""
    if _state is None or _tracks is None:
        return {"tracks": []}
    return {"tracks": _tracks.overview()}


@router.get("/horizons")
async def get_horizons(alt_ft: float = Query(..., ge=500, le=100_000, description="Altitude above sea level")):
    """How far each located radar has a clear line of sight at an altitude (radar/horizon.py).
    The first request starts working them out; ``left`` says how many are still to come."""
    return await asyncio.to_thread(horizons.at, _places(_located()), alt_ft)


@router.get("/floor")
async def get_floor():
    """The lowest altitude at which four located radars have a clear line of sight, in cells round the
    receiver (radar/horizon.py). Starts working out radars as ``/horizons`` does."""
    radars = _located()
    if config.RECEIVER_LAT is None or config.RECEIVER_LON is None:
        raise HTTPException(503, "The receiver's position is not set")
    return await asyncio.to_thread(horizons.floor, _places(_one_each(radars)), (config.RECEIVER_LAT, config.RECEIVER_LON), _places(radars))


def _located() -> list[dict]:
    """The rows of the located radars, to work out from the terrain; refused with terrain off."""
    if not config.TERRAIN_ENABLED:
        raise HTTPException(503, "Terrain is switched off")
    return [row for row in (_tracks.overview() if _tracks else [])
            if row["id"] is not None and row["confirmed"] and row["ghost_of"] is None and row["place"]["lat"] is not None]


def _places(rows: list[dict]) -> list[tuple[int, float, float]]:
    return [(row["id"], row["place"]["lat"], row["place"]["lon"]) for row in rows]


def _one_each(rows: list[dict]) -> list[dict]:
    """Without the second row of a radar heard on two codes, as the map draws its beam once (beamSites). The pinned
    come first, so that one without a pin that could be either of two of them does not stand for both."""
    kept: list[dict] = []
    for row in sorted(rows, key=lambda row: (row["pin"] is None, row["id"])):
        here = row["place"]["lat"], row["place"]["lon"]
        if not any(other["id"] in row["also_ids"]
                   and haversine_nm(*here, other["place"]["lat"], other["place"]["lon"]) < _SAME_RADAR_NM for other in kept):
            kept.append(row)
    return kept


@router.get("/contacts")
async def get_contacts(radar: list[int] = Query(default=[], max_length=16, description="One radar, by each of its numbers")):
    """The radars that ask each aircraft questions of its own (radar/contacts.py), found while this is asked for.
    With a radar: also for how long its beam has been followed, and the aircraft in clear sight of it that it has no
    such contact with."""
    locator = _locate_service.locator if _locate_service is not None else None
    if locator is None:
        reason = _locate_service.reason() if _locate_service is not None else "off"
        return {"reason": reason, "listened_s": None, "radar_s": None, "contacts": {}, "in_sight": None}
    return await asyncio.to_thread(_contacts, locator.core.contacts, set(radar))


def _contacts(contacts, numbers: set[int]) -> dict:
    said = contacts.ask()
    radar = next((found for number in sorted(numbers) if (found := said.radar(number)) is not None), None)
    return {"reason": None, "listened_s": said.listened_s, "radar_s": radar and radar.listened_s,
            "window_s": radar.window_s if radar else round(WINDOW_US / 1e6),
            "contacts": {f"{icao:06X}": radars for icao, radars in said.contacts().items()},
            "in_sight": _in_sight(radar) if radar and config.TERRAIN_ENABLED else None}


def _in_sight(radar) -> Optional[list[str]]:
    seen = horizons.seen_from(radar.place, {i: (lat, lon, round(km / 0.3048e-3)) for i, (lat, lon, km) in radar.without.items()})
    return None if seen is None else [f"{icao:06X}" for icao in seen]


@router.get("/positions")
async def get_estimated_positions():
    """Latest saved position estimates for map overlays, keyed by radar ID."""
    from db import stats_db

    return {"positions": await asyncio.to_thread(stats_db.radar_estimated_positions)}


@router.get("/tracks/{track_id}/comparison")
async def get_track_comparison(track_id: int, hours: int = Query(24, ge=0, le=87600),
                               recent: bool = False):
    """Zero hours selects all history. Recent restricts the range to its last 20 updates."""
    from db import stats_db

    detail = _tracks.detail(track_id) if _tracks is not None else None
    if detail is None:
        raise HTTPException(status_code=404, detail="Unknown radar")
    pin = detail["pin"]
    reference = (pin["lat"], pin["lon"]) if pin else None
    return await asyncio.to_thread(stats_db.radar_fit_comparison, track_id, hours, reference, recent)


@router.get("/tracks/{track_id}/timing")
async def get_track_timing(
    track_id: int,
    since_seq: int = Query(0, ge=0),
    window_s: float = Query(900.0, gt=0, le=900.0),
    history_s: float = Query(7200.0, gt=0, le=7200.0),
    cursor_epoch: Annotated[str | None, Query(max_length=64)] = None,
):
    """One radar's own timing: its sync history (2 h), the misses of the bursts
    placed to it against its own beam (after ``since_seq`` with a matching
    ``cursor_epoch``, within ``window_s``),
    how they spread, the aircraft they agree best on, and its sweep frames."""
    if _tracks is None or _radar_timing is None or _tracks.detail(track_id) is None:
        raise HTTPException(404, "no such radar")
    return await asyncio.to_thread(
        _radar_timing.timing, track_id, since_seq=since_seq, cursor_epoch=cursor_epoch,
        window_s=window_s, history_s=history_s,
    )


def _pulse_pattern(track_id: int) -> dict:
    from db import stats_db
    pattern = pulse_pattern.describe(stats_db.pulse_sequences(), track_id)
    return {**pattern, "waits": _pulse_waits(track_id) if pattern["state"] == "none" else None}


def _pulse_waits(track_id: int) -> dict | None:
    """How a radar without a repeating pattern spaces its pulses. None while aircraft are not being located: only then
    are pulses timed. state: few (heard too few lately), looking (it may repeat yet) or none (it does not)."""
    locator = _locate_service.locator if _locate_service is not None else None
    if locator is None:
        return None
    train = locator.core.pulses.train(track_id)
    if train is not None and train.cycle_us is not None:
        return {"state": "looking"}         # one is being learnt
    waits = pulse_waits.describe(train.latest()) if train is not None else None
    if waits is None:
        return {"state": "few"}
    return {"state": "none" if train.none_found else "looking", **waits}


@router.get("/tracks/{track_id}/pulses")
async def get_track_pulses(track_id: int):
    """One radar's pulse pattern as last saved (every ten minutes), and the radars that share it. For a radar without
    one, waits: how its pulses of the last ten minutes are spaced (pulse_waits.py)."""
    if _tracks is None or _tracks.detail(track_id) is None:
        raise HTTPException(404, "no such radar")
    return await page_queries.run(_pulse_pattern, track_id)


@router.get("/tracks/{track_id}")
async def get_track(track_id: int):
    """One radar and its recent fits, placed relative to its pin (or its place, if it has no pin)."""
    detail = _tracks.detail(track_id) if _tracks is not None else None
    if detail is None:
        raise HTTPException(404, "no such radar")
    return detail


@router.get("/codes")
async def get_codes():
    """One row per code: what it hears, its radars, and its radar search. Polled slowly.

    ``search`` is the worker's search as a whole (its pace and the bursts a code needs), or None if
    the worker has not reported it lately.
    """
    if _state is None:
        return {"codes": [], "search": None}
    # A copy of another code's radar is not one of this code's radars.
    radars = [radar for radar in (await get_tracks())["tracks"] if not radar["ghost_of"]]
    activity = _code_activity.summary() if _code_activity is not None else {}
    search = _search_status.current() if _search_status is not None else None
    codes = (search or {}).get("codes", {})
    overall = None if search is None else {k: v for k, v in search.items() if k != "codes"}
    # Refresh every viewer with the shared codes poll; a preference read
    # failure must not hide otherwise available radar status.
    try:
        fit_scheduling = await asyncio.to_thread(get_fit_scheduling)
    except Exception:
        log.warning("Radar fit scheduling preference unavailable", exc_info=True)
        fit_scheduling = None
    return {"codes": summarise_codes(activity, radars, codes), "search": overall,
            "fit_scheduling": fit_scheduling}


@router.put("/tracks/{track_id}/pin")
async def put_track_pin(track_id: int, payload: ManualPositionPayload):
    """Pin one radar. If its code's timing follows it, the code's pin follows too."""
    return await _set_track_pin(track_id, Pin(payload.lat, payload.lon, payload.note))


@router.delete("/tracks/{track_id}/pin")
async def delete_track_pin(track_id: int):
    """Clear one radar's own pin."""
    return await _set_track_pin(track_id, None)


async def _set_track_pin(track_id: int, pin: Pin | None) -> dict:
    from db import stats_db

    if _tracks is None or not _tracks.set_pin(track_id, pin):
        raise HTTPException(status_code=404, detail="no such radar")
    copied = True
    if _on_pins_changed is not None:
        try:
            await asyncio.to_thread(_on_pins_changed, _tracks.detail(track_id)["iid"])
        except Exception:
            copied = False  # tried again every minute; until then a restart could bring the old pin back
            log.exception("radar pin: failed to refresh the codes' pins after radar %d", track_id)
    try:
        await asyncio.to_thread(_tracks.save, stats_db.save_radar_tracks)
    except Exception:
        log.exception("radar pin: failed to save radar %d; the next regular save will retry", track_id)
        return {"id": track_id, "persisted": False}
    return {"id": track_id, "persisted": copied}


# ---------------------------------------------------------------------------
# Stage 2: Localisation
# ---------------------------------------------------------------------------




# ---------------------------------------------------------------------------
# Lean live-state stream (Stage 7)
# ---------------------------------------------------------------------------







