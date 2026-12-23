"""
radar/api.py — FastAPI router for passive radar endpoints.

All endpoints are independent — each stage's data is queryable regardless
of whether later stages have converged.
"""

from __future__ import annotations

import asyncio
import logging
import time
from threading import Lock
from typing import Annotated, Callable, Optional, TYPE_CHECKING

from fastapi import APIRouter, HTTPException, Query
from pydantic import BaseModel, Field, StrictBool
from .codes import summarise_codes
from .tracks import Pin

if TYPE_CHECKING:
    from .radar_timing import RadarTiming
    from .activity import CodeActivity
    from .search_status import SearchStatus
    from .code_models import CodeModels
    from .tracks import RadarTracks

log = logging.getLogger(__name__)

router = APIRouter(prefix="/api/radar", tags=["radar"])

# Populated by main.py after instantiation
_state: Optional["CodeModels"] = None  # each code's stored row (unresolvable mark, pin copy)
_tracks: Optional["RadarTracks"] = None
_radar_timing: Optional["RadarTiming"] = None  # each radar's own sync history, misses and frames
_code_activity: Optional["CodeActivity"] = None
_search_status: Optional["SearchStatus"] = None
_on_pins_changed: Optional[Callable[[], None]] = None  # refreshes each code's copy of its radar's pin
_radar_core_stats_provider: Optional[Callable[[], dict]] = None

_fit_schedule_notify: Optional[Callable[[str, str], None]] = None
_fit_schedule_lock = Lock()


class FitSchedulingPayload(BaseModel):
    enabled: StrictBool


@router.get("/fit-scheduling")
def get_fit_scheduling():
    from db import stats_db

    return {"enabled": stats_db.get_radar_fit_as_soon_as_eligible(), "configurable": _fit_schedule_notify is not None}


@router.put("/fit-scheduling")
def set_fit_scheduling(payload: FitSchedulingPayload):
    from db import stats_db

    if _fit_schedule_notify is None:
        raise HTTPException(409, "radar worker disabled")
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


class UnresolvablePayload(BaseModel):
    reason: Optional[str] = Field(default=None, max_length=500)


def _control_payload(model) -> dict:
    """A code's operator state. Until 15 Dec 2026 this also gave the code's displayed place
    (``display_*``); a code no longer has a place, its radars do."""
    return {
        "resolution_mode": model.resolution_mode if model is not None else "auto",
        "manual_lat": model.manual_lat if model is not None else None,
        "manual_lon": model.manual_lon if model is not None else None,
        "manual_note": model.manual_note if model is not None else None,
        "manual_updated_ts": model.manual_updated_ts if model is not None else None,
        "unresolvable_reason": model.unresolvable_reason if model is not None else None,
        "unresolvable_updated_ts": model.unresolvable_updated_ts if model is not None else None,
    }


async def _persist_unresolvable(iid: int, reason: str | None, updated_ts: float | None) -> None:
    """Save a code's mark, or its clearing. The caller changes the state only after this, so that a
    failure (503) leaves the code as it was."""
    from db import stats_db

    try:
        await asyncio.to_thread(stats_db.set_radar_iid_unresolvable, iid, reason, updated_ts)
    except Exception as exc:
        log.exception("unresolvable mark: failed to save IID %d", iid)
        raise HTTPException(status_code=503, detail="not saved") from exc


# ---------------------------------------------------------------------------
# Stage 1: IID activity and rotation
# ---------------------------------------------------------------------------
# Until 15 Dec 2026 GET /iids listed each code's replies, period and place from the code-level
# model; nothing read it once the radar page moved to /codes, and the model is gone (stage 4b-4d).

@router.get("/events")
async def get_radar_events(
    since: Optional[float] = Query(None, description="Only events at or after this time (Unix seconds)"),
    radar: Optional[int] = Query(None, description="Only this radar's events"),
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


@router.get("/tracks/{track_id}")
async def get_track(track_id: int):
    """One radar and its recent fits, placed relative to its pin (or its place, if it has no pin)."""
    detail = _tracks.detail(track_id) if _tracks is not None else None
    if detail is None:
        raise HTTPException(404, "no such radar")
    return detail


@router.get("/codes")
async def get_codes():
    """One row per code: what it hears, its radars and their syncs, and its radar search. Polled slowly.

    ``search`` is the worker's search as a whole (its pace and the bursts a code needs), or None if
    the worker has not reported it lately.
    """
    if _state is None:
        return {"codes": [], "search": None}
    # A copy of another code's radar is not one of this code's radars.
    radars = [radar for radar in (await get_tracks())["tracks"] if not radar["ghost_of"]]
    activity = _code_activity.summary() if _code_activity is not None else {}
    unresolvable = {
        iid: model.unresolvable_reason
        for iid, model in _state.all().items() if model.unresolvable_reason
    }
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
    return {"codes": summarise_codes(activity, radars, unresolvable, codes), "search": overall,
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
    if _on_pins_changed is not None:
        try:
            _on_pins_changed()
        except Exception:
            log.exception("radar pin: failed to refresh the codes' pins after radar %d", track_id)
    try:
        await asyncio.to_thread(_tracks.save, stats_db.save_radar_tracks)
    except Exception:
        log.exception("radar pin: failed to save radar %d; the next regular save will retry", track_id)
        return {"id": track_id, "persisted": False}
    return {"id": track_id, "persisted": True}




@router.post("/iids/{iid}/mark-unresolvable")
async def mark_iid_unresolvable(iid: int, payload: UnresolvablePayload):
    """Mark an IID as operator-locked unresolvable."""
    if _state is None:
        raise HTTPException(status_code=503, detail="radar module not initialised")
    # The codes list shows the mark by its reason, so it always has one.
    reason = (payload.reason or "").strip() or "No reason given"
    updated_ts = time.time()
    await _persist_unresolvable(iid, reason, updated_ts)
    return {"iid": iid, **_control_payload(_state.mark_unresolvable(iid, reason, updated_ts))}


@router.post("/iids/{iid}/clear-unresolvable")
async def clear_iid_unresolvable(iid: int):
    """Clear operator unresolvable lock and return to auto mode."""
    if _state is None:
        raise HTTPException(status_code=503, detail="radar module not initialised")
    if iid not in _state.all():
        raise HTTPException(status_code=404, detail="IID not seen")
    await _persist_unresolvable(iid, None, None)
    _, model = _state.clear_unresolvable(iid)
    return {"iid": iid, **_control_payload(model)}


# ---------------------------------------------------------------------------
# Stage 2: Localisation
# ---------------------------------------------------------------------------




# ---------------------------------------------------------------------------
# Lean live-state stream (Stage 7)
# ---------------------------------------------------------------------------







