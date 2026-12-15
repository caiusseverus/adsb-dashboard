"""
radar/api.py — FastAPI router for passive radar endpoints.

All endpoints are independent — each stage's data is queryable regardless
of whether later stages have converged.
"""

from __future__ import annotations

import asyncio
import logging
import time
from typing import Callable, Optional, TYPE_CHECKING

from fastapi import APIRouter, HTTPException, Query
from pydantic import BaseModel, Field
from .codes import summarise_codes
from .tracks import Pin
from .radar_position import (
    get_authoritative_radar_position,
)

if TYPE_CHECKING:
    from .radar_timing import RadarTiming
    from .activity import CodeActivity
    from .search_status import SearchStatus
    from .sweep import RadarState
    from .tracks import OriginUpdates, RadarTracks

log = logging.getLogger(__name__)

router = APIRouter(prefix="/api/radar", tags=["radar"])

# Populated by main.py after instantiation
_state: Optional["RadarState"] = None
_tracks: Optional["RadarTracks"] = None
_radar_timing: Optional["RadarTiming"] = None  # each radar's own sync history, misses and frames
_beam_origins: Optional["OriginUpdates"] = None
_code_activity: Optional["CodeActivity"] = None
_search_status: Optional["SearchStatus"] = None
_on_pins_changed: Optional[Callable[[], None]] = None  # refreshes each code's pin from the radar list
_radar_core_stats_provider: Optional[Callable[[], dict]] = None

def register_radar_core_stats_provider(provider: Callable[[], dict]) -> None:
    """Injected by main.py so radar endpoints can include live radar-core stats."""
    global _radar_core_stats_provider
    _radar_core_stats_provider = provider


# TTL cache for expensive diagnostic endpoints keyed by "iid:type".
# Calibration pairs accumulate at most once per 30s maintenance cycle, so
# caching for 30s eliminates redundant computation on rapid IID switches and
# the 15s frontend poll without staleness risk.
_frame_geometry_cache: dict[tuple, dict] = {}


class ManualPositionPayload(BaseModel):
    lat: float = Field(..., ge=-90.0, le=90.0)
    lon: float = Field(..., ge=-180.0, le=180.0)
    note: Optional[str] = Field(default=None, max_length=500)


class UnresolvablePayload(BaseModel):
    reason: Optional[str] = Field(default=None, max_length=500)


def _readiness_from_confidence(confidence: float, period_s: float | None) -> str:
    if period_s is None:
        return "INSUFFICIENT"
    if confidence >= 0.75:
        return "ESTABLISHED"
    if confidence >= 0.35:
        return "PROVISIONAL"
    if confidence > 0.0:
        return "TENTATIVE"
    return "INSUFFICIENT"


def _authoritative_position(model) -> dict:
    return get_authoritative_radar_position(model)


def _control_payload(model) -> dict:
    auth = _authoritative_position(model)
    return {
        "resolution_mode": model.resolution_mode if model is not None else "auto",
        "manual_lat": model.manual_lat if model is not None else None,
        "manual_lon": model.manual_lon if model is not None else None,
        "manual_note": model.manual_note if model is not None else None,
        "manual_updated_ts": model.manual_updated_ts if model is not None else None,
        "unresolvable_reason": model.unresolvable_reason if model is not None else None,
        "unresolvable_updated_ts": model.unresolvable_updated_ts if model is not None else None,
        "display_source": auth["source"],
        "display_lat": auth["lat"],
        "display_lon": auth["lon"],
        "display_cep_m": auth["cep_m"],
    }


def _sanitize_floats(obj):
    """Recursively replace non-finite floats (inf, -inf, nan) with None."""
    if isinstance(obj, float):
        return None if not (obj == obj and obj != float("inf") and obj != float("-inf")) else obj
    if isinstance(obj, dict):
        return {k: _sanitize_floats(v) for k, v in obj.items()}
    if isinstance(obj, list):
        return [_sanitize_floats(v) for v in obj]
    if isinstance(obj, tuple):
        return tuple(_sanitize_floats(v) for v in obj)
    return obj


async def _persist_model(iid: int) -> None:
    from db import stats_db

    if _state is None:
        return
    model = _state.get_rotation_model(iid)
    if model is None:
        return
    await asyncio.to_thread(stats_db.upsert_radar_iid, model)








def _pick_family_sequence(
    centroids_us: list[int],
    period_s: float | None,
    tolerance: float = 0.12,
) -> list[int]:
    """Return the strongest forward sequence that fits integer multiples of period_s."""
    if period_s is None or period_s <= 0 or len(centroids_us) < 2:
        return []

    best: list[int] = []
    best_error = float("inf")

    for anchor_idx, anchor_us in enumerate(centroids_us):
        matched = [anchor_us]
        error_sum = 0.0
        for centroid_us in centroids_us[anchor_idx + 1:]:
            delta_s = (centroid_us - anchor_us) / 1_000_000.0
            nearest = round(delta_s / period_s)
            if nearest < 1:
                continue
            frac_error = abs(delta_s - (nearest * period_s)) / period_s
            if frac_error <= tolerance:
                matched.append(centroid_us)
                error_sum += frac_error

        if len(matched) > len(best) or (len(matched) == len(best) and error_sum < best_error):
            best = matched
            best_error = error_sum

    return best if len(best) >= 2 else []


def _remove_matched_centroids(centroids_us: list[int], matched_us: list[int]) -> list[int]:
    remaining = list(centroids_us)
    for centroid_us in matched_us:
        try:
            remaining.remove(centroid_us)
        except ValueError:
            continue
    return remaining




# ---------------------------------------------------------------------------
# Stage 1: IID activity and rotation
# ---------------------------------------------------------------------------

@router.get("/iids")
async def get_iids(window_s: float = Query(default=600.0, ge=10, le=7200)):
    """All IIDs seen in the last window_s seconds with activity counts."""
    if _state is None:
        return {"iids": [], "window_s": window_s}
    def _build() -> dict:
        activity = _state.get_iid_activity(window_s)
        models = _state.get_all_rotation_models()
        now_wall = time.time()
        latest_arrival_us = _state.get_latest_arrival_us()

        iids_out = []
        for iid, entry in activity.items():
            model = models.get(iid)
            last_us = entry.get("last_us", 0)
            if latest_arrival_us is not None and last_us <= latest_arrival_us:
                last_seen = now_wall - ((latest_arrival_us - last_us) / 1_000_000.0)
            else:
                last_seen = now_wall
            iids_out.append({
                "iid": iid,
                "count": entry["count"],
                "last_seen": round(last_seen, 1),
                "latest_icao": entry.get("latest_icao", ""),
                "period_s": _state.get_authoritative_display_period_s(iid),
                "period_std_s": _state.get_authoritative_display_period_std_s(iid),
                "rpm": _state.get_authoritative_display_rpm(iid),
                "status": model.status if model else None,
                **_control_payload(model),
            })

        iids_out.sort(key=lambda x: x["iid"])

        import config as _config
        return {
            "iids": iids_out,
            "window_s": window_s,
            "receiver_lat": getattr(_config, "RECEIVER_LAT", None),
            "receiver_lon": getattr(_config, "RECEIVER_LON", None),
        }
    return await asyncio.to_thread(_build)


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


@router.get("/tracks/{track_id}/timing")
async def get_track_timing(
    track_id: int,
    since_seq: int = Query(0, ge=0),
    window_s: float = Query(900.0, gt=0, le=900.0),
    history_s: float = Query(7200.0, gt=0, le=7200.0),
):
    """One radar's own timing: its sync history (2 h), the misses of the bursts
    placed to it against its own beam (after ``since_seq``, within ``window_s``),
    how they spread, the aircraft they agree best on, and its sweep frames."""
    if _tracks is None or _radar_timing is None or _tracks.detail(track_id) is None:
        raise HTTPException(404, "no such radar")
    return await asyncio.to_thread(
        _radar_timing.timing, track_id, since_seq=since_seq, window_s=window_s, history_s=history_s,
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
    radars = (await get_tracks())["tracks"]
    activity = _code_activity.summary() if _code_activity is not None else {}
    unresolvable = {
        iid: model.unresolvable_reason
        for iid, model in _state.get_all_rotation_models().items() if model.unresolvable_reason
    }
    search = _search_status.current() if _search_status is not None else None
    codes = (search or {}).get("codes", {})
    overall = None if search is None else {k: v for k, v in search.items() if k != "codes"}
    return {"codes": summarise_codes(activity, radars, unresolvable, codes), "search": overall}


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
        return {"iid": iid, "updated": False, "reason": "radar module not initialised"}

    model = _state.mark_unresolvable(iid, payload.reason)
    try:
        await _persist_model(iid)
    except Exception:
        log.exception("mark-unresolvable: failed to persist IID %d", iid)
        return {"iid": iid, "updated": True, "persisted": False, **_control_payload(model)}

    return {"iid": iid, "updated": True, "persisted": True, **_control_payload(model)}


@router.post("/iids/{iid}/clear-unresolvable")
async def clear_iid_unresolvable(iid: int):
    """Clear operator unresolvable lock and return to auto mode."""
    if _state is None:
        return {"iid": iid, "updated": False, "reason": "radar module not initialised"}

    ok, model = _state.clear_unresolvable(iid)
    if not ok:
        return {"iid": iid, "updated": False, "reason": "IID not seen"}

    try:
        await _persist_model(iid)
    except Exception:
        log.exception("clear-unresolvable: failed to persist IID %d", iid)
        return {"iid": iid, "updated": True, "persisted": False, **_control_payload(model)}

    return {"iid": iid, "updated": True, "persisted": True, **_control_payload(model)}


# ---------------------------------------------------------------------------
# Stage 2: Localisation
# ---------------------------------------------------------------------------




# ---------------------------------------------------------------------------
# Lean live-state stream (Stage 7)
# ---------------------------------------------------------------------------







