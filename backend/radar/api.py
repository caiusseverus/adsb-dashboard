"""
radar/api.py — FastAPI router for passive radar endpoints.

All endpoints are independent — each stage's data is queryable regardless
of whether later stages have converged.
"""

from __future__ import annotations

import asyncio
import json
import logging
import time
import json as _json
from collections import deque
from types import SimpleNamespace
from typing import Callable, Optional, TYPE_CHECKING

from fastapi import APIRouter, HTTPException, Query
from pydantic import BaseModel, Field
from .secondary_family import detect_secondary_family
from .codes import summarise_codes
from .tracks import Pin
from .sweep import (
    PRIMARY_CONFIDENCE_TARGET,
    SECONDARY_CONFIDENCE_TARGET,
    _compatible_verified_period,
    _confidence_from_support,
    detect_bursts,
)
from .radar_position import (
    get_authoritative_radar_position,
)

if TYPE_CHECKING:
    from .activity import CodeActivity
    from .search_status import SearchStatus
    from .sweep import RadarState
    from .tracks import OriginUpdates, RadarTracks

log = logging.getLogger(__name__)

router = APIRouter(prefix="/api/radar", tags=["radar"])

# Populated by main.py after instantiation
_state: Optional["RadarState"] = None
_tracks: Optional["RadarTracks"] = None
_beam_origins: Optional["OriginUpdates"] = None
_code_activity: Optional["CodeActivity"] = None
_search_status: Optional["SearchStatus"] = None
_on_pins_changed: Optional[Callable[[], None]] = None  # refreshes each code's pin from the radar list
_radar_core_stats_provider: Optional[Callable[[], dict]] = None

api_timings: deque[dict] = deque(maxlen=400)


def register_radar_core_stats_provider(provider: Callable[[], dict]) -> None:
    """Injected by main.py so radar endpoints can include live radar-core stats."""
    global _radar_core_stats_provider
    _radar_core_stats_provider = provider


def _record_api_timing(endpoint: str, started_at: float, **meta) -> None:
    api_timings.append({
        "endpoint": endpoint,
        "elapsed_ms": round((time.perf_counter() - started_at) * 1000, 2),
        "ts_s": time.time(),
        **meta,
    })


# TTL cache for expensive diagnostic endpoints keyed by "iid:type".
# Calibration pairs accumulate at most once per 30s maintenance cycle, so
# caching for 30s eliminates redundant computation on rapid IID switches and
# the 15s frontend poll without staleness risk.
_diag_cache: dict[str, tuple[float, dict]] = {}
_DIAG_CACHE_TTL_S = 30.0
_frame_geometry_cache: dict[tuple, dict] = {}


def _get_diag_cache(key: str) -> dict | None:
    entry = _diag_cache.get(key)
    if entry is None:
        return None
    expire_ts, result = entry
    if time.monotonic() > expire_ts:
        _diag_cache.pop(key, None)
        return None
    return result


def _set_diag_cache(key: str, result: dict) -> None:
    _diag_cache[key] = (time.monotonic() + _DIAG_CACHE_TTL_S, result)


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


def build_iid_timeline_payload(state: "RadarState" | None, iid: int, window_s: float = 30.0) -> dict:
    """Build the Stage 1 timeline payload for one IID."""
    if state is None:
        return {"iid": iid, "icaos": []}

    icao_arrivals = state.get_iid_timeline(iid, window_s)
    model = state.get_rotation_model(iid)
    rotation_model = model.rotation_model if model is not None else None
    folded = getattr(rotation_model, "folded", {}) if rotation_model is not None else {}
    residual = getattr(rotation_model, "residual", {}) if rotation_model is not None else {}
    primary_period_s = model.period_s if model else None

    icaos_out = []
    for icao, arrivals in icao_arrivals.items():
        folded_entry = folded.get(icao)
        family_series = _build_family_series(
            arrivals,
            primary_period_s=primary_period_s,
            primary_entry=folded_entry,
        )
        if family_series:
            families = [series["family"] for series in family_series]
            if len(families) == 1:
                classification = families[0]
            elif any(family.startswith("primary") for family in families):
                classification = "primary"
            elif icao in residual or any(family == "residual" for family in families):
                classification = "residual"
            else:
                classification = "unclassified"
            primary_series = next((series for series in family_series if series["family"].startswith("primary")), None)
            icaos_out.append({
                "icao": icao,
                "arrivals_us": arrivals,
                "classification": classification,
                "multiplier": primary_series["multiplier"] if primary_series else None,
                "method": primary_series["method"] if primary_series else None,
                "family_series": family_series,
            })
            continue

        icaos_out.append({
            "icao": icao,
            "arrivals_us": arrivals,
            "classification": "unclassified",
            "multiplier": None,
            "method": None,
            "family_series": [],
        })

    latest = max((max(arrivals) for arrivals in icao_arrivals.values() if arrivals), default=None)
    window_start = latest - round(window_s * 1e6) if latest is not None else None
    secondary = None
    if window_start is not None and primary_period_s:
        residual_series = {
            entry["icao"]: series
            for entry in icaos_out
            for series in entry["family_series"]
            if series["family"] == "residual"
        }
        secondary, assignments = detect_secondary_family(
            {icao: series["arrivals_us"] for icao, series in residual_series.items()},
            primary_period_s,
            window_start + round(window_s * 0.65 * 1e6),
        )
        for entry in icaos_out:
            assigned = assignments.get(entry["icao"])
            if assigned:
                remaining = residual_series[entry["icao"]]
                assigned_set = set(assigned)
                remaining["arrivals_us"] = [
                    t for t in remaining["arrivals_us"] if t not in assigned_set
                ]
                entry["family_series"].append({
                    "family": "secondary",
                    "arrivals_us": assigned,
                    "multiplier": None,
                    "method": "held_out_period",
                })

    return {
        "iid": iid,
        "window_s": window_s,
        "window_start_us": window_start,
        "dominant_period_s": primary_period_s,
        "secondary_period_s": secondary["period_s"] if secondary else None,
        "secondary_candidate": secondary,
        "icaos": icaos_out,
    }


def build_iid_rotation_payload(state: "RadarState" | None, iid: int) -> dict:
    """Build the reinforced rotation-model payload for one IID."""
    if state is None:
        return {"iid": iid, "status": "INSUFFICIENT_DATA"}

    model = state.get_rotation_model(iid)
    if model is None or model.rotation_model is None:
        return {"iid": iid, "status": "INSUFFICIENT_DATA"}

    rm = model.rotation_model
    primary_confidence = _confidence_from_support(model.primary_support_count, PRIMARY_CONFIDENCE_TARGET)
    return {
        "iid": iid,
        "status": model.status,
        "primary_readiness": _readiness_from_confidence(primary_confidence, model.period_s),
        "period_s": model.period_s,
        "secondary_period_s": None,
        "period_std_s": model.period_std_s,
        "rpm": model.rpm,
        "dominant_period_s": model.period_s,
        "n_icaos_qualifying": rm.n_qualifying,
        "n_harmonic": rm.n_harmonic,
        "n_residual": rm.n_residual,
        "current_status": rm.status,
        "current_period_s": rm.dominant_period_s,
        "current_secondary_period_s": None,
        "primary_support_count": model.primary_support_count,
        "secondary_support_count": 0,
        "primary_confidence": primary_confidence,
        "secondary_confidence": 0.0,
        "last_updated": rm.last_updated,
    }


def build_iid_sync_snapshot_payload(
    state: "RadarState" | None,
    iid: int,
    window_s: float = 90.0,
    debug_limit: int = 120,
) -> dict:
    """Build the compact selected-IID sync snapshot for HTTP and websocket clients."""
    if state is None:
        return {
            "type": "radar_sync",
            "schema_version": 1,
            "iid": iid,
            "sequence": 0,
            "server_ts": time.time(),
            "window_s": window_s,
            "rotation": {"iid": iid, "status": None},
            "sync_state": None,
            "chart_streams": {"burst_residual_seq": 0, "df11_residual_seq": 0},
            "buffer_sizes": {"burst_recorded": 0, "df11_recorded": 0},
        }
    snapshot = state.get_live_sync_snapshot(iid, window_s=window_s, debug_limit=debug_limit)
    payload = dict(snapshot)
    payload["schema_version"] = 1
    payload["rotation"] = build_iid_rotation_payload(state, iid)
    payload["rotation"].update(_control_payload(state.get_rotation_model(iid)))
    payload["data_path_diagnostics"] = state.get_data_path_diagnostics(iid)
    return payload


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


def _build_family_series(
    arrivals_us: list[int],
    primary_period_s: float | None,
    primary_entry: dict | None,
) -> list[dict]:
    """Split one ICAO's bursts into primary/residual series for the Stage 1 visual."""
    bursts = detect_bursts(arrivals_us)
    centroids_us = [burst["centroid_us"] for burst in bursts]
    if not centroids_us:
        return []

    remaining = centroids_us
    series: list[dict] = []

    primary_sequence = _pick_family_sequence(remaining, primary_period_s)
    if primary_sequence:
        primary_multiplier = int((primary_entry or {}).get("multiplier", 1))
        series.append({
            "family": "primary_harmonic" if primary_multiplier > 1 else "primary",
            "arrivals_us": primary_sequence,
            "multiplier": primary_multiplier,
            "method": (primary_entry or {}).get("method"),
        })
        remaining = _remove_matched_centroids(remaining, primary_sequence)

    if remaining:
        series.append({
            "family": "residual",
            "arrivals_us": remaining,
            "multiplier": None,
            "method": None,
        })

    return series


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


@router.get("/tracks")
async def get_tracks():
    """Every radar found by the site fit; several can share an IID. ``timing`` marks the radar each code's timing follows."""
    if _state is None or _tracks is None:
        return {"tracks": []}
    rows = _tracks.overview()
    following = _beam_origins.following() if _beam_origins is not None else {}
    for row in rows:
        row["timing"] = row["id"] is not None and following.get(row["iid"]) == row["id"]
    return {"tracks": rows}


@router.get("/tracks/{track_id}")
async def get_track(track_id: int):
    """One radar and its recent fits, placed relative to its pin (or its place, if it has no pin)."""
    detail = _tracks.detail(track_id) if _tracks is not None else None
    if detail is None:
        raise HTTPException(404, "no such radar")
    following = _beam_origins.following() if _beam_origins is not None else {}
    detail["timing"] = following.get(detail["iid"]) == track_id
    return detail


@router.get("/codes")
async def get_codes():
    """One row per code: what it hears, its radars, its timing and its radar search. Polled slowly.

    ``search`` is the worker's search as a whole (its pace and the bursts a code needs), or None if
    the worker has not reported it lately.
    """
    if _state is None:
        return {"codes": [], "search": None}
    radars = (await get_tracks())["tracks"]
    activity = _code_activity.summary() if _code_activity is not None else {}
    live = build_radar_live_state_payload(_state)["iids"]
    search = _search_status.current() if _search_status is not None else None
    codes = (search or {}).get("codes", {})
    overall = None if search is None else {k: v for k, v in search.items() if k != "codes"}
    return {"codes": summarise_codes(activity, radars, live, codes), "search": overall}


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


@router.get("/iids/{iid}/timeline")
async def get_iid_timeline(iid: int, window_s: float = Query(default=30.0, ge=5, le=300)):
    """Per-ICAO arrival timestamps for a single IID."""
    t0 = time.perf_counter()
    try:
        return build_iid_timeline_payload(_state, iid, window_s)
    finally:
        _record_api_timing("iid_timeline", t0)


@router.get("/iids/{iid}/burst_sync_timeline")
@router.get("/iids/{iid}/burst-sync-timeline")
async def get_burst_sync_timeline(iid: int, window_s: float = Query(default=60.0, ge=10, le=300)):
    """Burst-centre sync observations with residuals for verification plotting.

    Returns one entry per burst-centre observation (not per DF11 message) within
    the requested window, annotated with predicted bearing, residual, and
    classification against the current sync model. Payloads include observations
    that did not steer sync updates so visual diagnostics are not artificially sparse.
    """
    import config as _config
    if not _config.RADAR_DIAGNOSTICS:
        return {"observations": [], "sync_state": None, "window_s": window_s, "diagnostics_disabled": True}
    t0 = time.perf_counter()
    try:
        if _state is None:
            return {"observations": [], "sync_state": None, "window_s": window_s}
        return _state.get_burst_sync_timeline(iid, window_s)
    finally:
        _record_api_timing("burst_sync_timeline", t0)


@router.get("/iids/{iid}/sync-debug")
async def get_iid_sync_debug(
    iid: int,
    window_s: float = Query(default=60.0, ge=10, le=300),
    limit: int = Query(default=80, ge=1, le=300),
):
    """Targeted sync consistency diagnostics for one IID.

    The payload compares authoritative, localiser-live, position-verification,
    and burst-sync predictions for the exact same burst-centre observations.
    Wall-clock-derived prediction is included only as a diagnostic comparison;
    operational sync math remains Beast-relative.
    """
    import config as _config
    if not _config.RADAR_DIAGNOSTICS:
        return {
            "iid": iid,
            "available": False,
            "reason": "RADAR_DIAGNOSTICS not enabled",
            "observations": [],
            "summary": {"iid": iid, "wall_clock_used_operationally": False},
            "diagnostics_disabled": True,
        }
    t0 = time.perf_counter()
    try:
        if _state is None:
            return {
                "iid": iid,
                "available": False,
                "reason": "radar module not initialised",
                "observations": [],
                "summary": {"iid": iid, "wall_clock_used_operationally": False},
            }
        return _state.get_sync_debug_payload(iid, window_s=window_s, limit=limit)
    finally:
        _record_api_timing("sync_debug", t0)


@router.get("/iids/{iid}/sync-snapshot")
async def get_iid_sync_snapshot(
    iid: int,
    window_s: float = Query(default=90.0, ge=10, le=300),
    debug_limit: int = Query(default=120, ge=1, le=300),
):
    """Shared fast-changing Radar sync snapshot used by the pushed UI feed."""
    t0 = time.perf_counter()
    payload = None
    cache_hit = False
    try:
        payload = await asyncio.to_thread(
            build_iid_sync_snapshot_payload,
            _state,
            iid,
            window_s,
            debug_limit,
        )
        if _state is not None and hasattr(_state, "get_live_sync_snapshot_last_cache_hit"):
            cache_hit = _state.get_live_sync_snapshot_last_cache_hit(iid)
        if payload is not None:
            payload = {
                **payload,
                "transport": {
                    **(payload.get("transport") or {}),
                    "cached": cache_hit,
                    "source": "shared_snapshot_cache" if cache_hit else payload.get("transport", {}).get("source", "shared_snapshot"),
                },
            }
        return payload
    finally:
        _record_api_timing(
            "sync_snapshot",
            t0,
            cache_status="hit" if cache_hit else "miss",
        )


@router.get("/iids/{iid}/sync-event-history")
async def get_iid_sync_event_history(
    iid: int,
    limit: int = Query(default=50, ge=1, le=500),
    event_type: str | None = Query(default=None),
    since_s: float | None = Query(default=None, gt=0.0, le=3600.0 * 24.0),
):
    """Return rolling convergence-relevant sync events for one IID."""
    if _state is None:
        return {"iid": iid, "available": False, "reason": "radar module not initialised", "events": []}
    events = _state.get_sync_event_history(
        iid,
        limit=limit,
        event_type=event_type,
        since_s=since_s,
    )
    return {
        "iid": iid,
        "available": True,
        "limit": limit,
        "event_type": event_type,
        "since_s": since_s,
        "count": len(events),
        "events": events,
    }


@router.get("/iids/{iid}/chart-history")
async def get_iid_chart_history(
    iid: int,
    window_s: float = Query(default=90.0, ge=10, le=300),
    max_burst_points: int = Query(default=-1, ge=-1, le=50000),
    max_df11_points: int = Query(default=-1, ge=-1, le=50000),
    mode: str = Query(default="recorded"),
    basis: str = Query(default="runtime_effective"),
    since_burst_seq: int = Query(default=0, ge=0),
    since_df11_seq: int = Query(default=0, ge=0),
    incremental: bool = Query(default=False),
):
    """Bounded chart history endpoint — burst residuals, DF11 dots, diagnostics.

    Returns immutably-recorded residual events for the selected IID and time
    window.  Points are decimated when they exceed the configured budget.
    The compact sync_snapshot endpoint carries chart stream sequence IDs so
    the frontend can fetch only new points with since_{burst,df11}_seq.
    """
    import config as _cfg

    t0 = time.perf_counter()
    try:
        if _state is None:
            return {"iid": iid, "available": False, "reason": "radar module not initialised"}
        _mbp = max_burst_points if max_burst_points > 0 else _cfg.CHART_MAX_BURST_RESIDUAL_POINTS
        _mdp = max_df11_points if max_df11_points > 0 else _cfg.CHART_MAX_DF11_RESIDUAL_POINTS
        payload = await asyncio.to_thread(
            _state.get_chart_history,
            iid,
            window_s=window_s,
            max_burst_points=_mbp,
            max_df11_points=_mdp,
            mode=mode,
            basis=basis,
            since_burst_seq=since_burst_seq,
            since_df11_seq=since_df11_seq,
            incremental=incremental,
        )
        monitor = payload.get("population_residual_monitor")
        if isinstance(monitor, dict):
            now_ts = time.time()
            monitor["population_summary_source"] = "chart_history"
            generated_ts = monitor.get("population_summary_generated_ts")
            if generated_ts is not None:
                try:
                    monitor["population_summary_lag_s"] = max(0.0, now_ts - float(generated_ts))
                except (TypeError, ValueError):
                    pass
        payload["request"] = {
            "window_s": window_s,
            "max_burst_points": _mbp,
            "max_df11_points": _mdp,
            "mode": mode,
            "basis": basis,
            "since_burst_seq": since_burst_seq,
            "since_df11_seq": since_df11_seq,
            "incremental": incremental,
        }
        burst_count = len(payload.get("recorded_observations") or [])
        df11_count = len(payload.get("recorded_df11_residual_observations") or [])
        _record_api_timing(
            "chart_history",
            t0,
            burst_points=burst_count,
            df11_points=df11_count,
        )
        return payload
    except Exception:
        _record_api_timing("chart_history", t0)
        raise


@router.get("/iids/{iid}/data-path-diagnostics")
async def get_iid_data_path_diagnostics(iid: int):
    """Compact liveness counters for RadarPage data-path triage."""
    if _state is None:
        return {"iid": iid, "available": False, "reason": "radar module not initialised"}
    return {"iid": iid, "available": True, **_state.get_data_path_diagnostics(iid)}


@router.get("/iids/{iid}/rotation")
async def get_iid_rotation(iid: int):
    """Current rotation model for a single IID."""
    t0 = time.perf_counter()
    try:
        payload = build_iid_rotation_payload(_state, iid)
        if _state is not None:
            payload["period_health"] = _state.get_period_health(iid)
            payload.update(_control_payload(_state.get_rotation_model(iid)))
        return payload
    finally:
        _record_api_timing("iid_rotation", t0)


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


@router.post("/iids/{iid}/reset")
async def reset_iid_rotation(iid: int):
    """Clear in-memory, persisted, and radar-core learning for one IID. Operator entries stay."""
    if _state is None:
        return {"iid": iid, "reset": False, "reason": "radar module not initialised"}
    did_reset = _state.reset_iid(iid)
    if did_reset:
        from db import stats_db
        stats_db.delete_radar_iid_learning(iid)
    return {"iid": iid, "reset": did_reset}


@router.post("/reset")
async def reset_all_radar_learning():
    """Clear all learned passive-radar state: memory, calibration history, and frame positions.

    Manual positions and unresolvable marks stay.
    """
    if _state is None:
        return {"reset": False, "reason": "radar module not initialised"}

    from db import stats_db

    memory = _state.reset_all()
    persisted = await asyncio.to_thread(stats_db.clear_radar_learning)

    return {
        "reset": True,
        "memory": memory,
        "persisted": persisted,
    }


@router.get("/rotation")
async def get_all_rotation():
    """Summary table of rotation models across all active IIDs.

    Extended with period stability, FM fields, pipeline stage statuses,
    and a manual Run button without extra calls.
    """
    t0 = time.perf_counter()
    try:
        if _state is None:
            return []

        models = _state.get_all_rotation_models()
        out = []
        for iid, model in sorted(models.items()):
            rm = model.rotation_model
            sweep_frames = _state.get_sweep_frames(iid)

            health = _state.get_pipeline_health(iid, sweep_frames=sweep_frames)
            stages = health.get("stages", {})

            out.append({
            "iid": iid,
            "status": model.status,
            "primary_readiness": _readiness_from_confidence(
                _confidence_from_support(model.primary_support_count, PRIMARY_CONFIDENCE_TARGET),
                model.period_s,
            ),
            "period_s": model.period_s,
            "period_std_s": model.period_std_s,
            "secondary_period_s": None,
            "rpm": model.rpm,
            "n_icaos_qualifying": rm.n_qualifying if rm else 0,
            "n_harmonic": rm.n_harmonic if rm else 0,
            "primary_support_count": model.primary_support_count,
            "secondary_support_count": 0,
            "primary_confidence": _confidence_from_support(model.primary_support_count, PRIMARY_CONFIDENCE_TARGET),
            "secondary_confidence": 0.0,
            "last_updated": model.last_updated,
            "period_health": _state.get_period_health(iid),
            # Reference aircraft
            "ref_icao": model.reference_aircraft.ref_icao if model.reference_aircraft else None,
            # Sweep frame counts
            "n_frames_good": sum(
                1 for f in sweep_frames
                if getattr(f, "quality", None) == "good"
            ),
            # Pipeline stage compact status
            "stage_reference": stages.get("reference", {}).get("status", "not_started"),
            "stage_frames": stages.get("frames", {}).get("status", "not_started"),
            "stage_scoring": stages.get("scoring", {}).get("status", "not_started"),
            "stage_optimisation": stages.get("optimisation", {}).get("status", "not_started"),
                **_control_payload(model),
            })
        return out
    finally:
        _record_api_timing("rotation_summary", t0)


# ---------------------------------------------------------------------------
# Stage 2: Localisation
# ---------------------------------------------------------------------------

@router.get("/iids/{iid}/location")
async def get_iid_location(iid: int):
    """Current position estimate for a single IID."""
    if _state is None:
        return {"iid": iid, "status": "NOT_LOCALISED", "reason": "radar module not initialised"}

    model = _state.get_rotation_model(iid)
    if model is None:
        return {"iid": iid, "status": "NOT_LOCALISED", "reason": "IID not seen"}

    auth = _authoritative_position(model)
    if model.resolution_mode == "locked_unresolvable":
        return {
            "iid": iid,
            "status": "NOT_LOCALISED",
            "reason": "IID marked unresolvable",
            **_control_payload(model),
        }

    if auth["source"] == "radar":
        return {
            "iid": iid,
            "lat": auth["lat"],
            "lon": auth["lon"],
            "cep_m": None,
            "status": model.status,
            "source": "radar",
            "place": auth.get("place"),
            "track_id": auth.get("track_id"),
            "last_updated": None,
            **_control_payload(model),
        }

    if auth["source"] == "manual":
        return {
            "iid": iid,
            "lat": auth["lat"],
            "lon": auth["lon"],
            "cep_m": None,
            "status": model.status,
            "source": "manual",
            "last_updated": model.manual_updated_ts,
            **_control_payload(model),
        }

    return {
        "iid": iid,
        "status": "NOT_LOCALISED",
        "reason": "no accepted localisation solution",
        **_control_payload(model),
    }


@router.get("/map")
async def get_radar_map():
    """GeoJSON FeatureCollection of all localised radars."""
    if _state is None:
        return {"type": "FeatureCollection", "features": []}

    models = _state.get_all_rotation_models()
    features = []
    for iid, model in sorted(models.items()):
        auth = _authoritative_position(model)
        if auth["source"] == "none":
            continue

        props = {
            "iid": iid,
            "period_s": model.period_s,
            "rpm": model.rpm,
            "cep_m": auth["cep_m"],
            "status": model.status,
            "n_pairs": int(auth.get("n_pairs", 0) or 0),
            "last_updated": auth.get("updated_ts", model.last_updated),
            "source": auth["source"],
            "resolution_mode": model.resolution_mode,
            "display_source": auth["source"],
        }
        if auth["source"] == "manual":
            props["manual_note"] = model.manual_note

        features.append({
            "type": "Feature",
            "geometry": {"type": "Point", "coordinates": [auth["lon"], auth["lat"]]},
            "properties": props,
        })

    return {"type": "FeatureCollection", "features": features}


_FM_DIAG_CACHE_TTL_S = 3.0
@router.get("/iids/{iid}/sweep-frames")
async def get_iid_sweep_frames(iid: int):
    """Return SweepFrames for an IID with per-aircraft phase information.

    ``frames_enabled`` says whether the worker sends frames here at all: it does
    only with radar diagnostics on, and otherwise the list is always empty.
    """
    import config as _config
    enabled = bool(_config.RADAR_CORE_FRAME_READY_OUTPUT_ENABLED)
    t0 = time.perf_counter()
    cache_hit = False
    try:
        if _state is None:
            return {"iid": iid, "frames": [], "frames_enabled": enabled}

        model = _state.get_rotation_model(iid)
        if model is None:
            return {"iid": iid, "frames": [], "frames_enabled": enabled}

        payload = _state.get_sweep_frame_summary_payload(iid)
        cache_hit = _state.get_sweep_frame_summary_last_cache_hit(iid)
        if payload.get("n_frames", 0) <= 0:
            return {"iid": iid, "frames": [], "frames_enabled": enabled}
        return {
            **payload,
            "frames_enabled": enabled,
            "transport": {
                **(payload.get("transport") or {}),
                "cached": cache_hit,
                "source": "live_sweep_frame_summary_cache" if cache_hit else (
                    payload.get("transport", {}).get("source") or "live_sweep_frame_summary"
                ),
            },
        }
    finally:
        _record_api_timing(
            "iid_sweep_frames",
            t0,
            cache_status="hit" if cache_hit else "miss",
        )


@router.get("/iids/{iid}/reference-aircraft")
async def get_iid_reference_aircraft(iid: int):
    """Return current reference aircraft selection state."""
    if _state is None:
        return {"iid": iid, "status": "NOT_INITIALISED"}

    info = _state.get_reference_aircraft(iid)
    return {"iid": iid, **info}


@router.get("/iids/{iid}/pipeline-health")
async def get_iid_pipeline_health(iid: int):
    """Return 5-stage pipeline health for an IID."""
    t0 = time.perf_counter()
    try:
        if _state is None:
            return {
                "iid": iid,
                "stages": {
                    "period": {"status": "not_started", "detail": "Radar module not initialised"},
                    "reference": {"status": "not_started", "detail": ""},
                    "frames": {"status": "not_started", "detail": ""},
                    "scoring": {"status": "not_started", "detail": ""},
                    "optimisation": {"status": "not_started", "detail": ""},
                },
            }

        counts = _state.get_live_frame_counts(iid)
        lightweight_frames = [SimpleNamespace(quality="good") for _ in range(counts["n_good"])]
        if counts["n_frames"] > counts["n_good"]:
            lightweight_frames.extend(
                SimpleNamespace(quality="marginal")
                for _ in range(counts["n_frames"] - counts["n_good"])
            )
        return {"iid": iid, **_state.get_pipeline_health(iid, sweep_frames=lightweight_frames)}
    finally:
        _record_api_timing("iid_pipeline_health", t0)


@router.get("/iids/{iid}/pipeline-debug")
async def get_iid_pipeline_debug(iid: int):
    """Detailed Stage 3/4 live radar diagnostics for one IID."""
    t0 = time.perf_counter()
    try:
        if _state is None:
            return {"iid": iid, "available": False, "reason": "radar module not initialised"}

        python_debug = _state.get_live_pipeline_debug(iid)

        radar_core_stats = _radar_core_stats_provider() if _radar_core_stats_provider is not None else {}
        client_stats = radar_core_stats.get("client") or radar_core_stats
        worker_stats = radar_core_stats.get("worker") or {}

        def core_stat(client_key: str, runtime_key: str):
            # "client" is empty unless deep metrics are on. The same counts are
            # then only present at the top level, under other names.
            value = client_stats.get(client_key)
            return radar_core_stats.get(runtime_key) if value is None else value

        latest_health = client_stats.get("latest_health") or {}
        latest_snapshot = client_stats.get("latest_snapshot") or {}
        go_iids = latest_snapshot.get("iids") or {}
        go_iid = go_iids.get(str(iid))
        if go_iid is None:
            go_iid = go_iids.get(iid)
        if go_iid is None:
            go_iid = _state.get_go_iid_snapshot(iid)

        go_frame = (go_iid or {}).get("frame_accumulator") or {}
        go_gate_counts = go_frame.get("gate_counts") or {}
        go_frames_emitted_total = latest_snapshot.get("frames_emitted", latest_health.get("fe"))
        if go_frames_emitted_total is None:
            go_frames_emitted_total = radar_core_stats.get("go_frames_emitted")
        python_frames_received = core_stat("frames_received", "go_frames_received_by_python")
        latest_health_age_s = client_stats.get("latest_health_age_s")
        if latest_health_age_s is None:
            latest_health_age_s = (radar_core_stats.get("worker_load") or {}).get("health_age_s")
        latest_snapshot_age_s = client_stats.get("latest_snapshot_age_s")
        if latest_snapshot_age_s is None:
            latest_snapshot_age_s = (radar_core_stats.get("snapshot") or {}).get("latest_age_s")
        go_iid_completed = go_frame.get("completed_frames", 0)
        iid_frames = python_debug.get("completed_frame_count", 0)
        frame_ready_seen = bool(iid_frames or go_iid_completed)

        dominant_blocking_gate = None
        if not frame_ready_seen and go_gate_counts:
            non_emit = {
                key: int(value)
                for key, value in go_gate_counts.items()
                if key != "frame_emitted"
            }
            if non_emit:
                dominant_blocking_gate = max(non_emit.items(), key=lambda item: item[1])[0]

        mirror = _state.get_go_live_sync_state(iid) or {}
        contract = mirror.get("operational_contract") or {}
        contract_error = mirror.get("operational_contract_error")
        model = _state.get_rotation_model(iid)
        control = _control_payload(model)
        site_source = control["display_source"]
        verified_site = site_source in ("radar", "manual")
        evidence = (go_iid or {}).get("sync_evidence") or {}
        retained = (go_iid or {}).get("retained_state") or {}
        display_period = _state.get_authoritative_display_period_s(iid)
        readiness_reason = contract.get("readiness_reason")
        readiness_gate = contract.get("readiness_blocking_gate")
        if contract_error:
            stage, blocker = "sync", "go_operational.contract_valid"
        elif contract.get("phase_authority") == "go_runtime" and contract.get("usable"):
            stage, blocker = "operational", None
        elif readiness_gate == "go_readiness.base_period_available":
            stage, blocker = "period", readiness_gate
        elif contract and readiness_gate != "go_readiness.go_sync_state_present":
            blocker = readiness_gate
            stage = "refinement" if blocker in {
                "go_readiness.candidate_internal_gates",
                "go_readiness.refined_state_locked",
                "go_readiness.refined_state_healthy",
                "go_readiness.df11_verified",
            } and contract.get("period_source") != "go_refined_retained" else "phase"
        elif display_period is None:
            stage, blocker = "period", "display_period_unavailable"
        elif not verified_site:
            if frame_ready_seen:
                stage, blocker = "site", "eligible_site_unavailable"
            else:
                stage, blocker = "frames", "no_iid_frames_observed"
        elif (go_iid or {}).get("has_reference_icao") is False:
            stage, blocker = "reference", "go_reference_unavailable"
        else:
            stage, blocker = "sync", "go_operational_contract_unavailable"

        return {
            "iid": iid,
            "available": True,
            "acquisition": {
                "stage": stage,
                "blocking_gate": blocker,
                "reason": contract_error or readiness_reason,
                "source": (
                    "go_operational_contract"
                    if contract_error or (contract and blocker == readiness_gate)
                    else "observed_pipeline"
                ),
                "go_readiness_gate": readiness_gate,
                "contract_updated_at": contract.get("updated_at"),
                "phase_path": evidence.get("phase_path") or {
                    "go_verified_population_phase": "population",
                    "go_verified_sparse_phase": "sparse",
                }.get(readiness_reason),
                "period": {
                    "display_s": display_period,
                    "df_aligned_base_s": contract.get("base_period_s"),
                    "candidate_s": contract.get("candidate_period_s"),
                    "operational_s": contract.get("operational_period_s"),
                    "source": contract.get("period_source"),
                    "health": _state.get_period_health(iid),
                },
                "reference": {
                    "icao": contract.get("reference_icao") or (go_iid or {}).get("reference_icao"),
                    "position_age_s": evidence.get("reference_position_age_s"),
                    "positioned_aircraft": evidence.get("positioned_aircraft"),
                    "retained_family_aircraft": retained.get("dominant_family_aircraft_count"),
                    "reference_eligible_aircraft": retained.get("reference_eligible_aircraft_count"),
                },
                "frames": {
                    "retained": iid_frames,
                    "go_completed": go_frame.get("completed_frames"),
                    "go_admission_counts": go_frame.get("gate_counts"),
                    "go_last_gate_reason": go_frame.get("last_gate_reason"),
                },
                "site": {
                    "display_source": site_source,
                    "go_verified": verified_site,
                },
                "verification": {
                    "candidate_first_failed_gate": evidence.get("candidate_first_failed_gate") or None,
                    "fit_observations": evidence.get("fit_observations"),
                    "df11_state": evidence.get("df11_state") or None,
                    "df11_sample_count": evidence.get("df11_sample_count"),
                    "phase_verified_at": evidence.get("phase_verified_at"),
                    "phase_authority": contract.get("phase_authority"),
                    "phase_basis": contract.get("phase_basis"),
                    "holdover": contract.get("holdover"),
                },
            },
            "python": python_debug,
            "go": {
                "enabled": bool(radar_core_stats.get("enabled", False)),
                "frames_enabled": bool(radar_core_stats.get("frames_enabled", False)),
                "backend_managed_autostart": bool(
                    radar_core_stats.get("backend_managed_autostart", False)
                ),
                "mode": radar_core_stats.get("mode"),
                "worker_state": worker_stats.get("state"),
                "worker_started_by_backend": bool(worker_stats.get("started_by_backend", False)),
                "worker_pid": worker_stats.get("pid"),
                "client_connected": bool(core_stat("connected", "client_connected")),
                "events_sent_to_worker": core_stat("events_sent", "events_sent_to_worker"),
                "position_updates_sent_to_worker": core_stat(
                    "position_updates_sent", "position_updates_sent_to_worker"
                ),
                "events_dropped_before_send": core_stat("events_dropped", "events_dropped_before_send"),
                "frames_received_by_python": python_frames_received,
                "frames_emitted_total": go_frames_emitted_total,
                "frame_ready_seen": frame_ready_seen,
                "go_frames_injected_into_python_total": python_debug.get("go_frames_injected_total"),
                "go_frame_inject_errors_total": python_debug.get("go_frame_inject_errors_total"),
                "latest_health_age_s": latest_health_age_s,
                "latest_snapshot_age_s": latest_snapshot_age_s,
                "iid_snapshot_available": go_iid is not None,
                "iid_state": {
                    "status": (go_iid or {}).get("status"),
                    "has_period": bool((go_iid or {}).get("has_period", False)),
                    "period_s": (go_iid or {}).get("period_s"),
                    "has_reference_icao": bool((go_iid or {}).get("has_reference_icao", False)),
                    "reference_icao": (go_iid or {}).get("reference_icao"),
                    "sync_state_present": bool((go_iid or {}).get("sync_state_present", False)),
                    "sync_state_usable": bool((go_iid or {}).get("sync_state_usable", False)),
                    "sync_quality": (go_iid or {}).get("sync_quality"),
                },
                "retained_state": (go_iid or {}).get("retained_state") or {},
                "frame_accumulator": go_frame,
                "frame_gate_counts": go_gate_counts,
                "dominant_blocking_gate": dominant_blocking_gate,
            },
            "inferred_blocker": (
                "go_iid_snapshot_unavailable" if go_iid is None else
                "go_missing_period" if not (go_iid or {}).get("has_period") else
                "go_missing_reference_icao" if not (go_iid or {}).get("has_reference_icao") else
                "go_no_frame_ready" if not frame_ready_seen else
                "python_sync_state_absent" if not python_debug.get("sync_state_present") else
                "python_sync_snapshot_empty" if (
                    python_debug.get("sync_state_present")
                    and python_debug.get("sync_snapshot_observations_count", 0) <= 0
                ) else
                None
            ),
        }
    finally:
        _record_api_timing("iid_pipeline_debug", t0)


@router.get("/iids/pipeline-health")
async def get_all_pipeline_health():
    """Aggregated 5-stage pipeline health for all IIDs.

    Returns a dict keyed by IID string, each with the same stages structure
    as the per-IID endpoint. Used by the frontend IID selector to show
    pipeline stage status pills without N separate requests.
    """
    if _state is None:
        return {}

    models = _state.get_all_rotation_models()
    result = {}
    for iid in models:
        health = _state.get_pipeline_health(iid)
        result[str(iid)] = health.get("stages", {})
    return result


@router.post("/iids/{iid}/set-reference-aircraft")
async def set_reference_aircraft(iid: int, icao: dict):
    """Manually set the reference aircraft for an IID's next FM run.

    Body: {"icao": "ABC123"}  — set override
    Body: {"icao": null}       — clear override, revert to auto-selection

    The override is temporary: the next FM run will use it, but subsequent
    runs will re-evaluate unless re-set.
    """
    if _state is None:
        return {"iid": iid, "success": False, "reason": "Radar module not initialised"}

    target_icao = icao.get("icao")  # may be None to clear
    _state.set_reference_aircraft_override(iid, target_icao)
    return {
        "iid": iid,
        "success": True,
        "reference_icao": target_icao,
    }


# ---------------------------------------------------------------------------
# Lean live-state stream (Stage 7)
# ---------------------------------------------------------------------------

def build_radar_live_state_payload(state: "RadarState" | None) -> dict:
    """Build the lean multi-IID live-state payload for /ws/radar/live.

    One entry per active IID: current period, sync health, localiser result.
    No observation arrays — frontend accumulates rolling history from this stream.
    """
    server_ts = time.time()
    if state is None:
        return {"type": "radar_live", "server_ts": server_ts, "iids": []}

    models = state.get_all_rotation_models()
    iids_out = []
    with state._lock:
        for iid, model in sorted(models.items()):
            sync = state._live_sync_states.get(iid)
            go_sync = state._go_sync_states_by_iid.get(iid)
            contract = state._go_operational_contract_by_iid.get(iid)
            retained = _compatible_verified_period(model.period_s, model.verified_period_s)
            retains_rate = retained is not None and contract is None

            def canonical_sync_value(name: str):
                if retains_rate:
                    if name == "effective_period_s":
                        return retained
                    if name == "base_period_s":
                        return model.period_s
                    if name == "period_delta_s":
                        return retained - model.period_s
                    if name == "period_authority":
                        return "go_refined"
                    if name == "period_source":
                        return "go_refined_retained"
                if contract is not None:
                    if name == "effective_period_s":
                        return contract.get("operational_period_s")
                    if name == "period_delta_s":
                        period = contract.get("operational_period_s")
                        base = contract.get("base_period_s")
                        return period - base if period is not None and base is not None else None
                    if name in {
                        "base_period_s", "period_authority", "period_source", "sync_authority", "phase_authority",
                    }:
                        return contract.get(name)
                if sync is not None:
                    value = getattr(sync, name, None)
                    if value is not None:
                        return value
                return go_sync.get(name) if go_sync is not None else None

            entry: dict = {
                "iid": iid,
                "status": model.status,
                # Compatibility alias: operational clients use sync's canonical fields.
                "period_s": state.get_authoritative_display_period_s(iid),
                "period_std_s": state.get_authoritative_display_period_std_s(iid),
                "rpm": state.get_authoritative_display_rpm(iid),
                "last_updated": model.last_updated,
                "ref_icao": model.reference_aircraft.ref_icao if model.reference_aircraft else None,
                # Localiser best-estimate (manual > FM)
                "localiser": _authoritative_position(model),
                # Operator-set labels (slow-changing, needed for IID table)
                "manual_note": model.manual_note,
                "unresolvable_reason": model.unresolvable_reason,
                # Sync health — None when no sync state yet
                "sync": None,
            }
            entry["localiser"]["verified"] = entry["localiser"]["source"] in ("radar", "manual")
            if sync is not None or go_sync is not None or contract is not None or retained is not None:
                population_fresh = sync is not None
                if sync is not None and sync.population_fit_last_observation_ts is not None:
                    population_fresh = (
                        server_ts - sync.population_fit_last_observation_ts
                        <= state._fit_window_s_for_period(sync.period_base_s)
                    )
                entry["sync"] = {
                    "base_period_s": canonical_sync_value("base_period_s"),
                    "period_delta_s": canonical_sync_value("period_delta_s"),
                    "effective_period_s": canonical_sync_value("effective_period_s"),
                    "period_authority": canonical_sync_value("period_authority"),
                    "period_source": canonical_sync_value("period_source"),
                    "phase_authority": canonical_sync_value("phase_authority"),
                    "period_refinement_status": canonical_sync_value("period_refinement_status"),
                    "sync_authority": canonical_sync_value("sync_authority"),
                    # Compatibility alias retained for external consumers.
                    "period_s": (
                        go_sync.get("period_s")
                        if go_sync is not None and go_sync.get("period_s") is not None
                        else (sync.period_s if sync is not None else None)
                    ),
                    "period_correction_ppm": sync.period_correction_ppm if sync is not None else None,
                    "sync_jitter_deg": (
                        go_sync.get("sync_jitter_deg")
                        if go_sync is not None and go_sync.get("sync_jitter_deg") is not None
                        else (sync.sync_jitter_deg if sync is not None else None)
                    ),
                    "residual_ema_deg": (
                        go_sync.get("residual_ema_deg")
                        if go_sync is not None and go_sync.get("residual_ema_deg") is not None
                        else (sync.residual_ema_deg if sync is not None else None)
                    ),
                    "n_sync_frames": (
                        go_sync.get("n_sync_frames")
                        if go_sync is not None
                        else (sync.n_sync_frames if sync is not None else None)
                    ),
                    "n_rejected_frames": (
                        go_sync.get("n_rejected_frames")
                        if go_sync is not None
                        else (sync.n_rejected_frames if sync is not None else None)
                    ),
                    "holdover": (
                        go_sync.get("holdover")
                        if go_sync is not None
                        else (sync.holdover if sync is not None else None)
                    ),
                    "phase_anchor_icao": sync.phase_anchor_icao if sync is not None else None,
                    "fit_support_count": sync.n_burst_obs_inliers if population_fresh else None,
                    "fit_reject_count": sync.n_burst_obs_rejected if population_fresh else None,
                    "usable": (
                        go_sync.get("usable")
                        if go_sync is not None
                        else (sync.usable if sync is not None else None)
                    ),
                    "sync_quality": (
                        go_sync.get("sync_quality")
                        if go_sync is not None
                        else (sync.sync_quality if sync is not None else None)
                    ),
                    "period_readiness": canonical_sync_value("period_readiness") or {},
                    "phase_readiness": canonical_sync_value("phase_readiness") or {},
                }
            iids_out.append(entry)

    return {"type": "radar_live", "server_ts": server_ts, "iids": iids_out}


def _radar_live_signature(state: "RadarState" | None) -> tuple:
    """Lightweight change-detection signature across all active IIDs."""
    if state is None:
        return ()
    sig_parts = []
    with state._lock:
        for iid, model in state._models.items():
            sync = state._live_sync_states.get(iid)
            go_sync = state._go_sync_states_by_iid.get(iid)
            contract = state._go_operational_contract_by_iid.get(iid) or {}
            def canonical_sync_value(name: str):
                if sync is not None:
                    value = getattr(sync, name, None)
                    if value is not None:
                        return value
                return go_sync.get(name) if go_sync is not None else None

            sig_parts.append((
                iid,
                model.period_s,
                model.verified_period_s,
                model.last_updated,
                model.fm_lat, model.fm_lon,
                # Operator-set fields and status, which the payload carries too
                model.status, model.manual_lat, model.manual_lon, model.manual_note, model.unresolvable_reason,
                contract.get("period_source"), contract.get("period_authority"), contract.get("phase_authority"),
                contract.get("operational_period_s"), contract.get("base_period_s"),
                go_sync.get("usable") if go_sync is not None else getattr(sync, "usable", None),
                (
                    go_sync.get("last_updated")
                    if go_sync is not None
                    else getattr(sync, "last_sync_update_ts", None)
                ),
                (
                    go_sync.get("period_s")
                    if go_sync is not None
                    else getattr(sync, "period_s", None)
                ),
                canonical_sync_value("base_period_s"),
                canonical_sync_value("period_delta_s"),
                canonical_sync_value("effective_period_s"),
                canonical_sync_value("period_authority"),
                canonical_sync_value("period_refinement_status"),
                canonical_sync_value("sync_authority"),
                _json.dumps(canonical_sync_value("period_readiness") or {}, sort_keys=True, separators=(",", ":")),
                _json.dumps(canonical_sync_value("phase_readiness") or {}, sort_keys=True, separators=(",", ":")),
                (
                    go_sync.get("n_sync_frames")
                    if go_sync is not None
                    else getattr(sync, "n_sync_frames", None)
                ),
                (
                    go_sync.get("holdover")
                    if go_sync is not None
                    else getattr(sync, "holdover", None)
                ),
            ))
    return tuple(sig_parts)


@router.get("/live/latest")
async def get_radar_live_latest():
    """Current lean live-state snapshot for all active IIDs (initial page load)."""
    return build_radar_live_state_payload(_state)


@router.get("/adsb-tracker")
async def get_adsb_tracker():
    """Diagnostic: show ADS-B position tracker state."""
    if _state is None:
        return {"error": "radar module not initialised"}
    tracker = _state._adsb_tracker
    with tracker._lock:
        count = len(tracker._positions)
        icaos = {}
        for icao, entry in tracker._positions.items():
            icaos[icao] = {
                "lat": entry["lat"],
                "lon": entry["lon"],
                "gs": entry.get("groundspeed_kts"),
                "track": entry.get("track_deg"),
                "age_s": round(time.time() - entry["ts"], 1),
            }
    return {"count": count, "icaos": dict(sorted(icaos.items())[:50])}
