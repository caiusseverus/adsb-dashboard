"""
radar/api.py — FastAPI router for passive radar endpoints.

All endpoints are independent — each stage's data is queryable regardless
of whether later stages have converged.
"""

from __future__ import annotations

import asyncio
import json
import logging
import math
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
from .localiser import _bearing_deg, _haversine_m
from .radar_position import (
    get_authoritative_radar_position,
    get_radar_position_candidates,
    has_verified_go_site,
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

# Shared ForwardModel instance — airports are loaded once and cached.
# Imported lazily so the module can load without scipy installed.
_fm: Optional[object] = None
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


def _get_fm():
    global _fm
    if _fm is None:
        from radar.forward_model import ForwardModel
        _fm = ForwardModel()
    return _fm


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


def _automatic_solutions(model) -> list[dict]:
    return [candidate.to_payload() for candidate in get_radar_position_candidates(model)]


def _build_combined_solution(candidates: list[dict]) -> dict | None:
    if len(candidates) < 2:
        return None
    finite = [
        candidate
        for candidate in candidates
        if candidate.get("valid") and candidate.get("cep_m") is not None
    ]
    if len(finite) < 2:
        return None

    best = min(finite, key=lambda candidate: candidate["cep_m"])
    agreeing = [
        candidate for candidate in finite
        if _haversine_m(best["lat"], best["lon"], candidate["lat"], candidate["lon"]) <= 25_000.0
    ]
    if len(agreeing) < 2:
        return None

    total_weight = 0.0
    sum_lat = 0.0
    sum_lon = 0.0
    for candidate in agreeing:
        cep_m = max(candidate["cep_m"], 1.0)
        weight = 1.0 / (cep_m ** 2)
        total_weight += weight
        sum_lat += candidate["lat"] * weight
        sum_lon += candidate["lon"] * weight
    if total_weight <= 0:
        return None

    combined = {
        "source": "combined",
        "lat": sum_lat / total_weight,
        "lon": sum_lon / total_weight,
        "cep_m": min(candidate["cep_m"] for candidate in agreeing) / math.sqrt(len(agreeing)),
        "updated_ts": max(candidate.get("updated_ts") or 0.0 for candidate in agreeing) or None,
        "contributors": [candidate["source"] for candidate in agreeing],
        "valid": True,
        "quality": "diagnostic_correlated_fusion",
        "authority_eligible": False,
        "provenance": {
            "method": "diagnostic_inverse_cep_weighting",
            "contributors": [candidate["source"] for candidate in agreeing],
        },
    }
    return combined


def _build_solution_comparison(model) -> dict:
    candidates = _automatic_solutions(model)
    combined = _build_combined_solution(candidates)
    methods = list(candidates)
    if combined is not None:
        methods.append(combined)
    methods.sort(key=lambda candidate: (candidate.get("cep_m") is None, candidate.get("cep_m") or float("inf")))
    return {
        "methods": methods,
        "selected": _authoritative_position(model),
    }


def _best_effort_automatic_position(model) -> dict:
    candidates = _automatic_solutions(model)
    return candidates[0] if candidates else get_authoritative_radar_position(None)


def _load_calibration_pair_rows(iid: int) -> list[dict]:
    from db import stats_db
    return stats_db.load_calibration_pairs(iid)


def _control_payload(model) -> dict:
    auth = _authoritative_position(model)
    comparison = _build_solution_comparison(model)
    best_effort = _best_effort_automatic_position(model) if model is not None else {"source": "none", "lat": None, "lon": None, "cep_m": None}
    manual_reference_error_m = None
    if (
        model is not None
        and model.manual_lat is not None
        and model.manual_lon is not None
        and best_effort.get("source") != "none"
        and best_effort.get("lat") is not None
        and best_effort.get("lon") is not None
    ):
        manual_reference_error_m = _haversine_m(
            model.manual_lat,
            model.manual_lon,
            best_effort["lat"],
            best_effort["lon"],
        )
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
        "best_effort_source": best_effort.get("source"),
        "best_effort_lat": best_effort.get("lat"),
        "best_effort_lon": best_effort.get("lon"),
        "best_effort_cep_m": best_effort.get("cep_m"),
        "manual_reference_error_m": round(manual_reference_error_m, 1) if manual_reference_error_m is not None else None,
        "available_solutions": comparison["methods"],
    }


def _point_feature(lat: float, lon: float, **properties) -> dict:
    return {
        "geometry": {"type": "Point", "coordinates": [round(lon, 6), round(lat, 6)]},
        "properties": properties,
    }


def _line_feature(points: list[tuple[float, float]], **properties) -> dict:
    return {
        "geometry": {
            "type": "LineString",
            "coordinates": [[round(lon, 6), round(lat, 6)] for lat, lon in points],
        },
        "properties": properties,
    }


def _circle_feature(center_lat: float, center_lon: float, radius_km: float, **properties) -> dict:
    return {
        "geometry": {
            "type": "Circle",
            "center": [round(center_lon, 6), round(center_lat, 6)],
            "radius_km": round(radius_km, 3),
        },
        "properties": properties,
    }


def _layer(
    method: str,
    label: str,
    geometry_type: str,
    features: list[dict],
    *,
    confidence: float | None = None,
    source_count: int | None = None,
    active_estimate: dict | None = None,
) -> dict:
    return {
        "method": method,
        "label": label,
        "geometry_type": geometry_type,
        "confidence": confidence,
        "source_count": source_count,
        "active_estimate": active_estimate,
        "features": features,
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


def _extend_line_through_points(
    lat_a: float,
    lon_a: float,
    lat_b: float,
    lon_b: float,
    *,
    extra_km: float = 300.0,
) -> list[tuple[float, float]]:
    mean_lat = (lat_a + lat_b) / 2.0
    km_per_deg_lat = 111.32
    km_per_deg_lon = max(111.32 * math.cos(math.radians(mean_lat)), 1e-6)

    ax = lon_a * km_per_deg_lon
    ay = lat_a * km_per_deg_lat
    bx = lon_b * km_per_deg_lon
    by = lat_b * km_per_deg_lat
    dx = bx - ax
    dy = by - ay
    norm = math.hypot(dx, dy)
    if norm <= 1e-6:
        return [(lat_a, lon_a), (lat_b, lon_b)]
    ux = dx / norm
    uy = dy / norm
    start_x = ax - ux * extra_km
    start_y = ay - uy * extra_km
    end_x = bx + ux * extra_km
    end_y = by + uy * extra_km
    return [
        (start_y / km_per_deg_lat, start_x / km_per_deg_lon),
        (end_y / km_per_deg_lat, end_x / km_per_deg_lon),
    ]


def _ray_from_origin(
    origin_lat: float,
    origin_lon: float,
    target_lat: float,
    target_lon: float,
    *,
    length_km: float = 450.0,
) -> list[tuple[float, float]]:
    mean_lat = (origin_lat + target_lat) / 2.0
    km_per_deg_lat = 111.32
    km_per_deg_lon = max(111.32 * math.cos(math.radians(mean_lat)), 1e-6)
    dx = (target_lon - origin_lon) * km_per_deg_lon
    dy = (target_lat - origin_lat) * km_per_deg_lat
    norm = math.hypot(dx, dy)
    if norm <= 1e-6:
        return [(origin_lat, origin_lon), (target_lat, target_lon)]
    ux = dx / norm
    uy = dy / norm
    end_lat = origin_lat + (uy * length_km / km_per_deg_lat)
    end_lon = origin_lon + (ux * length_km / km_per_deg_lon)
    return [(origin_lat, origin_lon), (end_lat, end_lon)]


async def _persist_model(iid: int) -> None:
    from db import stats_db

    if _state is None:
        return
    model = _state.get_rotation_model(iid)
    if model is None:
        return
    await asyncio.to_thread(stats_db.upsert_radar_iid, model)


def _evidence_meta(iid: int, method: str, model) -> dict:
    auth = _authoritative_position(model)
    return {
        "iid": iid,
        "method": method,
        "resolution_mode": model.resolution_mode if model is not None else "auto",
        "manual_lat": model.manual_lat if model is not None else None,
        "manual_lon": model.manual_lon if model is not None else None,
        "display_position": {
            "source": auth["source"],
            "lat": auth["lat"],
            "lon": auth["lon"],
            "cep_m": auth["cep_m"],
        },
    }


def _build_coincident_illumination_evidence(iid: int, model) -> dict:
    if _state is None or model is None or model.fm_lat is None or model.fm_lon is None or model.period_s is None:
        return {
            **_evidence_meta(iid, "coincident_illumination", model),
            "available": False,
            "reason": "forward-model solution required",
            "layers": [],
        }

    from .forward_model import (
        _CI_VALIDATION_MAX_AIRCRAFT_PER_FRAME,
        _CI_VALIDATION_MAX_FRAMES,
        _CI_VALIDATION_OBSERVED_DT_TOL_MS,
        _CI_VALIDATION_PREDICTED_BEARING_TOL_DEG,
        _angular_separation_deg,
        validate_coincident_alignment,
    )

    frames = [
        f for f in _state.get_sweep_frames(iid)
        if getattr(f, "quality", None) in ("good", "marginal")
    ][-_CI_VALIDATION_MAX_FRAMES:]
    if not frames:
        return {
            **_evidence_meta(iid, "coincident_illumination", model),
            "available": False,
            "reason": "no recent sweep frames",
            "layers": [],
        }

    estimate = {
        "source": "fm",
        "lat": model.fm_lat,
        "lon": model.fm_lon,
        "cep_m": model.fm_cep_m,
    }
    validation = validate_coincident_alignment(
        model.fm_lat,
        model.fm_lon,
        frames,
        model.period_s,
    )

    aircraft_features: list[dict] = []
    ray_features: list[dict] = []
    aircraft_seen: set[tuple[str, float, float]] = set()
    pair_count = 0
    for frame in frames:
        aircraft = [{
            "icao": frame.ref_icao,
            "lat": frame.ref_lat,
            "lon": frame.ref_lon,
            "arrival_us": frame.ref_arrival_us,
            "role": "reference",
        }]
        aircraft.extend({
            "icao": obs.icao,
            "lat": obs.lat,
            "lon": obs.lon,
            "arrival_us": obs.arrival_us,
            "role": "observation",
        } for obs in frame.observations)
        aircraft = aircraft[:_CI_VALIDATION_MAX_AIRCRAFT_PER_FRAME]
        bearings = [
            _bearing_deg(model.fm_lat, model.fm_lon, ac["lat"], ac["lon"])
            for ac in aircraft
        ]

        for i in range(len(aircraft)):
            for j in range(i + 1, len(aircraft)):
                bearing_delta = _angular_separation_deg(bearings[i], bearings[j])
                if bearing_delta > _CI_VALIDATION_PREDICTED_BEARING_TOL_DEG:
                    continue
                pair_count += 1
                a = aircraft[i]
                b = aircraft[j]
                for ac in (a, b):
                    key = (ac["icao"], ac["lat"], ac["lon"])
                    if key not in aircraft_seen:
                        aircraft_seen.add(key)
                        aircraft_features.append(_point_feature(
                            ac["lat"],
                            ac["lon"],
                            icao=ac["icao"],
                            role=ac["role"],
                        ))
                dist_a = _haversine_m(model.fm_lat, model.fm_lon, a["lat"], a["lon"])
                dist_b = _haversine_m(model.fm_lat, model.fm_lon, b["lat"], b["lon"])
                target = a if dist_a >= dist_b else b
                ray_length_km = max(40.0, min(220.0, max(dist_a, dist_b) / 1000.0 + 20.0))
                observed_dt_ms = abs(a["arrival_us"] - b["arrival_us"]) / 1000.0
                ray_features.append(_line_feature(
                    _ray_from_origin(
                        model.fm_lat,
                        model.fm_lon,
                        target["lat"],
                        target["lon"],
                        length_km=ray_length_km,
                    ),
                    frame_index=getattr(frame, "frame_index", None),
                    icao_a=a["icao"],
                    icao_b=b["icao"],
                    bearing_delta_deg=round(bearing_delta, 2),
                    observed_dt_ms=round(observed_dt_ms, 2),
                    validation=(
                        "support"
                        if observed_dt_ms <= _CI_VALIDATION_OBSERVED_DT_TOL_MS
                        else "missed"
                    ),
                    line_type="predicted_coincident_ray",
                ))

    layers = [
        _layer(
            "coincident_illumination",
            "Coincident Aircraft",
            "point",
            aircraft_features,
            source_count=len(aircraft_features),
            active_estimate=estimate,
        ),
        _layer(
            "coincident_illumination",
            "Predicted Coincident Rays",
            "line",
            ray_features,
            source_count=len(ray_features),
            active_estimate=estimate,
        ),
    ]
    layers.append(
        _layer(
            "coincident_illumination",
            "FM Estimate",
            "point",
            [_point_feature(estimate["lat"], estimate["lon"], source="fm", cep_m=estimate["cep_m"])],
            source_count=1,
            active_estimate=estimate,
        )
    )
    return {
        **_evidence_meta(iid, "coincident_illumination", model),
        "available": pair_count > 0,
        "reason": None if pair_count > 0 else "no predicted coincident pairs",
        "source_count": pair_count,
        "validation": validation,
        "layers": layers,
    }


def _build_coincident_diagnostics(iid: int, model) -> dict:
    cache_key = f"{iid}:coincident"
    cached = _get_diag_cache(cache_key)
    if cached is not None:
        return cached

    from db import stats_db
    from .localiser import RadarLocaliser
    from .models import CalibrationPair

    # 500 recent pairs give sufficient family-stability coverage while keeping
    # the O(L²) geometry step bounded (localiser caps geometry pairs at 60).
    rows = stats_db.load_calibration_pairs(iid, limit=500)
    pairs = [
        CalibrationPair(
            iid=row["iid"],
            ts=row["ts"],
            icao_a=row["icao_a"],
            icao_b=row["icao_b"],
            lat_a=row["lat_a"],
            lon_a=row["lon_a"],
            lat_b=row["lat_b"],
            lon_b=row["lon_b"],
            tdoa_us=row["tdoa_us"],
            receiver_lat=row["receiver_lat"],
            receiver_lon=row["receiver_lon"],
        )
        for row in rows
    ]

    diagnostics = RadarLocaliser().coincident_diagnostics(pairs)

    # FM is the primary solver.  CI must be seeded from an FM position to avoid
    # converging on coherent but incorrect intersection clusters.
    has_fm = model is not None and model.fm_lat is not None and model.fm_lon is not None
    if not has_fm and diagnostics.get("blocker") is None:
        # All other gates passed, but we still block because there is no FM seed.
        diagnostics["blocker"] = "Waiting for FM solution — run FM first to seed this solver."
        diagnostics["status"] = "waiting_for_fm"

    diagnostics.update({
        "available": True,
        "iid": iid,
        "resolution_mode": model.resolution_mode if model is not None else "auto",
        "stored_solution": (
            {
                "source": "coincident_illumination",
                "lat": model.ci_lat,
                "lon": model.ci_lon,
                "cep_m": model.ci_cep_m,
                "n_pairs": model.ci_n_pairs,
                "updated_ts": model.ci_last_updated,
            }
            if model is not None and model.ci_lat is not None and model.ci_lon is not None
            else None
        ),
        "display_position": _authoritative_position(model),
    })
    _set_diag_cache(cache_key, diagnostics)
    return diagnostics


def _build_forward_model_evidence(iid: int, model) -> dict:
    if _state is None:
        return {
            **_evidence_meta(iid, "forward_model", model),
            "available": False,
            "reason": "radar module not initialised",
            "layers": [],
        }

    frames = [f for f in _state.get_sweep_frames(iid) if getattr(f, "quality", None) in ("good", "marginal")][-8:]
    if not frames:
        return {
            **_evidence_meta(iid, "forward_model", model),
            "available": False,
            "reason": "no sweep frames",
            "layers": [],
        }

    aircraft_features: list[dict] = []
    ref_lines: list[dict] = []
    estimate = None
    if model is not None and model.fm_lat is not None and model.fm_lon is not None:
        estimate = {"lat": model.fm_lat, "lon": model.fm_lon, "cep_m": model.fm_cep_m, "source": "fm"}

    for frame in frames:
        aircraft_features.append(
            _point_feature(
                frame.ref_lat,
                frame.ref_lon,
                icao=frame.ref_icao,
                role="reference",
                frame_index=frame.frame_index,
            )
        )
        if estimate is not None:
            ref_lines.append(
                _line_feature(
                    [(estimate["lat"], estimate["lon"]), (frame.ref_lat, frame.ref_lon)],
                    frame_index=frame.frame_index,
                    icao=frame.ref_icao,
                    role="reference_bearing",
                )
            )
        for obs in frame.observations:
            dt_s = (obs.arrival_us - frame.ref_arrival_us) / 1_000_000.0
            observed_phase_deg = ((dt_s / frame.period_s) * 360.0) % 360.0 if frame.period_s else None
            aircraft_features.append(
                _point_feature(
                    obs.lat,
                    obs.lon,
                    icao=obs.icao,
                    role="observation",
                    frame_index=frame.frame_index,
                    observed_phase_deg=round(observed_phase_deg, 2) if observed_phase_deg is not None else None,
                    interpolated=bool(getattr(obs, "interpolated", False)),
                )
            )
            if estimate is not None:
                ref_lines.append(
                    _line_feature(
                        [(estimate["lat"], estimate["lon"]), (obs.lat, obs.lon)],
                        frame_index=frame.frame_index,
                        icao=obs.icao,
                        role="observation_bearing",
                    )
                )

    fm = _get_fm()
    frame_est_features = [
        _point_feature(
            fp.lat, fp.lon,
            role="frame_position_estimate",
            frame_index=fp.frame_index,
            sweep_start_us=fp.sweep_start_us,
            n_contributing_arcs=fp.n_contributing_arcs,
            cep_km=round(fp.cep_km, 2),
            azimuth_spread_deg=round(fp.azimuth_spread_deg, 1),
        )
        for fp in fm.get_frame_positions(iid)
    ]

    layers = [
        _layer("forward_model", "Sweep Aircraft", "point", aircraft_features, source_count=len(aircraft_features), active_estimate=estimate),
        _layer("forward_model", "Predicted Bearings", "line", ref_lines, source_count=len(ref_lines), active_estimate=estimate),
    ]
    if frame_est_features:
        layers.append(
            _layer(
                "forward_model",
                "Per-Frame Estimates",
                "point",
                frame_est_features,
                source_count=len(frame_est_features),
                active_estimate=None,
            )
        )
    if estimate is not None:
        layers.append(
            _layer(
                "forward_model",
                "Forward-Model Estimate",
                "point",
                [_point_feature(estimate["lat"], estimate["lon"], source="fm", cep_m=estimate["cep_m"], fm_source=model.fm_source if model is not None else None)],
                source_count=1,
                active_estimate=estimate,
            )
        )
    return {
        **_evidence_meta(iid, "forward_model", model),
        "available": True,
        "source_count": len(frames),
        "layers": layers,
    }


def _build_inscribed_angle_evidence(iid: int, model) -> dict:
    if _state is None or model is None or model.period_s is None:
        return {
            **_evidence_meta(iid, "inscribed_angle", model),
            "available": False,
            "reason": "insufficient sweep-frame context",
            "layers": [],
        }

    from .forward_model import (
        _OPTIM_MAX_FRAMES,
        _preprocess_scoring_frames,
        _select_intersection_observations_with_diagnostics,
    )

    frames = [f for f in _state.get_sweep_frames(iid) if getattr(f, "quality", None) in ("good", "marginal")]
    if not frames:
        return {
            **_evidence_meta(iid, "inscribed_angle", model),
            "available": False,
            "reason": "no sweep frames",
            "layers": [],
        }

    scored_frames = _preprocess_scoring_frames(frames[-_OPTIM_MAX_FRAMES:], model.period_s, sweep_direction=1)
    selected, diagnostics = _select_intersection_observations_with_diagnostics(scored_frames, min_sin_phi=0.15)
    if not selected:
        return {
            **_evidence_meta(iid, "inscribed_angle", model),
            "available": False,
            "reason": "no qualifying observations",
            "selection_diagnostics": diagnostics,
            "layers": [],
        }

    mean_lat = sum(obs.ref_lat + obs.obs_lat for obs in selected) / (2 * len(selected))
    km_per_deg_lat = 111.32
    km_per_deg_lon = max(111.32 * math.cos(math.radians(mean_lat)), 1e-6)

    def to_xy(lat: float, lon: float) -> tuple[float, float]:
        return lon * km_per_deg_lon, lat * km_per_deg_lat

    def from_xy(x: float, y: float) -> tuple[float, float]:
        return y / km_per_deg_lat, x / km_per_deg_lon

    circle_features: list[dict] = []
    point_features: list[dict] = []
    for idx, obs in enumerate(selected[:30]):
        ax, ay = to_xy(obs.ref_lat, obs.ref_lon)
        bx, by = to_xy(obs.obs_lat, obs.obs_lon)
        phi_rad = math.radians(obs.observed_phase_deg)
        sin_phi = math.sin(phi_rad)
        d = math.hypot(bx - ax, by - ay)
        if d < 1e-6 or abs(sin_phi) < 1e-6:
            continue
        radius_km = d / (2.0 * abs(sin_phi))
        px, py = -((by - ay) / d), (bx - ax) / d
        h = -(d / 2.0) * (math.cos(phi_rad) / sin_phi)
        cx = (ax + bx) / 2.0 + h * px
        cy = (ay + by) / 2.0 + h * py
        center_lat, center_lon = from_xy(cx, cy)
        circle_features.append(
            _circle_feature(
                center_lat,
                center_lon,
                radius_km,
                pair_index=idx,
                ref_icao=obs.icao,
                observed_phase_deg=round(obs.observed_phase_deg, 2),
                quality_weight=round(obs.quality_weight, 4),
            )
        )
        point_features.append(_point_feature(obs.ref_lat, obs.ref_lon, icao=obs.icao, role="reference_like"))
        point_features.append(_point_feature(obs.obs_lat, obs.obs_lon, icao=obs.icao, role="observation"))

    estimate = None
    if model.fm_lat is not None and model.fm_lon is not None:
        estimate = {"lat": model.fm_lat, "lon": model.fm_lon, "cep_m": model.fm_cep_m, "source": "fm"}

    layers = [
        _layer("inscribed_angle", "Sweep Aircraft", "point", point_features, source_count=len(point_features), active_estimate=estimate),
        _layer("inscribed_angle", "Inscribed-Angle Circles", "circle", circle_features, source_count=len(circle_features), active_estimate=estimate),
    ]
    if estimate is not None:
        layers.append(
            _layer(
                "inscribed_angle",
                "Intersection Seed / FM Estimate",
                "point",
                [_point_feature(estimate["lat"], estimate["lon"], source="fm", cep_m=estimate["cep_m"])],
                source_count=1,
                active_estimate=estimate,
            )
        )
    return {
        **_evidence_meta(iid, "inscribed_angle", model),
        "available": True,
        "source_count": len(circle_features),
        "selection_diagnostics": diagnostics,
        "layers": layers,
    }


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
                # Forward model fields
                "fm_lat": model.fm_lat if model else None,
                "fm_lon": model.fm_lon if model else None,
                "fm_cep_m": model.fm_cep_m if model else None,
                "fm_source": model.fm_source if model else None,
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


@router.get("/iids/{iid}/coincident-diagnostics")
async def get_iid_coincident_diagnostics(iid: int):
    """Expose coincident-solver intermediate evidence and current blocker state."""
    t0 = time.perf_counter()
    try:
        if _state is None:
            return {"iid": iid, "available": False, "reason": "radar module not initialised"}

        model = _state.get_rotation_model(iid)
        payload = await asyncio.to_thread(_build_coincident_diagnostics, iid, model)
        return payload
    finally:
        _record_api_timing("iid_coincident_diagnostics", t0)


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

    # Also clear ForwardModel's in-memory frame position cache so it doesn't
    # re-serve deleted rows on the next FM run.
    try:
        fm = _get_fm()
        with fm._frame_positions_lock:
            fm._frame_positions.clear()
            fm._frame_positions_loaded.clear()
    except Exception:
        pass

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
            # FM fields
            "fm_cep_m": model.fm_cep_m,
            "fm_source": model.fm_source,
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
# Stage 2: Sweep waterfall and dwell profiles
# ---------------------------------------------------------------------------

@router.get("/iids/{iid}/sweeps")
async def get_iid_sweeps(iid: int, n: int = Query(default=30, ge=1, le=200)):
    """Burst centroids per sweep for waterfall visualisation."""
    import config as _config
    if not _config.RADAR_DIAGNOSTICS:
        return {"iid": iid, "sweeps": [], "diagnostics_disabled": True}
    if _state is None:
        return {"iid": iid, "sweeps": []}

    sweeps = _state.get_sweep_history(iid, n)
    model = _state.get_rotation_model(iid)
    display = _authoritative_position(model)
    has_location = (
        display["source"] != "none"
        and display["lat"] is not None
        and display["lon"] is not None
    )

    sweeps_out = []
    for idx, sweep in enumerate(sweeps):
        azimuths = []
        for ac in sweep.get("aircraft", []):
            az_entry: dict = {
                "icao": ac["icao"],
                "range_nm": None,
                "azimuth_deg": None,
                "interpolated": False,
            }

            position = None
            if ac.get("lat") is not None and ac.get("lon") is not None:
                position = {
                    "lat": ac["lat"],
                    "lon": ac["lon"],
                    "interpolated": bool(ac.get("interpolated")),
                }
            else:
                position = _state.get_aircraft_burst_position(ac["icao"], ac.get("centroid_us", sweep["centroid_us"]))
            if position is not None:
                if position.get("range_nm") is not None:
                    az_entry["range_nm"] = position.get("range_nm")
                elif position.get("lat") is not None and position.get("lon") is not None:
                    import config as _config
                    receiver_lat = getattr(_config, "RECEIVER_LAT", None)
                    receiver_lon = getattr(_config, "RECEIVER_LON", None)
                    if receiver_lat is not None and receiver_lon is not None:
                        from .localiser import _haversine_m
                        az_entry["range_nm"] = round(
                            _haversine_m(receiver_lat, receiver_lon, position["lat"], position["lon"]) / 1852.0,
                            2,
                        )
                az_entry["interpolated"] = bool(position.get("interpolated"))
                if has_location:
                    az_entry["azimuth_deg"] = round(
                        _bearing_deg(display["lat"], display["lon"], position["lat"], position["lon"]),
                        2,
                    )

            azimuths.append(az_entry)

        sweeps_out.append({
            "sweep_idx": idx,
            "centroid_us": sweep["centroid_us"],
            "n_aircraft": sweep["n_aircraft"],
            "azimuths": azimuths,
        })

    return {"iid": iid, "sweeps": sweeps_out}


@router.get("/iids/{iid}/dwell")
async def get_iid_dwell(
    iid: int,
    icao: str = Query(...),
    sweep_idx: Optional[int] = Query(default=None),
):
    """Per-reply RSSI profile for a selected aircraft/sweep."""
    if _state is None:
        return {"replies": []}

    replies = _state.get_dwell_profile(iid, icao.upper(), sweep_idx)
    return {
        "iid": iid,
        "icao": icao.upper(),
        "sweep_idx": sweep_idx,
        "replies": replies,
    }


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

    if auth["source"] == "fm":
        return {
            "iid": iid,
            "lat": auth["lat"],
            "lon": auth["lon"],
            "cep_m": auth["cep_m"],
            "n_observations": model.fm_n_observations,
            "status": model.status,
            "source": "fm",
            "last_updated": model.fm_updated_ts,
            "convergence_history": model.fm_convergence_history[-20:],
            **_control_payload(model),
        }

    if auth["source"] == "coincident_illumination":
        return {
            "iid": iid,
            "lat": auth["lat"],
            "lon": auth["lon"],
            "cep_m": auth["cep_m"],
            "n_pairs": model.ci_n_pairs,
            "status": model.status,
            "source": "coincident_illumination",
            "last_updated": model.ci_last_updated,
            "convergence_history": [],
            **_control_payload(model),
        }

    if auth["source"] == "combined":
        return {
            "iid": iid,
            "lat": auth["lat"],
            "lon": auth["lon"],
            "cep_m": auth["cep_m"],
            "status": model.status,
            "source": "combined",
            "last_updated": auth.get("updated_ts"),
            "contributors": auth.get("contributors", []),
            "convergence_history": [],
            **_control_payload(model),
        }

    return {
        "iid": iid,
        "status": "NOT_LOCALISED",
        "reason": "no accepted localisation solution",
        **_control_payload(model),
    }


def _build_evidence_for_method(iid: int, method: str):
    model = _state.get_rotation_model(iid) if _state is not None else None
    if method == "coincident_illumination":
        return _build_coincident_illumination_evidence(iid, model)
    if method == "forward_model":
        return _build_forward_model_evidence(iid, model)
    if method == "inscribed_angle":
        return _build_inscribed_angle_evidence(iid, model)
    return {
        **_evidence_meta(iid, method, model),
        "available": False,
        "reason": "unknown method",
        "layers": [],
    }


@router.get("/iids/{iid}/evidence")
async def get_iid_evidence(iid: int):
    """Return all localisation evidence layers for one IID."""
    t0 = time.perf_counter()
    try:
        if _state is None:
            return {"iid": iid, "available": False, "reason": "radar module not initialised", "methods": []}

        model = _state.get_rotation_model(iid)
        methods = await asyncio.to_thread(
            lambda: [
                _build_coincident_illumination_evidence(iid, model),
                _build_forward_model_evidence(iid, model),
                _build_inscribed_angle_evidence(iid, model),
            ]
        )
        return {
            "iid": iid,
            "available": True,
            **_control_payload(model),
            "methods": methods,
        }
    finally:
        _record_api_timing("iid_evidence", t0)


@router.get("/iids/{iid}/evidence/{method}")
async def get_iid_evidence_method(iid: int, method: str):
    """Return one method-specific localisation evidence payload."""
    t0 = time.perf_counter()
    safe_method = method if method in {"coincident_illumination", "forward_model", "inscribed_angle"} else "unknown"
    try:
        if _state is None:
            return {"iid": iid, "method": method, "available": False, "reason": "radar module not initialised", "layers": []}
        return await asyncio.to_thread(_build_evidence_for_method, iid, method)
    finally:
        _record_api_timing(f"iid_evidence_{safe_method}", t0)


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
        if auth["source"] == "fm":
            props["fm_source"] = model.fm_source
            props["n_observations"] = model.fm_n_observations
        if auth["source"] == "manual":
            props["manual_note"] = model.manual_note

        features.append({
            "type": "Feature",
            "geometry": {"type": "Point", "coordinates": [auth["lon"], auth["lat"]]},
            "properties": props,
        })

    return {"type": "FeatureCollection", "features": features}


# ---------------------------------------------------------------------------
# Forward Model endpoints
# ---------------------------------------------------------------------------

@router.get("/iids/{iid}/fm-status")
async def get_iid_fm_status(iid: int):
    """Diagnostics for the forward model pipeline on one IID.

    Shows rotation model state, observation counts, last FM pass result,
    and airport hypothesis state — all in one call for debugging.
    """
    if _state is None:
        return {"iid": iid, "available": False, "reason": "radar module not initialised"}

    model = _state.get_rotation_model(iid)
    if model is None:
        return {"iid": iid, "available": False, "reason": "IID not seen"}

    # Rotation model info
    status = {
        "iid": iid,
        "available": True,
        "rotation_model": {
            "period_s": model.period_s,
            "rpm": model.rpm,
            "status": model.status,
            "multi_radar_flag": model.multi_radar_flag,
        },
        "forward_model": {
            "has_position": model.fm_lat is not None,
            "fm_lat": model.fm_lat,
            "fm_lon": model.fm_lon,
            "fm_cep_m": model.fm_cep_m,
            "fm_source": model.fm_source,
            "n_observations": model.fm_n_observations,
            "window_s": model.fm_window_s,
            "n_convergence_entries": len(model.fm_convergence_history),
            "n_airport_candidates": len(model.airport_hypothesis),
            "coincident_validation": getattr(model, "fm_coincident_validation", None),
            "last_run": getattr(model, "fm_last_run", None),
        },
    }

    # If hypothesis data exists, include the top candidate
    if model.airport_hypothesis:
        top = model.airport_hypothesis[0]
        status["forward_model"]["top_candidate"] = {
            "airport_icao": top.get("airport_icao"),
            "score": top.get("score"),
            "residual_sigma_ms": top.get("residual_sigma_ms"),
            "n_aircraft": top.get("n_aircraft"),
        }
        status["forward_model"]["directional_signal"] = top.get("directional_signal")

    return status


def _build_frame_accumulation_summary(iid: int, model) -> dict:
    """Summarise the per-frame position buffer for one IID."""
    try:
        if _state is not None:
            go_stats = _state.get_go_fm_pipeline_stats(iid)
            if go_stats is not None:
                centroid = None
                if model is not None and model.fm_lat is not None and model.fm_lon is not None:
                    centroid = {
                        "lat": model.fm_lat,
                        "lon": model.fm_lon,
                        "cep_km": (model.fm_cep_m or 0.0) / 1000.0,
                        "n_estimates": go_stats.get("centroid_inliers", 0),
                        "n_total": go_stats.get("accumulated_frame_positions", 0),
                        "n_stage0_survivors": go_stats.get("centroid_stage0_survivors", 0),
                        "n_inliers": go_stats.get("centroid_inliers", 0),
                        "rejection_counts": go_stats.get("centroid_rejection_counts", {}),
                        "source": "go_radar_core",
                    }
                error_m = None
                if centroid and model.manual_lat is not None and model.manual_lon is not None:
                    error_m = _haversine_m(
                        centroid["lat"], centroid["lon"],
                        model.manual_lat, model.manual_lon,
                    )
                return {
                    "n_estimates": go_stats.get("accumulated_frame_positions", 0),
                    "centroid": centroid,
                    "error_vs_manual_m": round(error_m) if error_m is not None else None,
                    "source": "go_radar_core",
                }
        fm = _get_fm()
        estimates = fm.get_frame_positions(iid)
        centroid = fm.compute_weighted_centroid(iid) if estimates else None

        # Error vs manual reference
        error_m = None
        if centroid and model.manual_lat is not None and model.manual_lon is not None:
            error_m = _haversine_m(
                centroid["lat"], centroid["lon"],
                model.manual_lat, model.manual_lon,
            )

        return {
            "n_estimates": len(estimates),
            "centroid": centroid,
            "error_vs_manual_m": round(error_m) if error_m is not None else None,
        }
    except Exception:
        return {"n_estimates": 0, "centroid": None, "error_vs_manual_m": None}


_FM_DIAG_CACHE_TTL_S = 3.0
_fm_diag_cache: dict[int, tuple[float, dict]] = {}


async def get_iid_fm_diagnostics(iid: int):
    """Show the data funnel: how many burst centroids become usable SweepFrames.

    This answers: 'why is run_full_pipeline returning None?'

    Result is cached per-IID for a few seconds because the underlying work
    (build_sweep_frames + get_sweep_history) is expensive and the frontend
    polls this endpoint repeatedly.
    """
    t0 = time.perf_counter()
    cached = _fm_diag_cache.get(iid)
    if cached is not None and (t0 - cached[0]) < _FM_DIAG_CACHE_TTL_S:
        _record_api_timing("iid_fm_diagnostics", t0)
        return cached[1]
    try:
        if _state is None:
            return {"iid": iid, "available": False, "reason": "radar module not initialised"}

        model = _state.get_rotation_model(iid)
        if model is None:
            return {"iid": iid, "available": False, "reason": "IID not seen"}

        # Build sweep frames to diagnose the data funnel
        sweep_frames = _state.build_sweep_frames(iid)
        n_good = sum(1 for f in sweep_frames if f.quality == "good")
        n_marginal = sum(1 for f in sweep_frames if f.quality == "marginal")
        n_observations = sum(1 + len(f.observations) for f in sweep_frames)
        n_unique = len(set(
            [f.ref_icao for f in sweep_frames] +
            [obs.icao for f in sweep_frames for obs in f.observations]
        )) if sweep_frames else 0

        # Sweep history info
        sweeps = _state.get_sweep_history(iid, n=_state._SWEEP_HISTORY_MAX)
        n_sweeps = len(sweeps)
        sweep_aircraft_counts = [s.get("n_aircraft", 0) for s in sweeps]
        max_aircraft = max(sweep_aircraft_counts) if sweep_aircraft_counts else 0

        payload = {
            "iid": iid,
            "available": True,
            "rotation_model": {
                "period_s": model.period_s,
                "rpm": model.rpm,
                "status": model.status,
                "multi_radar_flag": model.multi_radar_flag,
            },
            "data_funnel": {
                "sweeps_in_history": n_sweeps,
                "max_aircraft_per_sweep": max_aircraft,
                "sweep_frames_built": len(sweep_frames),
                "good_frames": n_good,
                "marginal_frames": n_marginal,
                "total_observations": n_observations,
                "unique_aircraft": n_unique,
                "bottleneck": (
                    "rotation model not established" if model.period_s is None else
                    "no sweeps in history" if n_sweeps == 0 else
                    f"only {max_aircraft} aircraft per sweep — need 3+" if max_aircraft < 3 else
                    f"0 valid frames built from {n_sweeps} sweeps" if len(sweep_frames) == 0 else
                    f"only {n_marginal} marginal frames — need good frames with 4+ aircraft" if n_good == 0 else
                    None
                ),
            },
            "forward_model": {
                "has_position": model.fm_lat is not None,
                "fm_lat": model.fm_lat,
                "fm_lon": model.fm_lon,
                "fm_cep_m": model.fm_cep_m,
                "fm_source": model.fm_source,
                "n_observations": model.fm_n_observations,
                "n_convergence_entries": len(model.fm_convergence_history),
                "n_airport_candidates": len(model.airport_hypothesis),
                "coincident_validation": getattr(model, "fm_coincident_validation", None),
                "last_run": getattr(model, "fm_last_run", None),
                "top_candidate": (
                    {
                        "airport_icao": model.airport_hypothesis[0].get("airport_icao"),
                        "airport_name": model.airport_hypothesis[0].get("airport_name") or model.airport_hypothesis[0].get("name"),
                        "score": model.airport_hypothesis[0].get("score"),
                        "residual_sigma_deg": model.airport_hypothesis[0].get("residual_sigma_deg"),
                        "residual_sigma_ms": model.airport_hypothesis[0].get("residual_sigma_ms"),
                        "n_aircraft": model.airport_hypothesis[0].get("n_aircraft"),
                        "directional_signal": model.airport_hypothesis[0].get("directional_signal"),
                    }
                    if model.airport_hypothesis
                    else None
                ),
            },
            "frame_accumulation": _build_frame_accumulation_summary(iid, model),
        }
        _fm_diag_cache[iid] = (time.perf_counter(), payload)
        return payload
    finally:
        _record_api_timing("iid_fm_diagnostics", t0)


@router.post("/iids/{iid}/fm-run")
async def run_iid_fm(iid: int):
    """Manually trigger a forward model pass for one IID.

    Use this for debugging: runs the full airport hypothesis + 2D optimisation
    pipeline immediately instead of waiting for the 10-minute background cycle.
    Any manual reference aircraft override is consumed (cleared) after this run.
    """
    if _state is None:
        return {"iid": iid, "success": False, "reason": "radar module not initialised"}

    model = _state.get_rotation_model(iid)
    if model is None:
        return {"iid": iid, "success": False, "reason": "IID not seen"}

    fm = _get_fm()
    try:
        import asyncio
        t_run = time.perf_counter()
        result = await asyncio.to_thread(fm.run_full_pipeline, iid, _state)
        elapsed_ms = (time.perf_counter() - t_run) * 1000
        _state.record_forward_model_attempt(iid, result, elapsed_ms)
        # Consume the manual reference override regardless of success/failure
        _state.set_reference_aircraft_override(iid, None)
        if result is None or "error" in result:
            return {
                "iid": iid,
                "success": False,
                "reason": result.get("error", "unknown failure") if result else "unknown failure",
                "stage": result.get("stage") if result else None,
                "detail": {k: v for k, v in (result or {}).items() if k not in ("error", "stage")},
                "rotation_period_s": model.period_s,
                "rotation_status": model.status,
                "multi_radar_flag": model.multi_radar_flag,
            }
        return {
            "iid": iid,
            "success": True,
            "result": result,
        }
    except Exception as e:
        # Consume the manual reference override even on exception
        _state.set_reference_aircraft_override(iid, None)
        try:
            _state.record_forward_model_attempt(
                iid,
                {"error": str(e), "stage": "exception"},
                0.0,
            )
        except Exception:
            pass
        log.exception("FM manual run failed for IID %d", iid)
        return {"iid": iid, "success": False, "error": str(e)}


@router.post("/iids/{iid}/coincident-run")
async def run_iid_coincident(iid: int):
    """Manually trigger a coincident-illumination solve for one IID.

    Requires an FM solution to be present as a seed.  Without it the beam-line
    intersections can cluster around a coherent but incorrect position.
    """
    if _state is None:
        return {"iid": iid, "success": False, "reason": "radar module not initialised"}

    model = _state.get_rotation_model(iid)
    if model is None:
        return {"iid": iid, "success": False, "reason": "IID not seen"}

    if model.fm_lat is None or model.fm_lon is None:
        return {
            "iid": iid,
            "success": False,
            "reason": "No FM solution — run FM first to seed the coincident solver.",
        }

    from .localiser import RadarLocaliser
    from .models import CalibrationPair

    def _load_and_solve():
        from db import stats_db
        rows = stats_db.load_calibration_pairs(iid)
        pairs = [
            CalibrationPair(
                iid=row["iid"],
                ts=row["ts"],
                icao_a=row["icao_a"],
                icao_b=row["icao_b"],
                lat_a=row["lat_a"],
                lon_a=row["lon_a"],
                lat_b=row["lat_b"],
                lon_b=row["lon_b"],
                tdoa_us=row["tdoa_us"],
                receiver_lat=row["receiver_lat"],
                receiver_lon=row["receiver_lon"],
            )
            for row in rows
        ]
        return RadarLocaliser().solve_coincident(pairs, model.fm_lat, model.fm_lon)

    try:
        import asyncio
        lat, lon, cep_m, n_pairs = await asyncio.to_thread(_load_and_solve)
        _state.update_coincident_location(iid=iid, lat=lat, lon=lon, cep_m=cep_m, n_pairs=n_pairs)
        try:
            updated = _state.get_rotation_model(iid)
            if updated is not None:
                from db import stats_db
                await asyncio.to_thread(stats_db.upsert_radar_iid, updated)
        except Exception:
            log.exception("CI manual run: failed to persist IID %d", iid)
        return {
            "iid": iid,
            "success": True,
            "result": {"lat": lat, "lon": lon, "cep_m": cep_m, "n_pairs": n_pairs},
        }
    except ValueError as exc:
        return {"iid": iid, "success": False, "reason": str(exc)}
    except Exception:
        log.exception("CI manual run failed for IID %d", iid)
        return {"iid": iid, "success": False, "reason": "unexpected solver error"}


@router.get("/iids/{iid}/airport-hypothesis")
async def get_iid_airport_hypothesis(iid: int):
    """Ranked airport candidates for a given IID based on forward model scoring."""
    if _state is None:
        return {"iid": iid, "status": "NOT_AVAILABLE", "reason": "radar module not initialised"}

    model = _state.get_rotation_model(iid)
    if model is None:
        return {"iid": iid, "status": "NOT_AVAILABLE", "reason": "IID not seen"}

    # Return cached hypothesis results from the model (runtime-only)
    if model.airport_hypothesis:
        return {
            "iid": iid,
            "period_s": model.period_s,
            "status": "AVAILABLE",
            "candidates": model.airport_hypothesis,
        }

    # Provide diagnostic context so users can debug why scoring hasn't happened
    return {
        "iid": iid,
        "period_s": model.period_s,
        "status": "NOT_SCORED_YET",
        "reason": "forward model pass not yet completed for this IID",
        "diagnostics": {
            "multi_radar_flag": model.multi_radar_flag,
            "rotation_status": model.status,
            "hint": "FM pass runs every 10 minutes. Check /api/radar/iids/{iid}/fm-status for details.",
        },
        "candidates": [],
    }


@router.get("/iids/{iid}/fm-convergence")
async def get_iid_fm_convergence(iid: int):
    """Position convergence history for the forward model.

    Always-on path returns the last 20 entries (most recent fixes).
    Full history requires RADAR_DIAGNOSTICS=1.
    """
    import config as _config
    if _state is None:
        return {"iid": iid, "history": []}

    model = _state.get_rotation_model(iid)
    if model is None:
        return {"iid": iid, "history": []}

    history = model.fm_convergence_history
    if not _config.RADAR_DIAGNOSTICS:
        history = history[-20:] if len(history) > 20 else history

    return {"iid": iid, "history": history}


@router.post("/iids/{iid}/fm-reset")
async def reset_iid_fm(iid: int):
    """Clear forward-model state for one IID (position, hypothesis, convergence).

    The reset is performed inside the RadarState lock to avoid racing with
    the background loop's update_forward_model_location() writes.
    """
    if _state is None:
        return {"iid": iid, "reset": False, "reason": "radar module not initialised"}

    did_reset = _state.reset_forward_model(iid)
    if not did_reset:
        return {"iid": iid, "reset": False, "reason": "IID not seen"}

    _state.clear_go_frame_positions(iid)
    _get_fm().clear_frame_positions(iid)

    # Flush immediately so the reset survives a server restart.
    # Without this, the old FM fields would be restored from DB on next boot.
    try:
        from db import stats_db
        model = _state.get_rotation_model(iid)
        if model is not None:
            await asyncio.to_thread(stats_db.upsert_radar_iid, model)
    except Exception:
        log.exception("FM reset: failed to flush IID %d to DB", iid)
        # Reset was done in memory — return success anyway

    return {"iid": iid, "reset": True}


@router.get("/iids/{iid}/frame-positions/filter-analysis")
async def analyze_frame_position_filter(iid: int):
    """Run the four-stage frame filter and classify each frame as inlier or outlier.

    Returns the sweep_start_us values of frames rejected by the filter so the
    caller can highlight or delete them.
    """
    import config as _cfg
    fm = _get_fm()
    estimates = fm.get_frame_positions(iid)
    if not estimates:
        return {
            "iid": iid, "n_total": 0, "n_stage0_survivors": 0,
            "n_inliers": 0, "n_outliers": 0,
            "outlier_sweep_start_us": [], "rejection_counts": {},
        }
    receiver_lat = getattr(_cfg, "RECEIVER_LAT", None)
    receiver_lon = getattr(_cfg, "RECEIVER_LON", None)
    if receiver_lat is None or receiver_lon is None:
        from fastapi import HTTPException
        raise HTTPException(status_code=400, detail="RECEIVER_LAT/LON not configured")
    from .frame_filter import filter_frame_estimates
    result = filter_frame_estimates(estimates, receiver_lat, receiver_lon)
    all_sus = {e.sweep_start_us for e in estimates}
    outlier_sus = sorted(all_sus - result.inlier_sweep_start_us)
    return {
        "iid": iid,
        "n_total": result.n_total,
        "n_stage0_survivors": result.n_stage0_survivors,
        "n_inliers": result.n_inliers,
        "n_outliers": len(outlier_sus),
        "outlier_sweep_start_us": outlier_sus,
        "rejection_counts": result.rejection_counts,
    }


class _BulkDeleteBody(BaseModel):
    sweep_start_us: list[float]


@router.post("/iids/{iid}/frame-positions/bulk-delete")
async def bulk_delete_frame_positions(iid: int, body: _BulkDeleteBody):
    """Delete multiple per-frame position estimates and rerun FM pipeline."""
    fm = _get_fm()
    deleted = fm.remove_frame_positions_bulk(iid, body.sweep_start_us)
    if deleted > 0 and _state is not None:
        result = await asyncio.to_thread(fm.run_full_pipeline, iid, _state)
        if result is not None:
            _state.record_forward_model_attempt(iid, result, 0)
    return {"iid": iid, "deleted": deleted}


@router.delete("/iids/{iid}/frame-positions/{frame_index}")
async def delete_frame_position(iid: int, frame_index: int):
    """Remove a single per-frame position estimate and immediately recompute the centroid."""
    import asyncio
    fm = _get_fm()
    removed = fm.remove_frame_position(iid, frame_index)
    if removed and _state is not None:
        result = await asyncio.to_thread(fm.run_full_pipeline, iid, _state)
        if result is not None:
            _state.record_forward_model_attempt(iid, result, 0)
    return {"iid": iid, "frame_index": frame_index, "removed": removed}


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
        go_fm_pipeline = _state.get_go_fm_pipeline_stats(iid)
        fm_pipeline = go_fm_pipeline
        if fm_pipeline is None:
            fm_pipeline = _get_fm().get_frame_pipeline_stats(iid)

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
        verified_site = model is not None and has_verified_go_site(model)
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
            if frame_ready_seen or (go_fm_pipeline or {}).get("frames_reaching_solver"):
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
                    "candidates": [
                        {key: item.get(key) for key in ("source", "authority_eligible", "updated_at")}
                        for item in control["available_solutions"]
                    ],
                    "go_solver_attempts": (go_fm_pipeline or {}).get("frames_reaching_solver"),
                    "go_last_rejection_reason": (go_fm_pipeline or {}).get("last_rejection_reason"),
                    "go_rejection_counts": (go_fm_pipeline or {}).get("accumulation_rejection_reasons"),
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
            "frame_position_pipeline": {
                "go_frames_received_by_python": int(python_frames_received or 0),
                "go_frames_injected_into_python": int(python_debug.get("go_frames_injected_count", 0)),
                "frames_reaching_solver": int(fm_pipeline.get("frames_reaching_solver", 0)),
                "frames_solved_for_position": int(fm_pipeline.get("solver_success", 0)),
                "candidate_frame_positions": int(fm_pipeline.get("candidate_positions", 0)),
                "solver_no_candidate": int(fm_pipeline.get("solver_no_candidate", 0)),
                "accumulation_rejected": int(fm_pipeline.get("accumulation_rejected", 0)),
                "accumulation_rejection_reasons": fm_pipeline.get("accumulation_rejection_reasons", {}),
                "accumulation_accepted": int(fm_pipeline.get("accumulation_accepted", 0)),
                "accumulation_acceptance_tiers": fm_pipeline.get("accumulation_acceptance_tiers", {}),
                "accumulation_written": int(fm_pipeline.get("accumulation_written", 0)),
                "storage_errors": int(fm_pipeline.get("storage_errors", 0)),
                "accumulated_frame_positions": int(fm_pipeline.get("accumulated_frame_positions", 0)),
                "centroid_available": bool(fm_pipeline.get("centroid_available", False)),
                "last_rejection_reason": fm_pipeline.get("last_rejection_reason"),
                "last_admission_tier": fm_pipeline.get("last_admission_tier"),
            },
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


@router.get("/iids/{iid}/df11-flash")
def get_df11_flash(iid: int, since: int = Query(0)):
    """Return DF11 flash events for this IID since the given sequence number.

    Poll at ~100ms for real-time sweep diagram dot flashing.
    Returns {events: [{seq, icao, ts_us}], seq: <latest_seq>}.
    """
    import config as _config
    if not _config.RADAR_DIAGNOSTICS:
        return {"events": [], "seq": since, "diagnostics_disabled": True}
    if _state is None:
        return {"events": [], "seq": 0}
    events = [
        {"seq": seq, "icao": icao, "ts_us": ts_us}
        for seq, ev_iid, icao, ts_us in list(_state._flash_events)
        if ev_iid == iid and seq > since
    ]
    return {"events": events, "seq": events[-1]["seq"] if events else since}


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
                # Localiser best-estimate (manual > coincident illumination > FM)
                "localiser": _authoritative_position(model),
                # Operator-set labels (slow-changing, needed for IID table)
                "manual_note": model.manual_note,
                "unresolvable_reason": model.unresolvable_reason,
                # Sync health — None when no sync state yet
                "sync": None,
            }
            entry["localiser"]["verified"] = has_verified_go_site(model)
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
                model.fm_lat, model.fm_lon, has_verified_go_site(model),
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
