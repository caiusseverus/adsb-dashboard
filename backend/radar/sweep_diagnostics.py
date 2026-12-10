from __future__ import annotations

import math as _math
import time
from collections import Counter
from typing import TYPE_CHECKING, Any

from .geo import _bearing_deg_simple, _haversine_nm_simple
from .motion_comp import _estimate_aircraft_bearing_rate
from .radar_position import get_authoritative_radar_position
from .sync_prediction import _compute_motion_comp_dt_us, _compute_propagation_delay_us, predict_sync_observation
from .sync_models import AlignedBurstSyncObs, LiveSyncState

try:
    from config import RADAR_SYNC_MOTION_COMP_PHASE_ENABLED, RADAR_SYNC_PROP_DELAY_ENABLED
except Exception:  # pragma: no cover
    RADAR_SYNC_MOTION_COMP_PHASE_ENABLED = True
    RADAR_SYNC_PROP_DELAY_ENABLED = True

_DF11_VERIFY_MEDIUM_SAMPLE_COUNT = 30
_DF11_VERIFY_HIGH_SAMPLE_COUNT = 100
_DF11_VERIFY_TIE_EPSILON_SCORE = 1.0

if TYPE_CHECKING:
    pass


def summarise_live_sync_observation_buffer(obs_snapshot: list["AlignedBurstSyncObs"], max_entries: int) -> dict:
    count = len(obs_snapshot)
    if count <= 0:
        return {
            "count": 0,
            "max_entries": max_entries,
            "cap_hit": False,
            "oldest_burst_centroid_us": None,
            "newest_burst_centroid_us": None,
            "retained_duration_s": 0.0,
        }
    oldest_us = float(getattr(obs_snapshot[0], "burst_centroid_us", 0.0))
    newest_us = float(getattr(obs_snapshot[-1], "burst_centroid_us", oldest_us))
    retained_duration_s = max(0.0, (newest_us - oldest_us) / 1_000_000.0)
    return {
        "count": count,
        "max_entries": max_entries,
        "cap_hit": bool(max_entries and count >= max_entries),
        "oldest_burst_centroid_us": oldest_us,
        "newest_burst_centroid_us": newest_us,
        "retained_duration_s": retained_duration_s,
    }


def build_live_sync_retention_diagnostics(
    state: Any,
    iid: int,
    aligned_snapshot: list["AlignedBurstSyncObs"],
    timeline_snapshot: list["AlignedBurstSyncObs"],
) -> dict:
    return {
        "iid": iid,
        "retention_target_s": state._LIVE_SYNC_OBS_RETENTION_S,
        "aligned": summarise_live_sync_observation_buffer(aligned_snapshot, state._MULTI_SYNC_OBS_MAX),
        "timeline": summarise_live_sync_observation_buffer(timeline_snapshot, state._BURST_SYNC_TIMELINE_OBS_MAX),
    }


def build_display_retention_diagnostic(
    state: Any,
    sync: "LiveSyncState | None",
    observations: list[dict],
    df11_residual_observations: list[dict],
    window_s: float,
) -> dict:
    now_ts = time.time()
    all_ts = []
    for entry in observations or []:
        ts = entry.get("wall_ts")
        if ts is not None:
            all_ts.append(float(ts))
    for entry in df11_residual_observations or []:
        ts = entry.get("wall_ts") or entry.get("estimated_wall_ts")
        if ts is not None:
            all_ts.append(float(ts))
    plotted_count = len(all_ts)
    oldest_age = (now_ts - min(all_ts)) if all_ts else None
    newest_age = (now_ts - max(all_ts)) if all_ts else None
    fit_window_s = state._fit_window_s_for_period(getattr(sync, "period_s", None) if sync is not None else None)
    return {
        "axis_window_s": float(window_s),
        "fit_window_s": float(fit_window_s),
        "display_window_s": float(window_s),
        "plotted_point_count": plotted_count,
        "oldest_point_age_s": oldest_age,
        "newest_point_age_s": newest_age,
        "backend_payload_point_count": plotted_count,
        "backend_payload_oldest_age_s": oldest_age,
        "frontend_buffer_window_s": float(window_s),
        "points_source": "backend_history" if plotted_count > 0 else "empty",
        "evidence_buffer_size": len(getattr(state, "_go_evidence_events", []) or []),
        "evidence_buffer_max": int(getattr(state, "_GO_EVIDENCE_EVENTS_MAX", 0) or 0),
    }


def build_compact_burst_sync_timeline_entries(
    state: Any,
    sync: "LiveSyncState",
    obs_snapshot: list["AlignedBurstSyncObs"],
    window_s: float,
) -> list[dict]:
    transition_window_s = 30.0
    anchor_age_s = None
    if getattr(sync, "phase_anchor_since_ts", None) is not None:
        try:
            anchor_age_s = max(0.0, time.time() - float(sync.phase_anchor_since_ts))
        except (TypeError, ValueError):
            anchor_age_s = None
    reference_age_s = None
    compact_debug = dict(getattr(state, "_compact_sync_debug_by_iid", {}).get(getattr(sync, "iid", 0)) or {})
    if compact_debug.get("last_reference_change_ts") is not None:
        try:
            reference_age_s = max(0.0, time.time() - float(compact_debug.get("last_reference_change_ts")))
        except (TypeError, ValueError):
            reference_age_s = None
    anchor_transition_recent = bool(anchor_age_s is not None and anchor_age_s <= transition_window_s)
    reference_transition_recent = bool(reference_age_s is not None and reference_age_s <= transition_window_s)
    now_ts = time.time()
    cutoff_ts = now_ts - window_s
    entries: list[dict] = []
    for obs in obs_snapshot:
        if obs.ts < cutoff_ts:
            continue
        prediction = predict_sync_observation(
            sync,
            obs.burst_centroid_us,
            range_nm=getattr(obs, "range_nm", None),
            bearing_rate_deg_s=getattr(obs, "bearing_rate_deg_s", None),
            motion_comp_dt_us=getattr(obs, "motion_comp_dt_us", None),
            motion_comp_block_reason=getattr(obs, "motion_comp_block_reason", None),
        )
        residual_deg = (
            (obs.bearing_deg - prediction.predicted_bearing_deg + 540.0) % 360.0 - 180.0
            if obs.bearing_deg is not None else None
        )
        classification = state._classify_sync_residual(abs(residual_deg)) if residual_deg is not None else "rejected"
        weight = state._score_sync_burst_observation(obs)
        sync_update_eligible = bool(getattr(obs, "sync_update_eligible", True))
        residual_abs_deg = abs(residual_deg) if residual_deg is not None else None
        near_wrap_residual = bool(residual_abs_deg is not None and residual_abs_deg >= 150.0)
        residual_gate_failed = bool(
            residual_abs_deg is not None
            and residual_abs_deg > 35.0
            and not near_wrap_residual
        )
        stale_position = bool(getattr(obs, "pos_age_s", 0.0) > 8.0)
        missing_geometry = bool(residual_deg is None)
        zero_weight = bool(weight <= 0)
        classification_rejected = bool(classification == "rejected")
        transition_basis_reasons: list[str] = []
        if anchor_transition_recent:
            transition_basis_reasons.append("anchor_changed")
        if reference_transition_recent:
            transition_basis_reasons.append("reference_changed")
        transition_quarantine_reason = (
            "multiple" if len(transition_basis_reasons) > 1
            else (transition_basis_reasons[0] if transition_basis_reasons else "none")
        )
        transition_quarantine_active = bool(
            (anchor_transition_recent or reference_transition_recent)
            and bool(transition_basis_reasons)
            and (near_wrap_residual or residual_gate_failed)
        )
        fit_eligible = (
            sync_update_eligible
            and classification != "rejected"
            and weight > 0
            and residual_deg is not None
            and not transition_quarantine_active
        )
        fit_reject_reason = None
        if not fit_eligible:
            if not sync_update_eligible:
                fit_reject_reason = "not_sync_update_eligible"
            elif transition_quarantine_active:
                fit_reject_reason = "transition_quarantined"
            elif near_wrap_residual:
                fit_reject_reason = "near_wrap_residual"
            elif residual_gate_failed:
                fit_reject_reason = "residual_gate"
            elif stale_position:
                fit_reject_reason = "stale_position"
            elif missing_geometry:
                fit_reject_reason = "missing_geometry"
            elif zero_weight:
                fit_reject_reason = "zero_weight"
            elif classification_rejected:
                fit_reject_reason = "classification_rejected"
            else:
                fit_reject_reason = "compact_go_sync_unknown"
        entries.append({
            "beam_center_us": obs.burst_centroid_us,
            "wall_ts": obs.ts,
            "icao": obs.icao,
            "bearing_deg": obs.bearing_deg,
            "predicted_deg": prediction.predicted_bearing_deg,
            "predicted_raw_deg": prediction.predicted_bearing_raw_deg,
            "predicted_after_prop_deg": prediction.predicted_bearing_deg,
            "pred_without_motion_deg": prediction.predicted_bearing_deg,
            "pred_with_motion_deg": prediction.predicted_bearing_deg,
            "predicted_corrected_deg": prediction.predicted_bearing_deg,
            "residual_deg": residual_deg,
            "residual_raw_deg": residual_deg,
            "residual_after_prop_deg": residual_deg,
            "residual_without_motion_deg": residual_deg,
            "residual_with_motion_deg": residual_deg,
            "residual_after_waveform_deg": residual_deg,
            "residual_corrected_deg": residual_deg,
            "motion_comp_improvement_deg": 0.0,
            "residual_for_period_fit_deg": residual_deg if fit_eligible else None,
            "implied_phase_offset_deg": None,
            "anchor_relative_phase_error_deg": None,
            "phase_anchor_contributor": False,
            "phase_anchor_reject_reason": None,
            "phase_in_rot_deg": prediction.phase_in_rot_deg,
            "raw_arrival_us": getattr(obs, "raw_arrival_us", obs.burst_centroid_us),
            "prop_corrected_beast_us": prediction.prop_corrected_beast_us,
            "effective_arrival_us": prediction.effective_arrival_us,
            "motion_corrected_beast_us": prediction.motion_corrected_beast_us,
            "prop_delay_us": prediction.propagation_correction_us,
            "bearing_rate_deg_s": prediction.bearing_rate_deg_s,
            "motion_comp_dt_us": prediction.motion_comp_dt_us,
            "motion_comp_enabled": prediction.motion_comp_enabled,
            "motion_comp_applied": prediction.motion_comp_applied,
            "motion_comp_block_reason": prediction.motion_comp_block_reason,
            "prediction_path": prediction.predictor_version,
            "weight": weight,
            "classification": classification,
            "fit_eligible": fit_eligible,
            "fit_reject_reason": fit_reject_reason,
            "fit_reject_reason_source": "compact_recomputed",
            "dominant_family": sync_update_eligible,
            "residual_abs_deg": residual_abs_deg,
            "near_wrap_residual": near_wrap_residual,
            "residual_gate_failed": residual_gate_failed,
            "stale_position": stale_position,
            "missing_geometry": missing_geometry,
            "zero_weight": zero_weight,
            "classification_rejected": classification_rejected,
            "transition_quarantine_active": transition_quarantine_active,
            "transition_quarantine_reason": transition_quarantine_reason,
            "transition_quarantine_window_s": transition_window_s,
            "transition_quarantine_basis_mismatch_reason": transition_quarantine_reason,
            "transition_quarantine_anchor_age_s": anchor_age_s,
            "transition_quarantine_reference_age_s": reference_age_s,
            "transition_quarantine_event_residual_abs_deg": None,
            "transition_quarantine_current_residual_abs_deg": residual_abs_deg,
            "n_replies": obs.n_replies,
            "signal_dbfs": obs.signal_dbfs,
            "pos_age_s": obs.pos_age_s,
            "range_nm": obs.range_nm,
            "sync_update_eligible": sync_update_eligible,
            "burst_center_method": getattr(obs, "burst_center_method", "centroid"),
            "burst_center_simple_us": getattr(obs, "burst_center_simple_us", None),
            "burst_center_weighted_us": getattr(obs, "burst_center_weighted_us", None),
            "burst_center_delta_us": getattr(obs, "burst_center_delta_us", None),
        })
    entries.sort(key=lambda e: e["beam_center_us"])
    return entries


def build_compact_residual_observations_from_entries(entries: list[dict], source: str, on_time_threshold_deg: float) -> list[dict]:
    results: list[dict] = []
    for entry in entries:
        if entry.get("residual_deg") is None:
            continue
        residual_deg = float(entry["residual_deg"])
        abs_res = abs(residual_deg)
        if abs_res <= on_time_threshold_deg:
            timing_class = "on_time"
        elif residual_deg > 0:
            timing_class = "early"
        else:
            timing_class = "late"
        results.append({
            "icao": entry.get("icao"),
            "arrival_beast_us": entry.get("raw_arrival_us", entry.get("beam_center_us")),
            "effective_beast_us": entry.get("effective_arrival_us"),
            "true_bearing_deg": round(float(entry.get("bearing_deg") or 0.0), 4),
            "predicted_deg": round(float(entry.get("predicted_deg") or 0.0), 4),
            "residual_deg": round(residual_deg, 4),
            "timing_class": timing_class,
            "range_nm": round(float(entry.get("range_nm") or 0.0), 2),
            "pos_age_s": entry.get("pos_age_s"),
            "signal_dbfs": entry.get("signal_dbfs"),
            "fit_eligible": False,
            "fit_reject_reason": "compact_go_alignment",
            "residual_source": source,
        })
    return results


def build_compact_sync_debug_payload(state: Any, iid: int, sync: "LiveSyncState", burst_timeline: dict, limit: int) -> dict:
    observations = list(burst_timeline.get("observations") or [])
    if limit > 0:
        observations = observations[-limit:]
    motion_summary = burst_timeline.get("motion_comp_summary") or {}
    retention_diagnostics = burst_timeline.get("retention_diagnostics")
    fit_eligible_count = sum(1 for row in observations if row.get("fit_eligible"))
    sync_update_eligible_count = sum(1 for row in observations if row.get("sync_update_eligible"))
    alignment_status = burst_timeline.get("alignment_status")
    return {
        "iid": iid,
        "available": True,
        "observations": observations,
        "summary": {
            "iid": iid,
            "sync_source": getattr(sync, "source", None),
            "diagnostics_mode": "compact_go_sync",
            "rich_diagnostics_available": False,
            "compact_reason": "rich_python_multi_aircraft_diagnostics_unavailable_for_go_sync_source",
            "wall_clock_used_operationally": False,
            "observation_count": len(observations),
            "fit_eligible_count": fit_eligible_count,
            "sync_update_eligible_count": sync_update_eligible_count,
            "motion_comp_applied_count": int(motion_summary.get("applied_count") or 0),
            "retention_diagnostics": retention_diagnostics,
            "alignment_status": alignment_status,
        },
        "retention_diagnostics": retention_diagnostics,
        "alignment_status": alignment_status,
        "observation_model_diagnostics": {
            "mode": "compact_go_sync",
            "reason": "rich_python_multi_aircraft_diagnostics_unavailable_for_sync_source",
        },
    }


def build_sync_mode_diagnostics(state: Any, iid: int, sync: "LiveSyncState | None", alignment_status: dict | None) -> dict:
    with state._lock:
        compact_debug = dict(state._compact_sync_debug_by_iid.get(iid) or {})
        go_sync = dict(state._go_sync_states_by_iid.get(iid) or {})
        go_admission = dict(state._go_multi_sync_admission_by_iid.get(iid) or {})
    sync_source = getattr(sync, "source", None) if sync is not None else None
    refined_active = bool(sync_source == "multi_aircraft_burst")
    active_mode = "refined_multi_aircraft" if refined_active else "compact_bootstrap"
    active_label = "Python live sync" if refined_active else "Compact sync"
    if refined_active:
        no_anchor_reason = getattr(sync, "phase_anchor_no_candidate_reason", None)
        if not getattr(sync, "phase_anchor_icao", None) and not no_anchor_reason:
            no_anchor_reason = "no_anchor_selected"
    else:
        no_anchor_reason = ((alignment_status or {}).get("reason")) or "awaiting_refined_multi_sync"
    return {
        "active_source": sync_source,
        "active_mode": active_mode,
        "active_label": active_label,
        "compact": {
            "active": not refined_active,
            "reference_icao": compact_debug.get("current_reference_icao"),
            "last_reference_icao": compact_debug.get("last_reference_icao"),
            "reference_changed_recently": bool(compact_debug.get("reference_changed_recently")),
            "reference_change_count": int(compact_debug.get("reference_change_count") or 0),
            "last_reference_change_ts": compact_debug.get("last_reference_change_ts"),
            "phase_epoch_us": compact_debug.get("current_phase_epoch_us"),
            "last_phase_epoch_us": compact_debug.get("last_phase_epoch_us"),
            "phase_epoch_changed_recently": bool(compact_debug.get("phase_epoch_changed_recently")),
            "sync_reset_count": int(compact_debug.get("sync_reset_count") or 0),
            "last_sync_reset_ts": compact_debug.get("last_sync_reset_ts"),
            "last_sync_reset_reason": compact_debug.get("last_sync_reset_reason"),
            "holdover": compact_debug.get("holdover"),
            "last_holdover_transition": compact_debug.get("last_holdover_transition"),
            "last_holdover_transition_ts": compact_debug.get("last_holdover_transition_ts"),
            "period_source": go_sync.get("period_source"),
            "base_period_s": go_sync.get("base_period_s"),
            "period_delta_s": go_sync.get("period_delta_s"),
            "effective_period_s": go_sync.get("effective_period_s") or go_sync.get("period_s"),
            "period_agrees_with_df": go_sync.get("period_agrees_with_df"),
            "period_reject_reason": go_sync.get("period_reject_reason"),
            "transition_quarantine_count": int(compact_debug.get("transition_quarantine_count") or 0),
            "transition_quarantine_fit_excluded_count": int(compact_debug.get("transition_quarantine_fit_excluded_count") or 0),
            "transition_quarantine_hard_reject_suppressed_count": int(compact_debug.get("transition_quarantine_hard_reject_suppressed_count") or 0),
            "transition_quarantine_last_ts": compact_debug.get("transition_quarantine_last_ts"),
            "transition_quarantine_last_reason": compact_debug.get("transition_quarantine_last_reason"),
        },
        "python_sync": {
            "present": refined_active,
            "active": refined_active,
            "usable": bool(sync is not None and refined_active and getattr(sync, "usable", False)),
            "period_s": getattr(sync, "period_s", None) if refined_active else None,
            "anchor_icao": getattr(sync, "phase_anchor_icao", None) if refined_active else None,
            "anchor_candidate_count": int(getattr(sync, "phase_anchor_candidate_count", 0) or 0) if refined_active else 0,
            "fit_total_observations": int(getattr(sync, "fit_total_observations", 0) or 0) if refined_active else 0,
            "fit_eligible_observations": int(getattr(sync, "fit_eligible_observations", 0) or 0) if refined_active else 0,
            "phase_status": getattr(sync, "phase_status", None) if refined_active else None,
            "no_anchor_reason": no_anchor_reason,
        },
        "go_admission": go_admission or None,
    }


def apply_selected_anchor_relative_offsets(circular_delta_deg, rows: list[dict], anchor_icao: str | None) -> float | None:
    if not anchor_icao:
        return None
    latest_anchor: dict | None = None
    latest_ts = float("-inf")
    for row in rows:
        if row.get("icao") != anchor_icao:
            continue
        implied = row.get("implied_phase_offset_deg")
        try:
            implied_value = float(implied)
        except (TypeError, ValueError):
            continue
        if not _math.isfinite(implied_value):
            continue
        ts_candidates = (
            row.get("beam_center_us"),
            row.get("raw_arrival_us"),
            row.get("effective_beast_us"),
            row.get("wall_ts"),
        )
        ts = next((float(value) for value in ts_candidates if value is not None and _math.isfinite(float(value))), 0.0)
        if latest_anchor is None or ts >= latest_ts:
            latest_anchor = row
            latest_ts = ts
    if latest_anchor is None:
        return None
    anchor_offset = float(latest_anchor["implied_phase_offset_deg"])
    for row in rows:
        implied = row.get("implied_phase_offset_deg")
        try:
            implied_value = float(implied)
        except (TypeError, ValueError):
            row["anchor_relative_phase_error_deg"] = None
            continue
        if not _math.isfinite(implied_value):
            row["anchor_relative_phase_error_deg"] = None
            continue
        row["anchor_relative_phase_error_deg"] = circular_delta_deg(implied_value, anchor_offset)
    latest_anchor["anchor_relative_phase_error_deg"] = 0.0
    return anchor_offset


def receiver_range_nm(state: Any, lat: float, lon: float) -> float | None:
    """Range from the receiver, or None when its position is not configured."""
    if state._receiver_lat is None or state._receiver_lon is None:
        return None
    return _haversine_nm_simple(state._receiver_lat, state._receiver_lon, lat, lon)


def build_df11_residual_observations(
    state: Any,
    sync: "LiveSyncState",
    iid_events: list[tuple[float, int, str, float | None]],
    latest_arrival_us: float | None,
    on_time_threshold_deg: float,
) -> list[dict]:
    if sync is None or not sync.usable:
        return []
    radar_pos = get_authoritative_radar_position(state._models.get(sync.iid))
    if radar_pos["lat"] is None or radar_pos["lon"] is None:
        return []
    results: list[dict] = []
    for arrival_us, _iid, icao, signal_dbfs in iid_events:
        wall_ts = state._estimate_wall_time_from_arrival_us(arrival_us, latest_arrival_us)
        if wall_ts is None:
            continue
        pos = state._adsb_tracker.get_position_at(icao, wall_ts)
        if pos is None or pos.get("lat") is None or pos.get("lon") is None:
            continue
        truth_lat = pos["lat"]
        truth_lon = pos["lon"]
        bearing_deg = _bearing_deg_simple(radar_pos["lat"], radar_pos["lon"], truth_lat, truth_lon)
        range_nm = receiver_range_nm(state, truth_lat, truth_lon)
        prediction = predict_sync_observation(
            sync,
            arrival_us,
            range_nm=range_nm,
            bearing_rate_deg_s=None,
            motion_comp_dt_us=None,
            motion_comp_block_reason="individual_df11_arrival",
        )
        residual_deg = (bearing_deg - prediction.predicted_bearing_deg + 540.0) % 360.0 - 180.0
        abs_res = abs(residual_deg)
        if abs_res <= on_time_threshold_deg:
            timing_class = "on_time"
        elif residual_deg > 0:
            timing_class = "early"
        else:
            timing_class = "late"
        results.append({
            "icao": icao,
            "arrival_beast_us": arrival_us,
            "effective_beast_us": prediction.effective_arrival_us,
            "true_bearing_deg": round(bearing_deg, 4),
            "predicted_deg": round(prediction.predicted_bearing_deg, 4),
            "residual_deg": round(residual_deg, 4),
            "timing_class": timing_class,
            "range_nm": round(range_nm, 2) if range_nm is not None else None,
            "pos_age_s": pos.get("position_age_seconds"),
            "signal_dbfs": signal_dbfs,
            "fit_eligible": False,
            "fit_reject_reason": "individual_df11_arrival",
            "residual_source": "df11",
        })
    return results


def _finite_residuals(rows: list[dict]) -> list[float]:
    residuals: list[float] = []
    for row in rows or []:
        value = row.get("residual_deg")
        try:
            residual = float(value)
        except (TypeError, ValueError):
            continue
        if _math.isfinite(residual):
            residuals.append(residual)
    return residuals


def _quantile_abs(values: list[float], q: float) -> float | None:
    clean = sorted(abs(v) for v in values if _math.isfinite(v))
    if not clean:
        return None
    if len(clean) == 1:
        return clean[0]
    pos = (len(clean) - 1) * q
    lo = int(_math.floor(pos))
    hi = int(_math.ceil(pos))
    if lo == hi:
        return clean[lo]
    frac = pos - lo
    return clean[lo] + (clean[hi] - clean[lo]) * frac


def _circular_mean_deg(values: list[float]) -> float | None:
    if not values:
        return None
    sin_sum = sum(_math.sin(_math.radians(v)) for v in values)
    cos_sum = sum(_math.cos(_math.radians(v)) for v in values)
    if abs(sin_sum) < 1e-12 and abs(cos_sum) < 1e-12:
        return None
    return (_math.degrees(_math.atan2(sin_sum, cos_sum)) + 360.0) % 360.0


def _circular_delta_deg(a: float, b: float) -> float:
    return (a - b + 540.0) % 360.0 - 180.0


def _residual_spread_deg(values: list[float]) -> float | None:
    mean = _circular_mean_deg(values)
    if mean is None or not values:
        return None
    return sum(abs(_circular_delta_deg(v, mean)) for v in values) / len(values)


def summarise_df11_alignment(rows: list[dict], on_time_threshold_deg: float) -> dict:
    residuals = _finite_residuals(rows)
    on_time = early = late = 0
    for residual in residuals:
        abs_res = abs(residual)
        if abs_res <= on_time_threshold_deg:
            on_time += 1
        elif residual > 0:
            early += 1
        else:
            late += 1
    spread = _residual_spread_deg(residuals)
    p50 = _quantile_abs(residuals, 0.50)
    p95 = _quantile_abs(residuals, 0.95)
    p99 = _quantile_abs(residuals, 0.99)
    # Lower is better. Weight tails and circular scatter so a low median cannot
    # hide a visibly wandering beam line.
    score_parts = [v for v in (p50, p95, spread) if v is not None]
    score = None
    if score_parts:
        score = (p50 or 0.0) + (p95 or 0.0) + (spread or 0.0)
    return {
        "sample_count": len(residuals),
        "on_time_count": on_time,
        "early_count": early,
        "late_count": late,
        "residual_abs_p50_deg": p50,
        "residual_abs_p95_deg": p95,
        "residual_abs_p99_deg": p99,
        "residual_spread_deg": spread,
        "circular_spread_deg": spread,
        "jitter_estimate_deg": p95,
        "alignment_score": score,
    }


def _df11_event_key(row: dict) -> tuple[object, object, object]:
    return (
        row.get("event_id"),
        row.get("icao"),
        row.get("arrival_beast_us") or row.get("raw_arrival_us") or row.get("beam_center_us"),
    )


def _same_event_rows(base_rows: list[dict], refined_rows: list[dict]) -> tuple[list[dict], list[dict]]:
    base_by_key = {
        _df11_event_key(row): row
        for row in base_rows or []
        if _df11_event_key(row)[1] is not None and _df11_event_key(row)[2] is not None
    }
    refined_by_key = {
        _df11_event_key(row): row
        for row in refined_rows or []
        if _df11_event_key(row)[1] is not None and _df11_event_key(row)[2] is not None
    }
    common = sorted(base_by_key.keys() & refined_by_key.keys(), key=lambda key: str(key))
    return [base_by_key[key] for key in common], [refined_by_key[key] for key in common]


def build_df11_shadow_verification_payload(
    *,
    base_rows: list[dict] | None,
    refined_rows: list[dict] | None,
    window_s: float,
    on_time_threshold_deg: float,
) -> dict:
    same_base_rows, same_refined_rows = _same_event_rows(base_rows or [], refined_rows or [])
    base = summarise_df11_alignment(same_base_rows, on_time_threshold_deg)
    refined = summarise_df11_alignment(same_refined_rows, on_time_threshold_deg)
    base_score = base.get("alignment_score")
    refined_score = refined.get("alignment_score")
    sample_count = int(base.get("sample_count") or 0)
    if not base_rows and not refined_rows:
        reason = "no_df11_projection_rows"
    elif not base_rows:
        reason = "base_projection_unavailable"
    elif not refined_rows:
        reason = "refined_projection_unavailable"
    elif sample_count <= 0:
        reason = "no_common_df11_samples"
    elif base_score is None or refined_score is None:
        reason = "insufficient_residual_metrics"
    else:
        reason = "ok"
    delta = None
    better = None
    if base_score is not None and refined_score is not None:
        delta = refined_score - base_score
        better = refined_score < base_score
    if sample_count >= _DF11_VERIFY_HIGH_SAMPLE_COUNT:
        confidence = "high"
    elif sample_count >= _DF11_VERIFY_MEDIUM_SAMPLE_COUNT:
        confidence = "medium"
    else:
        confidence = "low"
    if reason != "ok":
        state = "unavailable" if reason in {"no_df11_projection_rows", "base_projection_unavailable", "refined_projection_unavailable"} else "insufficient_data"
    elif sample_count < _DF11_VERIFY_MEDIUM_SAMPLE_COUNT:
        state = "insufficient_data"
    elif delta is None:
        state = "insufficient_data"
    elif abs(delta) <= _DF11_VERIFY_TIE_EPSILON_SCORE:
        state = "tied"
    elif delta < 0:
        state = "refined_better"
    else:
        state = "refined_worse"
    if state == "refined_worse":
        blocker = "df11_refined_worse_than_base"
    elif state in {"unavailable", "insufficient_data"}:
        blocker = "df11_insufficient_verification"
    else:
        blocker = "none"
    return {
        "df11_base_alignment_score": base_score,
        "df11_refined_alignment_score": refined_score,
        "df11_refined_better_than_base": better,
        "df11_refined_alignment_delta": delta,
        "df11_refined_on_time_count": refined.get("on_time_count"),
        "df11_base_on_time_count": base.get("on_time_count"),
        "df11_refined_residual_spread_deg": refined.get("residual_spread_deg"),
        "df11_base_residual_spread_deg": base.get("residual_spread_deg"),
        "df11_verification_window_s": float(window_s),
        "df11_verification_sample_count": sample_count,
        "df11_verification_reason": reason,
        "df11_verification_state": state,
        "df11_verification_confidence": confidence,
        "df11_verification_blocker_if_enforced": blocker,
        "df11_base_alignment": base,
        "df11_refined_alignment": refined,
    }


def go_burst_sync_timeline_snapshot(state: Any, iid: int, window_s: float) -> list["AlignedBurstSyncObs"]:
    evidence = state._go_evidence_event_snapshot(iid)
    if not evidence:
        return []
    with state._lock:
        model = state._models.get(iid)
        sync = state._live_sync_states.get(iid)
    radar_pos = get_authoritative_radar_position(model) if model is not None else {"lat": None, "lon": None}
    radar_lat = radar_pos.get("lat")
    radar_lon = radar_pos.get("lon")
    geometry_available = radar_lat is not None and radar_lon is not None
    cutoff_ts = time.time() - window_s
    period_s = sync.period_s if sync is not None and sync.period_s > 0 else 0.0
    observations: list[AlignedBurstSyncObs] = []
    for entry in sorted(evidence, key=lambda row: (float(row.get("wall_ts") or 0.0), float(row.get("arrival_us") or 0.0))):
        if str(entry.get("kind") or "burst_fired") != "burst_fired":
            continue
        wall_ts = float(entry.get("wall_ts") or 0.0)
        if wall_ts < cutoff_ts:
            continue
        truth_lat = entry.get("truth_lat")
        truth_lon = entry.get("truth_lon")
        if truth_lat is None or truth_lon is None:
            continue
        bearing_deg = (
            _bearing_deg_simple(radar_lat, radar_lon, float(truth_lat), float(truth_lon))
            if geometry_available else None
        )
        range_nm = (
            _haversine_nm_simple(radar_lat, radar_lon, float(truth_lat), float(truth_lon))
            if geometry_available else None
        )
        pos_age_s = float(entry.get("position_age_seconds") or 0.0)
        motion_estimate = (
            _estimate_aircraft_bearing_rate(
                icao=str(entry["icao"]),
                bearing_deg=bearing_deg,
                burst_centroid_us=float(entry["arrival_us"]),
                pos_age_s=pos_age_s,
                history=observations,
            )
            if bearing_deg is not None
            else {"bearing_rate_deg_s": None, "motion_comp_block_reason": "missing_geometry"}
        )
        bearing_rate_deg_s = motion_estimate.get("bearing_rate_deg_s")
        motion_comp_dt_us = _compute_motion_comp_dt_us(period_s, bearing_rate_deg_s) if period_s > 0 else None
        motion_block_reason = motion_estimate.get("motion_comp_block_reason")
        motion_applied = bool(RADAR_SYNC_MOTION_COMP_PHASE_ENABLED and motion_comp_dt_us is not None and motion_block_reason is None)
        if not RADAR_SYNC_MOTION_COMP_PHASE_ENABLED:
            motion_block_reason = "disabled"
        elif motion_comp_dt_us is None and motion_block_reason is None:
            motion_block_reason = "bearing_rate_unavailable"
        prop_delay_us = _compute_propagation_delay_us(range_nm) if range_nm is not None else 0.0
        prop_corrected_us = float(entry["arrival_us"]) - prop_delay_us if RADAR_SYNC_PROP_DELAY_ENABLED else float(entry["arrival_us"])
        effective_us = prop_corrected_us - motion_comp_dt_us if motion_applied else prop_corrected_us
        observations.append(AlignedBurstSyncObs(
            burst_centroid_us=float(entry["arrival_us"]),
            icao=str(entry["icao"]),
            bearing_deg=bearing_deg,
            n_replies=int(entry.get("n_replies") or 0),
            signal_dbfs=entry.get("signal_dbfs"),
            pos_age_s=pos_age_s,
            range_nm=range_nm,
            ts=wall_ts,
            sync_update_eligible=bool(entry.get("dominant_family", False)),
            raw_arrival_us=float(entry["arrival_us"]),
            prop_delay_aircraft_to_receiver_us=prop_delay_us,
            prop_delay_radar_to_aircraft_us=None,
            effective_arrival_us=effective_us,
            bearing_rate_deg_s=bearing_rate_deg_s,
            motion_comp_dt_us=motion_comp_dt_us,
            motion_corrected_beast_us=effective_us,
            motion_comp_applied=motion_applied,
            motion_comp_block_reason=motion_block_reason,
            burst_center_simple_us=entry.get("simple_centroid_us"),
            burst_center_weighted_us=entry.get("weighted_centroid_us"),
            burst_center_delta_us=entry.get("centroid_delta_us"),
            burst_center_method="amplitude_weighted" if entry.get("weighted_centroid_us") is not None else "centroid",
            burst_ts_first_reply_beast_us=entry.get("first_reply_us"),
            burst_ts_strongest_reply_beast_us=entry.get("strongest_reply_us"),
            burst_ts_simple_centroid_beast_us=entry.get("simple_centroid_us"),
            burst_ts_weighted_centroid_beast_us=entry.get("weighted_centroid_us"),
            burst_ts_mid_strong_window_beast_us=entry.get("mid_strong_window_us"),
            burst_ts_last_reply_beast_us=entry.get("last_reply_us"),
            burst_span_us=entry.get("span_us"),
            peak_amplitude=entry.get("peak_amplitude"),
            position_interpolated=False,
            position_extrapolated=False,
            position_source_age_s=pos_age_s,
            truth_position_ts_beast_us=float(entry["arrival_us"]) - pos_age_s * 1_000_000.0 if pos_age_s > 0 else float(entry["arrival_us"]),
        ))
    return observations


def go_sweep_frame_sync_timeline_snapshot(state: Any, iid: int, window_s: float) -> list["AlignedBurstSyncObs"]:
    with state._lock:
        go_frames = list(state._go_sweep_frames_by_iid.get(iid, ()))
        model = state._models.get(iid)
        latest_arrival_us = state._iid_latest_arrival_us.get(iid)
        sync = state._live_sync_states.get(iid)
    if not go_frames:
        return []
    radar_pos = get_authoritative_radar_position(model) if model is not None else {"lat": None, "lon": None}
    radar_lat = radar_pos.get("lat")
    radar_lon = radar_pos.get("lon")
    geometry_available = radar_lat is not None and radar_lon is not None
    cutoff_ts = time.time() - window_s
    observations: list[AlignedBurstSyncObs] = []
    period_s = sync.period_s if sync is not None and sync.period_s > 0 else 0.0
    for frame in go_frames:
        frame_rows = [(frame.ref_icao, frame.ref_arrival_us, frame.ref_lat, frame.ref_lon, 1, getattr(frame, "ref_pos_age_s", 0.0))]
        frame_rows.extend((obs.icao, obs.arrival_us, obs.lat, obs.lon, getattr(obs, "n_replies", 1), getattr(obs, "position_age_seconds", 0.0)) for obs in frame.observations)
        for icao, arrival_us, lat, lon, n_replies, pos_age_s in frame_rows:
            wall_ts = state._estimate_wall_time_from_arrival_us(float(arrival_us), latest_arrival_us)
            if wall_ts is None or wall_ts < cutoff_ts:
                continue
            bearing_deg = (
                _bearing_deg_simple(radar_lat, radar_lon, float(lat), float(lon))
                if geometry_available else None
            )
            range_nm = (
                _haversine_nm_simple(radar_lat, radar_lon, float(lat), float(lon))
                if geometry_available else None
            )
            motion_estimate = (
                _estimate_aircraft_bearing_rate(
                    icao=str(icao),
                    bearing_deg=bearing_deg,
                    burst_centroid_us=float(arrival_us),
                    pos_age_s=float(pos_age_s or 0.0),
                    history=observations,
                )
                if bearing_deg is not None
                else {"bearing_rate_deg_s": None, "motion_comp_block_reason": "missing_geometry"}
            )
            bearing_rate_deg_s = motion_estimate.get("bearing_rate_deg_s")
            motion_comp_dt_us = _compute_motion_comp_dt_us(period_s, bearing_rate_deg_s) if period_s > 0 else None
            motion_block_reason = motion_estimate.get("motion_comp_block_reason")
            motion_applied = bool(RADAR_SYNC_MOTION_COMP_PHASE_ENABLED and motion_comp_dt_us is not None and motion_block_reason is None)
            if not RADAR_SYNC_MOTION_COMP_PHASE_ENABLED:
                motion_block_reason = "disabled"
            elif motion_comp_dt_us is None and motion_block_reason is None:
                motion_block_reason = "bearing_rate_unavailable"
            prop_delay_us = _compute_propagation_delay_us(range_nm) if range_nm is not None else 0.0
            prop_corrected_us = float(arrival_us) - prop_delay_us if RADAR_SYNC_PROP_DELAY_ENABLED else float(arrival_us)
            effective_us = prop_corrected_us - motion_comp_dt_us if motion_applied else prop_corrected_us
            observations.append(AlignedBurstSyncObs(
                burst_centroid_us=float(arrival_us),
                icao=str(icao),
                bearing_deg=bearing_deg,
                n_replies=int(n_replies or 1),
                signal_dbfs=None,
                pos_age_s=float(pos_age_s or 0.0),
                range_nm=range_nm,
                ts=wall_ts,
                sync_update_eligible=True,
                raw_arrival_us=float(arrival_us),
                prop_delay_aircraft_to_receiver_us=prop_delay_us,
                prop_delay_radar_to_aircraft_us=None,
                effective_arrival_us=effective_us,
                bearing_rate_deg_s=bearing_rate_deg_s,
                motion_comp_dt_us=motion_comp_dt_us,
                motion_corrected_beast_us=effective_us,
                motion_comp_applied=motion_applied,
                motion_comp_block_reason=motion_block_reason,
                burst_center_method="go_sweep_frame",
                position_interpolated=False,
                position_extrapolated=False,
                position_source_age_s=float(pos_age_s or 0.0),
                truth_position_ts_beast_us=float(arrival_us) - float(pos_age_s or 0.0) * 1_000_000.0 if float(pos_age_s or 0.0) > 0 else float(arrival_us),
            ))
    observations.sort(key=lambda obs: (obs.ts, obs.burst_centroid_us, obs.icao))
    return observations


def evaluate_frame_reference_trial(frames, period_s, site, receiver):
    """Measure consensus support on completed sweeps without changing membership."""
    period_us = period_s * 1_000_000
    switches = original_outliers = consensus_outliers = comparable_bursts = 0
    original_usable = consensus_usable = frame_count = 0
    tail_tracks = Counter()
    for frame in frames:
        if frame.quality != "good" or frame.ref_interpolated:
            continue
        observations = [(frame.ref_icao, frame.ref_lat, frame.ref_lon, frame.ref_arrival_us)]
        observations.extend(
            (obs.icao, obs.lat, obs.lon, obs.arrival_us)
            for obs in frame.observations if not obs.interpolated
        )
        phase = {}
        for icao, lat, lon, arrival in observations:
            if not icao or not all(v is not None and _math.isfinite(v) for v in (lat, lon, arrival)):
                continue
            if icao in phase:
                continue
            range_nm = None if None in receiver else _haversine_nm_simple(*receiver, lat, lon)
            delay = _compute_propagation_delay_us(range_nm)
            phase[icao] = arrival - delay - period_us * _bearing_deg_simple(*site, lat, lon) / 360
        reference = frame.ref_icao
        if reference not in phase or len(phase) < 4:
            continue
        frame_count += 1
        errors = {
            anchor: {
                icao: abs((value - anchor_phase + period_us / 2) % period_us - period_us / 2)
                for icao, value in phase.items()
            }
            for anchor, anchor_phase in phase.items()
        }
        support = {anchor: sum(value <= 60_000 for value in residuals.values())
                   for anchor, residuals in errors.items()}
        best = max(support, key=support.get)
        chosen = best if support[best] >= support[reference] + 2 else reference
        switches += chosen != reference
        original_usable += support[reference] >= 4
        consensus_usable += support[chosen] >= 4
        for icao in phase.keys() - {reference, chosen}:
            comparable_bursts += 1
            original_outliers += errors[reference][icao] > 60_000
            if errors[chosen][icao] > 60_000:
                consensus_outliers += 1
                tail_tracks[icao] += 1
    return {
        "frames": frame_count, "switches": switches, "comparable_bursts": comparable_bursts,
        "original_usable": original_usable, "consensus_usable": consensus_usable,
        "original_outliers": original_outliers, "consensus_outliers": consensus_outliers,
        "tail_tracks": tail_tracks.most_common(5),
    }
