"""
radar/sweep.py — DF11 IID event accumulation and rotation model analysis.

Consumes raw Beast frames, extracts DF11 IID events, and runs periodic
burst/period analysis to build per-IID rotation models.

Ported from tools/radar_iid_probe.py with adaptations for continuous
in-process operation.
"""

from __future__ import annotations

import logging
import math as _math
import json
import statistics
import threading
import time
import traceback
from collections import defaultdict, deque
from pathlib import Path
from types import MappingProxyType
from typing import TYPE_CHECKING, Optional, Any

try:
    import decode_cffi as _decode_cffi
except Exception:
    _decode_cffi = None

from .models import (
    POSITION_CONFIG_EPOCH,
    RadarIID,
    RotationModel,
    CalibrationPair,
    BurstRecord,
)
from .aircraft_models import Stage3DetectionSnapshot, Stage3LiveDetection
from .angular import (
    _compute_sync_residual_deg,
    _circular_delta_deg,
    _circular_mad_deg,
    _circular_weighted_mean_deg,
    _clamp_float,
    _median_float,
    _residual_stats,
)
from .burst_detection import (
    BURST_GAP_US,
    _compute_burst_timestamp_candidates,
    detect_bursts,
    detect_bursts_with_signals,
    refine_burst_center,
)
from .geo import _bearing_deg_simple, _haversine_nm_simple
from .go_diagnostics import (
    GoSweepFrame as _DiagGoSweepFrame,
    go_evidence_event_snapshot as _go_evidence_event_snapshot_helper,
    go_frame_position_signature as _go_frame_position_signature_helper,
    go_multi_sync_admission_snapshot as _go_multi_sync_admission_snapshot_helper,
    go_sweep_frame_signature as _go_sweep_frame_signature_helper,
    go_track_observation_snapshot as _go_track_observation_snapshot_helper,
    normalise_go_anchor_candidates as _normalise_go_anchor_candidates_helper,
    normalise_go_evidence_event as _normalise_go_evidence_event_helper,
    normalise_go_frame_position as _normalise_go_frame_position_helper,
    normalise_go_multi_sync_admission as _normalise_go_multi_sync_admission_helper,
    normalise_go_sweep_frame as _normalise_go_sweep_frame_helper,
    normalise_go_track_observation as _normalise_go_track_observation_helper,
    prune_go_evidence_events_locked as _prune_go_evidence_events_locked_helper,
    set_go_frame_positions_locked as _set_go_frame_positions_locked_helper,
)
from .motion_comp import _estimate_aircraft_bearing_rate
from .radar_position import get_authoritative_radar_position
from .rotation_analysis import _analyse_burst_records, _analyse_iid_events
from .simple_sync import (
    _fit_per_aircraft_slope,
    _fit_weighted_slope,
    _is_finite_number,
    fit_window_s_for_period as _fit_window_s_for_period_helper,
    update_simple_live_sync_state,
)
from .sync_models import AlignedBurstSyncObs, IcaoSyncQuality, LiveSyncState
from .sync_readiness import build_stage10_readiness
from .sync_population_monitor import compute_population_residual_summary
from .sweep_diagnostics import (
    apply_selected_anchor_relative_offsets as _apply_selected_anchor_relative_offsets_helper,
    build_compact_burst_sync_timeline_entries as _build_compact_burst_sync_timeline_entries_helper,
    build_compact_residual_observations_from_entries as _build_compact_residual_observations_from_entries_helper,
    build_compact_sync_debug_payload as _build_compact_sync_debug_payload_helper,
    build_df11_residual_observations as _build_df11_residual_observations_helper,
    build_df11_shadow_verification_payload as _build_df11_shadow_verification_payload_helper,
    build_display_retention_diagnostic as _build_display_retention_diagnostic_helper,
    build_live_sync_retention_diagnostics as _build_live_sync_retention_diagnostics_helper,
    build_sync_mode_diagnostics as _build_sync_mode_diagnostics_helper,
    go_burst_sync_timeline_snapshot as _go_burst_sync_timeline_snapshot_helper,
    go_sweep_frame_sync_timeline_snapshot as _go_sweep_frame_sync_timeline_snapshot_helper,
    summarise_live_sync_observation_buffer as _summarise_live_sync_observation_buffer_helper,
)
from .sync_quality import (
    _icao_quality_anchor_warning,
    _icao_quality_memory_score,
    _icao_quality_reject_reason,
    _sync_quality_from_model,
    _update_icao_sync_quality_memory,
)
from .sync_prediction import (
    SyncPrediction,
    _compute_motion_comp_dt_us,
    _compute_propagation_delay_us,
    _predict_bearing_from_sync,
    predict_sync_observation,
)

try:
    from config import (
        RADAR_SYNC_PERIOD_REFINE_ENABLED,
        RADAR_SYNC_PROP_DELAY_ENABLED,
        RADAR_SYNC_MOTION_COMP_PHASE_ENABLED,
        RADAR_SYNC_MOTION_COMP_FIT_ENABLED,
        RADAR_DIAGNOSTICS,
    )
except Exception:  # pragma: no cover — config not importable in some test harnesses
    RADAR_SYNC_PERIOD_REFINE_ENABLED = True
    RADAR_SYNC_PROP_DELAY_ENABLED = True
    RADAR_SYNC_MOTION_COMP_PHASE_ENABLED = True
    RADAR_SYNC_MOTION_COMP_FIT_ENABLED = True
    RADAR_DIAGNOSTICS = False

if TYPE_CHECKING:
    from aircraft_state import AircraftState

log = logging.getLogger(__name__)
_CONSISTENCY_WARNING_THROTTLE_S = 60.0


class ProfilingLock:
    """threading.Lock wrapper that tracks current owner and hold duration."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._meta_lock = threading.Lock()
        self._owner_tid: int | None = None
        self._owner_name: str | None = None
        self._acquired_at_s: float | None = None
        self._owner_stack_tail: list[str] = []
        self._max_hold_ms: float = 0.0
        self._last_release_ts: float = 0.0
        self._last_owner_name: str | None = None

    def acquire(self, blocking: bool = True, timeout: float = -1) -> bool:
        ok = self._lock.acquire(blocking, timeout)
        if ok:
            now = time.time()
            current = threading.current_thread()
            with self._meta_lock:
                self._owner_tid = current.ident
                self._owner_name = current.name
                self._acquired_at_s = now
                self._owner_stack_tail = traceback.format_stack(limit=8)
        return ok

    def release(self) -> None:
        now = time.time()
        with self._meta_lock:
            start = self._acquired_at_s
            if start is not None:
                hold_ms = (now - start) * 1000.0
                self._max_hold_ms = max(self._max_hold_ms, hold_ms)
            self._last_release_ts = now
            self._last_owner_name = self._owner_name
            self._owner_tid = None
            self._owner_name = None
            self._acquired_at_s = None
            self._owner_stack_tail = []
        self._lock.release()

    def __enter__(self):
        self.acquire()
        return self

    def __exit__(self, exc_type, exc, tb):
        self.release()
        return False

    def snapshot(self) -> dict:
        now = time.time()
        with self._meta_lock:
            held_s = (now - self._acquired_at_s) if self._acquired_at_s is not None else 0.0
            return {
                "held": self._acquired_at_s is not None,
                "owner_thread": self._owner_name,
                "owner_tid": self._owner_tid,
                "held_s": round(held_s, 6),
                "max_hold_ms": round(self._max_hold_ms, 3),
                "last_release_ts": self._last_release_ts,
                "last_owner_thread": self._last_owner_name,
                "owner_stack_tail": self._owner_stack_tail[-5:],
            }
_consistency_warning_last_emitted: dict[tuple[int | str, str], float] = {}

# Warning reasons that are expected behaviour when RADAR_SYNC_GO_REFINER_OPERATIONAL
# is disabled (default) — Go operates as a diagnostic shadow.
_EXPECTED_SHADOW_WARNINGS = frozenset({
    "go_frame_sync_unavailable_authority_fallback_py_base_flag_disabled",
    "go_frame_sync_unavailable_authority_fallback_blocked",
})
_CANONICAL_PERIOD_INVARIANT_TOL_S = 1e-9
_canonical_period_invariant_mismatch_count = 0
_GO_BASE_AGREE_TOL_S = 0.15
_GO_EFFECTIVE_AGREE_TOL_S = 0.15
_PHASE_FRESH_MAX_AGE_S = 8.0
_SLOPE_TREND_NEAR_ZERO_THRESHOLD_DEG_S = 0.5
_SLOPE_TREND_NEAR_ZERO_MIN_S = 10.0
_SLOPE_TREND_REGRESSION_WINDOW_S = 30.0
_SLOPE_TREND_REGRESSION_R2_MIN = 0.5
_PERIOD_STABILITY_MIN_SAMPLES = 3
_GO_FIT_INLIER_RATIO_MIN = 0.65
_GO_FIT_INLIER_MIN_OBSERVATIONS = 3
_GO_OPERATIONAL_PROMOTION_CONSECUTIVE = 3
_GO_OPERATIONAL_SOFT_FAILURE_HOLD_S = 3.0
_GEOGRAPHIC_PHASE_OFFSET_CONVENTION = "bearing=sync_phase+offset"

_perf_lock = threading.Lock()
df11_event_timings: deque[float] = deque(maxlen=4000)
df11_builder_timings: deque[float] = deque(maxlen=4000)
df11_batch_phase_timings: deque[dict] = deque(maxlen=400)
rotation_update_timings: deque[dict] = deque(maxlen=240)

_FIRED_BURST_PHASE_KEYS = (
    "fired_burst_count",
    "reference_select_count",
    "reference_reuse_count",
    "reference_rescore_count",
    "position_lookup_count",
    "dominant_check_count",
    "phase_check_count",
    "frame_start_count",
    "observation_count",
    "frame_finalized_count",
    "fm_callback_count",
    "setup_ms",
    "centroid_ms",
    "finalize_ms",
    "reference_select_ms",
    "position_lookup_ms",
    "dominant_check_ms",
    "suppression_ms",
    "phase_check_ms",
    "frame_mutation_ms",
    "fm_callback_ms",
)


def record_df11_event_timing(total_s: float, builder_s: float) -> None:
    with _perf_lock:
        df11_event_timings.append(total_s)
        df11_builder_timings.append(builder_s)


def record_rotation_update_timing(sample: dict) -> None:
    with _perf_lock:
        rotation_update_timings.append(sample)


def record_df11_batch_phase_timing(sample: dict) -> None:
    with _perf_lock:
        df11_batch_phase_timings.append(sample)


def _new_fired_burst_phase_metrics() -> dict:
    return {key: 0.0 for key in _FIRED_BURST_PHASE_KEYS}


def _add_fired_burst_phase_metrics(target: dict, source: dict) -> None:
    for key in _FIRED_BURST_PHASE_KEYS:
        target[key] = target.get(key, 0.0) + source.get(key, 0.0)

# Beast 12 MHz counter — 12 ticks per microsecond
BEAST_TICKS_PER_US = 12
BEAST_TS_MODULUS = 1 << 48

# Minimum bursts for a reliable period estimate per ICAO
MIN_BURSTS = 4

# IID event max age for in-memory accumulation (seconds)
IID_EVENT_MAX_AGE_S = 60  # 60s raw bootstrap window; rotation analysis uses _burst_records
DF11_RESIDUAL_EVENT_MAX_AGE_S = 360  # retained source for 300s residual diagnostics
ROTATION_ANALYSIS_MAX_AGE_S = 120.0   # 2 min ≈ 24–40 rotations — sufficient for period detection
# BurstRecord retention: matches the rotation analysis window so _burst_records
# always covers the full window used by _analyse_burst_records.
BURST_RECORD_MAX_AGE_S = ROTATION_ANALYSIS_MAX_AGE_S
# Density-aware burst retention policy (bounded):
# retained_records ~= active_aircraft * target_sweeps_per_aircraft * headroom.
#
# The lower bound avoids sparse-history starvation at moderate load; the upper
# bound keeps RAM safe on Pi-class systems during extreme traffic bursts.
_BURST_RECORDS_TARGET_SWEEPS_PER_AIRCRAFT = 16.0
_BURST_RECORDS_HEADROOM = 1.4
_BURST_RECORDS_MIN_PER_IID = 800
_BURST_RECORDS_MAX_PER_IID = 8_000
# Active-aircraft estimate lookback for dynamic retention scaling.
_ACTIVE_AIRCRAFT_LOOKBACK_S = 180.0
# Density-aware analysis cap (bounded independently from storage cap).
_ROTATION_ANALYSIS_TARGET_SWEEPS_PER_AIRCRAFT = 20.0
_ROTATION_ANALYSIS_HEADROOM = 1.5
_ROTATION_ANALYSIS_MIN_EVENTS_PER_IID = 1_200
_ROTATION_ANALYSIS_MAX_EVENTS_PER_IID = 12_000
# Hard cap on the global _iid_events deque. Age-based pruning (IID_EVENT_MAX_AGE_S) is the
# primary bound; this maxlen prevents runaway growth during high-rate DF11 bursts between
# pruning cycles.
_IID_EVENTS_MAX = 50_000
STABLE_REANALYZE_INTERVAL_S = 300.0
_SYNC_DISPLAY_HISTORY_WINDOW_S = 300.0
_SYNC_DIAGNOSTIC_HISTORY_MAX = 1500

# Co-sweep window: two bursts within 70ms are considered one radar sweep
CO_SWEEP_WINDOW_US = 70_000
MAX_PAIR_TDOA_US = 5_000
PAIR_GENERATION_WINDOW_S = 120.0

# Position freshness gates for calibration pairs
POS_AGE_FRESH_S = 5.0       # use raw position directly
POS_AGE_INTERP_S = 15.0     # extrapolate with velocity if older than fresh but within this
POS_ADSB_DIRECT_S = 1.0
POS_VECTOR_EXTRAP_S = 3.0

# Minimum qualifying ICAOs for a reliable rotation model
MIN_QUALIFYING_ICAOS = 4
PERIOD_MATCH_TOLERANCE = 0.15
SUPPORT_CAP = 12
PRIMARY_CONFIDENCE_TARGET = 12
SECONDARY_CONFIDENCE_TARGET = 8
SECONDARY_DIRECT_COUNT_MIN = 3
SECONDARY_SUPPORT_RATIO_MIN = 0.6

# Max age for ADS-B position to be considered "current" (seconds)
_ADSB_POSITION_MAX_AGE_S = 30.0

# On-time window for DF11 residual classification on the burst-sync residual chart.
# Must match the BURST_SYNC_DF11_ON_TIME_THRESHOLD_DEG constant in RadarPage.jsx so
# the backend-computed timing_class agrees with the frontend colour mapping.
_DF11_RESIDUAL_ON_TIME_THRESHOLD_DEG = 6.0
_MIN_FRAME_START_SEPARATION_FRACTION = 0.5
_PHASE_FAMILY_HISTORY_MIN = 2
_PHASE_FAMILY_TOLERANCE_FRACTION = 0.15

_BURST_TIMESTAMP_METHODS = (
    ("first_reply", "burst_ts_first_reply_beast_us", "resid_first_reply_deg"),
    ("strongest_reply", "burst_ts_strongest_reply_beast_us", "resid_strongest_reply_deg"),
    ("simple_centroid", "burst_ts_simple_centroid_beast_us", "resid_simple_centroid_deg"),
    ("weighted_centroid", "burst_ts_weighted_centroid_beast_us", "resid_weighted_centroid_deg"),
    ("mid_strong_window", "burst_ts_mid_strong_window_beast_us", "resid_mid_strong_window_deg"),
    ("last_reply", "burst_ts_last_reply_beast_us", "resid_last_reply_deg"),
)


def _get_authoritative_radar_position(model: RadarIID) -> dict:
    return get_authoritative_radar_position(model)


def _source_path_from_period_authority(period_authority: str) -> str:
    if period_authority == "py_base":
        return "python_bootstrap"
    if period_authority == "py_refined":
        return "python_refined"
    if period_authority == "go_refined":
        return "go_runtime"
    if period_authority == "holdover":
        return "holdover"
    return "unavailable"


def _recorded_source_path(
    *,
    event_kind: str,
    sync_snapshot: dict,
    prefer_go_runtime: bool = False,
) -> str:
    if event_kind == "df11":
        return "recorded_df11_timing"
    if prefer_go_runtime:
        return "recorded_go_runtime"
    period_authority = str(sync_snapshot.get("period_authority") or "")
    if period_authority == "py_base":
        return "recorded_python_bootstrap"
    if period_authority == "py_refined":
        return "recorded_python_refined"
    if period_authority == "go_refined":
        return "recorded_go_runtime"
    return "recorded_burst_alignment"


def _build_go_diagnostic_fields(
    sync: "LiveSyncState",
    go_sync: dict | None = None,
) -> dict:
    go_payload = dict(go_sync or {})
    if not go_payload and str(getattr(sync, "source", "") or "") == "go_frame_sync":
        go_payload = {
            "base_period_s": getattr(sync, "period_base_s", None),
            "period_delta_s": (
                (float(getattr(sync, "period_s", 0.0) or 0.0) - float(getattr(sync, "period_base_s", 0.0) or 0.0))
                if _is_finite_number(getattr(sync, "period_s", None)) and _is_finite_number(getattr(sync, "period_base_s", None))
                else None
            ),
            "effective_period_s": getattr(sync, "period_s", None),
            "period_source": "go_runtime.effective_period_s",
            "fit_observation_count": getattr(sync, "fit_total_observations", None),
            "fit_span_s": getattr(sync, "fit_span_s", None),
            "fit_icao_count": getattr(sync, "fit_icao_count", None),
            "residual_slope_deg_per_s": getattr(sync, "residual_slope_deg_per_s", None),
            "holdover": getattr(sync, "holdover", None),
            "holdover_reason": getattr(sync, "holdover_reason", None),
            "last_updated": getattr(sync, "last_sync_update_ts", None),
            "fit_epoch_last_observation_age_s": getattr(sync, "fit_epoch_last_observation_age_s", None),
            "last_sync_driving_fit_observation_age_s": getattr(sync, "last_sync_driving_fit_observation_age_s", None),
            "anchor_last_validation_age_s": getattr(sync, "anchor_last_validation_age_s", None),
            "refined_state": getattr(sync, "refined_state", None),
            "refined_state_reason": getattr(sync, "refined_state_reason", None),
            "candidate_delta_s": getattr(sync, "candidate_delta_s", None),
            "candidate_effective_period_s": getattr(sync, "candidate_effective_period_s", None),
            "locked_delta_s": getattr(sync, "locked_delta_s", None),
            "locked_effective_period_s": getattr(sync, "locked_effective_period_s", None),
            "drift_delta_s": getattr(sync, "drift_delta_s", None),
            "operational_effective_period_s": getattr(sync, "operational_effective_period_s", None),
            "operational_period_source": getattr(sync, "operational_period_source", None),
            "candidate_delta_drives_operational_period": getattr(sync, "candidate_delta_drives_operational_period", None),
            "refined_lock_epoch_us": getattr(sync, "refined_lock_epoch_us", None),
            "refined_lock_age_s": getattr(sync, "refined_lock_age_s", None),
            "refined_lock_acquired": getattr(sync, "refined_lock_acquired", None),
            "refined_lock_lost": getattr(sync, "refined_lock_lost", None),
            "refined_lock_reason": getattr(sync, "refined_lock_reason", None),
            "refined_lock_lost_reason": getattr(sync, "refined_lock_lost_reason", None),
            "refined_lock_df11_score_delta": getattr(sync, "refined_lock_df11_score_delta", None),
            "refined_lock_df11_sample_count": getattr(sync, "refined_lock_df11_sample_count", None),
            "refined_lock_candidate_delta_s": getattr(sync, "refined_lock_candidate_delta_s", None),
            "refined_lock_locked_delta_s": getattr(sync, "refined_lock_locked_delta_s", None),
            "refined_lock_candidate_locked_delta_diff_s": getattr(sync, "refined_lock_candidate_locked_delta_diff_s", None),
            "refined_lock_demote_to_base": getattr(sync, "refined_lock_demote_to_base", None),
            "refined_degraded_reason": getattr(sync, "refined_degraded_reason", None),
            "go_df11_verification_state": getattr(sync, "go_df11_verification_state", None),
            "go_df11_verification_reason": getattr(sync, "go_df11_verification_reason", None),
            "go_df11_verification_confidence": getattr(sync, "go_df11_verification_confidence", None),
            "go_df11_verification_sample_count": getattr(sync, "go_df11_verification_sample_count", None),
            "go_df11_verification_window_s": getattr(sync, "go_df11_verification_window_s", None),
            "go_df11_verification_base_alignment_score": getattr(sync, "go_df11_verification_base_alignment_score", None),
            "go_df11_verification_candidate_alignment_score": getattr(sync, "go_df11_verification_candidate_alignment_score", None),
            "go_df11_verification_score_delta": getattr(sync, "go_df11_verification_score_delta", None),
            "go_df11_alignment_delta": getattr(sync, "go_df11_alignment_delta", None),
            "go_df11_base_on_time_count": getattr(sync, "go_df11_base_on_time_count", None),
            "go_df11_candidate_on_time_count": getattr(sync, "go_df11_candidate_on_time_count", None),
            "go_df11_base_residual_spread_deg": getattr(sync, "go_df11_base_residual_spread_deg", None),
            "go_df11_candidate_residual_spread_deg": getattr(sync, "go_df11_candidate_residual_spread_deg", None),
            "go_df11_verification_candidate_better_than_base": getattr(sync, "go_df11_verification_candidate_better_than_base", None),
        }
    base_period_s = go_payload.get("base_period_s")
    period_delta_s = go_payload.get("period_delta_s")
    effective_period_s = go_payload.get("effective_period_s")
    if effective_period_s is None and _is_finite_number(go_payload.get("period_s")):
        effective_period_s = go_payload.get("period_s")
    if (
        period_delta_s is None
        and _is_finite_number(base_period_s)
        and _is_finite_number(effective_period_s)
    ):
        period_delta_s = float(effective_period_s) - float(base_period_s)
    requested_delta_s = go_payload.get("requested_delta_s", go_payload.get("proposed_delta_s"))
    current_delta_s = go_payload.get("current_delta_s", period_delta_s)
    delta_to_base_s = go_payload.get("delta_to_base_s", current_delta_s)
    df_base_period_s = go_payload.get("df_base_period_s", base_period_s)
    period_disagreement_s = go_payload.get("period_disagreement_s")
    if period_disagreement_s is None and _is_finite_number(effective_period_s) and _is_finite_number(df_base_period_s):
        period_disagreement_s = float(effective_period_s) - float(df_base_period_s)

    def _ppm(value: float | None, base: float | None) -> float | None:
        if not _is_finite_number(value) or not _is_finite_number(base) or float(base) == 0.0:
            return None
        return float(value) / float(base) * 1_000_000.0

    requested_delta_ppm = go_payload.get("requested_delta_ppm")
    if requested_delta_ppm is None:
        requested_delta_ppm = _ppm(requested_delta_s, base_period_s)
    current_delta_ppm = go_payload.get("current_delta_ppm")
    if current_delta_ppm is None:
        current_delta_ppm = _ppm(current_delta_s, base_period_s)
    delta_to_base_ppm = go_payload.get("delta_to_base_ppm")
    if delta_to_base_ppm is None:
        delta_to_base_ppm = _ppm(delta_to_base_s, df_base_period_s)
    period_disagreement_ppm = go_payload.get("period_disagreement_ppm")
    if period_disagreement_ppm is None:
        period_disagreement_ppm = _ppm(period_disagreement_s, df_base_period_s)

    hard_bound_limit_s = go_payload.get("hard_bound_limit_s")
    if hard_bound_limit_s is None and _is_finite_number(base_period_s):
        hard_bound_limit_s = float(base_period_s) * 0.005
    hard_bound_limit_ppm = go_payload.get("hard_bound_limit_ppm")
    if hard_bound_limit_ppm is None:
        hard_bound_limit_ppm = 5000.0 if hard_bound_limit_s is not None else None

    ref_status = go_payload.get("period_refinement_status") or ""
    fit_insufficient = ref_status.startswith("insufficient_")
    # Post-epoch-reset: Go hasn't assigned a status yet but fit counters are zero.
    # Retained operational PeriodDeltaS is still valid; current fit epoch is empty.
    _fit_obs_count = int(go_payload.get("fit_observation_count") or 0)
    _fit_icao_count = int(go_payload.get("fit_icao_count") or 0)
    fit_epoch_empty = (not ref_status) and (_fit_obs_count == 0 or _fit_icao_count == 0)
    ref_status_raw = str(go_payload.get("refinement_status_raw") or ref_status or "")
    if go_payload.get("refinement_status_display") is not None:
        ref_status_display = str(go_payload.get("refinement_status_display") or "")
    elif ref_status_raw in {"held", "applied_slew_limited", "base_only", "stable"}:
        ref_status_display = "stable"
    elif ref_status_raw in {"insufficient_history", "insufficient_span", "insufficient_icaos"}:
        ref_status_display = "insufficient_history"
    elif ref_status_raw == "proposed_out_of_bounds_decay":
        ref_status_display = "out_of_bounds"
    elif ref_status_raw == "reset_invalid_effective_period":
        ref_status_display = "reset_rebase_pending"
    elif ref_status_raw:
        ref_status_display = ref_status_raw
    else:
        ref_status_display = (
            "holdover"
            if go_payload.get("holdover")
            else "insufficient_history" if fit_epoch_empty and _is_finite_number(effective_period_s)
            else "stable" if _is_finite_number(effective_period_s)
            else "unavailable"
        )
    ref_fit_status = str(go_payload.get("refinement_fit_status") or "")
    ref_lock_eligible = go_payload.get("refinement_lock_eligible")
    ref_lock_block_reason = go_payload.get("refinement_lock_block_reason")
    ref_gate_pass = go_payload.get("refinement_gate_pass")
    ref_gate_first_failed = go_payload.get("refinement_gate_first_failed")
    ref_reset_rebase_active = go_payload.get("refinement_reset_rebase_active")
    ref_out_of_bounds_active = go_payload.get("refinement_out_of_bounds_active")
    ref_slope_gate_pass = go_payload.get("refinement_slope_gate_pass")
    ref_candidate_stability_pass = go_payload.get("refinement_candidate_stability_pass")
    if fit_epoch_empty:
        fit_insufficient = True
    hard_bound_reason = go_payload.get("hard_bound_reason")
    if fit_insufficient:
        hard_bound_reason = (
            "unavailable_due_to_insufficient_fit"
            if not (go_payload.get("last_hard_bound"))
            else go_payload.get("hard_bound_reason")
        )
    transition_quarantine_count = go_payload.get(
        "transition_quarantine_count",
        getattr(sync, "transition_quarantine_count", 0),
    )
    transition_quarantine_fit_excluded_count = go_payload.get(
        "transition_quarantine_fit_excluded_count",
        getattr(sync, "transition_quarantine_fit_excluded_count", 0),
    )
    transition_quarantine_hard_reject_suppressed_count = go_payload.get(
        "transition_quarantine_hard_reject_suppressed_count",
        getattr(sync, "transition_quarantine_hard_reject_suppressed_count", 0),
    )
    transition_quarantine_last_reason = go_payload.get(
        "transition_quarantine_last_reason",
        getattr(sync, "transition_quarantine_last_reason", None),
    )
    transition_quarantine_window_s = go_payload.get(
        "transition_quarantine_window_s",
        getattr(sync, "transition_quarantine_window_s", None),
    )

    def _go_or_sync(go_key: str, sync_attr: str):
        value = go_payload.get(go_key)
        return value if value is not None else getattr(sync, sync_attr, None)

    return {
        "go_diagnostic_base_period_s": float(base_period_s) if _is_finite_number(base_period_s) else None,
        "go_diagnostic_period_delta_s": float(period_delta_s) if _is_finite_number(period_delta_s) else None,
        "go_diagnostic_effective_period_s": float(effective_period_s) if _is_finite_number(effective_period_s) else None,
        "go_diagnostic_period_source": go_payload.get("period_source") or None,
        "refined_state": go_payload.get("refined_state") or None,
        "refined_state_reason": go_payload.get("refined_state_reason") or None,
        "candidate_delta_s": go_payload.get("candidate_delta_s"),
        "candidate_effective_period_s": go_payload.get("candidate_effective_period_s"),
        "locked_delta_s": go_payload.get("locked_delta_s"),
        "locked_effective_period_s": go_payload.get("locked_effective_period_s"),
        "drift_delta_s": go_payload.get("drift_delta_s"),
        "operational_effective_period_s": go_payload.get("operational_effective_period_s"),
        "operational_period_source": go_payload.get("operational_period_source"),
        "candidate_delta_drives_operational_period": go_payload.get("candidate_delta_drives_operational_period"),
        "refined_lock_epoch_us": go_payload.get("refined_lock_epoch_us"),
        "refined_lock_age_s": go_payload.get("refined_lock_age_s"),
        "refined_lock_acquired": go_payload.get("refined_lock_acquired"),
        "refined_lock_lost": go_payload.get("refined_lock_lost"),
        "refined_lock_reason": go_payload.get("refined_lock_reason") or None,
        "refined_lock_lost_reason": go_payload.get("refined_lock_lost_reason") or None,
        "refined_lock_df11_score_delta": go_payload.get("refined_lock_df11_score_delta"),
        "refined_lock_df11_sample_count": go_payload.get("refined_lock_df11_sample_count"),
        "refined_lock_candidate_delta_s": go_payload.get("refined_lock_candidate_delta_s"),
        "refined_lock_locked_delta_s": go_payload.get("refined_lock_locked_delta_s"),
        "refined_lock_candidate_locked_delta_diff_s": go_payload.get("refined_lock_candidate_locked_delta_diff_s"),
        "refined_lock_demote_to_base": go_payload.get("refined_lock_demote_to_base"),
        "refined_degraded_reason": go_payload.get("refined_degraded_reason") or None,
        "candidate_internal_gate_pass": go_payload.get("candidate_internal_gate_pass"),
        "candidate_internal_gate_first_failed": go_payload.get("candidate_internal_gate_first_failed"),
        "candidate_lock_eligible": go_payload.get("candidate_lock_eligible"),
        "candidate_observing_reason": go_payload.get("candidate_observing_reason") or None,
        "candidate_verify_entry_reason": go_payload.get("candidate_verify_entry_reason") or None,
        "candidate_observing_age_s": go_payload.get("candidate_observing_age_s"),
        "candidate_verify_age_s": go_payload.get("candidate_verify_age_s"),
        "candidate_reset_rebase_invalidated": go_payload.get("candidate_reset_rebase_invalidated"),
        "candidate_strict_gate_pass": go_payload.get("candidate_strict_gate_pass"),
        "candidate_refinement_gate_pass": go_payload.get("candidate_refinement_gate_pass"),
        "candidate_df11_gate_pass": go_payload.get("candidate_df11_gate_pass"),
        "refinement_status_raw": ref_status_raw or None,
        "refinement_status_display": ref_status_display or None,
        "refinement_fit_status": ref_fit_status or None,
        "refinement_lock_eligible": ref_lock_eligible,
        "refinement_lock_block_reason": ref_lock_block_reason or None,
        "refinement_gate_pass": ref_gate_pass,
        "refinement_gate_first_failed": ref_gate_first_failed or None,
        "refinement_reset_rebase_active": ref_reset_rebase_active,
        "refinement_out_of_bounds_active": ref_out_of_bounds_active,
        "refinement_slope_gate_pass": ref_slope_gate_pass,
        "refinement_candidate_stability_pass": ref_candidate_stability_pass,
        "go_df11_verification_state": go_payload.get("go_df11_verification_state"),
        "go_df11_verification_reason": go_payload.get("go_df11_verification_reason"),
        "go_df11_verification_confidence": go_payload.get("go_df11_verification_confidence"),
        "go_df11_verification_sample_count": go_payload.get("go_df11_verification_sample_count"),
        "go_df11_verification_window_s": go_payload.get("go_df11_verification_window_s"),
        "go_df11_verification_base_alignment_score": go_payload.get("go_df11_verification_base_alignment_score"),
        "go_df11_verification_candidate_alignment_score": go_payload.get("go_df11_verification_candidate_alignment_score"),
        "go_df11_verification_score_delta": go_payload.get("go_df11_verification_score_delta"),
        "go_df11_alignment_delta": go_payload.get("go_df11_alignment_delta"),
        "go_df11_base_on_time_count": go_payload.get("go_df11_base_on_time_count"),
        "go_df11_candidate_on_time_count": go_payload.get("go_df11_candidate_on_time_count"),
        "go_df11_base_residual_spread_deg": go_payload.get("go_df11_base_residual_spread_deg"),
        "go_df11_candidate_residual_spread_deg": go_payload.get("go_df11_candidate_residual_spread_deg"),
        "go_df11_verification_candidate_better_than_base": go_payload.get("go_df11_verification_candidate_better_than_base"),
        "go_diagnostic_refinement_status": ref_status or (
            "holdover"
            if go_payload.get("holdover")
            else "insufficient_history" if fit_epoch_empty and _is_finite_number(effective_period_s)
            else "stable" if _is_finite_number(effective_period_s)
            else "unavailable"
        ),
        "go_diagnostic_fit_observation_count": go_payload.get("fit_observation_count"),
        "go_diagnostic_fit_span_s": go_payload.get("fit_span_s"),
        "go_diagnostic_fit_icao_count": go_payload.get("fit_icao_count"),
        "go_diagnostic_fit_inlier_ratio": go_payload.get("fit_inlier_ratio"),
        "go_diagnostic_fit_observations_per_icao_min": go_payload.get("fit_observations_per_icao_min"),
        "go_diagnostic_fit_observations_per_icao_median": go_payload.get("fit_observations_per_icao_median"),
        "go_diagnostic_fit_observations_per_icao_max": go_payload.get("fit_observations_per_icao_max"),
        "go_diagnostic_residual_slope_deg_per_s": go_payload.get("residual_slope_deg_per_s"),
        "go_diagnostic_slope_ema_deg_per_s": go_payload.get("slope_ema_deg_per_s"),
        "go_diagnostic_slope_std_deg_per_s": go_payload.get("slope_std_deg_per_s"),
        "go_diagnostic_retained_delta_s": float(period_delta_s) if _is_finite_number(period_delta_s) else None,
        "go_diagnostic_proposed_delta_s": (
            None if fit_insufficient else go_payload.get("proposed_delta_s")
        ),
        "go_diagnostic_applied_delta_s": (
            None if fit_insufficient else go_payload.get("applied_delta_s")
        ),
        "go_diagnostic_last_slew_limited": go_payload.get("last_slew_limited"),
        "go_diagnostic_last_hard_bound": (
            False if fit_insufficient else go_payload.get("last_hard_bound")
        ),
        "go_diagnostic_reject_reason": go_payload.get("period_reject_reason"),
        "go_diagnostic_holdover": go_payload.get("holdover"),
        "go_diagnostic_holdover_reason": go_payload.get("holdover_reason"),
        "go_holdover_active": go_payload.get("go_holdover_active"),
        "go_holdover_reason": go_payload.get("go_holdover_reason"),
        "go_holdover_entered_ts": go_payload.get("go_holdover_entered_ts"),
        "go_holdover_age_s": go_payload.get("go_holdover_age_s"),
        "go_diagnostic_last_updated": go_payload.get("last_updated"),
        "go_diagnostic_hard_bound_reason": hard_bound_reason,
        "go_diagnostic_hard_bound_limit_s": hard_bound_limit_s,
        "go_diagnostic_hard_bound_limit_ppm": hard_bound_limit_ppm,
        "go_diagnostic_requested_delta_s": requested_delta_s,
        "go_diagnostic_requested_delta_ppm": requested_delta_ppm,
        "go_diagnostic_current_delta_s": current_delta_s,
        "go_diagnostic_current_delta_ppm": current_delta_ppm,
        "go_diagnostic_delta_to_base_s": delta_to_base_s,
        "go_diagnostic_delta_to_base_ppm": delta_to_base_ppm,
        "go_diagnostic_df_base_period_s": df_base_period_s,
        "go_diagnostic_period_agrees_with_df": go_payload.get("period_agrees_with_df"),
        "go_diagnostic_period_disagreement_s": period_disagreement_s,
        "go_diagnostic_period_disagreement_ppm": period_disagreement_ppm,
        "go_diagnostic_fit_epoch_id": go_payload.get("fit_epoch_id"),
        "go_diagnostic_fit_epoch_started_ts": go_payload.get("fit_epoch_started_ts"),
        "go_diagnostic_fit_epoch_reset_reason": go_payload.get("fit_epoch_reset_reason"),
        "go_diagnostic_fit_epoch_observation_count": go_payload.get("fit_epoch_observation_count"),
        "go_diagnostic_fit_epoch_span_s": go_payload.get("fit_epoch_span_s"),
        "go_diagnostic_sync_reacquired_provisional": go_payload.get("sync_reacquired_provisional"),
        "go_diagnostic_consecutive_hard_residual_rejects": go_payload.get("consecutive_hard_residual_rejects"),
        "go_diagnostic_last_update_epoch_residual_deg": go_payload.get("last_update_epoch_residual_deg"),
        "go_diagnostic_last_update_epoch_predicted_deg": go_payload.get("last_update_epoch_predicted_deg"),
        "go_diagnostic_last_update_epoch_observed_deg": go_payload.get("last_update_epoch_observed_deg"),
        "go_diagnostic_last_update_epoch_outcome": go_payload.get("last_update_epoch_outcome"),
        "go_diagnostic_last_update_epoch_candidate_epoch_age_s": go_payload.get("last_update_epoch_candidate_epoch_age_s"),
        "go_diagnostic_phase_offset_candidate_raw_deg": go_payload.get("phase_offset_candidate_raw_deg"),
        "go_diagnostic_phase_offset_candidate_wrapped_deg": go_payload.get("phase_offset_candidate_wrapped_deg"),
        "go_diagnostic_phase_offset_blended_deg": go_payload.get("phase_offset_blended_deg"),
        "go_diagnostic_phase_offset_blend_delta_deg": go_payload.get("phase_offset_blend_delta_deg"),
        "go_diagnostic_phase_offset_delta_before_blend_deg": go_payload.get("phase_offset_delta_before_blend_deg"),
        "go_diagnostic_phase_offset_delta_after_blend_deg": go_payload.get("phase_offset_delta_after_blend_deg"),
        "go_diagnostic_phase_offset_previous_deg": go_payload.get("phase_offset_previous_deg"),
        "go_diagnostic_phase_offset_previous_fit_epoch_deg": go_payload.get("phase_offset_previous_fit_epoch_deg"),
        "go_diagnostic_sync_epoch_age_s": go_payload.get("sync_epoch_age_s"),
        "go_diagnostic_current_phase_epoch_us": go_payload.get("current_phase_epoch_us"),
        "go_diagnostic_candidate_epoch_us": go_payload.get("candidate_epoch_us"),
        "go_diagnostic_fit_dropped_on_epoch_reset": go_payload.get("fit_dropped_on_epoch_reset"),
        "go_diagnostic_fit_segment_count": go_payload.get("fit_segment_count"),
        "go_diagnostic_last_rejected_delta_s": go_payload.get("last_rejected_delta_s"),
        "go_diagnostic_last_rejected_delta_ppm": go_payload.get("last_rejected_delta_ppm"),
        "go_diagnostic_last_rejected_delta_reason": go_payload.get("last_rejected_delta_reason"),
        "go_diagnostic_last_rejected_delta_epoch_id": go_payload.get("last_rejected_delta_epoch_id"),
        "go_diagnostic_consecutive_hard_bound_rejects": go_payload.get("consecutive_hard_bound_rejects"),
        "go_diagnostic_reacquire_support_obs_count": go_payload.get("reacquire_support_obs_count"),
        "go_diagnostic_reacquire_support_icao_count": go_payload.get("reacquire_support_icao_count"),
        "go_reacquire_exit_decision": go_payload.get("go_reacquire_exit_decision"),
        "go_reacquire_exit_decision_reason": go_payload.get("go_reacquire_exit_decision_reason"),
        "go_reacquire_first_failed_gate": go_payload.get("go_reacquire_first_failed_gate"),
        "go_reacquire_hidden_gate_name": go_payload.get("go_reacquire_hidden_gate_name"),
        "go_reacquire_temporal_pending": go_payload.get("go_reacquire_temporal_pending"),
        "go_reacquire_valid_ref_icao": go_payload.get("go_reacquire_valid_ref_icao"),
        "go_reacquire_ref_position_present": go_payload.get("go_reacquire_ref_position_present"),
        "go_reacquire_ref_pos_age_s": go_payload.get("go_reacquire_ref_pos_age_s"),
        "go_reacquire_ref_pos_age_limit_s": go_payload.get("go_reacquire_ref_pos_age_limit_s"),
        "go_reacquire_ref_pos_fresh": go_payload.get("go_reacquire_ref_pos_fresh"),
        "go_reacquire_n_aircraft": go_payload.get("go_reacquire_n_aircraft"),
        "go_reacquire_min_aircraft": go_payload.get("go_reacquire_min_aircraft"),
        "go_reacquire_aircraft_count_ok": go_payload.get("go_reacquire_aircraft_count_ok"),
        "go_reacquire_support_obs_count": go_payload.get("go_reacquire_support_obs_count"),
        "go_reacquire_support_icao_count": go_payload.get("go_reacquire_support_icao_count"),
        "go_reacquire_fit_support_ok": go_payload.get("go_reacquire_fit_support_ok"),
        "go_reacquire_hard_reject_streak": go_payload.get("go_reacquire_hard_reject_streak"),
        "go_reacquire_min_hard_reject_streak": go_payload.get("go_reacquire_min_hard_reject_streak"),
        "go_reacquire_hard_reject_condition_ok": go_payload.get("go_reacquire_hard_reject_condition_ok"),
        "go_operational_ready_streak": _go_or_sync("go_operational_ready_streak", "go_operational_ready_streak"),
        "go_operational_promotion_threshold": _go_or_sync("go_operational_promotion_threshold", "go_operational_promotion_threshold"),
        "go_operational_hysteresis_decision": _go_or_sync("go_operational_hysteresis_decision", "go_operational_hysteresis_decision"),
        "go_operational_hysteresis_reason": go_payload.get("go_operational_hysteresis_reason"),
        "go_operational_hysteresis_blocking": go_payload.get("go_operational_hysteresis_blocking"),
        "go_operational_hysteresis_required_consecutive": go_payload.get("go_operational_hysteresis_required_consecutive"),
        "go_operational_hysteresis_current_consecutive": go_payload.get("go_operational_hysteresis_current_consecutive"),
        "go_operational_hysteresis_gate_ready": go_payload.get("go_operational_hysteresis_gate_ready"),
        "go_operational_hysteresis_gate_reason": go_payload.get("go_operational_hysteresis_gate_reason"),
        "go_diagnostic_phase_offset_discontinuity_old_deg": go_payload.get("phase_offset_discontinuity_old_deg"),
        "go_diagnostic_phase_offset_discontinuity_new_deg": go_payload.get("phase_offset_discontinuity_new_deg"),
        "go_diagnostic_phase_offset_discontinuity_delta_deg": go_payload.get("phase_offset_discontinuity_delta_deg"),
        "go_diagnostic_phase_offset_discontinuity_threshold_deg": go_payload.get("phase_offset_discontinuity_threshold_deg"),
        "go_diagnostic_phase_offset_discontinuity_fit_epoch_id": go_payload.get("phase_offset_discontinuity_fit_epoch_id"),
        "go_diagnostic_phase_offset_discontinuity_current_phase_epoch_us": go_payload.get("phase_offset_discontinuity_current_phase_epoch_us"),
        "go_diagnostic_phase_offset_discontinuity_candidate_epoch_us": go_payload.get("phase_offset_discontinuity_candidate_epoch_us"),
        "go_diagnostic_phase_offset_discontinuity_previous_ref_icao": go_payload.get("phase_offset_discontinuity_previous_ref_icao"),
        "go_diagnostic_phase_offset_discontinuity_current_ref_icao": go_payload.get("phase_offset_discontinuity_current_ref_icao"),
        "go_diagnostic_phase_offset_discontinuity_reference_changed": go_payload.get("phase_offset_discontinuity_reference_changed"),
        "go_diagnostic_phase_offset_discontinuity_basis_note": go_payload.get("phase_offset_discontinuity_basis_note"),
        "go_diagnostic_weak_fit_discontinuity_ignored_count": go_payload.get("weak_fit_discontinuity_ignored_count"),
        "go_diagnostic_last_weak_fit_discontinuity_delta_deg": go_payload.get("last_weak_fit_discontinuity_delta_deg"),
        "go_diagnostic_last_weak_fit_discontinuity_old_deg": go_payload.get("last_weak_fit_discontinuity_old_deg"),
        "go_diagnostic_last_weak_fit_discontinuity_new_deg": go_payload.get("last_weak_fit_discontinuity_new_deg"),
        "go_diagnostic_last_weak_fit_discontinuity_fit_obs": go_payload.get("last_weak_fit_discontinuity_fit_obs"),
        "go_diagnostic_last_weak_fit_discontinuity_fit_icaos": go_payload.get("last_weak_fit_discontinuity_fit_icaos"),
        "go_diagnostic_go_sync_unusable_reason": go_payload.get("go_sync_unusable_reason"),
        "go_diagnostic_go_sync_usable_quality_ok": go_payload.get("go_sync_usable_quality_ok"),
        "go_diagnostic_go_sync_usable_quality_value": go_payload.get("go_sync_usable_quality_value"),
        "go_diagnostic_go_sync_usable_holdover_ok": go_payload.get("go_sync_usable_holdover_ok"),
        "go_diagnostic_go_sync_usable_period_agrees": go_payload.get("go_sync_usable_period_agrees"),
        "go_diagnostic_go_sync_usable_period_reject_reason": go_payload.get("go_sync_usable_period_reject_reason"),
        "go_diagnostic_go_sync_usable_strict_gate_pass": go_payload.get("go_sync_usable_strict_gate_pass"),
        "go_diagnostic_status_at_quality_eval": go_payload.get("status_at_quality_eval"),
        "go_diagnostic_exported_rotation_status": go_payload.get("exported_rotation_status"),
        "go_diagnostic_has_base_period_at_quality_eval": go_payload.get("has_base_period_at_quality_eval"),
        "go_diagnostic_quality_formula_path": go_payload.get("quality_formula_path"),
        "go_diagnostic_quality_status_mismatch": go_payload.get("quality_status_mismatch"),
        "go_diagnostic_quality_expected_from_exported_status": go_payload.get("quality_expected_from_exported_status"),
        "go_diagnostic_sync_quality": go_payload.get("go_diagnostic_sync_quality"),
        "go_diagnostic_quality_eval_seq": go_payload.get("quality_eval_seq"),
        "go_diagnostic_quality_eval_age_s": go_payload.get("quality_eval_age_s"),
        "go_diagnostic_quality_demoted_df_period_disagree": go_payload.get("quality_demoted_df_period_disagree"),
        "go_diagnostic_quality_demoted_df_period_disagree_reason": go_payload.get("quality_demoted_df_period_disagree_reason"),
        "go_diagnostic_quality_original_status": go_payload.get("quality_original_status"),
        "go_diagnostic_quality_effective_status": go_payload.get("quality_effective_status"),
        "go_diagnostic_quality_original_value": go_payload.get("quality_original_value"),
        "go_diagnostic_quality_effective_value": go_payload.get("quality_effective_value"),
        "go_diagnostic_go_sync_usable_reacquired_provisional": go_payload.get("sync_reacquired_provisional"),
        "go_diagnostic_go_sync_usable_fit_obs": go_payload.get("fit_observation_count"),
        "go_diagnostic_go_sync_usable_fit_icaos": go_payload.get("fit_icao_count"),
        "go_diagnostic_go_sync_usable_reacquire_support_obs": go_payload.get("reacquire_support_obs_count"),
        "go_diagnostic_go_sync_usable_reacquire_support_icaos": go_payload.get("reacquire_support_icao_count"),
        "go_diagnostic_compact_period_agrees_with_df": go_payload.get("compact_period_agrees_with_df"),
        "go_diagnostic_compact_period_diagnostic_reason": go_payload.get("compact_period_diagnostic_reason"),
        "go_diagnostic_compact_period_disagreement_s": go_payload.get("compact_period_disagreement_s"),
        "go_diagnostic_compact_period_disagreement_ppm": go_payload.get("compact_period_disagreement_ppm"),
        "go_diagnostic_last_go_evidence_event_ts": go_payload.get("last_go_evidence_event_ts"),
        "go_diagnostic_last_burst_sync_observation_ts": go_payload.get("last_burst_sync_observation_ts"),
        "go_diagnostic_last_eligible_burst_observation_age_s": go_payload.get("last_eligible_burst_observation_age_s"),
        "go_diagnostic_last_sync_driving_fit_observation_age_s": go_payload.get("last_sync_driving_fit_observation_age_s"),
        "go_diagnostic_fit_epoch_last_observation_age_s": go_payload.get("fit_epoch_last_observation_age_s"),
        "go_diagnostic_anchor_last_validation_age_s": go_payload.get("anchor_last_validation_age_s"),
        "go_diagnostic_anchor_retained_without_current_evidence": go_payload.get("anchor_retained_without_current_evidence"),
        "go_diagnostic_fit_epoch_retained_without_current_evidence": go_payload.get("fit_epoch_retained_without_current_evidence"),
        "go_diagnostic_burst_rows_absence_reason": go_payload.get("burst_rows_absence_reason"),
        "go_diagnostic_fit_counters_source": go_payload.get("fit_counters_source"),
        "go_diagnostic_transition_quarantine_count": transition_quarantine_count,
        "go_diagnostic_transition_quarantine_fit_excluded_count": transition_quarantine_fit_excluded_count,
        "go_diagnostic_transition_quarantine_hard_reject_suppressed_count": transition_quarantine_hard_reject_suppressed_count,
        "go_diagnostic_transition_quarantine_last_reason": transition_quarantine_last_reason,
        "go_diagnostic_transition_quarantine_window_s": transition_quarantine_window_s,
        "go_diagnostic_retained_go_delta_rate_s_per_s_10s": go_payload.get("retained_go_delta_rate_s_per_s_10s"),
        "go_diagnostic_retained_go_delta_rate_s_per_s_30s": go_payload.get("retained_go_delta_rate_s_per_s_30s"),
        "go_diagnostic_retained_go_delta_rate_s_per_s_60s": go_payload.get("retained_go_delta_rate_s_per_s_60s"),
        "go_diagnostic_proposed_delta_rate_s_per_s_10s": go_payload.get("proposed_delta_rate_s_per_s_10s"),
        "go_diagnostic_proposed_delta_rate_s_per_s_30s": go_payload.get("proposed_delta_rate_s_per_s_30s"),
        "go_diagnostic_proposed_delta_rate_s_per_s_60s": go_payload.get("proposed_delta_rate_s_per_s_60s"),
        "go_diagnostic_applied_delta_rate_s_per_s_10s": go_payload.get("applied_delta_rate_s_per_s_10s"),
        "go_diagnostic_applied_delta_rate_s_per_s_30s": go_payload.get("applied_delta_rate_s_per_s_30s"),
        "go_diagnostic_applied_delta_rate_s_per_s_60s": go_payload.get("applied_delta_rate_s_per_s_60s"),
        "go_diagnostic_retained_go_delta_abs_movement_s_10s": go_payload.get("retained_go_delta_abs_movement_s_10s"),
        "go_diagnostic_retained_go_delta_abs_movement_s_30s": go_payload.get("retained_go_delta_abs_movement_s_30s"),
        "go_diagnostic_retained_go_delta_abs_movement_s_60s": go_payload.get("retained_go_delta_abs_movement_s_60s"),
        "go_diagnostic_proposed_delta_abs_movement_s_10s": go_payload.get("proposed_delta_abs_movement_s_10s"),
        "go_diagnostic_proposed_delta_abs_movement_s_30s": go_payload.get("proposed_delta_abs_movement_s_30s"),
        "go_diagnostic_proposed_delta_abs_movement_s_60s": go_payload.get("proposed_delta_abs_movement_s_60s"),
        "go_diagnostic_applied_delta_abs_movement_s_10s": go_payload.get("applied_delta_abs_movement_s_10s"),
        "go_diagnostic_applied_delta_abs_movement_s_30s": go_payload.get("applied_delta_abs_movement_s_30s"),
        "go_diagnostic_applied_delta_abs_movement_s_60s": go_payload.get("applied_delta_abs_movement_s_60s"),
        "go_diagnostic_slope_target_moving_10s": go_payload.get("slope_target_moving_10s"),
        "go_diagnostic_slope_target_moving_30s": go_payload.get("slope_target_moving_30s"),
        "go_diagnostic_slope_target_moving_60s": go_payload.get("slope_target_moving_60s"),
        "go_diagnostic_slope_target_movement_reason": go_payload.get("slope_target_movement_reason"),
        "go_diagnostic_shadow_delta_freeze_variant_a_would_pass": go_payload.get("shadow_delta_freeze_variant_a_would_pass"),
        "go_diagnostic_shadow_delta_freeze_variant_b_would_pass": go_payload.get("shadow_delta_freeze_variant_b_would_pass"),
        "go_diagnostic_shadow_delta_stability_variant_c_would_pass": go_payload.get("shadow_delta_stability_variant_c_would_pass"),
        "go_diagnostic_shadow_delta_freeze_would_promote": go_payload.get("shadow_delta_freeze_would_promote"),
        "go_diagnostic_shadow_delta_freeze_blocker_if_not": go_payload.get("shadow_delta_freeze_blocker_if_not"),
        "go_diagnostic_shadow_delta_freeze_safety_class": go_payload.get("shadow_delta_freeze_safety_class"),
        "go_diagnostic_shadow_delta_freeze_safety_flags": go_payload.get("shadow_delta_freeze_safety_flags"),
        "go_diagnostic_shadow_delta_freeze_residual_abs_p95": go_payload.get("shadow_delta_freeze_residual_abs_p95"),
        "go_diagnostic_shadow_delta_freeze_recent_holdover": go_payload.get("shadow_delta_freeze_recent_holdover"),
        "go_diagnostic_shadow_delta_freeze_recent_hard_reject": go_payload.get("shadow_delta_freeze_recent_hard_reject"),
        "go_diagnostic_shadow_delta_freeze_recent_transition": go_payload.get("shadow_delta_freeze_recent_transition"),
        "go_diagnostic_shadow_delta_freeze_support_ok": go_payload.get("shadow_delta_freeze_support_ok"),
        "go_diagnostic_shadow_delta_freeze_strict_ok": go_payload.get("shadow_delta_freeze_strict_ok"),
        "go_diagnostic_shadow_freeze_candidate_count_10m": go_payload.get("shadow_freeze_candidate_count_10m"),
        "go_diagnostic_shadow_freeze_safe_candidate_count_10m": go_payload.get("shadow_freeze_safe_candidate_count_10m"),
        "go_diagnostic_shadow_freeze_unsafe_candidate_count_10m": go_payload.get("shadow_freeze_unsafe_candidate_count_10m"),
        "go_diagnostic_shadow_freeze_transition_contaminated_count_10m": go_payload.get("shadow_freeze_transition_contaminated_count_10m"),
        "go_diagnostic_shadow_freeze_promote_opportunity_count_10m": go_payload.get("shadow_freeze_promote_opportunity_count_10m"),
        "go_diagnostic_shadow_freeze_false_positive_risk_count_10m": go_payload.get("shadow_freeze_false_positive_risk_count_10m"),
        "go_diagnostic_shadow_freeze_candidate_count_30m": go_payload.get("shadow_freeze_candidate_count_30m"),
        "go_diagnostic_shadow_freeze_safe_candidate_count_30m": go_payload.get("shadow_freeze_safe_candidate_count_30m"),
        "go_diagnostic_shadow_freeze_unsafe_candidate_count_30m": go_payload.get("shadow_freeze_unsafe_candidate_count_30m"),
        "go_diagnostic_shadow_freeze_transition_contaminated_count_30m": go_payload.get("shadow_freeze_transition_contaminated_count_30m"),
        "go_diagnostic_shadow_freeze_promote_opportunity_count_30m": go_payload.get("shadow_freeze_promote_opportunity_count_30m"),
        "go_diagnostic_shadow_freeze_false_positive_risk_count_30m": go_payload.get("shadow_freeze_false_positive_risk_count_30m"),
    }


def _build_discontinuity_population_diagnostics(
    sync_state_payload: dict,
    population_monitor: dict | None,
) -> dict:
    diagnostics = {
        "discontinuity_ref_icao_population_delta_deg": None,
        "discontinuity_ref_icao_obs_count": None,
        "discontinuity_ref_icao_spread_deg": None,
        "discontinuity_old_offset_population_delta_deg": None,
        "discontinuity_new_offset_population_delta_deg": None,
        "discontinuity_population_status": None,
        "discontinuity_population_spread_deg": None,
        "discontinuity_contributing_icaos": None,
        "discontinuity_disagreeing_icaos": None,
    }
    if not isinstance(population_monitor, dict):
        return diagnostics
    diagnostics["discontinuity_population_status"] = population_monitor.get("status")
    diagnostics["discontinuity_population_spread_deg"] = population_monitor.get("population_residual_spread_deg")
    diagnostics["discontinuity_contributing_icaos"] = population_monitor.get("contributing_icao_count")
    diagnostics["discontinuity_disagreeing_icaos"] = population_monitor.get("disagreeing_icao_count")

    if str(sync_state_payload.get("go_diagnostic_fit_epoch_reset_reason") or "") != "phase_offset_discontinuity":
        return diagnostics

    ref_icao = str(sync_state_payload.get("go_diagnostic_phase_offset_discontinuity_current_ref_icao") or "")
    per_icao = population_monitor.get("per_icao")
    if ref_icao and isinstance(per_icao, list):
        for row in per_icao:
            if not isinstance(row, dict):
                continue
            if str(row.get("icao") or "") != ref_icao:
                continue
            diagnostics["discontinuity_ref_icao_population_delta_deg"] = row.get("delta_from_anchor_deg")
            diagnostics["discontinuity_ref_icao_obs_count"] = row.get("count")
            diagnostics["discontinuity_ref_icao_spread_deg"] = row.get("residual_spread_deg")
            break

    old_offset = sync_state_payload.get("go_diagnostic_phase_offset_discontinuity_old_deg")
    new_offset = sync_state_payload.get("go_diagnostic_phase_offset_discontinuity_new_deg")
    anchor_population_delta = population_monitor.get("anchor_population_delta_deg")
    if _is_finite_number(anchor_population_delta):
        diagnostics["discontinuity_old_offset_population_delta_deg"] = float(anchor_population_delta)
        if _is_finite_number(old_offset) and _is_finite_number(new_offset):
            jump_deg = _circular_delta_deg(float(new_offset), float(old_offset))
            diagnostics["discontinuity_new_offset_population_delta_deg"] = _circular_delta_deg(
                float(anchor_population_delta) + float(jump_deg),
                0.0,
            )
    return diagnostics


def _build_go_promotion_failure_diagnostic_aliases(payload: dict, go_sync: dict | None = None) -> dict:
    """Expose compact, analysis-friendly aliases for Go promotion diagnostics.

    This is diagnostics-only mapping from existing exported fields; no behavior
    or threshold logic is changed here.
    """
    go_payload = go_sync if isinstance(go_sync, dict) else {}
    def _first_non_none(*vals):
        for v in vals:
            if v is not None:
                return v
        return None
    ref_icao = payload.get("go_diagnostic_last_update_epoch_ref_icao") or payload.get("last_update_epoch_ref_icao")
    phase_anchor_icao = payload.get("phase_anchor_icao")
    phase_anchor_candidates = payload.get("phase_anchor_candidates") or []
    candidate_icaos: set[str] = set()
    if isinstance(phase_anchor_candidates, list):
        for row in phase_anchor_candidates:
            if isinstance(row, dict):
                icao = str(row.get("icao") or "").strip()
                if icao:
                    candidate_icaos.add(icao)
    strict_gate_residual_deg = payload.get("go_diagnostic_last_update_epoch_residual_deg")
    strict_gate_abs_residual_deg = (
        abs(float(strict_gate_residual_deg))
        if _is_finite_number(strict_gate_residual_deg)
        else None
    )
    strict_gate_pass = payload.get("go_diagnostic_go_sync_usable_strict_gate_pass")
    if strict_gate_pass is None:
        reason_probe = str(payload.get("go_sync_unusable_reason") or payload.get("go_diagnostic_go_sync_unusable_reason") or "")
        if reason_probe == "strict_gate_failed":
            strict_gate_pass = False
    strict_gate_fail_reason = None if strict_gate_pass is True else (
        payload.get("go_sync_unusable_reason")
        or payload.get("go_diagnostic_go_sync_unusable_reason")
        or payload.get("go_operational_blocking_reason")
    )

    quality_gate_fail_reason = None
    go_sync_unusable_reason = str(payload.get("go_sync_unusable_reason") or "")
    if go_sync_unusable_reason == "quality_below_threshold":
        quality_gate_fail_reason = "quality_below_threshold"
    elif payload.get("go_diagnostic_go_sync_usable_quality_ok") is False:
        quality_gate_fail_reason = "quality_check_failed"

    strict_quality_fail = payload.get("go_diagnostic_go_sync_usable_quality_ok") is False
    strict_holdover_fail = (
        payload.get("go_diagnostic_go_sync_usable_holdover_ok") is False
        or str(payload.get("go_sync_unusable_reason") or "") == "holdover"
    )
    strict_period_agreement_fail = (
        payload.get("go_diagnostic_go_sync_usable_period_agrees") is False
        or str(payload.get("go_diagnostic_go_sync_usable_period_reject_reason") or "") != ""
    )
    strict_epoch_fail = payload.get("go_diagnostic_go_sync_usable_strict_gate_pass") is False
    fit_obs = payload.get("go_diagnostic_fit_observation_count")
    fit_icaos = payload.get("go_diagnostic_fit_icao_count")
    min_fit_obs = go_payload.get("go_sync_usable_min_fit_obs")
    min_fit_icaos = go_payload.get("go_sync_usable_min_fit_icaos")
    strict_support_fail = bool(
        (_is_finite_number(fit_obs) and _is_finite_number(min_fit_obs) and float(fit_obs) < float(min_fit_obs))
        or (_is_finite_number(fit_icaos) and _is_finite_number(min_fit_icaos) and float(fit_icaos) < float(min_fit_icaos))
    )
    strict_reference_fail = str(payload.get("go_diagnostic_last_update_epoch_reject_reason") or "") in {
        "no_reference",
        "stale_reference_position",
    }
    strict_residual_fail = str(payload.get("go_diagnostic_last_update_epoch_reject_reason") or "") in {
        "hard_residual_reject",
        "hard_residual_reject_holdover",
    }
    strict_unknown_fail = bool(strict_gate_pass is False) and not any((
        strict_quality_fail,
        strict_holdover_fail,
        strict_period_agreement_fail,
        strict_epoch_fail,
        strict_support_fail,
        strict_reference_fail,
        strict_residual_fail,
    ))
    strict_primary_fail_reason = None
    if strict_gate_pass is False:
        if strict_quality_fail:
            strict_primary_fail_reason = "strict_gate_failed_quality"
        elif strict_holdover_fail:
            strict_primary_fail_reason = "strict_gate_failed_holdover"
        elif strict_period_agreement_fail:
            strict_primary_fail_reason = "strict_gate_failed_period_agreement"
        elif strict_epoch_fail:
            strict_primary_fail_reason = "strict_gate_failed_strict_epoch"
        elif strict_support_fail:
            strict_primary_fail_reason = "strict_gate_failed_support"
        elif strict_reference_fail:
            strict_primary_fail_reason = "strict_gate_failed_reference"
        elif strict_residual_fail:
            strict_primary_fail_reason = "strict_gate_failed_residual"
        else:
            strict_primary_fail_reason = "strict_gate_failed_unknown"

    sync_quality_value = payload.get("go_diagnostic_sync_quality", payload.get("sync_quality"))
    sync_quality_threshold = go_payload.get("go_sync_usable_quality_threshold")
    if sync_quality_threshold is None:
        sync_quality_threshold = 0.3
    quality_diagnostics_unavailable_reason = None
    if quality_gate_fail_reason == "quality_below_threshold":
        missing_quality_fields: list[str] = []
        if sync_quality_value is None:
            missing_quality_fields.append("sync_quality")
        if str(payload.get("go_diagnostic_status_at_quality_eval") or "") == "":
            missing_quality_fields.append("status_at_quality_eval")
        if payload.get("go_diagnostic_has_base_period_at_quality_eval") is None:
            missing_quality_fields.append("has_base_period_at_quality_eval")
        if str(payload.get("go_diagnostic_quality_formula_path") or "") == "":
            missing_quality_fields.append("quality_formula_path")
        quality_eval_seq = payload.get("go_diagnostic_quality_eval_seq")
        if not _is_finite_number(quality_eval_seq) or float(quality_eval_seq) <= 0.0:
            missing_quality_fields.append("quality_eval_seq")
        if missing_quality_fields:
            quality_diagnostics_unavailable_reason = "missing:" + ",".join(missing_quality_fields)

    strict_thresholds = {
        # Existing threshold-like diagnostic hints exported by Go, not recomputed.
        "quality_ok_required": True,
        "holdover_ok_required": True,
        "period_agrees_required": True,
        "strict_gate_pass_required": True,
        "hard_bound_limit_s": payload.get("go_diagnostic_hard_bound_limit_s"),
        "hard_bound_limit_ppm": payload.get("go_diagnostic_hard_bound_limit_ppm"),
    }
    strict_gate_fit_obs = payload.get("go_diagnostic_fit_observation_count")
    strict_gate_fit_icaos = payload.get("go_diagnostic_fit_icao_count")
    strict_gate_fit_span_s = payload.get("go_diagnostic_fit_span_s")
    if strict_gate_pass is False:
        if strict_gate_fit_obs is None:
            strict_gate_fit_obs = 0
        if strict_gate_fit_icaos is None:
            strict_gate_fit_icaos = 0
        if strict_gate_fit_span_s is None:
            strict_gate_fit_span_s = 0.0

    compact_period_s = _first_non_none(
        payload.get("period_s"),
        payload.get("go_diagnostic_base_period_s"),
        go_payload.get("period_s"),
    )
    df_base_period_s = _first_non_none(
        payload.get("go_diagnostic_base_period_s"),
        payload.get("python_base_period_s"),
        go_payload.get("base_period_s"),
        go_payload.get("df_base_period_s"),
    )
    compact_period_agrees_with_df = _first_non_none(
        payload.get("go_diagnostic_compact_period_agrees_with_df"),
        payload.get("compact_period_agrees_with_df"),
    )
    compact_period_disagreement_s = _first_non_none(
        payload.get("go_diagnostic_compact_period_disagreement_s"),
        payload.get("compact_period_disagreement_s"),
    )
    compact_period_disagreement_ppm = _first_non_none(
        payload.get("go_diagnostic_compact_period_disagreement_ppm"),
        payload.get("compact_period_disagreement_ppm"),
    )
    compact_period_diagnostic_reason = _first_non_none(
        payload.get("go_diagnostic_compact_period_diagnostic_reason"),
        payload.get("compact_period_diagnostic_reason"),
    )
    slope_target_movement_reason = _first_non_none(
        payload.get("slope_target_movement_reason"),
        payload.get("go_diagnostic_slope_target_movement_reason"),
    )
    if (
        compact_period_agrees_with_df is None
        and "compact_period_agrees_with_df" not in payload
        and _is_finite_number(compact_period_s)
        and _is_finite_number(df_base_period_s)
    ):
        denom = max(abs(float(compact_period_s)), abs(float(df_base_period_s)))
        if denom > 0:
            diff_s = float(compact_period_s) - float(df_base_period_s)
            compact_period_disagreement_s = diff_s
            compact_period_disagreement_ppm = diff_s / denom * 1e6
            compact_period_agrees_with_df = abs(diff_s) / denom <= 0.01
            if compact_period_diagnostic_reason in (None, "") and compact_period_agrees_with_df is False:
                compact_period_diagnostic_reason = "compact_period_disagrees_with_df"

    refined_effective_period_s = _first_non_none(
        payload.get("go_diagnostic_effective_period_s"),
        payload.get("effective_period_s"),
        go_payload.get("effective_period_s"),
    )
    refined_effective_period_agrees_with_df = _first_non_none(
        payload.get("go_diagnostic_period_agrees_with_df"),
        go_payload.get("period_agrees_with_df"),
        go_payload.get("go_sync_usable_period_agrees"),
    )
    refined_effective_period_disagreement_s = None
    refined_effective_period_disagreement_ppm = None
    if _is_finite_number(refined_effective_period_s) and _is_finite_number(df_base_period_s):
        denom = max(abs(float(refined_effective_period_s)), abs(float(df_base_period_s)))
        if denom > 0:
            refined_effective_period_disagreement_s = float(refined_effective_period_s) - float(df_base_period_s)
            refined_effective_period_disagreement_ppm = refined_effective_period_disagreement_s / denom * 1e6
            if refined_effective_period_agrees_with_df is None:
                refined_effective_period_agrees_with_df = abs(refined_effective_period_disagreement_s) / denom <= 0.01

    strict_epoch_actual_n_aircraft = _first_non_none(
        payload.get("go_diagnostic_last_update_epoch_n_aircraft"),
        payload.get("last_update_epoch_n_aircraft"),
    )
    strict_epoch_actual_ref_age_s = _first_non_none(
        payload.get("go_diagnostic_last_update_epoch_ref_pos_age_s"),
        payload.get("last_update_epoch_ref_pos_age_s"),
    )
    strict_epoch_fail_reason = None
    if strict_epoch_fail and strict_gate_pass is False:
        if _is_finite_number(strict_epoch_actual_n_aircraft) and int(float(strict_epoch_actual_n_aircraft)) < 3:
            strict_epoch_fail_reason = "insufficient_aircraft"
        elif _is_finite_number(strict_epoch_actual_n_aircraft) and int(float(strict_epoch_actual_n_aircraft)) == 3:
            if _is_finite_number(strict_epoch_actual_ref_age_s) and float(strict_epoch_actual_ref_age_s) > 2.0:
                strict_epoch_fail_reason = "reference_position_stale_for_three_aircraft_case"
            else:
                strict_epoch_fail_reason = "strict_epoch_failed_with_three_aircraft"
        elif _is_finite_number(strict_epoch_actual_n_aircraft) and int(float(strict_epoch_actual_n_aircraft)) >= 4:
            strict_epoch_fail_reason = "strict_epoch_failed_despite_aircraft_count_threshold_met"
        else:
            strict_epoch_fail_reason = "strict_epoch_context_unavailable"

    return {
        # Strict gate diagnostics
        "strict_gate_pass": strict_gate_pass,
        "strict_gate_fail_reason": strict_gate_fail_reason,
        "strict_gate_failed_quality": strict_quality_fail if strict_gate_pass is False else False,
        "strict_gate_failed_holdover": strict_holdover_fail if strict_gate_pass is False else False,
        "strict_gate_failed_period_agreement": strict_period_agreement_fail if strict_gate_pass is False else False,
        "strict_gate_failed_strict_epoch": strict_epoch_fail if strict_gate_pass is False else False,
        "strict_gate_failed_support": strict_support_fail if strict_gate_pass is False else False,
        "strict_gate_failed_reference": strict_reference_fail if strict_gate_pass is False else False,
        "strict_gate_failed_residual": strict_residual_fail if strict_gate_pass is False else False,
        "strict_gate_failed_unknown": strict_unknown_fail if strict_gate_pass is False else False,
        "strict_gate_primary_fail_reason": strict_primary_fail_reason,
        "strict_gate_thresholds_used": strict_thresholds,
        "strict_gate_residual_deg": strict_gate_residual_deg,
        "strict_gate_abs_residual_deg": strict_gate_abs_residual_deg,
        "strict_gate_ref_icao": ref_icao or None,
        "strict_gate_ref_pos_age_s": strict_epoch_actual_ref_age_s,
        "strict_gate_ref_range_nm": go_payload.get("last_update_epoch_ref_range_nm"),
        "strict_gate_n_aircraft": strict_epoch_actual_n_aircraft,
        "strict_gate_fit_obs": strict_gate_fit_obs,
        "strict_gate_fit_icaos": strict_gate_fit_icaos,
        "strict_gate_fit_span_s": strict_gate_fit_span_s,
        "strict_gate_min_fit_obs": go_payload.get("go_sync_usable_min_fit_obs"),
        "strict_gate_min_fit_icaos": go_payload.get("go_sync_usable_min_fit_icaos"),
        "strict_gate_min_fit_span_s": go_payload.get("go_sync_usable_min_fit_span_s"),
        "strict_gate_reference_changed": bool(
            payload.get("go_diagnostic_phase_offset_discontinuity_reference_changed")
            or go_payload.get("reference_changed_recently")
        ),
        "strict_gate_anchor_changed": bool(
            str(payload.get("go_diagnostic_fit_epoch_reset_reason") or "") == "anchor_changed"
            or str(payload.get("fit_epoch_reset_reason") or "") == "anchor_changed"
            or str(payload.get("phase_anchor_replacement_reason") or "") != ""
        ),
        "strict_gate_population_state": payload.get("population_validation_state") or payload.get("phase_validation_status"),
        "strict_gate_recent_hard_rejects": payload.get("go_diagnostic_consecutive_hard_residual_rejects"),
        "strict_gate_last_epoch_age_s": payload.get("go_diagnostic_sync_epoch_age_s") or payload.get("sync_epoch_age_s"),
        "strict_gate_last_update_outcome": payload.get("go_diagnostic_last_update_epoch_outcome") or payload.get("last_update_epoch_outcome"),
        "last_update_epoch_n_aircraft": strict_epoch_actual_n_aircraft,
        "last_update_epoch_ref_icao": _first_non_none(
            payload.get("go_diagnostic_last_update_epoch_ref_icao"),
            payload.get("last_update_epoch_ref_icao"),
        ),
        "last_update_epoch_ref_pos_age_s": strict_epoch_actual_ref_age_s,
        "last_update_epoch_ref_range_nm": go_payload.get("last_update_epoch_ref_range_nm"),
        "last_update_epoch_residual_deg": strict_gate_residual_deg,
        "last_update_epoch_abs_residual_deg": strict_gate_abs_residual_deg,
        "last_update_epoch_outcome": _first_non_none(
            payload.get("go_diagnostic_last_update_epoch_outcome"),
            payload.get("last_update_epoch_outcome"),
        ),
        "strict_epoch_required_min_aircraft": 4,
        "strict_epoch_required_ref_age_s": 2.0,
        "strict_epoch_actual_n_aircraft": strict_epoch_actual_n_aircraft,
        "strict_epoch_actual_ref_age_s": strict_epoch_actual_ref_age_s,
        "strict_epoch_fail_reason": strict_epoch_fail_reason,
        # Quality gate diagnostics
        "sync_quality": sync_quality_value,
        "sync_quality_threshold": sync_quality_threshold,
        "status_at_quality_eval": payload.get("go_diagnostic_status_at_quality_eval"),
        "exported_rotation_status": payload.get("go_diagnostic_exported_rotation_status"),
        "has_base_period_at_quality_eval": payload.get("go_diagnostic_has_base_period_at_quality_eval"),
        "quality_formula_path": payload.get("go_diagnostic_quality_formula_path"),
        "quality_status_mismatch": payload.get("go_diagnostic_quality_status_mismatch"),
        "expected_quality_from_status": payload.get("go_diagnostic_quality_expected_from_exported_status"),
        "base_period_present": bool(_is_finite_number(payload.get("python_base_period_s"))),
        "quality_eval_seq": payload.get("go_diagnostic_quality_eval_seq"),
        "quality_eval_age_s": payload.get("go_diagnostic_quality_eval_age_s"),
        "quality_gate_fail_reason": quality_gate_fail_reason,
        "quality_diagnostics_unavailable_reason": quality_diagnostics_unavailable_reason,
        "quality_demoted_df_period_disagree": payload.get("go_diagnostic_quality_demoted_df_period_disagree"),
        "quality_demoted_df_period_disagree_reason": payload.get("go_diagnostic_quality_demoted_df_period_disagree_reason"),
        "quality_original_status": payload.get("go_diagnostic_quality_original_status"),
        "quality_effective_status": payload.get("go_diagnostic_quality_effective_status"),
        "quality_original_value": payload.get("go_diagnostic_quality_original_value"),
        "quality_effective_value": payload.get("go_diagnostic_quality_effective_value"),
        "compact_period_s": compact_period_s,
        "df_base_period_s": df_base_period_s,
        "compact_period_agrees_with_df": compact_period_agrees_with_df,
        "compact_period_disagreement_s": compact_period_disagreement_s,
        "compact_period_disagreement_ppm": compact_period_disagreement_ppm,
        "compact_period_diagnostic_reason": compact_period_diagnostic_reason,
        "retained_go_delta_rate_s_per_s_10s": _first_non_none(
            payload.get("retained_go_delta_rate_s_per_s_10s"),
            payload.get("go_diagnostic_retained_go_delta_rate_s_per_s_10s"),
        ),
        "retained_go_delta_rate_s_per_s_30s": _first_non_none(
            payload.get("retained_go_delta_rate_s_per_s_30s"),
            payload.get("go_diagnostic_retained_go_delta_rate_s_per_s_30s"),
        ),
        "retained_go_delta_rate_s_per_s_60s": _first_non_none(
            payload.get("retained_go_delta_rate_s_per_s_60s"),
            payload.get("go_diagnostic_retained_go_delta_rate_s_per_s_60s"),
        ),
        "proposed_delta_rate_s_per_s_10s": _first_non_none(
            payload.get("proposed_delta_rate_s_per_s_10s"),
            payload.get("go_diagnostic_proposed_delta_rate_s_per_s_10s"),
        ),
        "proposed_delta_rate_s_per_s_30s": _first_non_none(
            payload.get("proposed_delta_rate_s_per_s_30s"),
            payload.get("go_diagnostic_proposed_delta_rate_s_per_s_30s"),
        ),
        "proposed_delta_rate_s_per_s_60s": _first_non_none(
            payload.get("proposed_delta_rate_s_per_s_60s"),
            payload.get("go_diagnostic_proposed_delta_rate_s_per_s_60s"),
        ),
        "applied_delta_rate_s_per_s_10s": _first_non_none(
            payload.get("applied_delta_rate_s_per_s_10s"),
            payload.get("go_diagnostic_applied_delta_rate_s_per_s_10s"),
        ),
        "applied_delta_rate_s_per_s_30s": _first_non_none(
            payload.get("applied_delta_rate_s_per_s_30s"),
            payload.get("go_diagnostic_applied_delta_rate_s_per_s_30s"),
        ),
        "applied_delta_rate_s_per_s_60s": _first_non_none(
            payload.get("applied_delta_rate_s_per_s_60s"),
            payload.get("go_diagnostic_applied_delta_rate_s_per_s_60s"),
        ),
        "retained_go_delta_abs_movement_s_10s": _first_non_none(
            payload.get("retained_go_delta_abs_movement_s_10s"),
            payload.get("go_diagnostic_retained_go_delta_abs_movement_s_10s"),
        ),
        "retained_go_delta_abs_movement_s_30s": _first_non_none(
            payload.get("retained_go_delta_abs_movement_s_30s"),
            payload.get("go_diagnostic_retained_go_delta_abs_movement_s_30s"),
        ),
        "retained_go_delta_abs_movement_s_60s": _first_non_none(
            payload.get("retained_go_delta_abs_movement_s_60s"),
            payload.get("go_diagnostic_retained_go_delta_abs_movement_s_60s"),
        ),
        "proposed_delta_abs_movement_s_10s": _first_non_none(
            payload.get("proposed_delta_abs_movement_s_10s"),
            payload.get("go_diagnostic_proposed_delta_abs_movement_s_10s"),
        ),
        "proposed_delta_abs_movement_s_30s": _first_non_none(
            payload.get("proposed_delta_abs_movement_s_30s"),
            payload.get("go_diagnostic_proposed_delta_abs_movement_s_30s"),
        ),
        "proposed_delta_abs_movement_s_60s": _first_non_none(
            payload.get("proposed_delta_abs_movement_s_60s"),
            payload.get("go_diagnostic_proposed_delta_abs_movement_s_60s"),
        ),
        "applied_delta_abs_movement_s_10s": _first_non_none(
            payload.get("applied_delta_abs_movement_s_10s"),
            payload.get("go_diagnostic_applied_delta_abs_movement_s_10s"),
        ),
        "applied_delta_abs_movement_s_30s": _first_non_none(
            payload.get("applied_delta_abs_movement_s_30s"),
            payload.get("go_diagnostic_applied_delta_abs_movement_s_30s"),
        ),
        "applied_delta_abs_movement_s_60s": _first_non_none(
            payload.get("applied_delta_abs_movement_s_60s"),
            payload.get("go_diagnostic_applied_delta_abs_movement_s_60s"),
        ),
        "slope_target_moving_10s": _first_non_none(
            payload.get("slope_target_moving_10s"),
            payload.get("go_diagnostic_slope_target_moving_10s"),
        ),
        "slope_target_moving_30s": _first_non_none(
            payload.get("slope_target_moving_30s"),
            payload.get("go_diagnostic_slope_target_moving_30s"),
        ),
        "slope_target_moving_60s": _first_non_none(
            payload.get("slope_target_moving_60s"),
            payload.get("go_diagnostic_slope_target_moving_60s"),
        ),
        "slope_target_movement_reason": slope_target_movement_reason,
        "shadow_delta_freeze_variant_a_would_pass": _first_non_none(
            payload.get("shadow_delta_freeze_variant_a_would_pass"),
            payload.get("go_diagnostic_shadow_delta_freeze_variant_a_would_pass"),
        ),
        "shadow_delta_freeze_variant_b_would_pass": _first_non_none(
            payload.get("shadow_delta_freeze_variant_b_would_pass"),
            payload.get("go_diagnostic_shadow_delta_freeze_variant_b_would_pass"),
        ),
        "shadow_delta_stability_variant_c_would_pass": _first_non_none(
            payload.get("shadow_delta_stability_variant_c_would_pass"),
            payload.get("go_diagnostic_shadow_delta_stability_variant_c_would_pass"),
        ),
        "shadow_delta_freeze_would_promote": _first_non_none(
            payload.get("shadow_delta_freeze_would_promote"),
            payload.get("go_diagnostic_shadow_delta_freeze_would_promote"),
        ),
        "shadow_delta_freeze_blocker_if_not": _first_non_none(
            payload.get("shadow_delta_freeze_blocker_if_not"),
            payload.get("go_diagnostic_shadow_delta_freeze_blocker_if_not"),
        ),
        "shadow_delta_freeze_safety_class": _first_non_none(
            payload.get("shadow_delta_freeze_safety_class"),
            payload.get("go_diagnostic_shadow_delta_freeze_safety_class"),
        ),
        "shadow_delta_freeze_safety_flags": _first_non_none(
            payload.get("shadow_delta_freeze_safety_flags"),
            payload.get("go_diagnostic_shadow_delta_freeze_safety_flags"),
        ),
        "shadow_delta_freeze_residual_abs_p95": _first_non_none(
            payload.get("shadow_delta_freeze_residual_abs_p95"),
            payload.get("go_diagnostic_shadow_delta_freeze_residual_abs_p95"),
        ),
        "shadow_delta_freeze_recent_holdover": _first_non_none(
            payload.get("shadow_delta_freeze_recent_holdover"),
            payload.get("go_diagnostic_shadow_delta_freeze_recent_holdover"),
        ),
        "shadow_delta_freeze_recent_hard_reject": _first_non_none(
            payload.get("shadow_delta_freeze_recent_hard_reject"),
            payload.get("go_diagnostic_shadow_delta_freeze_recent_hard_reject"),
        ),
        "shadow_delta_freeze_recent_transition": _first_non_none(
            payload.get("shadow_delta_freeze_recent_transition"),
            payload.get("go_diagnostic_shadow_delta_freeze_recent_transition"),
        ),
        "shadow_delta_freeze_support_ok": _first_non_none(
            payload.get("shadow_delta_freeze_support_ok"),
            payload.get("go_diagnostic_shadow_delta_freeze_support_ok"),
        ),
        "shadow_delta_freeze_strict_ok": _first_non_none(
            payload.get("shadow_delta_freeze_strict_ok"),
            payload.get("go_diagnostic_shadow_delta_freeze_strict_ok"),
        ),
        "shadow_freeze_candidate_count_10m": _first_non_none(
            payload.get("shadow_freeze_candidate_count_10m"),
            payload.get("go_diagnostic_shadow_freeze_candidate_count_10m"),
        ),
        "shadow_freeze_safe_candidate_count_10m": _first_non_none(
            payload.get("shadow_freeze_safe_candidate_count_10m"),
            payload.get("go_diagnostic_shadow_freeze_safe_candidate_count_10m"),
        ),
        "shadow_freeze_unsafe_candidate_count_10m": _first_non_none(
            payload.get("shadow_freeze_unsafe_candidate_count_10m"),
            payload.get("go_diagnostic_shadow_freeze_unsafe_candidate_count_10m"),
        ),
        "shadow_freeze_transition_contaminated_count_10m": _first_non_none(
            payload.get("shadow_freeze_transition_contaminated_count_10m"),
            payload.get("go_diagnostic_shadow_freeze_transition_contaminated_count_10m"),
        ),
        "shadow_freeze_promote_opportunity_count_10m": _first_non_none(
            payload.get("shadow_freeze_promote_opportunity_count_10m"),
            payload.get("go_diagnostic_shadow_freeze_promote_opportunity_count_10m"),
        ),
        "shadow_freeze_false_positive_risk_count_10m": _first_non_none(
            payload.get("shadow_freeze_false_positive_risk_count_10m"),
            payload.get("go_diagnostic_shadow_freeze_false_positive_risk_count_10m"),
        ),
        "shadow_freeze_candidate_count_30m": _first_non_none(
            payload.get("shadow_freeze_candidate_count_30m"),
            payload.get("go_diagnostic_shadow_freeze_candidate_count_30m"),
        ),
        "shadow_freeze_safe_candidate_count_30m": _first_non_none(
            payload.get("shadow_freeze_safe_candidate_count_30m"),
            payload.get("go_diagnostic_shadow_freeze_safe_candidate_count_30m"),
        ),
        "shadow_freeze_unsafe_candidate_count_30m": _first_non_none(
            payload.get("shadow_freeze_unsafe_candidate_count_30m"),
            payload.get("go_diagnostic_shadow_freeze_unsafe_candidate_count_30m"),
        ),
        "shadow_freeze_transition_contaminated_count_30m": _first_non_none(
            payload.get("shadow_freeze_transition_contaminated_count_30m"),
            payload.get("go_diagnostic_shadow_freeze_transition_contaminated_count_30m"),
        ),
        "shadow_freeze_promote_opportunity_count_30m": _first_non_none(
            payload.get("shadow_freeze_promote_opportunity_count_30m"),
            payload.get("go_diagnostic_shadow_freeze_promote_opportunity_count_30m"),
        ),
        "shadow_freeze_false_positive_risk_count_30m": _first_non_none(
            payload.get("shadow_freeze_false_positive_risk_count_30m"),
            payload.get("go_diagnostic_shadow_freeze_false_positive_risk_count_30m"),
        ),
        "refined_effective_period_s": refined_effective_period_s,
        "refined_effective_period_agrees_with_df": refined_effective_period_agrees_with_df,
        "refined_effective_period_disagreement_s": refined_effective_period_disagreement_s,
        "refined_effective_period_disagreement_ppm": refined_effective_period_disagreement_ppm,
        "period_reject_reason": _first_non_none(
            payload.get("go_diagnostic_go_sync_usable_period_reject_reason"),
            payload.get("go_diagnostic_reject_reason"),
            payload.get("period_reject_reason"),
            payload.get("go_sync_unusable_reason"),
        ),
        # Reference / outlier diagnostics
        "strict_gate_reference_in_anchor_candidates": (
            bool(ref_icao) and str(ref_icao) in candidate_icaos
        ),
        "strict_gate_reference_suspicious_outlier": (
            bool(ref_icao)
            and str(payload.get("suspicious_icao_last_reason") or "") != ""
        ),
        "strict_gate_reference_suspicious_reason": payload.get("suspicious_icao_last_reason"),
        "strict_gate_reference_failure_count": go_payload.get("strict_gate_reference_failure_count"),
        "strict_gate_reference_outlier_count": go_payload.get("strict_gate_reference_outlier_count"),
        "strict_gate_current_anchor_icao": phase_anchor_icao,
    }


def _dual_basis_row_match_key(row: dict) -> tuple[str | None, float]:
    icao = row.get("icao")
    ts = row.get("beam_center_us")
    if ts is None:
        ts = row.get("arrival_beast_us")
    try:
        ts_value = round(float(ts), 3)
    except (TypeError, ValueError):
        ts_value = 0.0
    return icao, ts_value


def _float_differs(a, b, tol: float = 0.0) -> bool:
    if a is None and b is None:
        return False
    if a is None or b is None:
        return True
    try:
        af = float(a)
        bf = float(b)
    except (TypeError, ValueError):
        return True
    if not _is_finite_number(af) or not _is_finite_number(bf):
        return True
    return abs(af - bf) > tol


def _annotate_compact_recomputed_dual_basis_rows(
    entries: list[dict],
    recorded_observations: list[dict],
    sync_state_payload: dict | None,
    *,
    current_reference_icao: str | None = None,
) -> None:
    now_ts = time.time()
    recorded_index = {
        _dual_basis_row_match_key(row): row
        for row in (recorded_observations or [])
        if isinstance(row, dict)
    }
    for row in entries:
        if not isinstance(row, dict):
            continue
        current_predicted = row.get("predicted_deg")
        current_observed = row.get("bearing_deg")
        current_residual = row.get("residual_deg")
        current_abs = abs(float(current_residual)) if _is_finite_number(current_residual) else None
        current_period_s = sync_state_payload.get("effective_period_s") if isinstance(sync_state_payload, dict) else None
        current_phase_epoch = sync_state_payload.get("phase_epoch_us") if isinstance(sync_state_payload, dict) else None
        current_phase_offset = sync_state_payload.get("phase_offset_deg") if isinstance(sync_state_payload, dict) else None
        current_sync_authority = sync_state_payload.get("sync_authority") if isinstance(sync_state_payload, dict) else None
        current_period_authority = sync_state_payload.get("period_authority") if isinstance(sync_state_payload, dict) else None
        current_phase_basis = sync_state_payload.get("phase_basis") if isinstance(sync_state_payload, dict) else None
        current_anchor_icao = sync_state_payload.get("phase_anchor_icao") if isinstance(sync_state_payload, dict) else None
        previous_anchor_icao = sync_state_payload.get("previous_phase_anchor_icao") if isinstance(sync_state_payload, dict) else None
        anchor_replacement_reason = sync_state_payload.get("phase_anchor_replacement_reason") if isinstance(sync_state_payload, dict) else None
        anchor_age_s = sync_state_payload.get("phase_anchor_age_s") if isinstance(sync_state_payload, dict) else None
        anchor_last_validation_age_s = sync_state_payload.get("anchor_last_validation_age_s") if isinstance(sync_state_payload, dict) else None
        reference_change_count = sync_state_payload.get("reference_change_count") if isinstance(sync_state_payload, dict) else None
        previous_reference_icao = sync_state_payload.get("last_reference_icao") if isinstance(sync_state_payload, dict) else None
        reference_changed_recently = sync_state_payload.get("reference_changed_recently") if isinstance(sync_state_payload, dict) else None
        last_reference_change_ts = sync_state_payload.get("last_reference_change_ts") if isinstance(sync_state_payload, dict) else None
        authority_source = sync_state_payload.get("operational_source_path") if isinstance(sync_state_payload, dict) else None

        row_wall_ts = row.get("wall_ts")
        try:
            row_wall_ts_f = float(row_wall_ts)
            row_wall_ts_valid = _is_finite_number(row_wall_ts_f)
        except (TypeError, ValueError):
            row_wall_ts_f = None
            row_wall_ts_valid = False

        anchor_change_ts = None
        if _is_finite_number(anchor_age_s):
            try:
                anchor_change_ts = float(now_ts) - float(anchor_age_s)
            except (TypeError, ValueError):
                anchor_change_ts = None
        reference_change_ts = None
        if _is_finite_number(last_reference_change_ts):
            try:
                reference_change_ts = float(last_reference_change_ts)
            except (TypeError, ValueError):
                reference_change_ts = None

        def _within_s(change_ts: float | None, seconds: float) -> bool | None:
            if change_ts is None or not row_wall_ts_valid:
                return None
            return abs(row_wall_ts_f - change_ts) <= seconds

        row["current_predicted_bearing_deg"] = current_predicted
        row["current_observed_bearing_deg"] = current_observed
        row["current_residual_deg"] = current_residual
        row["current_residual_abs_deg"] = current_abs
        row["current_period_s"] = current_period_s
        row["current_phase_epoch_us"] = current_phase_epoch
        row["current_phase_offset_deg"] = current_phase_offset
        row["current_sync_authority"] = current_sync_authority
        row["current_period_authority"] = current_period_authority
        row["current_phase_basis"] = current_phase_basis
        row["current_anchor_icao"] = current_anchor_icao
        row["previous_anchor_icao"] = previous_anchor_icao
        row["anchor_replacement_reason"] = anchor_replacement_reason
        row["anchor_age_s"] = anchor_age_s
        row["anchor_last_validation_age_s"] = anchor_last_validation_age_s
        row["reference_icao"] = current_reference_icao
        row["previous_reference_icao"] = previous_reference_icao
        row["reference_change_count"] = reference_change_count
        row["reference_changed_recently"] = reference_changed_recently
        row["last_reference_change_ts"] = reference_change_ts
        row["reference_position_age_s"] = None
        row["authority_source"] = authority_source
        row["within_5s_anchor_change"] = _within_s(anchor_change_ts, 5.0)
        row["within_15s_anchor_change"] = _within_s(anchor_change_ts, 15.0)
        row["within_30s_anchor_change"] = _within_s(anchor_change_ts, 30.0)
        row["within_60s_anchor_change"] = _within_s(anchor_change_ts, 60.0)
        row["within_5s_reference_change"] = _within_s(reference_change_ts, 5.0)
        row["within_15s_reference_change"] = _within_s(reference_change_ts, 15.0)
        row["within_30s_reference_change"] = _within_s(reference_change_ts, 30.0)
        row["within_60s_reference_change"] = _within_s(reference_change_ts, 60.0)
        row["reference_changed_since_previous_row"] = bool(reference_changed_recently)

        match = recorded_index.get(_dual_basis_row_match_key(row))
        if not isinstance(match, dict):
            row["event_predicted_bearing_deg"] = None
            row["event_observed_bearing_deg"] = None
            row["event_residual_deg"] = None
            row["event_residual_abs_deg"] = None
            row["event_period_s"] = None
            row["event_phase_epoch_us"] = None
            row["event_phase_offset_deg"] = None
            row["event_sync_authority"] = None
            row["event_period_authority"] = None
            row["event_phase_basis"] = None
            row["event_anchor_icao"] = None
            row["event_reference_icao"] = None
            row["basis_mismatch"] = True
            row["basis_mismatch_reason"] = "missing_event_snapshot"
            row["basis_mismatch_reasons"] = ["missing_event_snapshot"]
            continue

        event_predicted = match.get("predicted_deg")
        event_observed = match.get("bearing_deg")
        event_residual = match.get("residual_deg")
        event_abs = abs(float(event_residual)) if _is_finite_number(event_residual) else None
        event_period_s = match.get("event_effective_period_s")
        event_phase_epoch = match.get("event_phase_epoch_us")
        event_phase_offset = match.get("event_phase_offset_deg")
        event_sync_authority = match.get("event_sync_authority")
        event_period_authority = match.get("event_period_authority")
        event_phase_basis = match.get("event_phase_basis")
        event_anchor_icao = match.get("event_phase_anchor_icao")
        event_reference_icao = match.get("event_reference_icao")

        row["event_predicted_bearing_deg"] = event_predicted
        row["event_observed_bearing_deg"] = event_observed
        row["event_residual_deg"] = event_residual
        row["event_residual_abs_deg"] = event_abs
        row["event_period_s"] = event_period_s
        row["event_phase_epoch_us"] = event_phase_epoch
        row["event_phase_offset_deg"] = event_phase_offset
        row["event_sync_authority"] = event_sync_authority
        row["event_period_authority"] = event_period_authority
        row["event_phase_basis"] = event_phase_basis
        row["event_anchor_icao"] = event_anchor_icao
        row["event_reference_icao"] = event_reference_icao

        reasons: list[str] = []
        if not isinstance(sync_state_payload, dict):
            reasons.append("missing_current_snapshot")
        else:
            if event_sync_authority != current_sync_authority:
                reasons.append("sync_authority_changed")
            if event_period_authority != current_period_authority:
                reasons.append("period_authority_changed")
            if event_phase_basis != current_phase_basis:
                reasons.append("phase_basis_changed")
            if _float_differs(event_phase_epoch, current_phase_epoch, tol=1e-6):
                reasons.append("phase_epoch_changed")
            if (
                _is_finite_number(event_phase_offset)
                and _is_finite_number(current_phase_offset)
                and abs(_circular_delta_deg(float(event_phase_offset), float(current_phase_offset)) or 0.0) > 1e-6
            ) or (
                (event_phase_offset is None) != (current_phase_offset is None)
            ):
                reasons.append("phase_offset_changed")
            if _float_differs(event_period_s, current_period_s, tol=_CANONICAL_PERIOD_INVARIANT_TOL_S):
                reasons.append("effective_period_changed")
            if event_anchor_icao != current_anchor_icao:
                reasons.append("anchor_changed")
            if event_reference_icao is not None and event_reference_icao != current_reference_icao:
                reasons.append("reference_changed")

        if not reasons:
            row["basis_mismatch"] = False
            row["basis_mismatch_reason"] = "none"
            row["basis_mismatch_reasons"] = []
        elif len(reasons) == 1:
            row["basis_mismatch"] = True
            row["basis_mismatch_reason"] = reasons[0]
            row["basis_mismatch_reasons"] = reasons
        else:
            row["basis_mismatch"] = True
            row["basis_mismatch_reason"] = "multiple"
            row["basis_mismatch_reasons"] = reasons


def _clone_sync_for_projection(
    sync: "LiveSyncState",
    *,
    period_s: float,
    period_base_s: float,
    phase_epoch_us: float | None = None,
    phase_offset_deg: float | None = None,
    source: str | None = None,
    usable: bool = True,
) -> "LiveSyncState":
    import dataclasses

    return dataclasses.replace(
        sync,
        period_s=float(period_s),
        period_base_s=float(period_base_s),
        base_period_s=float(period_base_s),
        period_delta_s=float(period_s) - float(period_base_s),
        effective_period_s=float(period_s),
        phase_epoch_us=float(phase_epoch_us) if phase_epoch_us is not None else sync.phase_epoch_us,
        phase_offset_deg=float(phase_offset_deg) if phase_offset_deg is not None else sync.phase_offset_deg,
        source=source or sync.source,
        usable=usable,
    )


def _emit_consistency_warning(iid: int | str | None, reason: str, suppress: bool = False) -> None:
    if suppress:
        return
    if reason in _EXPECTED_SHADOW_WARNINGS:
        log.debug("sync source consistency note for iid=%s: %s", iid, reason)
        return
    now = time.time()
    key = (iid or 0, reason)
    last = _consistency_warning_last_emitted.get(key, 0.0)
    if now - last < _CONSISTENCY_WARNING_THROTTLE_S:
        return
    _consistency_warning_last_emitted[key] = now
    log.warning("sync source consistency warning for iid=%s: %s", iid, reason)


def _derive_stage10_readiness_fields(payload: dict) -> dict:
    """Build a typed readiness summary from existing Stage 10 diagnostics.

    This is serialization-only attribution; it must not change runtime gating
    or promotion decisions.
    """
    operational_contract_error = str(payload.get("operational_contract_error") or "")
    if operational_contract_error:
        typed_readiness = build_stage10_readiness(payload)
        return {
            "readiness_state": "unavailable",
            "readiness_reason": operational_contract_error,
            "readiness_blocking_gate": "go_operational.contract_valid",
            "readiness_source_fields": ["operational_contract_error"],
            "readiness": typed_readiness,
            "period_readiness": typed_readiness["period"],
            "phase_readiness": typed_readiness["phase"],
        }

    operational_contract = payload.get("operational_contract")
    if isinstance(operational_contract, dict):
        state = str(operational_contract.get("readiness_state") or "")
        reason = str(operational_contract.get("readiness_reason") or "")
        blocking_gate = str(operational_contract.get("readiness_blocking_gate") or "")
        if state and reason:
            typed_readiness = build_stage10_readiness(payload)
            return {
                "readiness_state": state,
                "readiness_reason": reason,
                "readiness_blocking_gate": blocking_gate or None,
                "readiness_source_fields": ["operational_contract"],
                "readiness": typed_readiness,
                "period_readiness": typed_readiness["period"],
                "phase_readiness": typed_readiness["phase"],
            }

    typed_readiness = build_stage10_readiness(payload)
    raw_blocking_gate = str(payload.get("go_operational_blocking_gate") or payload.get("blocking_gate") or "")
    handoff_state = str(payload.get("handoff_state") or "")
    handoff_reason = str(payload.get("handoff_reason") or "")
    holdover = bool(payload.get("holdover"))
    holdover_reason = str(payload.get("holdover_reason") or "")
    sync_unusable_reason = str(payload.get("go_sync_unusable_reason") or "")
    refinement_status = str(
        payload.get("operational_period_refinement_status")
        or payload.get("period_refinement_status")
        or payload.get("refinement_status")
        or ""
    )
    contamination_state = str(payload.get("contamination_state") or "")
    stale_evidence = bool(payload.get("stale_go_evidence_effective"))
    go_operational_active = bool(payload.get("go_operational_active"))
    go_operational_enabled = bool(payload.get("go_operational_enabled"))
    phase_blocking_gate = str(payload.get("phase_blocking_gate") or payload.get("phase_authority_blocking_gate") or "")
    phase_blocking_reason = str(payload.get("phase_blocking_reason") or payload.get("phase_authority_blocking_reason") or "")
    source_fields: list[str] = []

    def _result(state: str, reason: str, *fields: str) -> dict:
        for field in fields:
            if field and field not in source_fields:
                source_fields.append(field)
        return {
            "readiness_state": state,
            "readiness_reason": reason,
            "readiness_blocking_gate": raw_blocking_gate or None,
            "readiness_source_fields": source_fields,
            "readiness": typed_readiness,
            "period_readiness": typed_readiness["period"],
            "phase_readiness": typed_readiness["phase"],
        }

    if go_operational_active:
        return _result("operational", "go_runtime_operational", "go_operational_active", "handoff_state")
    if holdover or handoff_state == "HOLDOVER" or raw_blocking_gate == "go_readiness.go_not_holdover":
        reason = (
            str(payload.get("holdover_exit_first_failed_gate") or "")
            or holdover_reason
            or handoff_reason
            or "go_holdover"
        )
        return _result("holdover", reason, "holdover", "holdover_reason", "holdover_exit_first_failed_gate")
    if sync_unusable_reason or raw_blocking_gate == "go_readiness.go_sync_state_usable":
        return _result(
            "sync_unusable",
            sync_unusable_reason or handoff_reason or "go_sync_unusable",
            "go_sync_unusable_reason",
            "go_operational_blocking_gate",
        )
    if raw_blocking_gate in {"go_readiness_hysteresis", "go_readiness.go_readiness_hysteresis"}:
        if handoff_reason == "go_ready_hysteresis_not_started":
            return _result("hysteresis_not_started", handoff_reason, "handoff_reason", "go_operational_blocking_gate")
        return _result(
            "pending_hysteresis",
            handoff_reason or "go_ready_pending_hysteresis",
            "handoff_reason",
            "go_operational_ready_streak",
            "go_operational_promotion_threshold",
        )
    if (
        raw_blocking_gate == "go_readiness.go_refinement_history_sufficient"
        or handoff_reason in {"go_refinement_history_insufficient", "insufficient_history"}
        or refinement_status == "insufficient_history"
    ):
        return _result(
            "refinement_history_insufficient",
            handoff_reason or "go_refinement_history_insufficient",
            "period_refinement_status",
            "go_operational_blocking_gate",
        )
    if go_operational_enabled and (
        raw_blocking_gate == "go_readiness.fit_inlier_ratio_ok"
        or str(payload.get("fit_inlier_ratio_state") or "") in {
            "missing_fit_inlier_ratio",
            "insufficient_fit_observations",
            "fit_inlier_ratio_too_low",
        }
    ):
        return _result(
            "fit_inlier_ratio_insufficient",
            str(payload.get("fit_inlier_ratio_reason") or handoff_reason or "fit_inlier_ratio_not_ready"),
            "fit_inlier_ratio_ok",
            "fit_inlier_ratio_state",
            "fit_inlier_ratio_reason",
            "go_operational_blocking_gate",
        )
    if "contributing_icaos" in raw_blocking_gate or handoff_reason in {"insufficient_contributing_icaos", "insufficient_support"}:
        return _result("insufficient_contributing_icaos", handoff_reason or "insufficient_contributing_icaos", "handoff_reason")
    if raw_blocking_gate == "go_readiness.slope_converged" or handoff_reason == "slope_not_converged":
        slope_reason = (
            str(payload.get("slope_not_converged_subreason") or "")
            or str(payload.get("slope_regression_fail_reason") or "")
            or str(payload.get("slope_near_zero_fail_reason") or "")
            or handoff_reason
            or "slope_not_converged"
        )
        return _result("slope_not_converged", slope_reason, "slope_not_converged_subreason", "go_operational_blocking_gate")
    if raw_blocking_gate == "go_readiness.go_evidence_fresh" or handoff_reason == "stale_go_evidence" or stale_evidence:
        return _result("stale_evidence", "stale_go_evidence", "stale_go_evidence_effective", "go_operational_blocking_gate")
    if (
        raw_blocking_gate in {"go_readiness.contamination_free", "go_readiness.go_contamination_state"}
        or handoff_reason in {"contamination_detected", "multi_family_possible", "contaminated"}
        or contamination_state in {"multi_family_possible", "contaminated"}
    ):
        return _result(
            "contamination_blocked",
            handoff_reason or "contamination_detected",
            "contamination_state",
            "contamination_reason",
            "go_operational_blocking_gate",
        )
    if raw_blocking_gate.startswith("phase_readiness.") or phase_blocking_gate:
        return _result(
            "phase_not_ready",
            phase_blocking_reason or handoff_reason or "phase_basis_not_supported",
            "phase_blocking_gate",
            "phase_blocking_reason",
        )
    if handoff_state in {"BOOTSTRAPPING_PY", "BASE_PERIOD_READY"}:
        return _result("bootstrap", handoff_reason or "insufficient_history", "handoff_state", "handoff_reason")
    if not go_operational_enabled:
        return _result("unavailable", handoff_reason or "operational_refiner_disabled", "go_operational_enabled")
    return _result("unknown", handoff_reason or "go_state_unclassified", "handoff_state", "handoff_reason")


_OPERATIONAL_IID_VERSION = "radar_operational_iid_v1"
_OPERATIONAL_READINESS_STATES = frozenset({
    "unavailable",
    "sync_unusable",
    "base_only",
    "candidate_refining",
    "candidate_observing",
    "candidate_verifying",
    "refined_degraded",
    "holdover",
    "pending_hysteresis",
    "hysteresis_not_started",
    "operational",
    "not_go_owned_yet",
})
_OPERATIONAL_HANDOFF_STATES = frozenset({
    "UNAVAILABLE",
    "BOOTSTRAPPING_PY",
    "BASE_PERIOD_READY",
    "GO_REFINING",
    "GO_REFINED_READY",
    "HOLDOVER",
})
_OPERATIONAL_AUTHORITIES = frozenset({
    "unavailable",
    "py_base",
    "py_bootstrap",
    "go_refined",
    "go_runtime",
    "holdover",
})


def _normalise_operational_iid_contract(
    entry: object,
    *,
    expected_iid: int,
    expected_revision: int,
) -> dict | None:
    """Validate and detach the Go-authored operational IID contract."""
    if not isinstance(entry, dict) or entry.get("v") != _OPERATIONAL_IID_VERSION:
        return None
    try:
        iid = int(entry["i"])
        revision = int(entry["rv"])
        updated_at = float(entry["ts"])
        if iid != expected_iid or revision != expected_revision:
            return None
        if not _math.isfinite(updated_at) or updated_at < 0.0:
            return None

        readiness_state = str(entry["rs"])
        readiness_reason = str(entry["rr"])
        blocking_gate = str(entry.get("bg") or "")
        handoff_state = str(entry["hs"])
        period_authority = str(entry["pa"])
        sync_authority = str(entry["sa"])
        phase_authority = str(entry["pha"])
        phase_basis = str(entry["pb"])
        if readiness_state not in _OPERATIONAL_READINESS_STATES or not readiness_reason:
            return None
        if handoff_state not in _OPERATIONAL_HANDOFF_STATES:
            return None
        if any(
            authority not in _OPERATIONAL_AUTHORITIES
            for authority in (period_authority, sync_authority, phase_authority)
        ):
            return None
        if phase_basis not in {"unavailable", "anchor_relative"}:
            return None

        def _period(key: str) -> float | None:
            value = entry.get(key)
            if value is None:
                return None
            parsed = float(value)
            if not _math.isfinite(parsed) or parsed <= 0.0:
                raise ValueError(key)
            return parsed

        owner_enabled = entry.get("oe")
        operational = entry.get("ok")
        usable = entry.get("u")
        holdover = entry.get("h")
        phase_timing_usable = entry.get("pt")
        phase_absolute = entry.get("abs")
        if any(
            not isinstance(value, bool)
            for value in (
                owner_enabled,
                operational,
                usable,
                holdover,
                phase_timing_usable,
                phase_absolute,
            )
        ):
            return None
        if phase_absolute:
            return None

        phase_epoch_us = entry.get("pe")
        phase_offset_deg = entry.get("po")
        if phase_timing_usable:
            phase_epoch_us = float(phase_epoch_us)
            phase_offset_deg = float(phase_offset_deg)
            if (
                phase_basis != "anchor_relative"
                or not _math.isfinite(phase_epoch_us)
                or phase_epoch_us <= 0.0
                or not _math.isfinite(phase_offset_deg)
            ):
                return None
        elif phase_epoch_us is not None or phase_offset_deg is not None or phase_basis != "unavailable":
            return None

        expected_operational = owner_enabled and readiness_state == "operational"
        expected_holdover = owner_enabled and readiness_state == "holdover"
        if operational != expected_operational or usable != expected_operational:
            return None
        if holdover != expected_holdover:
            return None
        if operational and (
            period_authority != "go_refined"
            or sync_authority != "go_runtime"
        ):
            return None
        if holdover and (
            usable
            or any(
                authority != "holdover"
                for authority in (period_authority, sync_authority, phase_authority)
            )
        ):
            return None
        if owner_enabled and not operational and not holdover and any(
            authority != "unavailable"
            for authority in (period_authority, sync_authority, phase_authority)
        ):
            return None
        if not owner_enabled:
            if (
                readiness_state != "unavailable"
                or readiness_reason != "operational_refiner_disabled"
                or blocking_gate != "go_operational.enabled"
                or handoff_state != "BOOTSTRAPPING_PY"
            ):
                return None
            legacy_authorities = (
                (period_authority, sync_authority, phase_authority)
                in {
                    ("unavailable", "unavailable", "unavailable"),
                    ("py_base", "py_bootstrap", "py_bootstrap"),
                }
            )
            if not legacy_authorities:
                return None

        reference_icao = int(entry["rc"]) if entry.get("rc") is not None else None
        if reference_icao is not None and not 0 <= reference_icao <= 0xFFFFFF:
            return None

        return {
            "version": _OPERATIONAL_IID_VERSION,
            "iid": iid,
            "revision": revision,
            "rotation_status": str(entry.get("st") or ""),
            "base_period_s": _period("bp"),
            "candidate_period_s": _period("cp"),
            "locked_period_s": _period("lp"),
            "operational_period_s": _period("op"),
            "period_source": str(entry.get("ps") or ""),
            "reference_icao": reference_icao,
            "readiness_state": readiness_state,
            "readiness_reason": readiness_reason,
            "readiness_blocking_gate": blocking_gate or None,
            "owner_enabled": owner_enabled,
            "operational": operational,
            "handoff_state": handoff_state,
            "period_authority": period_authority,
            "sync_authority": sync_authority,
            "phase_authority": phase_authority,
            "usable": usable,
            "holdover": holdover,
            "phase_basis": phase_basis,
            "phase_epoch_us": phase_epoch_us,
            "phase_offset_deg": phase_offset_deg,
            "phase_timing_usable": phase_timing_usable,
            "phase_absolute": False,
            "updated_at": updated_at,
        }
    except (KeyError, TypeError, ValueError, OverflowError):
        return None


def _go_sync_entry_from_operational_contract(
    contract: dict,
    previous: dict | None = None,
) -> dict:
    """Adapt the canonical live DTO to the existing internal sync model."""
    operational_period_s = contract.get("operational_period_s")
    base_period_s = contract.get("base_period_s")
    period_delta_s = None
    if operational_period_s is not None and base_period_s is not None:
        period_delta_s = float(operational_period_s) - float(base_period_s)
    entry = dict(previous or {})
    entry.update({
        "period_s": operational_period_s,
        "phase_epoch_us": contract.get("phase_epoch_us"),
        "phase_offset_deg": contract.get("phase_offset_deg"),
        "usable": bool(contract.get("usable")),
        "holdover": bool(contract.get("holdover")),
        "last_updated": contract.get("updated_at"),
        "period_source": contract.get("period_source"),
        "base_period_s": base_period_s,
        "period_delta_s": period_delta_s,
        "effective_period_s": operational_period_s,
        "candidate_effective_period_s": contract.get("candidate_period_s"),
        "locked_effective_period_s": contract.get("locked_period_s"),
        "operational_effective_period_s": operational_period_s,
        "operational_period_source": contract.get("period_source"),
        "go_readiness_state": contract.get("readiness_state"),
        "go_readiness_reason": contract.get("readiness_reason"),
        "go_readiness_blocking_gate": contract.get("readiness_blocking_gate"),
        "operational_contract": contract,
    })
    return entry


_SYNC_FIELD_SOURCE_MARKERS = {
    "readiness_state": "python_derived",
    "readiness_reason": "python_derived",
    "go_operational_blocking_gate": "python_derived",
    "handoff_state": "python_derived",
    "handoff_reason": "python_derived",
    "contamination_state": "python_derived",
    "family_id": "python_derived",
    "family_role": "python_derived",
    "residual_class": "python_derived",
    "classifier_input": "python_derived",
    "chart_only_diagnostic": "python_derived",
    "df11_verification_state": "python_debug_shadow",
    "df11_refined_better_than_base": "python_debug_shadow",
    "df11_verification_confidence": "python_debug_shadow",
    "df11_verification_blocker_if_enforced": "python_debug_shadow",
    "phase_basis": "python_derived",
    "phase_authority": "python_derived",
    "localisation_safe_phase": "python_derived",
    "go_readiness_state": "go_authoritative",
    "go_readiness_reason": "go_authoritative",
    "go_readiness_blocking_gate": "go_authoritative",
    "go_readiness_source_version": "go_authoritative",
    "go_df11_verification_state": "go_authoritative",
    "go_df11_verification_reason": "go_authoritative",
    "go_df11_verification_confidence": "go_authoritative",
    "go_df11_verification_sample_count": "go_authoritative",
    "go_df11_verification_window_s": "go_authoritative",
    "go_df11_verification_base_alignment_score": "go_authoritative",
    "go_df11_verification_candidate_alignment_score": "go_authoritative",
    "go_df11_verification_score_delta": "go_authoritative",
    "go_df11_alignment_delta": "go_authoritative",
    "go_df11_base_on_time_count": "go_authoritative",
    "go_df11_candidate_on_time_count": "go_authoritative",
    "go_df11_base_residual_spread_deg": "go_authoritative",
    "go_df11_candidate_residual_spread_deg": "go_authoritative",
    "go_df11_verification_candidate_better_than_base": "go_authoritative",
    "refined_state": "go_authoritative",
    "refined_state_reason": "go_authoritative",
    "candidate_delta_s": "go_authoritative",
    "candidate_effective_period_s": "go_authoritative",
    "locked_delta_s": "go_authoritative",
    "locked_effective_period_s": "go_authoritative",
    "drift_delta_s": "go_authoritative",
    "operational_effective_period_s": "go_authoritative",
    "operational_period_source": "go_authoritative",
    "candidate_delta_drives_operational_period": "go_authoritative",
    "refined_lock_epoch_us": "go_authoritative",
    "refined_lock_age_s": "go_authoritative",
    "refined_lock_acquired": "go_authoritative",
    "refined_lock_lost": "go_authoritative",
    "refined_lock_reason": "go_authoritative",
    "refined_lock_lost_reason": "go_authoritative",
    "refined_lock_df11_score_delta": "go_authoritative",
    "refined_lock_df11_sample_count": "go_authoritative",
    "refined_lock_candidate_delta_s": "go_authoritative",
    "refined_lock_locked_delta_s": "go_authoritative",
    "refined_lock_candidate_locked_delta_diff_s": "go_authoritative",
    "refined_lock_demote_to_base": "go_authoritative",
    "refined_degraded_reason": "go_authoritative",
    "go_holdover_active": "go_authoritative",
    "go_holdover_reason": "go_authoritative",
    "go_holdover_entered_ts": "go_authoritative",
    "go_holdover_age_s": "go_authoritative",
    "go_reacquire_exit_decision": "go_authoritative",
    "go_reacquire_exit_decision_reason": "go_authoritative",
    "go_reacquire_first_failed_gate": "go_authoritative",
    "go_reacquire_hidden_gate_name": "go_authoritative",
    "go_reacquire_temporal_pending": "go_authoritative",
    "go_reacquire_valid_ref_icao": "go_authoritative",
    "go_reacquire_ref_position_present": "go_authoritative",
    "go_reacquire_ref_pos_age_s": "go_authoritative",
    "go_reacquire_ref_pos_age_limit_s": "go_authoritative",
    "go_reacquire_ref_pos_fresh": "go_authoritative",
    "go_reacquire_n_aircraft": "go_authoritative",
    "go_reacquire_min_aircraft": "go_authoritative",
    "go_reacquire_aircraft_count_ok": "go_authoritative",
    "go_reacquire_support_obs_count": "go_authoritative",
    "go_reacquire_support_icao_count": "go_authoritative",
    "go_reacquire_fit_support_ok": "go_authoritative",
    "go_reacquire_hard_reject_streak": "go_authoritative",
    "go_reacquire_min_hard_reject_streak": "go_authoritative",
    "go_reacquire_hard_reject_condition_ok": "go_authoritative",
    "go_operational_ready_streak": "go_authoritative",
    "go_operational_promotion_threshold": "go_authoritative",
    "go_operational_hysteresis_decision": "go_authoritative",
    "go_operational_hysteresis_reason": "go_authoritative",
    "go_operational_hysteresis_blocking": "go_authoritative",
    "go_operational_hysteresis_required_consecutive": "go_authoritative",
    "go_operational_hysteresis_current_consecutive": "go_authoritative",
    "go_operational_hysteresis_gate_ready": "go_authoritative",
    "go_operational_hysteresis_gate_reason": "go_authoritative",
}

_SYNC_FIELD_SOURCE_MARKER_TAXONOMY = [
    "go_authoritative",
    "python_derived",
    "python_compat_fallback",
    "python_debug_shadow",
    "offline_tool_only",
]


def _annotate_sync_field_sources(payload: dict) -> dict:
    markers = dict(_SYNC_FIELD_SOURCE_MARKERS)
    if not payload.get("go_readiness_source_version"):
        for field in (
            "go_readiness_state",
            "go_readiness_reason",
            "go_readiness_blocking_gate",
            "go_readiness_source_version",
            "go_df11_verification_state",
            "go_df11_verification_reason",
            "go_operational_ready_streak",
            "go_operational_promotion_threshold",
            "go_operational_hysteresis_decision",
            "go_operational_hysteresis_reason",
            "go_operational_hysteresis_blocking",
            "go_operational_hysteresis_required_consecutive",
            "go_operational_hysteresis_current_consecutive",
            "go_operational_hysteresis_gate_ready",
            "go_operational_hysteresis_gate_reason",
        ):
            markers[field] = "python_compat_fallback"
    payload["field_source_markers"] = markers
    payload["field_source_marker_version"] = "sync_field_sources_stage_a_v1"
    payload["field_source_marker_taxonomy"] = list(_SYNC_FIELD_SOURCE_MARKER_TAXONOMY)
    return payload


def _derive_go_readiness_compat_fields(entry: dict) -> dict:
    if not isinstance(entry, dict):
        return {}
    if str(entry.get("go_readiness_source_version") or "").strip():
        return {}

    def _text(key: str) -> str:
        return str(entry.get(key) or "").strip()

    holdover = bool(entry.get("go_holdover_active", entry.get("holdover", False)))
    if holdover:
        return {
            "go_readiness_state": "holdover",
            "go_readiness_reason": (
                _text("go_reacquire_first_failed_gate")
                or _text("go_holdover_reason")
                or _text("holdover_reason")
                or "go_holdover"
            ),
            "go_readiness_blocking_gate": "go_readiness.go_not_holdover",
        }

    refined_state = _text("refined_state")
    refined_reason = _text("refined_state_reason")
    if refined_state == "CANDIDATE_REFINING":
        return {
            "go_readiness_state": "candidate_refining",
            "go_readiness_reason": refined_reason or "candidate_refining",
            "go_readiness_blocking_gate": "go_readiness.refined_state_locked",
        }
    if refined_state == "CANDIDATE_OBSERVING":
        return {
            "go_readiness_state": "candidate_observing",
            "go_readiness_reason": (
                _text("candidate_internal_gate_first_failed")
                or _text("candidate_observing_reason")
                or refined_reason
                or "candidate_internal_gates_pending"
            ),
            "go_readiness_blocking_gate": "go_readiness.candidate_internal_gates",
        }
    if refined_state == "CANDIDATE_VERIFYING":
        df11_state = _text("go_df11_verification_state")
        df11_confidence = _text("go_df11_verification_confidence")
        reason = refined_reason
        if df11_state in {"", "unavailable", "insufficient_data"}:
            reason = "df11_verification_pending"
        elif df11_state == "refined_worse":
            reason = "df11_refined_worse_than_base"
        elif df11_confidence == "low":
            reason = "df11_verification_low_confidence"
        if not reason:
            reason = "df11_verification_pending"
        return {
            "go_readiness_state": "candidate_verifying",
            "go_readiness_reason": reason,
            "go_readiness_blocking_gate": "go_readiness.df11_verified",
        }

    go_sync_unusable_reason = _text("go_sync_unusable_reason")
    if go_sync_unusable_reason:
        return {
            "go_readiness_state": "sync_unusable",
            "go_readiness_reason": go_sync_unusable_reason,
            "go_readiness_blocking_gate": "go_readiness.go_sync_state_usable",
        }
    if entry.get("go_sync_usable_quality_ok") is False:
        return {
            "go_readiness_state": "sync_unusable",
            "go_readiness_reason": "quality_below_threshold",
            "go_readiness_blocking_gate": "go_readiness.go_sync_state_usable",
        }
    if entry.get("go_sync_usable_period_agrees") is False:
        return {
            "go_readiness_state": "sync_unusable",
            "go_readiness_reason": _text("go_sync_usable_period_reject_reason") or "period_disagreement",
            "go_readiness_blocking_gate": "go_readiness.go_sync_state_usable",
        }
    if entry.get("go_sync_usable_strict_gate_pass") is False:
        return {
            "go_readiness_state": "sync_unusable",
            "go_readiness_reason": "strict_gate_failed",
            "go_readiness_blocking_gate": "go_readiness.go_sync_state_usable",
        }

    ready_like = (
        _text("period_refinement_status") == "stable"
        and entry.get("go_sync_usable_quality_ok") is True
        and entry.get("go_sync_usable_holdover_ok") is True
        and entry.get("go_sync_usable_period_agrees") is True
        and entry.get("go_sync_usable_strict_gate_pass") is True
    )
    base_period_s = entry.get("base_period_s")
    if ready_like and refined_state in {"", "REFINED_LOCKED", "REFINED_DRIFT_TRACKING"}:
        return {}
    if not _is_finite_number(base_period_s) or float(base_period_s) <= 0.0:
        return {
            "go_readiness_state": "unavailable",
            "go_readiness_reason": "base_period_unavailable",
            "go_readiness_blocking_gate": "go_readiness.base_period_available",
        }
    if refined_state in {"", "BASE_ONLY"}:
        return {
            "go_readiness_state": "base_only",
            "go_readiness_reason": refined_reason or "candidate_not_locked",
            "go_readiness_blocking_gate": "go_readiness.refined_state_locked",
        }
    if refined_state == "REFINED_DEGRADED":
        return {
            "go_readiness_state": "refined_degraded",
            "go_readiness_reason": _text("refined_degraded_reason") or refined_reason or "refined_degraded",
            "go_readiness_blocking_gate": "go_readiness.refined_state_healthy",
        }
    if refined_state == "HOLDOVER":
        return {
            "go_readiness_state": "holdover",
            "go_readiness_reason": (
                _text("go_reacquire_first_failed_gate")
                or _text("go_holdover_reason")
                or _text("holdover_reason")
                or "go_holdover"
            ),
            "go_readiness_blocking_gate": "go_readiness.go_not_holdover",
        }
    return {}


def _annotate_readiness_source_comparison(payload: dict) -> dict:
    python_state = payload.get("readiness_state")
    python_reason = payload.get("readiness_reason")
    go_state = payload.get("go_readiness_state")
    go_reason = payload.get("go_readiness_reason")
    if not go_state:
        go_state = "unavailable"
    if not go_reason:
        go_reason = "go_readiness_fields_absent"

    payload["python_readiness_state"] = python_state
    payload["python_readiness_reason"] = python_reason
    payload["go_readiness_state"] = go_state
    payload["go_readiness_reason"] = go_reason
    mismatch = bool((python_state, python_reason) != (go_state, go_reason))
    payload["readiness_source_mismatch"] = mismatch
    if mismatch:
        payload["readiness_source_mismatch_reason"] = (
            f"python={python_state or 'none'}:{python_reason or 'none'};"
            f"go={go_state or 'none'}:{go_reason or 'none'}"
        )
    else:
        payload["readiness_source_mismatch_reason"] = None
    python_holdover_reason = payload.get("holdover_reason")
    go_holdover_reason = payload.get("go_holdover_reason")
    python_reacquire_first_failed_gate = payload.get("holdover_exit_first_failed_gate")
    go_reacquire_first_failed_gate = payload.get("go_reacquire_first_failed_gate")
    payload["python_holdover_reason"] = python_holdover_reason
    payload["go_holdover_reason"] = go_holdover_reason
    payload["holdover_reason_source_mismatch"] = bool(
        go_holdover_reason not in (None, "") and python_holdover_reason != go_holdover_reason
    )
    payload["python_reacquire_first_failed_gate"] = python_reacquire_first_failed_gate
    payload["go_reacquire_first_failed_gate"] = go_reacquire_first_failed_gate
    payload["reacquire_gate_source_mismatch"] = bool(
        go_reacquire_first_failed_gate not in (None, "")
        and python_reacquire_first_failed_gate != go_reacquire_first_failed_gate
    )
    python_hysteresis_decision = payload.get("go_operational_hysteresis_decision")
    go_hysteresis_decision = payload.get("go_operational_hysteresis_decision")
    python_ready_streak = payload.get("go_operational_ready_streak")
    go_ready_streak = payload.get("go_operational_ready_streak")
    python_promotion_threshold = payload.get("go_operational_promotion_threshold")
    go_promotion_threshold = payload.get("go_operational_promotion_threshold")
    if payload.get("go_readiness_source_version"):
        python_hysteresis_decision = payload.get("python_hysteresis_decision", python_hysteresis_decision)
        python_ready_streak = payload.get("python_ready_streak", python_ready_streak)
        python_promotion_threshold = payload.get("python_promotion_threshold", python_promotion_threshold)
    payload["python_hysteresis_decision"] = python_hysteresis_decision
    payload["go_hysteresis_decision"] = go_hysteresis_decision
    payload["python_ready_streak"] = python_ready_streak
    payload["go_ready_streak"] = go_ready_streak
    payload["python_promotion_threshold"] = python_promotion_threshold
    payload["go_promotion_threshold"] = go_promotion_threshold
    payload["hysteresis_source_mismatch"] = bool(
        go_hysteresis_decision not in (None, "")
        and (
            python_hysteresis_decision != go_hysteresis_decision
            or python_ready_streak != go_ready_streak
            or python_promotion_threshold != go_promotion_threshold
        )
    )
    return payload


def _annotate_sync_ownership_and_comparison(payload: dict) -> dict:
    _annotate_readiness_source_comparison(payload)
    python_df11_state = payload.get("df11_verification_state")
    go_df11_state = payload.get("go_df11_verification_state") or "unavailable"
    python_df11_alignment_delta = payload.get("df11_refined_alignment_delta")
    go_df11_alignment_delta = payload.get("go_df11_alignment_delta")
    payload["python_df11_verification_state"] = python_df11_state
    payload["go_df11_verification_state"] = go_df11_state
    payload["python_df11_alignment_delta"] = python_df11_alignment_delta
    payload["go_df11_alignment_delta"] = go_df11_alignment_delta
    payload["df11_verification_source_mismatch"] = bool(
        (python_df11_state or "unavailable") != go_df11_state
        or (
            python_df11_alignment_delta is not None
            and go_df11_alignment_delta is not None
            and abs(float(python_df11_alignment_delta) - float(go_df11_alignment_delta)) > 1.0
        )
    )
    _annotate_sync_field_sources(payload)
    return payload


def _live_sync_state_to_dict(
    sync: "LiveSyncState",
    go_sync: dict | None = None,
    py_shadow: dict | None = None,
    authority_transitions: list[dict] | None = None,
    go_refiner_operational_enabled: bool | None = None,
    manual_geographic_eval: dict | None = None,
    *,
    suppress_consistency_logging: bool = False,
) -> dict:
    """Serialise a LiveSyncState to a plain dict for API/verification payloads.

    Exposed phase metadata is anchor-relative/sweep-relative in current stages.
    Geographic/absolute radar beam direction is not available.
    """
    if go_refiner_operational_enabled is None:
        import config as _cfg
        go_refiner_operational_enabled = bool(getattr(_cfg, "RADAR_SYNC_GO_REFINER_OPERATIONAL", False))
    import dataclasses
    payload: dict = {}
    for field in dataclasses.fields(sync):
        try:
            value = getattr(sync, field.name)
        except Exception:
            if field.default_factory is not dataclasses.MISSING:
                value = field.default_factory()
            elif field.default is not dataclasses.MISSING:
                value = field.default
            else:
                value = None
        payload[field.name] = value
    source = str(getattr(sync, "source", "") or "")
    phase_anchor_status = str(getattr(sync, "phase_anchor_status", "") or "")
    phase_anchor_icao = getattr(sync, "phase_anchor_icao", None)
    phase_anchor_since_ts = getattr(sync, "phase_anchor_since_ts", None)
    raw_phase_status = str(getattr(sync, "phase_status", "") or "")

    # Use the typed phase_basis from LiveSyncState if populated; fall back to
    # deriving from anchor state for backward compatibility with states built
    # before the field was added.
    typed_phase_basis = str(getattr(sync, "phase_basis", "") or "")
    phase_basis_override_reason = getattr(sync, "phase_basis_override_reason", None)
    if typed_phase_basis in {"sweep_epoch_only", "anchor_relative", "geographic"}:
        phase_basis = typed_phase_basis
    elif phase_anchor_icao and phase_anchor_status in {"selected", "anchor_only"}:
        phase_basis = "anchor_relative"
        if phase_basis_override_reason is None:
            phase_basis_override_reason = "derived_from_anchor_state"
    else:
        phase_basis = "sweep_epoch_only"
        if phase_basis_override_reason is None:
            phase_basis_override_reason = "serialization_fallback_no_anchor"

    # Compute anchor age from the wall clock: if an anchor exists and we have
    # its selection timestamp, age is the wall-clock delta.  If no anchor
    # exists or the timestamp is missing, age is None so downstream gates
    # fail clearly.
    phase_anchor_age_s: float | None = None
    if phase_anchor_icao and phase_anchor_status in {"selected", "anchor_only"} and phase_anchor_since_ts is not None:
        try:
            phase_anchor_age_s = max(0.0, time.time() - float(phase_anchor_since_ts))
        except (TypeError, ValueError):
            phase_anchor_age_s = None

    def _to_finite_float(value: object) -> float | None:
        if not _is_finite_number(value):
            return None
        return float(value)

    sync_driving_fit_age_s = _to_finite_float(getattr(sync, "last_sync_driving_fit_observation_age_s", None))
    sync_driving_evidence_age_source = "sync.last_sync_driving_fit_observation_age_s" if sync_driving_fit_age_s is not None else None
    if sync_driving_fit_age_s is None and isinstance(go_sync, dict):
        sync_driving_fit_age_s = _to_finite_float(go_sync.get("last_sync_driving_fit_observation_age_s"))
        if sync_driving_fit_age_s is not None:
            sync_driving_evidence_age_source = "go_sync.last_sync_driving_fit_observation_age_s"
    if sync_driving_fit_age_s is None:
        sync_driving_fit_age_s = _to_finite_float(getattr(sync, "fit_epoch_last_observation_age_s", None))
        if sync_driving_fit_age_s is not None:
            sync_driving_evidence_age_source = "sync.fit_epoch_last_observation_age_s"
    if sync_driving_fit_age_s is None and isinstance(go_sync, dict):
        sync_driving_fit_age_s = _to_finite_float(go_sync.get("fit_epoch_last_observation_age_s"))
        if sync_driving_fit_age_s is not None:
            sync_driving_evidence_age_source = "go_sync.fit_epoch_last_observation_age_s"
    anchor_validation_age_s = _to_finite_float(getattr(sync, "anchor_last_validation_age_s", None))
    if anchor_validation_age_s is None and isinstance(go_sync, dict):
        anchor_validation_age_s = _to_finite_float(go_sync.get("anchor_last_validation_age_s"))
    if anchor_validation_age_s is None:
        anchor_validation_age_s = _to_finite_float(getattr(sync, "fit_epoch_last_observation_age_s", None))
    phase_evidence_age_s = (
        sync_driving_fit_age_s
        if sync_driving_fit_age_s is not None
        else anchor_validation_age_s
    )
    phase_evidence_age_source = (
        sync_driving_evidence_age_source
        if sync_driving_fit_age_s is not None
        else ("sync.anchor_last_validation_age_s" if anchor_validation_age_s is not None else None)
    )
    phase_evidence_fresh: bool | None = None
    burst_rows_absence_reason = ""
    if phase_basis in {"anchor_relative", "geographic"}:
        burst_rows_absence_reason = str(getattr(sync, "burst_rows_absence_reason", "") or "")
        if not burst_rows_absence_reason and isinstance(go_sync, dict):
            burst_rows_absence_reason = str(go_sync.get("burst_rows_absence_reason") or "")
        explicit_stale_absence = burst_rows_absence_reason in {"no_burst_sync_rows", "burst_rows_stale"}
        if phase_evidence_age_s is not None:
            phase_evidence_fresh = phase_evidence_age_s <= _PHASE_FRESH_MAX_AGE_S
        elif explicit_stale_absence:
            phase_evidence_fresh = False
        else:
            # Unknown evidence age is non-blocking here; explicit stale markers still block.
            phase_evidence_fresh = None
    phase_state_ts = _to_finite_float(getattr(sync, "last_sync_update_ts", None))

    # --- typed phase fields from the dataclass (populated by the updater) ---
    typed_phase_is_absolute = bool(getattr(sync, "phase_is_absolute", False))
    typed_phase_offset_geographic = getattr(sync, "phase_offset_geographic_deg", None)
    typed_phase_absolute_available = bool(getattr(sync, "phase_absolute_available", False))
    typed_phase_trust_reason = getattr(sync, "phase_trust_reason", None)

    # phase_absolute_available is explicit and conservative:
    # true only for geographic + absolute with finite geographic offset.
    typed_phase_basis = str(getattr(sync, "phase_basis", "") or "")
    phase_absolute_available = bool(
        typed_phase_absolute_available
        and typed_phase_basis == "geographic"
        and typed_phase_is_absolute
        and _is_finite_number(typed_phase_offset_geographic)
    )

    # phase_is_absolute mirrors phase_absolute_available by default.
    # A deliberately separate trust gate could be added later via a distinct
    # field (e.g. phase_geographic_trusted), but for now the two are coupled.
    phase_is_absolute = typed_phase_is_absolute or phase_absolute_available

    holdover = bool(getattr(sync, "holdover", False))
    period_s = float(getattr(sync, "period_s", 0.0) or 0.0)
    period_base_s = float(getattr(sync, "period_base_s", 0.0) or 0.0)
    has_period_delta = period_base_s > 0.0 and abs(period_s - period_base_s) > 1e-12

    period_delta_source = "none"
    effective_period_source = "none"

    fit_observation_count = int(getattr(sync, "fit_total_observations", 0) or 0)
    fit_span_raw = getattr(sync, "fit_span_s", None)
    fit_span_s = float(fit_span_raw) if fit_span_raw is not None else None
    if fit_observation_count <= 0:
        fit_span_s = None

    base_period_s: float | None = None
    effective_period_s: float | None = None
    period_delta_s: float | None = None
    period_authority = str(getattr(sync, "period_authority", "") or "unavailable")
    sync_authority = str(getattr(sync, "sync_authority", "") or "unavailable")
    phase_authority = str(getattr(sync, "phase_authority", "") or "unavailable")
    handoff_state = str(getattr(sync, "handoff_state", "") or "")
    handoff_reason = str(getattr(sync, "handoff_reason", "") or "")
    last_handoff_transition_ts = getattr(sync, "last_handoff_transition_ts", None)
    handoff_gate_failures = getattr(sync, "handoff_gate_failures", None) or {}
    period_refinement_status = str(getattr(sync, "period_refinement_status", "") or "").strip() or None

    usable = bool(getattr(sync, "usable", False))
    canonical_base = getattr(sync, "base_period_s", None)
    canonical_effective = getattr(sync, "effective_period_s", None)
    canonical_delta = getattr(sync, "period_delta_s", None)

    # Derive operational period fields from canonical or raw values.
    # This runs for both usable and non-usable states so diagnostics and
    # fallback authorities always have accessible period information.
    if _is_finite_number(canonical_base) and float(canonical_base) > 0.0:
        base_period_s = float(canonical_base)
    elif period_base_s > 0.0:
        base_period_s = period_base_s
    if _is_finite_number(canonical_effective) and float(canonical_effective) > 0.0:
        effective_period_s = float(canonical_effective)
    elif period_s > 0.0:
        effective_period_s = period_s
    if _is_finite_number(canonical_delta):
        period_delta_s = float(canonical_delta)
    elif base_period_s is not None and effective_period_s is not None:
        period_delta_s = effective_period_s - base_period_s

    # Accumulate consistency warnings across the serialisation pass; must
    # be defined before the if usable: block since the go_frame_sync fallback
    # path may append to it.
    consistency_warnings: list[str] = []

    if usable:
        if source == "go_frame_sync" and period_authority == "unavailable":
            # No explicit authority was set by _apply_go_handoff_state_locked.
            # This is a raw/uninitialised Go state; we must decide authority
            # explicitly rather than silently auto-promoting.
            if not go_refiner_operational_enabled:
                # Flag off: Go is diagnostic/shadow only.
                period_authority = "py_base" if effective_period_s is not None else "unavailable"
                sync_authority = "py_bootstrap" if effective_period_s is not None else "unavailable"
                if effective_period_s is not None:
                    consistency_warnings.append(
                        "go_frame_sync_unavailable_authority_fallback_py_base_flag_disabled"
                    )
            else:
                # Flag on: evaluate whether Go can become operational even
                # without an explicit handoff call. This path exists for
                # states produced outside the normal _ingest → _apply flow.
                go_effective_finite = (
                    go_sync is not None
                    and _finite_positive(go_sync.get("effective_period_s"))
                ) if go_sync else _finite_positive(effective_period_s)
                python_base_ok = _finite_positive(base_period_s)
                not_holdover = not holdover
                refined_state = str((go_sync or {}).get("refined_state") or "")
                refined_state_ok = (
                    refined_state in {"REFINED_LOCKED", "REFINED_DRIFT_TRACKING"}
                    if refined_state else True
                )
                fit_inlier_ratio_raw = (go_sync or {}).get("fit_inlier_ratio")
                if fit_inlier_ratio_raw is None:
                    fit_inlier_ratio_raw = getattr(sync, "fit_inlier_ratio", None)
                fit_inlier_ratio = (
                    float(fit_inlier_ratio_raw)
                    if _is_finite_number(fit_inlier_ratio_raw)
                    else None
                )
                fit_observation_count = int(
                    (go_sync or {}).get("fit_observation_count")
                    or getattr(sync, "fit_total_observations", 0)
                    or 0
                )
                fit_gate_ok = (
                    fit_inlier_ratio is not None
                    and fit_observation_count >= _GO_FIT_INLIER_MIN_OBSERVATIONS
                    and fit_inlier_ratio >= _GO_FIT_INLIER_RATIO_MIN
                )
                handoff_ready = (
                    str(getattr(sync, "handoff_state", "") or "") == "GO_REFINED_READY"
                )
                gates_ok = (
                    python_base_ok
                    and not_holdover
                    and refined_state_ok
                    and fit_gate_ok
                    and handoff_ready
                    and go_effective_finite
                )
                if gates_ok:
                    period_authority = "go_refined"
                    sync_authority = "go_runtime"
                else:
                    period_authority = "py_base" if python_base_ok else "py_bootstrap"
                    sync_authority = "py_bootstrap"
                    consistency_warnings.append(
                        "go_frame_sync_unavailable_authority_fallback_blocked"
                    )
            if period_refinement_status is None:
                period_refinement_status = "stable" if effective_period_s is not None else "unavailable"
        elif source == "multi_aircraft_burst" and period_authority == "unavailable":
            refined = bool(
                base_period_s is not None
                and effective_period_s is not None
                and abs(effective_period_s - base_period_s) > _CANONICAL_PERIOD_INVARIANT_TOL_S
            )
            period_authority = "py_refined" if refined else "py_base"
            sync_authority = "py_refined" if refined else "py_bootstrap"
            if period_refinement_status is None:
                if refined:
                    period_refinement_status = "stable"
                elif fit_observation_count > 0:
                    period_refinement_status = "refining"
                else:
                    period_refinement_status = "bootstrapping"
        elif source not in {"go_frame_sync", "multi_aircraft_burst"}:
            period_authority = "unavailable"
            sync_authority = "unavailable"
            if period_refinement_status is None:
                period_refinement_status = "diagnostic_only"
    else:
        period_refinement_status = period_refinement_status or "unavailable"

    if holdover:
        period_authority = "holdover"
        sync_authority = "holdover"
        phase_authority = "holdover"
        if not handoff_state:
            handoff_state = "HOLDOVER"
        if not handoff_reason:
            handoff_reason = "go_holdover" if source == "go_frame_sync" else "python_holdover"
        period_refinement_status = "holdover"
        if base_period_s is None or effective_period_s is None:
            base_period_s = None
            effective_period_s = None
            period_delta_s = None

    if period_authority == "unavailable":
        base_period_s = None
        effective_period_s = None
        period_delta_s = None

    if period_authority == "py_base":
        if base_period_s is not None:
            effective_period_s = base_period_s
        period_delta_s = 0.0 if base_period_s is not None else None
        period_delta_source = "none"
        effective_period_source = "python_simple_sync.period_base_s"
    elif period_authority == "py_refined":
        if base_period_s is not None and effective_period_s is not None:
            period_delta_s = effective_period_s - base_period_s
        period_delta_source = "python_simple_sync_delta" if period_delta_s is not None and abs(period_delta_s) > _CANONICAL_PERIOD_INVARIANT_TOL_S else "none"
        effective_period_source = (
            "python_simple_sync.period_s"
            if period_delta_source != "none"
            else "python_simple_sync.period_base_s"
        )
    elif period_authority == "go_refined":
        if base_period_s is not None and effective_period_s is not None and period_delta_s is None:
            period_delta_s = effective_period_s - base_period_s
        period_delta_source = "go_runtime_delta" if period_delta_s is not None and abs(period_delta_s) > _CANONICAL_PERIOD_INVARIANT_TOL_S else "none"
        effective_period_source = (
            "go_runtime.effective_period_s"
            if period_delta_source != "none"
            else "go_runtime.base_period_s"
        )
    elif period_authority in {"holdover", "unavailable"}:
        period_delta_source = "none"
        effective_period_source = "none"

    # When Go is operational authority, use Go's effective period from go_sync
    # rather than from the local sync state (which may be Python-written with
    # a different period_s when the feature flag is enabled).
    if period_authority == "go_refined" and go_sync:
        go_effective = go_sync.get("effective_period_s")
        if _is_finite_number(go_effective) and float(go_effective) > 0.0:
            effective_period_s = float(go_effective)

    if period_authority == "py_base" and effective_period_source.startswith("go_runtime"):
        consistency_warnings.append("operational_effective_period_source_demoted_from_go_runtime_for_py_base")
        effective_period_source = "python_simple_sync.period_base_s"
        period_delta_source = "none"
        period_delta_s = 0.0 if base_period_s is not None else None
        if base_period_s is not None:
            effective_period_s = base_period_s
    elif period_authority == "py_refined" and effective_period_source.startswith("go_runtime"):
        consistency_warnings.append("operational_effective_period_source_demoted_from_go_runtime_for_py_refined")
        effective_period_source = "python_simple_sync.period_s"
        period_delta_source = "python_simple_sync_delta" if period_delta_s is not None and abs(period_delta_s) > _CANONICAL_PERIOD_INVARIANT_TOL_S else "none"
    elif period_authority != "go_refined" and period_delta_source == "go_runtime_delta":
        consistency_warnings.append("operational_period_delta_source_demoted_from_go_runtime_delta")
        period_delta_source = "none" if period_authority == "py_base" else "python_simple_sync_delta" if period_authority == "py_refined" else "none"
    for warning in consistency_warnings:
        _emit_consistency_warning(getattr(sync, "iid", None), warning, suppress=suppress_consistency_logging)

    if (
        base_period_s is not None
        and effective_period_s is not None
        and period_delta_s is not None
    ):
        delta_mismatch_s = (base_period_s + period_delta_s) - effective_period_s
        if abs(delta_mismatch_s) > _CANONICAL_PERIOD_INVARIANT_TOL_S:
            global _canonical_period_invariant_mismatch_count
            _canonical_period_invariant_mismatch_count += 1
            _emit_consistency_warning(
                getattr(sync, "iid", None),
                f"canonical_period_invariant_mismatch_base={base_period_s}_delta={period_delta_s}_effective={effective_period_s}_mismatch={delta_mismatch_s}_count={_canonical_period_invariant_mismatch_count}",
                suppress=suppress_consistency_logging,
            )
            period_delta_s = effective_period_s - base_period_s

    if period_refinement_status is None:
        if period_authority == "go_refined":
            period_refinement_status = "stable"
        elif period_authority == "py_base":
            period_refinement_status = "bootstrapping"
        elif period_authority == "py_refined":
            period_refinement_status = "stable"
        else:
            period_refinement_status = "unavailable"

    slope_sign_convention = None
    source_name = str(getattr(sync, "source", "") or "")
    if source_name in {"multi_aircraft_burst", "go_frame_sync"}:
        slope_sign_convention = "observed_minus_predicted"
    explicit_sign = str(getattr(sync, "slope_sign_convention", "") or "").strip()
    if explicit_sign:
        slope_sign_convention = explicit_sign

    operational_has_python_fit = source == "multi_aircraft_burst"
    operational_fit_total_observations = (
        int(getattr(sync, "fit_total_observations", 0) or 0)
        if operational_has_python_fit else None
    )
    operational_fit_eligible_observations = (
        int(getattr(sync, "fit_eligible_observations", 0) or 0)
        if operational_has_python_fit else None
    )
    operational_period_refinement_status = period_refinement_status
    operational_refinement_unavailable_reason = None
    if operational_period_refinement_status in {"unavailable", "diagnostic_only"}:
        operational_refinement_unavailable_reason = handoff_reason or "operational_refiner_unavailable"
    elif operational_period_refinement_status == "holdover":
        operational_refinement_unavailable_reason = handoff_reason or "holdover"
    elif not operational_has_python_fit and period_authority in {"py_base", "py_refined"}:
        operational_refinement_unavailable_reason = "python_fit_state_not_live"

    phase_offset_basis = {
        "sweep_epoch_only": "sweep_epoch",
        "anchor_relative": "anchor_relative",
        "geographic": "geographic",
    }.get(phase_basis, "unavailable")

    blocking_gate = getattr(sync, "blocking_gate", None)
    phase_blocking_gate_raw = getattr(sync, "phase_blocking_gate", None)
    phase_blocking_reason = getattr(sync, "phase_blocking_reason", None)
    phase_blocking_gate = (
        f"phase_readiness.{phase_blocking_gate_raw}"
        if phase_blocking_gate_raw and not str(phase_blocking_gate_raw).startswith("phase_readiness.")
        else phase_blocking_gate_raw
    )
    effective_handoff_state = handoff_state
    effective_handoff_reason = handoff_reason
    go_operational_blocking_gate = None
    go_operational_blocking_reason = None
    stage10_ready_like_mapping_seen = False
    stage10_ready_like_mapping_result = None
    stage10_ready_like_mapping_source = None
    stage10_unclassified_final_fallback = False
    stage10_unclassified_final_fallback_reason = None
    stage10_eval_readylike_not_started_candidate = None
    stage10_eval_go_sync_usable_quality_ok = None
    stage10_eval_go_sync_usable_holdover_ok = None
    stage10_eval_go_sync_usable_period_agrees = None
    stage10_eval_go_sync_usable_strict_gate_pass = None
    stage10_eval_go_diag_refinement_status = None
    stage10_eval_used_diag_usable_fallback = None

    is_active_go_operational = (
        period_authority == "go_refined"
        and sync_authority == "go_runtime"
        and str(effective_handoff_state or "") == "GO_REFINED_READY"
    )

    # Stage 10: when operational mode is enabled, avoid generic diagnostic-shadow
    # fallback labels for non-active go_frame_sync states. If a concrete failed
    # gate exists in handoff_gate_failures, surface it as blocking_gate and use
    # its reason before applying legacy defaults.
    if source == "go_frame_sync" and go_refiner_operational_enabled:
        def _bool_or_none(value: object) -> bool | None:
            if value is None:
                return None
            if isinstance(value, bool):
                return value
            if isinstance(value, (int, float)):
                return bool(value)
            if isinstance(value, str):
                v = value.strip().lower()
                if v in {"true", "1", "yes", "on"}:
                    return True
                if v in {"false", "0", "no", "off"}:
                    return False
            # Handle non-primitive bool-like values (for example numpy/scalar wrappers)
            # by normalizing their string form.
            v = str(value).strip().lower()
            if v in {"true", "1", "yes", "on"}:
                return True
            if v in {"false", "0", "no", "off"}:
                return False
            return None

        def _resolve_usable_bool(primary: object, diagnostic: object) -> tuple[bool | None, bool]:
            """Return (value, used_diagnostic_fallback)."""
            primary_norm = _bool_or_none(primary)
            if primary_norm is not None:
                return primary_norm, False
            return _bool_or_none(diagnostic), True

        blocking_gate_is_unclassified_placeholder = str(blocking_gate or "") == "go_readiness.unclassified_state"
        blocking_gate_needs_source_prefix = bool(
            blocking_gate
            and str(blocking_gate) != "go_readiness_hysteresis"
            and not str(blocking_gate).startswith(("python_base.", "go_readiness.", "phase_readiness."))
        )
        if (
            not blocking_gate
            or blocking_gate_is_unclassified_placeholder
            or blocking_gate_needs_source_prefix
        ) and isinstance(handoff_gate_failures, dict):
            if blocking_gate_is_unclassified_placeholder or blocking_gate_needs_source_prefix:
                blocking_gate = None
            for section_name in ("python_base", "go_readiness", "phase_readiness"):
                gates = handoff_gate_failures.get(section_name) or {}
                if not isinstance(gates, dict):
                    continue
                selected = None
                for gate_name, gate_state in gates.items():
                    if not isinstance(gate_state, dict):
                        continue
                    if gate_state.get("passed") is False:
                        selected = (gate_name, gate_state)
                        break
                if selected is None:
                    continue
                gate_name, gate_state = selected
                candidate_gate = f"{section_name}.{gate_name}"
                if is_active_go_operational and candidate_gate.startswith("phase_readiness."):
                    # Phase-authority readiness may fail while Go period authority
                    # remains operational. Keep this out of Go blocking_gate.
                    if not phase_blocking_gate:
                        phase_blocking_gate = candidate_gate
                        phase_blocking_reason = str(gate_state.get("reason") or candidate_gate)
                    continue
                blocking_gate = candidate_gate
                if not effective_handoff_reason or str(effective_handoff_reason) == "go_state_unclassified":
                    effective_handoff_reason = str(gate_state.get("reason") or blocking_gate)
                break

        if not is_active_go_operational:
            handoff_reason_to_gate = {
                "go_sync_unusable": "go_readiness.go_sync_state_usable",
                "go_holdover": "go_readiness.go_not_holdover",
                "insufficient_contributing_icaos": "python_base.enough_icaos",
                "slope_not_converged": "go_readiness.go_slope_converged",
                "go_refinement_history_insufficient": "go_readiness.go_refinement_history_sufficient",
                "go_ready_pending_hysteresis": "go_readiness_hysteresis",
            }
            reason_key = str(effective_handoff_reason or "").strip()
            reason_is_unclassified_placeholder = reason_key == "go_state_unclassified"
            go_sync_unusable_reason = str(getattr(sync, "go_sync_unusable_reason", "") or "").strip()
            if not go_sync_unusable_reason and isinstance(go_sync, dict):
                go_sync_unusable_reason = str(go_sync.get("go_sync_unusable_reason") or "").strip()
            holdover_reason = str(getattr(sync, "holdover_reason", "") or "").strip()
            period_ref_status = str(period_refinement_status or "").strip()
            if isinstance(go_sync, dict):
                go_sync_period_ref_status = str(go_sync.get("period_refinement_status") or "").strip()
                if (
                    go_sync_period_ref_status in {"insufficient_history", "unavailable"}
                    or not period_ref_status
                    or period_ref_status == "unavailable"
                ):
                    period_ref_status = go_sync_period_ref_status or period_ref_status
            contamination_state = str(getattr(sync, "contamination_state", "") or "").strip()
            diag_go_sync_unusable_reason = str(getattr(sync, "go_diagnostic_go_sync_unusable_reason", "") or "").strip()
            go_diag_refinement_status = str((go_sync or {}).get("period_refinement_status") or "").strip() if isinstance(go_sync, dict) else ""
            if not go_diag_refinement_status:
                go_diag_refinement_status = str(getattr(sync, "period_refinement_status", "") or "").strip()
            go_refinement_status_for_ready = (
                go_diag_refinement_status
                or period_ref_status
                or str(period_refinement_status or "").strip()
            )
            primary_quality_ok = (
                (go_sync or {}).get("go_sync_usable_quality_ok")
                if isinstance(go_sync, dict) else getattr(sync, "go_sync_usable_quality_ok", None)
            )
            diag_quality_ok = (
                (go_sync or {}).get("go_diagnostic_go_sync_usable_quality_ok")
                if isinstance(go_sync, dict) and (go_sync or {}).get("go_diagnostic_go_sync_usable_quality_ok") is not None
                else getattr(sync, "go_diagnostic_go_sync_usable_quality_ok", None)
            )
            go_sync_usable_quality_ok, quality_used_diag = _resolve_usable_bool(primary_quality_ok, diag_quality_ok)

            primary_holdover_ok = (
                (go_sync or {}).get("go_sync_usable_holdover_ok")
                if isinstance(go_sync, dict) else getattr(sync, "go_sync_usable_holdover_ok", None)
            )
            diag_holdover_ok = (
                (go_sync or {}).get("go_diagnostic_go_sync_usable_holdover_ok")
                if isinstance(go_sync, dict) and (go_sync or {}).get("go_diagnostic_go_sync_usable_holdover_ok") is not None
                else getattr(sync, "go_diagnostic_go_sync_usable_holdover_ok", None)
            )
            go_sync_usable_holdover_ok, holdover_used_diag = _resolve_usable_bool(primary_holdover_ok, diag_holdover_ok)

            primary_period_agrees = (
                (go_sync or {}).get("go_sync_usable_period_agrees")
                if isinstance(go_sync, dict) else getattr(sync, "go_sync_usable_period_agrees", None)
            )
            diag_period_agrees = (
                (go_sync or {}).get("go_diagnostic_go_sync_usable_period_agrees")
                if isinstance(go_sync, dict) and (go_sync or {}).get("go_diagnostic_go_sync_usable_period_agrees") is not None
                else getattr(sync, "go_diagnostic_go_sync_usable_period_agrees", None)
            )
            go_sync_usable_period_agrees, period_used_diag = _resolve_usable_bool(primary_period_agrees, diag_period_agrees)

            primary_strict_pass = (
                (go_sync or {}).get("go_sync_usable_strict_gate_pass")
                if isinstance(go_sync, dict) else getattr(sync, "go_sync_usable_strict_gate_pass", None)
            )
            diag_strict_pass = (
                (go_sync or {}).get("go_diagnostic_go_sync_usable_strict_gate_pass")
                if isinstance(go_sync, dict) and (go_sync or {}).get("go_diagnostic_go_sync_usable_strict_gate_pass") is not None
                else getattr(sync, "go_diagnostic_go_sync_usable_strict_gate_pass", None)
            )
            go_sync_usable_strict_gate_pass, strict_used_diag = _resolve_usable_bool(primary_strict_pass, diag_strict_pass)
            used_diag_usable_fallback = any((quality_used_diag, holdover_used_diag, period_used_diag, strict_used_diag))
            stage10_eval_go_sync_usable_quality_ok = go_sync_usable_quality_ok
            stage10_eval_go_sync_usable_holdover_ok = go_sync_usable_holdover_ok
            stage10_eval_go_sync_usable_period_agrees = go_sync_usable_period_agrees
            stage10_eval_go_sync_usable_strict_gate_pass = go_sync_usable_strict_gate_pass
            stage10_eval_go_diag_refinement_status = go_refinement_status_for_ready
            stage10_eval_used_diag_usable_fallback = used_diag_usable_fallback
            go_blocking_gate = (
                str(blocking_gate)
                if blocking_gate and str(blocking_gate).startswith(("python_base.", "go_readiness."))
                else None
            )
            if go_blocking_gate == "go_readiness.unclassified_state":
                go_blocking_gate = None
                if str(blocking_gate) == "go_readiness.unclassified_state":
                    blocking_gate = None
            go_blocking_reason = effective_handoff_reason

            # Precedence: existing go/python blocking gate → handoff_reason mapping
            # → diagnostic fields → unclassified fallback.
            if not go_blocking_gate:
                mapped_gate = handoff_reason_to_gate.get(reason_key)
                if mapped_gate:
                    go_blocking_gate = mapped_gate
                elif go_sync_unusable_reason or diag_go_sync_unusable_reason:
                    go_blocking_gate = "go_readiness.go_sync_state_usable"
                    if not effective_handoff_reason or reason_is_unclassified_placeholder:
                        effective_handoff_reason = go_sync_unusable_reason or diag_go_sync_unusable_reason
                    go_blocking_reason = effective_handoff_reason
                elif period_ref_status in {"insufficient_history", "unavailable"}:
                    go_blocking_gate = "go_readiness.go_refinement_history_sufficient"
                    if not effective_handoff_reason or reason_is_unclassified_placeholder:
                        effective_handoff_reason = "go_refinement_history_insufficient"
                    go_blocking_reason = effective_handoff_reason
                elif go_diag_refinement_status in {"insufficient_history", "unavailable"}:
                    go_blocking_gate = "go_readiness.go_refinement_history_sufficient"
                    if not effective_handoff_reason or reason_is_unclassified_placeholder:
                        effective_handoff_reason = "go_refinement_history_insufficient"
                    go_blocking_reason = effective_handoff_reason
                elif bool(getattr(sync, "holdover", False)) or holdover_reason:
                    go_blocking_gate = "go_readiness.go_not_holdover"
                    if not effective_handoff_reason or reason_is_unclassified_placeholder:
                        effective_handoff_reason = holdover_reason or "go_holdover"
                    go_blocking_reason = effective_handoff_reason
                elif (
                    go_sync_usable_quality_ok is False
                    or go_sync_usable_period_agrees is False
                    or go_sync_usable_strict_gate_pass is False
                ):
                    go_blocking_gate = "go_readiness.go_sync_state_usable"
                    if not effective_handoff_reason or reason_is_unclassified_placeholder:
                        if go_sync_usable_quality_ok is False:
                            effective_handoff_reason = "quality_below_threshold"
                        elif go_sync_usable_period_agrees is False:
                            effective_handoff_reason = "period_disagreement"
                        else:
                            effective_handoff_reason = "strict_gate_failed"
                    go_blocking_reason = effective_handoff_reason
                elif contamination_state == "contaminated":
                    go_blocking_gate = "go_readiness.go_contamination_state"
                    if not effective_handoff_reason:
                        effective_handoff_reason = "contamination"
                    go_blocking_reason = effective_handoff_reason
                elif (
                    str(getattr(sync, "go_operational_hysteresis_decision", "") or "").strip() == "pending"
                    and int(getattr(sync, "go_operational_promotion_threshold", 0) or 0) > 0
                    and int(getattr(sync, "go_operational_ready_streak", 0) or 0)
                    < int(getattr(sync, "go_operational_promotion_threshold", 0) or 0)
                    and go_refinement_status_for_ready == "stable"
                    and go_sync_usable_quality_ok is True
                    and go_sync_usable_holdover_ok is True
                    and go_sync_usable_period_agrees is True
                    and go_sync_usable_strict_gate_pass is True
                    and not go_sync_unusable_reason
                    and not diag_go_sync_unusable_reason
                    and not bool(getattr(sync, "holdover", False))
                ):
                    # Pending promotion hysteresis is a real staged-readiness
                    # state. Emit hysteresis only when explicit pending-state
                    # diagnostics are present and thresholded.
                    go_blocking_gate = "go_readiness_hysteresis"
                    effective_handoff_reason = "go_ready_pending_hysteresis"
                    go_blocking_reason = effective_handoff_reason
                elif (
                    str(getattr(sync, "go_operational_hysteresis_decision", "") or "").strip() in {"", "none", "null"}
                    and int(getattr(sync, "go_operational_promotion_threshold", 0) or 0) == 0
                    and int(getattr(sync, "go_operational_ready_streak", 0) or 0) == 0
                    and go_refinement_status_for_ready == "stable"
                    and go_sync_usable_quality_ok is True
                    and go_sync_usable_holdover_ok is True
                    and go_sync_usable_period_agrees is True
                    and go_sync_usable_strict_gate_pass is True
                    and not go_sync_unusable_reason
                    and not diag_go_sync_unusable_reason
                    and not bool(getattr(sync, "holdover", False))
                ):
                    # Ready-like state with no started streak/threshold is a
                    # deterministic hysteresis-attribution state, not unknown.
                    go_blocking_gate = "go_readiness_hysteresis"
                    effective_handoff_reason = "go_ready_hysteresis_not_started"
                    go_blocking_reason = effective_handoff_reason
                    stage10_ready_like_mapping_seen = True
                    stage10_ready_like_mapping_result = effective_handoff_reason
                    stage10_ready_like_mapping_source = (
                        "diagnostic_go_sync_usable_fallback"
                        if used_diag_usable_fallback else
                        "live_serializer"
                    )
                    stage10_eval_readylike_not_started_candidate = True
                elif phase_evidence_fresh is False:
                    go_blocking_gate = "go_readiness.go_evidence_fresh"
                    if not effective_handoff_reason or reason_is_unclassified_placeholder:
                        effective_handoff_reason = "stale_go_evidence"
                    go_blocking_reason = effective_handoff_reason
                else:
                    stage10_eval_readylike_not_started_candidate = False

            if not go_blocking_gate:
                go_blocking_gate = "go_readiness.unclassified_state"
                stage10_unclassified_final_fallback = True
                stage10_unclassified_final_fallback_reason = "go_blocking_gate_unresolved_after_stage10_precedence"
            if not effective_handoff_reason:
                effective_handoff_reason = "go_state_unclassified"
                go_blocking_reason = effective_handoff_reason
                if not stage10_unclassified_final_fallback_reason:
                    stage10_unclassified_final_fallback_reason = "effective_handoff_reason_unresolved"
            if not blocking_gate:
                blocking_gate = go_blocking_gate
            go_operational_blocking_gate = go_blocking_gate
            go_operational_blocking_reason = go_blocking_reason
        # Keep phase-only blockers out of operational blocking_gate when Go is active.
        if is_active_go_operational and blocking_gate and str(blocking_gate).startswith("phase_readiness."):
            if not phase_blocking_gate:
                phase_blocking_gate = str(blocking_gate)
            if not phase_blocking_reason:
                phase_blocking_reason = effective_handoff_reason
            blocking_gate = None
        if not effective_handoff_state:
            if blocking_gate and str(blocking_gate).startswith("python_base."):
                effective_handoff_state = "BOOTSTRAPPING_PY"
            elif blocking_gate and str(blocking_gate).startswith("go_readiness."):
                effective_handoff_state = "GO_REFINING"
            elif blocking_gate and str(blocking_gate).startswith("phase_readiness."):
                effective_handoff_state = "GO_REFINING"
            else:
                effective_handoff_state = "UNTRUSTED"

    if (
        go_operational_blocking_gate is None
        and blocking_gate
        and str(blocking_gate).startswith(("python_base.", "go_readiness."))
    ):
        go_operational_blocking_gate = str(blocking_gate)
        go_operational_blocking_reason = effective_handoff_reason

    # Attribution fallback: some non-go_frame_sync rows can carry ready-like Go
    # diagnostics but no explicit blocking gate snapshot. Keep this as a
    # serialization-only mapping to avoid leaking unclassified placeholders.
    if (
        go_refiner_operational_enabled
        and go_operational_blocking_gate is None
        and not is_active_go_operational
        and str(effective_handoff_reason or "").strip() == "go_state_unclassified"
    ):
        def _diag_bool(value: object) -> bool | None:
            if value is None:
                return None
            if isinstance(value, bool):
                return value
            if isinstance(value, (int, float)):
                return bool(value)
            if isinstance(value, str):
                v = value.strip().lower()
                if v in {"true", "1", "yes", "on"}:
                    return True
                if v in {"false", "0", "no", "off"}:
                    return False
            return None

        diag_refinement_status = str(
            getattr(sync, "go_diagnostic_refinement_status", "") or period_refinement_status or ""
        ).strip()
        diag_quality_ok = _diag_bool(getattr(sync, "go_diagnostic_go_sync_usable_quality_ok", None))
        diag_holdover_ok = _diag_bool(getattr(sync, "go_diagnostic_go_sync_usable_holdover_ok", None))
        diag_period_agrees = _diag_bool(getattr(sync, "go_diagnostic_go_sync_usable_period_agrees", None))
        diag_strict_pass = _diag_bool(getattr(sync, "go_diagnostic_go_sync_usable_strict_gate_pass", None))
        diag_unusable_reason = str(getattr(sync, "go_diagnostic_go_sync_unusable_reason", "") or "").strip()
        diag_hysteresis_pending = str(getattr(sync, "go_operational_hysteresis_decision", "") or "").strip() == "pending"
        diag_hysteresis_threshold = int(getattr(sync, "go_operational_promotion_threshold", 0) or 0)
        diag_hysteresis_streak = int(getattr(sync, "go_operational_ready_streak", 0) or 0)
        if (
            diag_hysteresis_pending
            and diag_hysteresis_threshold > 0
            and diag_hysteresis_streak < diag_hysteresis_threshold
            and
            diag_refinement_status == "stable"
            and diag_quality_ok is True
            and diag_holdover_ok is True
            and diag_period_agrees is True
            and diag_strict_pass is True
            and not diag_unusable_reason
            and not bool(getattr(sync, "holdover", False))
        ):
            go_operational_blocking_gate = "go_readiness_hysteresis"
            go_operational_blocking_reason = "go_ready_pending_hysteresis"
            if not blocking_gate:
                blocking_gate = "go_readiness_hysteresis"
            effective_handoff_reason = "go_ready_pending_hysteresis"

    go_operational_active = bool(getattr(sync, "go_operational_active", False))
    if (
        not go_operational_active
        and period_authority == "go_refined"
        and sync_authority == "go_runtime"
        and str(effective_handoff_state or "") == "GO_REFINED_READY"
    ):
        # Keep serialization consistent if an older in-memory state did not set
        # go_operational_active despite Go being the active authority.
        go_operational_active = True

    now_ts = time.time()
    phase_state_age_s = max(0.0, now_ts - phase_state_ts) if phase_state_ts is not None else None
    phase_status_display = (
        "anchor_trusted" if raw_phase_status == "trusted" else
        "anchor_provisional" if raw_phase_status == "provisional" else
        "anchor_untrusted" if raw_phase_status == "untrusted" else
        "unavailable"
    )
    phase_anchor_clear_reason = getattr(sync, "phase_anchor_clear_reason", None)
    phase_anchor_retained_without_current_evidence = bool(
        getattr(sync, "anchor_retained_without_current_evidence", False)
    )
    if (
        phase_basis == "anchor_relative"
        and raw_phase_status in {"trusted", "provisional"}
        and phase_evidence_fresh is False
    ):
        phase_status_display = "anchor_retained_stale"
        phase_anchor_clear_reason = phase_anchor_clear_reason or "stale_phase_evidence"
        phase_anchor_retained_without_current_evidence = True

    current_fit_epoch_age_s = None
    fit_epoch_started_ts = _to_finite_float(getattr(sync, "fit_epoch_started_ts", None))
    if fit_epoch_started_ts is not None:
        current_fit_epoch_age_s = max(0.0, now_ts - fit_epoch_started_ts)

    no_burst_rows = burst_rows_absence_reason in {
        "no_burst_sync_rows",
        "no_display_burst_sync_rows",
        "burst_rows_stale",
    }
    no_burst_rows_strict = burst_rows_absence_reason in {
        "no_burst_sync_rows",
        "burst_rows_stale",
    }
    stale_phase_anchor_age = phase_anchor_age_s is not None and phase_anchor_age_s > _PHASE_FRESH_MAX_AGE_S
    stale_phase_state_age = phase_state_age_s is not None and phase_state_age_s > _PHASE_FRESH_MAX_AGE_S
    stale_phase_evidence_age = phase_evidence_age_s is not None and phase_evidence_age_s > _PHASE_FRESH_MAX_AGE_S
    stale_fit_epoch_age = current_fit_epoch_age_s is not None and current_fit_epoch_age_s > _PHASE_FRESH_MAX_AGE_S
    sync_driving_evidence_fresh = (
        sync_driving_fit_age_s is not None and sync_driving_fit_age_s <= _PHASE_FRESH_MAX_AGE_S
    )
    no_current_sync_driving_evidence = (
        sync_driving_fit_age_s is None or sync_driving_fit_age_s > _PHASE_FRESH_MAX_AGE_S
    )
    stale_phase_for_trust = (
        phase_basis == "anchor_relative"
        and (
            phase_evidence_fresh is False
            or stale_phase_evidence_age
            or stale_phase_anchor_age
            or stale_fit_epoch_age
            or no_current_sync_driving_evidence
            or (no_burst_rows and phase_evidence_fresh is not True)
        )
    )
    if phase_status_display == "anchor_trusted" and stale_phase_for_trust:
        phase_status_display = "anchor_retained_stale"
        phase_anchor_clear_reason = phase_anchor_clear_reason or "stale_phase_evidence"
        phase_anchor_retained_without_current_evidence = True

    stale_phase_state_effective = (
        stale_phase_state_age
        and phase_evidence_fresh is not True
        and not sync_driving_evidence_fresh
    )
    stale_fit_epoch_effective = (
        stale_fit_epoch_age
        and phase_evidence_fresh is not True
        and not sync_driving_evidence_fresh
    )
    stale_readiness_evidence = (
        stale_phase_evidence_age
        or stale_phase_state_effective
        or stale_phase_anchor_age
        or stale_fit_epoch_effective
        or phase_evidence_fresh is False
        or (
            no_burst_rows_strict
            and phase_evidence_fresh is not True
            and not sync_driving_evidence_fresh
        )
    )
    stale_go_evidence_suppressed_by_fresh_source = bool(
        stale_readiness_evidence
        and (phase_evidence_fresh is True or sync_driving_evidence_fresh)
        and burst_rows_absence_reason == "no_display_burst_sync_rows"
    )
    stale_readiness_evidence_effective = (
        stale_readiness_evidence and not stale_go_evidence_suppressed_by_fresh_source
    )
    stale_go_evidence_suppressed_reason = None
    if stale_go_evidence_suppressed_by_fresh_source:
        if phase_evidence_fresh is True:
            stale_go_evidence_suppressed_reason = "phase_evidence_fresh_true"
        elif sync_driving_evidence_fresh:
            stale_go_evidence_suppressed_reason = "sync_driving_evidence_fresh_true"
        else:
            stale_go_evidence_suppressed_reason = "fresh_source_available"
    stale_go_evidence_computed_from: list[str] = []
    if stale_phase_evidence_age:
        stale_go_evidence_computed_from.append("phase_evidence_age")
    if stale_phase_state_effective:
        stale_go_evidence_computed_from.append("phase_state_age")
    if stale_phase_anchor_age:
        stale_go_evidence_computed_from.append("phase_anchor_age")
    if stale_fit_epoch_effective:
        stale_go_evidence_computed_from.append("current_fit_epoch_age")
    if phase_evidence_fresh is False:
        stale_go_evidence_computed_from.append("phase_evidence_fresh_false")
    if no_burst_rows_strict and phase_evidence_fresh is not True and not sync_driving_evidence_fresh:
        stale_go_evidence_computed_from.append("strict_no_burst_rows_without_fresh_evidence")
    if not stale_go_evidence_computed_from:
        stale_go_evidence_computed_from.append("none")

    payload.update({
        "base_period_s": base_period_s,
        "period_delta_s": period_delta_s,
        "effective_period_s": effective_period_s,
        "period_authority": period_authority,
        "sync_authority": sync_authority,
        "period_refinement_status": period_refinement_status,
        "phase_authority": phase_authority,
        "phase_blocking_gate": phase_blocking_gate,
        "phase_blocking_reason": phase_blocking_reason,
        "phase_authority_blocking_gate": phase_blocking_gate,
        "phase_authority_blocking_reason": phase_blocking_reason,
        "go_operational_blocking_gate": go_operational_blocking_gate,
        "go_operational_blocking_reason": go_operational_blocking_reason,
        "blocking_gate": blocking_gate,
        "handoff_state": effective_handoff_state or (
            "UNTRUSTED" if source == "go_frame_sync" else
            "GO_REFINING" if period_authority == "py_refined" else
            "BASE_PERIOD_READY" if period_authority == "py_base" else
            "BOOTSTRAPPING_PY"
        ),
        "handoff_reason": effective_handoff_reason or (
            "go_diagnostic_shadow" if source == "go_frame_sync" else
            "sync_state_unavailable"
        ),
        "stage10_attribution_cleanup_version": "stage10_attr_cleanup_20260518_v1",
        "stage10_ready_like_mapping_seen": stage10_ready_like_mapping_seen,
        "stage10_ready_like_mapping_result": stage10_ready_like_mapping_result,
        "stage10_ready_like_mapping_source": stage10_ready_like_mapping_source,
        "stage10_unclassified_final_fallback": stage10_unclassified_final_fallback,
        "stage10_unclassified_final_fallback_reason": stage10_unclassified_final_fallback_reason,
        "stage10_eval_readylike_not_started_candidate": stage10_eval_readylike_not_started_candidate,
        "stage10_eval_go_sync_usable_quality_ok": stage10_eval_go_sync_usable_quality_ok,
        "stage10_eval_go_sync_usable_holdover_ok": stage10_eval_go_sync_usable_holdover_ok,
        "stage10_eval_go_sync_usable_period_agrees": stage10_eval_go_sync_usable_period_agrees,
        "stage10_eval_go_sync_usable_strict_gate_pass": stage10_eval_go_sync_usable_strict_gate_pass,
        "stage10_eval_go_diag_refinement_status": stage10_eval_go_diag_refinement_status,
        "stage10_eval_used_diag_usable_fallback": stage10_eval_used_diag_usable_fallback,
        "last_handoff_transition_ts": last_handoff_transition_ts,
        "handoff_gate_failures": handoff_gate_failures,
        "phase_basis": phase_basis,
        "phase_basis": phase_basis,
        "phase_is_absolute": phase_is_absolute,
        "phase_absolute_available": phase_absolute_available,
        "phase_trust_reason": typed_phase_trust_reason,
        "phase_anchor_age_s": phase_anchor_age_s,
        "phase_status_display": phase_status_display,
        "phase_state_ts": phase_state_ts,
        "phase_evidence_age_s": phase_evidence_age_s,
        "phase_evidence_fresh": phase_evidence_fresh,
        "phase_evidence_age_source": phase_evidence_age_source,
        "sync_driving_evidence_age_source": sync_driving_evidence_age_source,
        "phase_offset_deg": float(getattr(sync, "phase_offset_deg") or 0.0),
        "phase_offset_basis": phase_offset_basis,
        "phase_offset_geographic_deg": typed_phase_offset_geographic,
        "phase_anchor_icao": phase_anchor_icao,
        "phase_anchor_status": phase_anchor_status,
        "previous_phase_anchor_icao": getattr(sync, "previous_phase_anchor_icao", None),
        "previous_phase_anchor_age_s": getattr(sync, "previous_phase_anchor_age_s", None),
        "previous_phase_status": getattr(sync, "previous_phase_status", None),
        "phase_anchor_clear_reason": phase_anchor_clear_reason,
        "phase_basis_override_reason": phase_basis_override_reason,
        "last_phase_anchor_clear_ts": getattr(sync, "last_phase_anchor_clear_ts", None),
        "go_sync_unusable_reason_at_clear": getattr(sync, "go_sync_unusable_reason_at_clear", None),
        "go_sync_unusable_reason": (
            str(getattr(sync, "go_sync_unusable_reason", "") or "").strip()
            or (str(go_sync.get("go_sync_unusable_reason") or "").strip() if isinstance(go_sync, dict) else "")
            or None
        ),
        "go_holdover_active": (go_sync or {}).get("go_holdover_active") if isinstance(go_sync, dict) else None,
        "go_holdover_reason": (go_sync or {}).get("go_holdover_reason") if isinstance(go_sync, dict) else None,
        "go_holdover_entered_ts": (go_sync or {}).get("go_holdover_entered_ts") if isinstance(go_sync, dict) else None,
        "go_holdover_age_s": (go_sync or {}).get("go_holdover_age_s") if isinstance(go_sync, dict) else None,
        "go_reacquire_exit_decision": (go_sync or {}).get("go_reacquire_exit_decision") if isinstance(go_sync, dict) else None,
        "go_reacquire_exit_decision_reason": (go_sync or {}).get("go_reacquire_exit_decision_reason") if isinstance(go_sync, dict) else None,
        "go_reacquire_first_failed_gate": (go_sync or {}).get("go_reacquire_first_failed_gate") if isinstance(go_sync, dict) else None,
        "go_reacquire_hidden_gate_name": (go_sync or {}).get("go_reacquire_hidden_gate_name") if isinstance(go_sync, dict) else None,
        "go_reacquire_temporal_pending": (go_sync or {}).get("go_reacquire_temporal_pending") if isinstance(go_sync, dict) else None,
        "go_reacquire_valid_ref_icao": (go_sync or {}).get("go_reacquire_valid_ref_icao") if isinstance(go_sync, dict) else None,
        "go_reacquire_ref_position_present": (go_sync or {}).get("go_reacquire_ref_position_present") if isinstance(go_sync, dict) else None,
        "go_reacquire_ref_pos_age_s": (go_sync or {}).get("go_reacquire_ref_pos_age_s") if isinstance(go_sync, dict) else None,
        "go_reacquire_ref_pos_age_limit_s": (go_sync or {}).get("go_reacquire_ref_pos_age_limit_s") if isinstance(go_sync, dict) else None,
        "go_reacquire_ref_pos_fresh": (go_sync or {}).get("go_reacquire_ref_pos_fresh") if isinstance(go_sync, dict) else None,
        "go_reacquire_n_aircraft": (go_sync or {}).get("go_reacquire_n_aircraft") if isinstance(go_sync, dict) else None,
        "go_reacquire_min_aircraft": (go_sync or {}).get("go_reacquire_min_aircraft") if isinstance(go_sync, dict) else None,
        "go_reacquire_aircraft_count_ok": (go_sync or {}).get("go_reacquire_aircraft_count_ok") if isinstance(go_sync, dict) else None,
        "go_reacquire_support_obs_count": (go_sync or {}).get("go_reacquire_support_obs_count") if isinstance(go_sync, dict) else None,
        "go_reacquire_support_icao_count": (go_sync or {}).get("go_reacquire_support_icao_count") if isinstance(go_sync, dict) else None,
        "go_reacquire_fit_support_ok": (go_sync or {}).get("go_reacquire_fit_support_ok") if isinstance(go_sync, dict) else None,
        "go_reacquire_hard_reject_streak": (go_sync or {}).get("go_reacquire_hard_reject_streak") if isinstance(go_sync, dict) else None,
        "go_reacquire_min_hard_reject_streak": (go_sync or {}).get("go_reacquire_min_hard_reject_streak") if isinstance(go_sync, dict) else None,
        "go_reacquire_hard_reject_condition_ok": (go_sync or {}).get("go_reacquire_hard_reject_condition_ok") if isinstance(go_sync, dict) else None,
        "go_operational_hysteresis_reason": (go_sync or {}).get("go_operational_hysteresis_reason") if isinstance(go_sync, dict) else None,
        "go_operational_hysteresis_blocking": (go_sync or {}).get("go_operational_hysteresis_blocking") if isinstance(go_sync, dict) else None,
        "go_operational_hysteresis_required_consecutive": (go_sync or {}).get("go_operational_hysteresis_required_consecutive") if isinstance(go_sync, dict) else None,
        "go_operational_hysteresis_current_consecutive": (go_sync or {}).get("go_operational_hysteresis_current_consecutive") if isinstance(go_sync, dict) else None,
        "go_operational_hysteresis_gate_ready": (go_sync or {}).get("go_operational_hysteresis_gate_ready") if isinstance(go_sync, dict) else None,
        "go_operational_hysteresis_gate_reason": (go_sync or {}).get("go_operational_hysteresis_gate_reason") if isinstance(go_sync, dict) else None,
        "go_readiness_state": (go_sync or {}).get("go_readiness_state") if isinstance(go_sync, dict) else None,
        "go_readiness_reason": (go_sync or {}).get("go_readiness_reason") if isinstance(go_sync, dict) else None,
        "go_readiness_blocking_gate": (go_sync or {}).get("go_readiness_blocking_gate") if isinstance(go_sync, dict) else None,
        "go_readiness_source_version": (go_sync or {}).get("go_readiness_source_version") if isinstance(go_sync, dict) else None,
        "operational_contract": (
            dict(go_sync["operational_contract"])
            if isinstance(go_sync, dict) and isinstance(go_sync.get("operational_contract"), dict)
            else None
        ),
        "operational_contract_error": (
            str(go_sync.get("operational_contract_error") or "")
            if isinstance(go_sync, dict)
            else ""
        ) or None,
        "go_df11_verification_state": (go_sync or {}).get("go_df11_verification_state") if isinstance(go_sync, dict) else None,
        "go_df11_verification_reason": (go_sync or {}).get("go_df11_verification_reason") if isinstance(go_sync, dict) else None,
        "go_df11_verification_confidence": (go_sync or {}).get("go_df11_verification_confidence") if isinstance(go_sync, dict) else None,
        "go_df11_verification_sample_count": (go_sync or {}).get("go_df11_verification_sample_count") if isinstance(go_sync, dict) else None,
        "go_df11_verification_base_alignment_score": (go_sync or {}).get("go_df11_verification_base_alignment_score") if isinstance(go_sync, dict) else None,
        "go_df11_verification_candidate_alignment_score": (go_sync or {}).get("go_df11_verification_candidate_alignment_score") if isinstance(go_sync, dict) else None,
        "go_df11_verification_score_delta": (go_sync or {}).get("go_df11_verification_score_delta") if isinstance(go_sync, dict) else None,
        "go_df11_verification_candidate_better_than_base": (go_sync or {}).get("go_df11_verification_candidate_better_than_base") if isinstance(go_sync, dict) else None,
        "phase_anchor_retention_reason": getattr(sync, "phase_anchor_retention_reason", None),
        "phase_anchor_retained_without_current_evidence": phase_anchor_retained_without_current_evidence,
        "stale_go_evidence_raw": bool(stale_readiness_evidence),
        "stale_go_evidence_effective": bool(stale_readiness_evidence_effective),
        "stale_go_evidence_computed_from": stale_go_evidence_computed_from,
        "stale_go_evidence_suppressed_by_fresh_source": stale_go_evidence_suppressed_by_fresh_source,
        "stale_go_evidence_suppressed_reason": stale_go_evidence_suppressed_reason,
        "phase_anchor_score": float(getattr(sync, "phase_anchor_score") or 0.0),
        "phase_anchor_obs_count": int(getattr(sync, "phase_anchor_obs_count") or 0),
        "phase_validation_status": str(getattr(sync, "phase_validation_status") or "unavailable"),
        "phase_validation_contributors": int(getattr(sync, "phase_validation_contributors") or 0),
        "phase_validation_reject_count": int(getattr(sync, "phase_validation_reject_count") or 0),
        "phase_validation_median_error_deg": float(getattr(sync, "phase_validation_median_error_deg"))
            if getattr(sync, "phase_validation_median_error_deg", None) is not None else None,
        "period_delta_source": period_delta_source,
        "operational_fit_total_observations": operational_fit_total_observations,
        "operational_fit_eligible_observations": operational_fit_eligible_observations,
        "operational_period_refinement_status": operational_period_refinement_status,
        "operational_refinement_unavailable_reason": operational_refinement_unavailable_reason,
        "operational_go_ready": period_authority == "go_refined",
        "operational_go_ready_reason": (
            None if period_authority == "go_refined" else (handoff_reason or "go_not_ready")
        ),
        "fit_observation_count": fit_observation_count,
        "fit_span_s": fit_span_s,
        "slope_sign_convention": slope_sign_convention,
        "effective_period_source": effective_period_source,
        "operational_period_source": effective_period_source,
        "operational_period_s": effective_period_s,
        "go_refined_period_delta_s": period_delta_s if period_authority == "go_refined" else None,
        "python_base_period_s": base_period_s,
        "go_operational_enabled": bool(go_refiner_operational_enabled),
        "go_operational_active": go_operational_active,
        "python_ready_streak": getattr(sync, "go_operational_ready_streak", None),
        "python_promotion_threshold": getattr(sync, "go_operational_promotion_threshold", None),
        "python_hysteresis_decision": getattr(sync, "go_operational_hysteresis_decision", None),
        "go_operational_ready_streak": (
            (go_sync or {}).get("go_operational_ready_streak")
            if isinstance(go_sync, dict) and (go_sync or {}).get("go_operational_ready_streak") is not None
            else getattr(sync, "go_operational_ready_streak", None)
        ),
        "go_operational_promotion_threshold": (
            (go_sync or {}).get("go_operational_promotion_threshold")
            if isinstance(go_sync, dict) and (go_sync or {}).get("go_operational_promotion_threshold") is not None
            else getattr(sync, "go_operational_promotion_threshold", None)
        ),
        "go_operational_ready_streak_age_s": getattr(sync, "go_operational_ready_streak_age_s", None),
        "go_operational_last_ready_ts": getattr(sync, "go_operational_last_ready_ts", None),
        "go_operational_last_not_ready_ts": getattr(sync, "go_operational_last_not_ready_ts", None),
        "go_operational_streak_reset_reason": getattr(sync, "go_operational_streak_reset_reason", None),
        "go_operational_streak_reset_gate": getattr(sync, "go_operational_streak_reset_gate", None),
        "go_operational_streak_reset_handoff_reason": getattr(sync, "go_operational_streak_reset_handoff_reason", None),
        "go_operational_soft_failure_active": getattr(sync, "go_operational_soft_failure_active", None),
        "go_operational_soft_failure_until_ts": getattr(sync, "go_operational_soft_failure_until_ts", None),
        "go_operational_soft_failure_remaining_s": getattr(sync, "go_operational_soft_failure_remaining_s", None),
        "go_operational_soft_failure_reason": getattr(sync, "go_operational_soft_failure_reason", None),
        "go_operational_hysteresis_decision": (
            (go_sync or {}).get("go_operational_hysteresis_decision")
            if isinstance(go_sync, dict) and (go_sync or {}).get("go_operational_hysteresis_decision") is not None
            else getattr(sync, "go_operational_hysteresis_decision", None)
        ),
        "operational_source_path": _source_path_from_period_authority(period_authority),
        "consistency_warnings": consistency_warnings,
        "fit_icao_count": getattr(sync, "fit_icao_count", None),
        "fit_observations_per_icao_min": getattr(sync, "fit_observations_per_icao_min", None),
        "fit_observations_per_icao_median": getattr(sync, "fit_observations_per_icao_median", None),
        "fit_observations_per_icao_max": getattr(sync, "fit_observations_per_icao_max", None),
        "fit_retention_window_s": getattr(sync, "fit_retention_window_s", None),
        "fit_global_cap_hit": getattr(sync, "fit_global_cap_hit", None),
        "fit_last_eviction_reason": getattr(sync, "fit_last_eviction_reason", None),
        "suspicious_icao_count": getattr(sync, "suspicious_icao_count", None),
        "suspicious_icao_last_reason": getattr(sync, "suspicious_icao_last_reason", None),
        "residual_slope_deg_per_s": getattr(sync, "residual_slope_deg_per_s", None),
        "slope_ema_deg_per_s": getattr(sync, "slope_ema_deg_per_s", None),
        "slope_std_deg_per_s": getattr(sync, "slope_std_deg_per_s", None),
        "proposed_delta_s": getattr(sync, "proposed_delta_s", None),
        "applied_delta_s": getattr(sync, "applied_delta_s", None),
        "last_slew_limited": getattr(sync, "last_slew_limited", None),
        "last_hard_bound": getattr(sync, "last_hard_bound", None),
        "hard_bound_reason": getattr(sync, "hard_bound_reason", None),
        "hard_bound_limit_s": getattr(sync, "hard_bound_limit_s", None),
        "hard_bound_limit_ppm": getattr(sync, "hard_bound_limit_ppm", None),
        "requested_delta_s": getattr(sync, "requested_delta_s", None),
        "requested_delta_ppm": getattr(sync, "requested_delta_ppm", None),
        "current_delta_s": getattr(sync, "current_delta_s", None),
        "current_delta_ppm": getattr(sync, "current_delta_ppm", None),
        "delta_to_base_s": getattr(sync, "delta_to_base_s", None),
        "delta_to_base_ppm": getattr(sync, "delta_to_base_ppm", None),
        "df_base_period_s": getattr(sync, "df_base_period_s", None),
        "period_disagreement_s": getattr(sync, "period_disagreement_s", None),
        "period_disagreement_ppm": getattr(sync, "period_disagreement_ppm", None),
        "compact_period_agrees_with_df": getattr(sync, "compact_period_agrees_with_df", None),
        "compact_period_diagnostic_reason": getattr(sync, "compact_period_diagnostic_reason", None),
        "compact_period_disagreement_s": getattr(sync, "compact_period_disagreement_s", None),
        "compact_period_disagreement_ppm": getattr(sync, "compact_period_disagreement_ppm", None),
        "holdover_reason": getattr(sync, "holdover_reason", None),
        "last_sync_reject_reason": getattr(sync, "holdover_reason", None),
        "holdover_quality_gate_failed": getattr(sync, "holdover_quality_gate_failed", None),
        "holdover_missing_df_base_period": getattr(sync, "holdover_missing_df_base_period", None),
        "holdover_hard_residual_reject": getattr(sync, "holdover_hard_residual_reject", None),
        "holdover_no_reference": getattr(sync, "holdover_no_reference", None),
        "holdover_stale_reference_position": getattr(sync, "holdover_stale_reference_position", None),
        "holdover_period_disagreement": getattr(sync, "holdover_period_disagreement", None),
        "holdover_insufficient_aircraft": getattr(sync, "holdover_insufficient_aircraft", None),
        "holdover_no_dominant_family": getattr(sync, "holdover_no_dominant_family", None),
        "holdover_sync_state_missing": getattr(sync, "holdover_sync_state_missing", None),
        "update_epoch_attempts": getattr(sync, "update_epoch_attempts", None),
        "update_epoch_accepts": getattr(sync, "update_epoch_accepts", None),
        "update_epoch_rejects": getattr(sync, "update_epoch_rejects", None),
        "last_update_epoch_reject_reason": getattr(sync, "last_update_epoch_reject_reason", None),
        "last_update_epoch_n_aircraft": getattr(sync, "last_update_epoch_n_aircraft", None),
        "last_update_epoch_ref_pos_age_s": getattr(sync, "last_update_epoch_ref_pos_age_s", None),
        "last_update_epoch_ref_icao": getattr(sync, "last_update_epoch_ref_icao", None),
        "update_epoch_reject_quality_gate": getattr(sync, "update_epoch_reject_quality_gate", None),
        "update_epoch_reject_missing_base": getattr(sync, "update_epoch_reject_missing_base", None),
        "update_epoch_reject_hard_residual": getattr(sync, "update_epoch_reject_hard_residual", None),
        "update_epoch_reject_no_reference": getattr(sync, "update_epoch_reject_no_reference", None),
        "update_epoch_reject_stale_ref_pos": getattr(sync, "update_epoch_reject_stale_ref_pos", None),
        "update_epoch_reject_insufficient_aircraft": getattr(sync, "update_epoch_reject_insufficient_aircraft", None),
        "update_epoch_last_strict_gate_pass": getattr(sync, "update_epoch_last_strict_gate_pass", None),
        "last_update_epoch_residual_deg": getattr(sync, "last_update_epoch_residual_deg", None),
        "last_update_epoch_predicted_deg": getattr(sync, "last_update_epoch_predicted_deg", None),
        "last_update_epoch_observed_deg": getattr(sync, "last_update_epoch_observed_deg", None),
        "consecutive_hard_residual_rejects": getattr(sync, "consecutive_hard_residual_rejects", None),
        "sync_epoch_age_s": getattr(sync, "sync_epoch_age_s", None),
        "current_phase_epoch_us": getattr(sync, "current_phase_epoch_us", None),
        "candidate_epoch_us": getattr(sync, "candidate_epoch_us", None),
        "sync_reacquired_provisional": getattr(sync, "sync_reacquired_provisional", None),
        "fit_epoch_id": getattr(sync, "fit_epoch_id", None),
        "fit_epoch_started_ts": getattr(sync, "fit_epoch_started_ts", None),
        "fit_epoch_reset_reason": getattr(sync, "fit_epoch_reset_reason", None),
        "fit_epoch_observation_count": getattr(sync, "fit_epoch_observation_count", None),
        "fit_epoch_span_s": getattr(sync, "fit_epoch_span_s", None),
        "current_fit_epoch_age_s": current_fit_epoch_age_s,
        "fit_dropped_on_epoch_reset": getattr(sync, "fit_dropped_on_epoch_reset", None),
        "fit_segment_count": getattr(sync, "fit_segment_count", None),
        "population_validation_state": getattr(sync, "population_validation_state", None),
        "population_validation_reason": getattr(sync, "population_validation_reason", None),
        "population_used_for_authority": True,
        "population_authority_source": "current_sync_state.population_validation_state",
    })

    # --- Holdover/Reacquire decision trace (diagnostic only; no behavior impact) ---
    _holdover_now_ts = time.time()
    _holdover = bool(getattr(sync, "holdover", False))
    _holdover_entered_ts = getattr(sync, "holdover_entered_ts", None)
    _holdover_last_transition_ts = getattr(sync, "holdover_last_transition_ts", None)
    _reacquire_ref_pos_age_s = getattr(sync, "last_update_epoch_ref_pos_age_s", None)
    _reacquire_ref_pos_age_limit_s = _to_finite_float(getattr(sync, "strict_epoch_required_ref_age_s", None))
    if _reacquire_ref_pos_age_limit_s is None:
        _reacquire_ref_pos_age_limit_s = _to_finite_float((go_sync or {}).get("strict_epoch_required_ref_age_s")) if isinstance(go_sync, dict) else None
    if _reacquire_ref_pos_age_limit_s is None:
        _reacquire_ref_pos_age_limit_s = _PHASE_FRESH_MAX_AGE_S
    _reacquire_min_aircraft_val = _to_finite_float((go_sync or {}).get("reacquire_min_aircraft")) if isinstance(go_sync, dict) else None
    if _reacquire_min_aircraft_val is None:
        _reacquire_min_aircraft_val = _to_finite_float(getattr(sync, "strict_epoch_required_min_aircraft", None))
    if _reacquire_min_aircraft_val is None and isinstance(go_sync, dict):
        _reacquire_min_aircraft_val = _to_finite_float((go_sync or {}).get("strict_epoch_required_min_aircraft"))
    _reacquire_min_aircraft = int(_reacquire_min_aircraft_val) if _reacquire_min_aircraft_val is not None else 2
    _reacquire_support_obs_min_val = (
        _to_finite_float((go_sync or {}).get("reacquire_support_obs_min"))
        if isinstance(go_sync, dict) else None
    )
    _reacquire_support_obs_min = int(_reacquire_support_obs_min_val) if _reacquire_support_obs_min_val is not None else 12
    _reacquire_support_icao_min_val = (
        _to_finite_float((go_sync or {}).get("reacquire_support_icao_min"))
        if isinstance(go_sync, dict) else None
    )
    _reacquire_support_icao_min = int(_reacquire_support_icao_min_val) if _reacquire_support_icao_min_val is not None else 3
    _reacquire_min_hard_reject_streak_val = (
        _to_finite_float((go_sync or {}).get("reacquire_min_hard_reject_streak"))
        if isinstance(go_sync, dict) else None
    )
    _reacquire_min_hard_reject_streak = int(_reacquire_min_hard_reject_streak_val) if _reacquire_min_hard_reject_streak_val is not None else 3
    _reacquire_last_accepted_epoch_age_s = (
        _to_finite_float((go_sync or {}).get("reacquire_last_accepted_epoch_age_s"))
        if isinstance(go_sync, dict) else None
    )
    _reacquire_fallback_age_limit_s = (
        _to_finite_float((go_sync or {}).get("reacquire_fallback_age_limit_s"))
        if isinstance(go_sync, dict) else None
    )
    if _reacquire_fallback_age_limit_s is None:
        _reacquire_fallback_age_limit_s = 30.0
    _reacquire_valid_period = bool(_finite_positive(getattr(sync, "period_s", None)))
    _reacquire_ref_icao_value = str(getattr(sync, "last_update_epoch_ref_icao", "") or "").strip().upper()
    _reacquire_valid_ref_icao = bool(_reacquire_ref_icao_value)
    _reacquire_input_ref_icao_value = str(getattr(sync, "last_update_epoch_input_reference_icao", "") or "").strip().upper()
    if not _reacquire_input_ref_icao_value and isinstance(go_sync, dict):
        _reacquire_input_ref_icao_value = str(go_sync.get("last_update_epoch_input_reference_icao") or "").strip().upper()
    _reacquire_ref_position_present = _reacquire_ref_pos_age_s is not None
    _reacquire_ref_pos_fresh = (
        (_reacquire_ref_pos_age_s is not None)
        and (_to_finite_float(_reacquire_ref_pos_age_s) is not None)
        and (float(_reacquire_ref_pos_age_s) <= float(_reacquire_ref_pos_age_limit_s))
    )
    _reacquire_n_aircraft = int(getattr(sync, "last_update_epoch_n_aircraft", 0) or 0)
    _reacquire_aircraft_count_ok = _reacquire_n_aircraft >= _reacquire_min_aircraft
    _reacquire_support_obs_count = int((go_sync or {}).get("reacquire_support_obs_count") or 0) if isinstance(go_sync, dict) else 0
    _reacquire_support_obs_ok = _reacquire_support_obs_count >= _reacquire_support_obs_min
    _reacquire_support_icao_count = int((go_sync or {}).get("reacquire_support_icao_count") or 0) if isinstance(go_sync, dict) else 0
    _reacquire_support_icao_ok = _reacquire_support_icao_count >= _reacquire_support_icao_min
    _fit_obs_count = int((go_sync or {}).get("fit_observation_count") or 0) if isinstance(go_sync, dict) else int(getattr(sync, "fit_total_observations", 0) or 0)
    _fit_icao_count = int((go_sync or {}).get("fit_icao_count") or 0) if isinstance(go_sync, dict) else int(getattr(sync, "fit_icao_count", 0) or 0)
    _reacquire_effective_obs_count = max(_fit_obs_count, _reacquire_support_obs_count)
    _reacquire_effective_icao_count = max(_fit_icao_count, _reacquire_support_icao_count)
    _reacquire_fit_support_ok = (
        _reacquire_effective_obs_count >= _reacquire_support_obs_min
        and _reacquire_effective_icao_count >= _reacquire_support_icao_min
    )
    _reacquire_hard_reject_streak = int(getattr(sync, "consecutive_hard_residual_rejects", 0) or 0)
    _reacquire_hard_reject_streak_ok = _reacquire_hard_reject_streak >= _reacquire_min_hard_reject_streak
    _reacquire_fallback_allowed = bool((go_sync or {}).get("reacquire_fallback_allowed", False)) if isinstance(go_sync, dict) else False
    _reacquire_fallback_hard_rejects_min = int(_to_finite_float((go_sync or {}).get("reacquire_fallback_hard_rejects_min")) or 8) if isinstance(go_sync, dict) else 8
    _reacquire_last_accepted_age_ok = (
        _reacquire_last_accepted_epoch_age_s is not None
        and float(_reacquire_last_accepted_epoch_age_s) >= float(_reacquire_fallback_age_limit_s)
    )
    _reacquire_hard_reject_condition_ok = bool(
        _reacquire_hard_reject_streak >= _reacquire_min_hard_reject_streak
        or (
            _reacquire_hard_reject_streak >= _reacquire_fallback_hard_rejects_min
            and _reacquire_last_accepted_age_ok
        )
    )
    _reacquire_current_hard_reject = bool(getattr(sync, "last_update_epoch_reject_reason", None) == "hard_residual_reject")
    _reacquire_exit_trigger_seen = bool(_holdover and _reacquire_current_hard_reject)
    _reacquire_can_reacquire_base = all((
        _reacquire_valid_period,
        _reacquire_valid_ref_icao,
        _reacquire_ref_position_present,
        _reacquire_ref_pos_fresh,
        _reacquire_aircraft_count_ok,
        _reacquire_fit_support_ok,
    ))
    _reacquire_all_gates_pass = all((
        _reacquire_can_reacquire_base,
        _reacquire_hard_reject_condition_ok,
        _reacquire_exit_trigger_seen,
    ))
    _holdover_failed_gates = [
        ("reacquire_valid_period", _reacquire_valid_period),
        ("reacquire_valid_ref_icao", _reacquire_valid_ref_icao),
        ("reacquire_ref_position_present", _reacquire_ref_position_present),
        ("reacquire_ref_pos_fresh", _reacquire_ref_pos_fresh),
        ("reacquire_aircraft_count", _reacquire_aircraft_count_ok),
        ("reacquire_fit_support", _reacquire_fit_support_ok),
        ("reacquire_hard_reject_condition", _reacquire_hard_reject_condition_ok),
        ("reacquire_exit_trigger_hard_residual", _reacquire_exit_trigger_seen),
    ]
    _holdover_exit_first_failed_gate = next((name for name, ok in _holdover_failed_gates if not ok), None)
    _holdover_exit_allowed = bool(_holdover and _reacquire_all_gates_pass)
    _holdover_exit_attempted = bool(
        _holdover and (
            _reacquire_support_obs_count > 0
            or _reacquire_support_icao_count > 0
            or _reacquire_n_aircraft > 0
        )
    )
    _holdover_exit_block_reason = (
        None
        if _holdover_exit_allowed
        else (_holdover_exit_first_failed_gate if _holdover else None)
    )
    _reacquire_temporal_pending = bool(_holdover and _reacquire_all_gates_pass)
    _ref_selection_source = "unavailable"
    _ref_selection_reason = "no_reference_icao"
    if _reacquire_valid_ref_icao:
        if _reacquire_input_ref_icao_value and _reacquire_ref_icao_value == _reacquire_input_ref_icao_value:
            _ref_selection_source = "current_epoch"
            _ref_selection_reason = "last_update_epoch_ref_matches_input_reference"
        elif str(getattr(sync, "last_update_epoch_outcome", "") or "") in {"accepted", "provisional_reacquire"}:
            _ref_selection_source = "last_accepted_epoch"
            _ref_selection_reason = "reference_from_last_accepted_update_epoch"
        else:
            _ref_selection_source = "retained_epoch"
            _ref_selection_reason = "reference_present_without_current_epoch_match"

    _support_icao_set: set[str] = set()
    _fit_icao_set: set[str] = set()
    if _reacquire_input_ref_icao_value:
        _support_icao_set.add(_reacquire_input_ref_icao_value)
    if _reacquire_valid_ref_icao:
        if _reacquire_fit_support_ok:
            _fit_icao_set.add(_reacquire_ref_icao_value)
        if _reacquire_support_obs_count > 0 or _reacquire_support_icao_count > 0:
            _support_icao_set.add(_reacquire_ref_icao_value)
    _ref_present_current_epoch = bool(
        _reacquire_input_ref_icao_value
        and (_reacquire_input_ref_icao_value in _support_icao_set)
    )
    _ref_present_fit_pool = bool(
        _reacquire_ref_icao_value
        and (_reacquire_ref_icao_value in _fit_icao_set)
    )
    _ref_present_support_pool = bool(
        _reacquire_ref_icao_value
        and (_reacquire_ref_icao_value in _support_icao_set)
    )
    if _ref_selection_source == "retained_epoch":
        if _ref_present_fit_pool:
            _ref_selection_source = "fit_history"
            _ref_selection_reason = "reference_present_in_fit_pool_not_current_epoch_input"
        elif _ref_present_support_pool:
            _ref_selection_source = "support_pool"
            _ref_selection_reason = "reference_present_in_support_pool_not_current_epoch_input"

    _best_candidate_icao = str((go_sync or {}).get("reacquire_better_ref_candidate_icao") or "").strip().upper() if isinstance(go_sync, dict) else ""
    _best_candidate_age_s = _to_finite_float((go_sync or {}).get("reacquire_better_ref_candidate_pos_age_s")) if isinstance(go_sync, dict) else None
    _best_candidate_obs_count = int((go_sync or {}).get("reacquire_better_ref_candidate_obs_count") or 0) if isinstance(go_sync, dict) else 0
    _best_candidate_fit_eligible = (go_sync or {}).get("reacquire_better_ref_candidate_fit_eligible") if isinstance(go_sync, dict) else None
    _best_candidate_residual_deg = _to_finite_float((go_sync or {}).get("shadow_ref_candidate_residual_deg")) if isinstance(go_sync, dict) else None
    _better_ref_candidate_available = bool(
        (go_sync or {}).get("reacquire_better_ref_candidate_available")
    ) if isinstance(go_sync, dict) else False
    _replacement_suppressed_reason = None
    if _better_ref_candidate_available:
        if _reacquire_ref_pos_fresh:
            _replacement_suppressed_reason = "current_reference_already_fresh"
        elif not _reacquire_aircraft_count_ok:
            _replacement_suppressed_reason = "insufficient_current_epoch_aircraft"
        elif not _reacquire_fit_support_ok:
            _replacement_suppressed_reason = "insufficient_fit_support"
        elif not _reacquire_exit_trigger_seen:
            _replacement_suppressed_reason = "reacquire_trigger_not_active"
        else:
            _replacement_suppressed_reason = "reference_not_replaced_by_design"

    _shadow_reacquire_with_best_fresh_ref = bool(
        (go_sync or {}).get("shadow_reacquire_with_best_fresh_ref")
    ) if isinstance(go_sync, dict) else bool(
        _holdover
        and not _reacquire_ref_pos_fresh
        and _better_ref_candidate_available
    )
    _shadow_all_gates_pass_with_candidate = bool(
        _shadow_reacquire_with_best_fresh_ref
        and _reacquire_valid_period
        and _reacquire_aircraft_count_ok
        and _reacquire_fit_support_ok
        and _reacquire_hard_reject_condition_ok
        and _reacquire_exit_trigger_seen
    )
    _shadow_safety_flags = []
    if _shadow_reacquire_with_best_fresh_ref:
        if _best_candidate_residual_deg is not None and abs(_best_candidate_residual_deg) > 50.0:
            _shadow_safety_flags.append("candidate_residual_hard_reject")
        if not _reacquire_aircraft_count_ok:
            _shadow_safety_flags.append("aircraft_count_not_ok")
        if not _reacquire_fit_support_ok:
            _shadow_safety_flags.append("fit_support_not_ok")

    payload.update({
        "holdover_entered_ts": _holdover_entered_ts,
        "holdover_age_s": (
            max(0.0, _holdover_now_ts - float(_holdover_entered_ts))
            if _holdover and _holdover_entered_ts is not None else None
        ),
        "holdover_last_transition_ts": _holdover_last_transition_ts,
        "holdover_exit_attempted": _holdover_exit_attempted,
        "holdover_exit_allowed": _holdover_exit_allowed if _holdover else False,
        "holdover_exit_block_reason": _holdover_exit_block_reason,
        "holdover_exit_first_failed_gate": _holdover_exit_first_failed_gate,
        "reacquire_valid_period": _reacquire_valid_period,
        "reacquire_valid_ref_icao": _reacquire_valid_ref_icao,
        "reacquire_ref_position_present": _reacquire_ref_position_present,
        "reacquire_ref_pos_age_s": _reacquire_ref_pos_age_s,
        "reacquire_ref_pos_age_limit_s": _reacquire_ref_pos_age_limit_s,
        "reacquire_ref_pos_fresh": _reacquire_ref_pos_fresh,
        "reacquire_n_aircraft": _reacquire_n_aircraft,
        "reacquire_min_aircraft": _reacquire_min_aircraft,
        "reacquire_aircraft_count_ok": _reacquire_aircraft_count_ok,
        "reacquire_support_obs_count": _reacquire_support_obs_count,
        "reacquire_support_obs_min": _reacquire_support_obs_min,
        "reacquire_support_obs_ok": _reacquire_support_obs_ok,
        "reacquire_support_icao_count": _reacquire_support_icao_count,
        "reacquire_support_icao_min": _reacquire_support_icao_min,
        "reacquire_support_icao_ok": _reacquire_support_icao_ok,
        "reacquire_effective_obs_count": _reacquire_effective_obs_count,
        "reacquire_effective_icao_count": _reacquire_effective_icao_count,
        "reacquire_fit_support_ok": _reacquire_fit_support_ok,
        "reacquire_hard_reject_streak": _reacquire_hard_reject_streak,
        "reacquire_min_hard_reject_streak": _reacquire_min_hard_reject_streak,
        "reacquire_hard_reject_streak_ok": _reacquire_hard_reject_streak_ok,
        "reacquire_fallback_hard_rejects_min": _reacquire_fallback_hard_rejects_min,
        "reacquire_last_accepted_epoch_age_s": _reacquire_last_accepted_epoch_age_s,
        "reacquire_fallback_age_limit_s": _reacquire_fallback_age_limit_s,
        "reacquire_last_accepted_age_ok": _reacquire_last_accepted_age_ok,
        "reacquire_fallback_allowed": _reacquire_fallback_allowed,
        "reacquire_hard_reject_condition_ok": _reacquire_hard_reject_condition_ok,
        "reacquire_current_hard_reject": _reacquire_current_hard_reject,
        "reacquire_exit_trigger_seen": _reacquire_exit_trigger_seen,
        "reacquire_can_reacquire_base": _reacquire_can_reacquire_base,
        "reacquire_exit_code_path": "holdover_hard_residual_reject_branch_only",
        "reacquire_exit_decision": (
            "reacquired_provisional_or_exit_holdover" if _reacquire_all_gates_pass
            else "holdover_retained"
        ),
        "reacquire_exit_decision_reason": (
            "all_reacquire_conditions_met_but_holdover_state_still_true_temporal_or_missed_exit"
            if _reacquire_temporal_pending
            else (
                "all_reacquire_conditions_met_on_hard_reject_epoch"
                if _reacquire_all_gates_pass
                else (_holdover_exit_first_failed_gate or "not_in_holdover")
            )
        ),
        "reacquire_temporal_pending": _reacquire_temporal_pending,
        "reacquire_hidden_gate_name": (
            "reacquire_exit_state_not_applied"
            if _reacquire_temporal_pending
            else (
                _holdover_exit_first_failed_gate
                if _holdover_exit_first_failed_gate in {"reacquire_exit_trigger_hard_residual", "reacquire_hard_reject_condition", "reacquire_fit_support"}
                else None
            )
        ),
        "reacquire_hidden_gate_pass": (
            False
            if _reacquire_temporal_pending
            else (
                None
                if _holdover_exit_first_failed_gate is None
                else (
                    False
                    if _holdover_exit_first_failed_gate in {"reacquire_exit_trigger_hard_residual", "reacquire_hard_reject_condition", "reacquire_fit_support"}
                    else None
                )
            )
        ),
        "reacquire_all_gates_pass": _reacquire_all_gates_pass,
        "reacquire_ref_selection_source": _ref_selection_source,
        "reacquire_ref_selection_reason": _ref_selection_reason,
        "reacquire_ref_icao_current_epoch_present": _ref_present_current_epoch,
        "reacquire_ref_icao_fit_pool_present": _ref_present_fit_pool,
        "reacquire_ref_icao_support_pool_present": _ref_present_support_pool,
        "reacquire_better_ref_candidate_available": _better_ref_candidate_available,
        "reacquire_better_ref_candidate_icao": _best_candidate_icao or None,
        "reacquire_better_ref_candidate_pos_age_s": _best_candidate_age_s,
        "reacquire_better_ref_candidate_obs_count": _best_candidate_obs_count,
        "reacquire_better_ref_candidate_fit_eligible": _best_candidate_fit_eligible,
        "reacquire_ref_replacement_suppressed_reason": _replacement_suppressed_reason,
        "shadow_reacquire_with_best_fresh_ref": _shadow_reacquire_with_best_fresh_ref,
        "shadow_ref_candidate_icao": (_best_candidate_icao or None) if _shadow_reacquire_with_best_fresh_ref else None,
        "shadow_ref_candidate_age_s": _best_candidate_age_s if _shadow_reacquire_with_best_fresh_ref else None,
        "shadow_ref_candidate_residual_deg": _best_candidate_residual_deg if _shadow_reacquire_with_best_fresh_ref else None,
        "shadow_ref_candidate_support_obs": _best_candidate_obs_count if _shadow_reacquire_with_best_fresh_ref else None,
        "shadow_ref_candidate_support_icaos": (1 if _best_candidate_icao else 0) if _shadow_reacquire_with_best_fresh_ref else None,
        "shadow_all_reacquire_gates_pass_with_candidate": _shadow_all_gates_pass_with_candidate,
        "shadow_safety_flags": _shadow_safety_flags if _shadow_reacquire_with_best_fresh_ref else [],
    })

    # --- Stage 3R diagnostic summaries derived from handoff gate results ---
    _hgf = handoff_gate_failures  # shorthand
    _py_gates = _hgf.get("python_base", {})
    _go_gates = _hgf.get("go_readiness", {})
    _phase_gates = _hgf.get("phase_readiness", {})
    _period_stable_gate = _go_gates.get("go_period_stable", {}) if _go_gates else {}
    payload.update({
        "period_stability_state": (
            "pass"
            if _period_stable_gate.get("passed") is True
            else (_period_stable_gate.get("reason") or None)
        ) if _py_gates else None,
        "fit_inlier_ratio_ok": (
            _go_gates.get("fit_inlier_ratio_ok", {}).get("passed")
            if _go_gates else None
        ),
        "fit_inlier_ratio_state": (
            _go_gates.get("fit_inlier_ratio_ok", {}).get("state")
            if _go_gates else None
        ),
        "fit_inlier_ratio_reason": (
            _go_gates.get("fit_inlier_ratio_ok", {}).get("reason")
            if _go_gates else None
        ),
        "fit_inlier_ratio_threshold": (
            _go_gates.get("fit_inlier_ratio_ok", {}).get("threshold", _GO_FIT_INLIER_RATIO_MIN)
            if _go_gates else _GO_FIT_INLIER_RATIO_MIN
        ),
        "contamination_state": (
            getattr(sync, "contamination_state", None)
            or (
                "insufficient_data"
                if _go_gates
                else "insufficient_data"
            )
        ),
        "contamination_gate_reason": (
            getattr(sync, "contamination_reason", None)
            or (
                (_go_gates.get("go_contamination_state", {}).get("reason") or "stage8_not_available_stub")
                if _go_gates
                else "stage8_not_available_stub"
            )
        ),
        "slope_trend_state": (
            (
                (_go_gates.get("go_slope_converged", {}).get("reason") or "converged")
                if _go_gates.get("go_slope_converged", {}).get("passed") is True
                else (_go_gates.get("go_slope_converged", {}).get("reason") or "insufficient_slope_history")
            )
        ) if _go_gates else None,
        "slope_not_converged_reason": (
            (
                _go_gates.get("go_slope_converged", {}).get("reason")
                if _go_gates.get("go_slope_converged", {}).get("passed") is False
                else None
            )
        ) if _go_gates else None,
        "slope_converged": (
            _go_gates.get("go_slope_converged", {}).get("passed")
            if _go_gates else None
        ),
        "slope_near_zero_window_pass": (
            _go_gates.get("go_slope_converged", {}).get("slope_near_zero_window_pass")
            if _go_gates else None
        ),
        "slope_near_zero_window_duration_s": (
            _go_gates.get("go_slope_converged", {}).get("slope_near_zero_window_duration_s")
            if _go_gates else None
        ),
        "slope_near_zero_required_duration_s": (
            _go_gates.get("go_slope_converged", {}).get("slope_near_zero_required_duration_s")
            if _go_gates else None
        ),
        "slope_near_zero_threshold_deg_s": (
            _go_gates.get("go_slope_converged", {}).get("slope_near_zero_threshold_deg_s")
            if _go_gates else None
        ),
        "slope_near_zero_max_abs_slope_deg_s": (
            _go_gates.get("go_slope_converged", {}).get("slope_near_zero_max_abs_slope_deg_s")
            if _go_gates else None
        ),
        "slope_near_zero_sample_count": (
            _go_gates.get("go_slope_converged", {}).get("slope_near_zero_sample_count")
            if _go_gates else None
        ),
        "slope_near_zero_fail_reason": (
            _go_gates.get("go_slope_converged", {}).get("slope_near_zero_fail_reason")
            if _go_gates else None
        ),
        "slope_regression_pass": (
            _go_gates.get("go_slope_converged", {}).get("slope_regression_pass")
            if _go_gates else None
        ),
        "slope_regression_window_s": (
            _go_gates.get("go_slope_converged", {}).get("slope_regression_window_s")
            if _go_gates else None
        ),
        "slope_regression_r2": (
            _go_gates.get("go_slope_converged", {}).get("slope_regression_r2")
            if _go_gates else None
        ),
        "slope_regression_r2_min": (
            _go_gates.get("go_slope_converged", {}).get("slope_regression_r2_min")
            if _go_gates else None
        ),
        "slope_regression_trend_deg_s2": (
            _go_gates.get("go_slope_converged", {}).get("slope_regression_trend_deg_s2")
            if _go_gates else None
        ),
        "slope_regression_trend_direction": (
            _go_gates.get("go_slope_converged", {}).get("slope_regression_trend_direction")
            if _go_gates else None
        ),
        "slope_regression_sample_count": (
            _go_gates.get("go_slope_converged", {}).get("slope_regression_sample_count")
            if _go_gates else None
        ),
        "slope_regression_fail_reason": (
            _go_gates.get("go_slope_converged", {}).get("slope_regression_fail_reason")
            if _go_gates else None
        ),
        "slope_not_converged_subreason": (
            _go_gates.get("go_slope_converged", {}).get("slope_not_converged_subreason")
            if _go_gates else None
        ),
        "phase_authority_reason": next(
            (
                str(v.get("reason") or k)
                for k, v in (_hgf.get("phase_readiness") or {}).items()
                if v.get("passed") is False
            ),
            None,
        ),
    })
    if payload.get("slope_converged") is False:
        fit_reset_reason = str(payload.get("fit_epoch_reset_reason") or "")
        if str(payload.get("handoff_reason") or "").startswith("go_soft_failure_holdover:"):
            payload["slope_not_converged_subreason"] = "soft_failure_hold"
        elif fit_reset_reason in {"phase_offset_discontinuity", "reference_changed", "anchor_changed"}:
            payload["slope_not_converged_subreason"] = "recent_reset_or_rebase"
        elif not payload.get("slope_not_converged_subreason"):
            payload["slope_not_converged_subreason"] = "unknown"

    payload.update(_build_go_diagnostic_fields(sync, go_sync=go_sync))
    payload.update(_build_go_promotion_failure_diagnostic_aliases(payload, go_sync=go_sync))
    payload["transition_quarantine_count"] = int(
        (go_sync or {}).get(
            "transition_quarantine_count",
            payload.get("transition_quarantine_count", 0),
        ) or 0
    )
    payload["transition_quarantine_fit_excluded_count"] = int(
        (go_sync or {}).get(
            "transition_quarantine_fit_excluded_count",
            payload.get("transition_quarantine_fit_excluded_count", 0),
        ) or 0
    )
    payload["transition_quarantine_hard_reject_suppressed_count"] = int(
        (go_sync or {}).get(
            "transition_quarantine_hard_reject_suppressed_count",
            payload.get("transition_quarantine_hard_reject_suppressed_count", 0),
        ) or 0
    )
    payload["transition_quarantine_last_ts"] = (go_sync or {}).get(
        "transition_quarantine_last_ts",
        payload.get("transition_quarantine_last_ts"),
    )
    payload["transition_quarantine_last_reason"] = (go_sync or {}).get(
        "transition_quarantine_last_reason",
        payload.get("transition_quarantine_last_reason"),
    )
    payload["transition_quarantine_window_s"] = (go_sync or {}).get(
        "transition_quarantine_window_s",
        payload.get("transition_quarantine_window_s"),
    )
    payload["phase_offset_discontinuity_count"] = (go_sync or {}).get(
        "phase_offset_discontinuity_count",
        payload.get("phase_offset_discontinuity_count"),
    )
    payload["phase_offset_discontinuity_rebased_gradual_drift_count"] = (go_sync or {}).get(
        "phase_offset_discontinuity_rebased_gradual_drift_count",
        payload.get("phase_offset_discontinuity_rebased_gradual_drift_count"),
    )
    payload["hard_bound_reject_count"] = (go_sync or {}).get(
        "hard_bound_reject_count",
        payload.get("go_diagnostic_consecutive_hard_bound_rejects"),
    )
    payload["slew_limited_count"] = (go_sync or {}).get(
        "slew_limited_count",
        payload.get("slew_limited_count"),
    )

    # --- Python shadow refinement fields (present when Python runs as shadow) ---
    payload["py_shadow_period_delta_s"] = None
    payload["py_shadow_period_correction_ppm"] = None
    payload["py_shadow_effective_period_s"] = None
    payload["py_shadow_residual_slope_deg_per_s"] = None
    payload["py_shadow_fit_observation_count"] = None
    payload["py_shadow_fit_span_s"] = None
    payload["py_shadow_refinement_status"] = None
    if py_shadow:
        for key in (
            "py_shadow_period_delta_s",
            "py_shadow_period_correction_ppm",
            "py_shadow_effective_period_s",
            "py_shadow_residual_slope_deg_per_s",
            "py_shadow_fit_observation_count",
            "py_shadow_fit_span_s",
            "py_shadow_refinement_status",
        ):
            if key in py_shadow:
                payload[key] = py_shadow[key]

    # --- Python shadow delta vs Go delta comparison (ppm) ---
    payload["py_shadow_delta_ppm_minus_go_delta_ppm"] = None
    py_shadow_delta = payload.get("py_shadow_period_delta_s")
    py_base_for_ppm = payload.get("base_period_s") or py_shadow.get("py_shadow_base_period_s") if py_shadow else None
    go_retained_delta = payload.get("go_diagnostic_retained_delta_s")
    if (
        _is_finite_number(py_shadow_delta)
        and _is_finite_number(py_base_for_ppm)
        and _is_finite_number(go_retained_delta)
        and float(py_base_for_ppm) > 0.0
    ):
        py_shadow_ppm = float(py_shadow_delta) / float(py_base_for_ppm) * 1_000_000.0
        go_retained_ppm = float(go_retained_delta) / float(py_base_for_ppm) * 1_000_000.0
        payload["py_shadow_delta_ppm_minus_go_delta_ppm"] = py_shadow_ppm - go_retained_ppm

    # --- Period authority transition diagnostics ---
    if authority_transitions:
        last = authority_transitions[-1]
        payload["last_period_authority_transition_ts"] = last.get("ts")
        payload["last_period_authority_transition_from"] = last.get("from")
        payload["last_period_authority_transition_to"] = last.get("to")
        payload["last_period_authority_transition_reason"] = last.get("reason")
    else:
        payload["last_period_authority_transition_ts"] = None
        payload["last_period_authority_transition_from"] = None
        payload["last_period_authority_transition_to"] = None
        payload["last_period_authority_transition_reason"] = None

    # --- Go operational gate failures (from current handoff evaluation) ---
    go_op_failures: dict[str, str] = {}
    handoff_failures = payload.get("handoff_gate_failures") or {}
    for section in ("python_base", "go_readiness", "phase_readiness"):
        section_gates = handoff_failures.get(section) or {}
        for gate_name, gate_state in section_gates.items():
            if isinstance(gate_state, dict) and gate_state.get("passed") is False:
                go_op_failures[f"{section}.{gate_name}"] = str(gate_state.get("reason") or "failed")
    payload["go_operational_gate_failures"] = go_op_failures if go_op_failures else None

    # Stage 10 attribution remediation for live unclassified shape:
    # emit hysteresis attribution only when explicit pending-state diagnostics
    # indicate promotion hysteresis is actually active.
    if (
        bool(payload.get("go_operational_enabled"))
        and not bool(payload.get("go_operational_active"))
        and payload.get("go_operational_blocking_gate") == "go_readiness.unclassified_state"
        and str(payload.get("handoff_reason") or "") == "go_state_unclassified"
        and str(payload.get("go_operational_hysteresis_decision") or "") == "pending"
        and int(payload.get("go_operational_promotion_threshold") or 0) > 0
        and int(payload.get("go_operational_ready_streak") or 0)
        < int(payload.get("go_operational_promotion_threshold") or 0)
        and not bool(payload.get("holdover"))
        and not str(payload.get("go_sync_unusable_reason") or "")
        and not str(payload.get("go_diagnostic_go_sync_unusable_reason") or "")
        and payload.get("go_diagnostic_go_sync_usable_quality_ok") is True
        and payload.get("go_diagnostic_go_sync_usable_holdover_ok") is True
        and payload.get("go_diagnostic_go_sync_usable_period_agrees") is True
        and payload.get("go_diagnostic_go_sync_usable_strict_gate_pass") is True
    ):
        payload["go_operational_blocking_gate"] = "go_readiness_hysteresis"
        payload["go_operational_blocking_reason"] = "go_ready_pending_hysteresis"
        payload["blocking_gate"] = "go_readiness_hysteresis"
        payload["handoff_reason"] = "go_ready_pending_hysteresis"

    if (
        bool(payload.get("go_operational_enabled"))
        and not bool(payload.get("go_operational_active"))
        and stale_readiness_evidence_effective
        and (
            payload.get("go_operational_blocking_gate") == "go_readiness_hysteresis"
            or payload.get("handoff_reason") == "go_ready_pending_hysteresis"
        )
    ):
        payload["go_operational_blocking_gate"] = "go_readiness.go_evidence_fresh"
        payload["go_operational_blocking_reason"] = "stale_go_evidence"
        payload["blocking_gate"] = "go_readiness.go_evidence_fresh"
        payload["handoff_reason"] = "stale_go_evidence"

    geo_eval = manual_geographic_eval if isinstance(manual_geographic_eval, dict) else None
    if geo_eval is None:
        geo_eval = {
            "active": False,
            "status": "absent",
            "reason": "calibration_absent",
            "record": None,
            "age_s": None,
        }
    geo_record = geo_eval.get("record") if isinstance(geo_eval.get("record"), dict) else {}
    underlying_phase_basis = payload.get("phase_basis")
    underlying_phase_authority = payload.get("phase_authority")
    localisation_safe_phase = bool(geo_eval.get("active", False))
    localisation_safe_phase_reason = str(
        geo_eval.get("reason") or ("ok" if localisation_safe_phase else "calibration_absent")
    )
    payload.update({
        "geographic_phase_calibrated": bool(geo_record.get("geographic_phase_calibrated", False)),
        "geographic_phase_offset_deg": geo_record.get("geographic_phase_offset_deg"),
        "geographic_phase_offset_convention": geo_record.get("geographic_phase_offset_convention")
            or _GEOGRAPHIC_PHASE_OFFSET_CONVENTION,
        "geographic_phase_source": geo_record.get("geographic_phase_source"),
        "geographic_phase_calibrated_at_ts": geo_record.get("geographic_phase_calibrated_at_ts"),
        "geographic_phase_valid_until_ts": geo_record.get("geographic_phase_valid_until_ts"),
        "geographic_phase_max_age_s": geo_record.get("geographic_phase_max_age_s"),
        "geographic_phase_confidence_operator": geo_record.get("geographic_phase_confidence_operator"),
        "geographic_phase_notes": geo_record.get("geographic_phase_notes"),
        "geographic_phase_location_lat": geo_record.get("geographic_phase_location_lat"),
        "geographic_phase_location_lon": geo_record.get("geographic_phase_location_lon"),
        "geographic_phase_receiver_id": geo_record.get("geographic_phase_receiver_id"),
        "geographic_phase_receiver_source": geo_record.get("geographic_phase_receiver_source"),
        "geographic_phase_epoch_us": geo_record.get("geographic_phase_epoch_us"),
        "geographic_phase_status": str(geo_eval.get("status") or "absent"),
        "geographic_phase_invalid_reason": None if localisation_safe_phase else localisation_safe_phase_reason,
        "geographic_phase_age_s": geo_eval.get("age_s"),
        "geographic_phase_gate_calibration_record_present": bool(
            (geo_eval.get("gates") or {}).get("geographic_phase_gate_calibration_record_present", False)
        ),
        "geographic_phase_gate_offset_finite": bool(
            (geo_eval.get("gates") or {}).get("geographic_phase_gate_offset_finite", False)
        ),
        "geographic_phase_gate_convention_valid": bool(
            (geo_eval.get("gates") or {}).get("geographic_phase_gate_convention_valid", False)
        ),
        "geographic_phase_gate_not_stale": bool(
            (geo_eval.get("gates") or {}).get("geographic_phase_gate_not_stale", False)
        ),
        "geographic_phase_gate_context_match": bool(
            (geo_eval.get("gates") or {}).get("geographic_phase_gate_context_match", False)
        ),
        "geographic_phase_gate_sync_present": bool(
            (geo_eval.get("gates") or {}).get("geographic_phase_gate_sync_present", False)
        ),
        "geographic_phase_gate_sync_usable": bool(
            (geo_eval.get("gates") or {}).get("geographic_phase_gate_sync_usable", False)
        ),
        "geographic_phase_gate_go_operational_active": bool(
            (geo_eval.get("gates") or {}).get("geographic_phase_gate_go_operational_active", False)
        ),
        "geographic_phase_gate_period_authority_go_refined": bool(
            (geo_eval.get("gates") or {}).get("geographic_phase_gate_period_authority_go_refined", False)
        ),
        "geographic_phase_gate_not_holdover": bool(
            (geo_eval.get("gates") or {}).get("geographic_phase_gate_not_holdover", False)
        ),
        "geographic_phase_gate_all_pass": bool(
            (geo_eval.get("gates") or {}).get("geographic_phase_gate_all_pass", False)
        ),
        "geographic_phase_first_failed_gate": geo_eval.get("first_failed_gate"),
        "geographic_phase_operational_predicate_source": (geo_eval.get("raw") or {}).get(
            "geographic_phase_operational_predicate_source"
        ),
        "geographic_phase_raw_sync_usable": (geo_eval.get("raw") or {}).get("geographic_phase_raw_sync_usable"),
        "geographic_phase_raw_go_operational_active": (geo_eval.get("raw") or {}).get(
            "geographic_phase_raw_go_operational_active"
        ),
        "geographic_phase_raw_period_authority": (geo_eval.get("raw") or {}).get(
            "geographic_phase_raw_period_authority"
        ),
        "geographic_phase_raw_sync_authority": (geo_eval.get("raw") or {}).get(
            "geographic_phase_raw_sync_authority"
        ),
        "geographic_phase_raw_holdover": (geo_eval.get("raw") or {}).get("geographic_phase_raw_holdover"),
        "geographic_phase_raw_handoff_state": (geo_eval.get("raw") or {}).get("geographic_phase_raw_handoff_state"),
        "geographic_phase_raw_handoff_reason": (geo_eval.get("raw") or {}).get("geographic_phase_raw_handoff_reason"),
        "geographic_phase_raw_go_operational_blocking_gate": (geo_eval.get("raw") or {}).get(
            "geographic_phase_raw_go_operational_blocking_gate"
        ),
        "geographic_phase_raw_source": (geo_eval.get("raw") or {}).get("geographic_phase_raw_source"),
        "geographic_phase_raw_phase_basis_before_overlay": (geo_eval.get("raw") or {}).get(
            "geographic_phase_raw_phase_basis_before_overlay"
        ),
        "localisation_safe_phase": localisation_safe_phase,
        "localisation_safe_phase_reason": localisation_safe_phase_reason,
        "underlying_phase_basis": underlying_phase_basis,
        "underlying_phase_authority": underlying_phase_authority,
    })
    if localisation_safe_phase:
        payload["phase_basis"] = "geographic"
        payload["phase_is_absolute"] = True
        payload["phase_absolute_available"] = True
        payload["phase_authority"] = "geographic_manual"
        payload["phase_offset_geographic_deg"] = float(geo_eval.get("phase_offset_geographic_deg"))
        payload["phase_status_display"] = "geographic_calibrated"

    # --- Feature flag exposure ---
    payload["go_refiner_operational_enabled"] = go_refiner_operational_enabled

    # --- Enforce phase semantics invariants before serialisation ---
    payload = _normalise_phase_fields(payload)
    payload.update(_derive_stage10_readiness_fields(payload))
    _annotate_sync_ownership_and_comparison(payload)

    return payload


def _sync_source_has_rich_python_diagnostics(sync: "LiveSyncState | None") -> bool:
    """Return True when the current sync source carries Python-only rich diagnostics."""
    return bool(sync is not None and getattr(sync, "source", None) == "multi_aircraft_burst")


def _gate_value(passed: bool | None, reason: str | None = None) -> dict:
    return {"passed": passed, "reason": reason}


def _finite_positive(value: float | None) -> bool:
    return _is_finite_number(value) and float(value) > 0.0


def _normalise_phase_fields(payload: dict) -> dict:
    """Enforce phase semantics invariants before serialisation.

    Canonical phase basis values and their constraints:

    sweep_epoch_only:
        A sweep epoch/rotation phase exists for timing prediction only.
        It is NOT a known geographic beam direction.
        phase_is_absolute must be False.
        phase_offset_geographic_deg must be None.

    anchor_relative:
        Phase is relative to a selected anchor aircraft or anchor-derived frame.
        It is NOT a known geographic beam direction.
        phase_is_absolute must be False.
        phase_offset_geographic_deg must be None.

    geographic:
        Phase is a validated geographic beam direction.
        This is the ONLY basis where phase_is_absolute may be True.
        phase_offset_geographic_deg must be finite when phase_is_absolute is True.

    unavailable:
        No usable phase basis exists.
        phase_is_absolute must be False.
        phase_offset_geographic_deg must be None.

    phase_offset_basis must be one of: sweep_epoch | anchor_relative | geographic | unavailable

    If contradictory inputs are detected, normalise to the conservative state
    and append a diagnostic warning.
    """
    phase_basis = str(payload.get("phase_basis") or "sweep_epoch_only")
    phase_is_absolute = bool(payload.get("phase_is_absolute", False))
    phase_offset_geographic_deg = payload.get("phase_offset_geographic_deg")
    phase_absolute_available = bool(payload.get("phase_absolute_available", False))
    phase_authority = str(payload.get("phase_authority") or "")
    provided_offset_basis = payload.get("phase_offset_basis")
    warnings = list(payload.get("consistency_warnings") or [])

    valid_offset_bases = {"sweep_epoch", "anchor_relative", "geographic", "unavailable"}

    if phase_basis == "sweep_epoch_only":
        phase_offset_basis = "sweep_epoch"
    elif phase_basis == "anchor_relative":
        phase_offset_basis = "anchor_relative"
    elif phase_basis == "geographic":
        phase_offset_basis = "geographic"
    else:
        phase_offset_basis = "unavailable"

    if provided_offset_basis is not None and str(provided_offset_basis) != phase_offset_basis:
        warnings.append(
            "phase_offset_basis_mismatch_normalised_from_"
            + str(provided_offset_basis)
            + "_to_"
            + phase_offset_basis
        )

    if provided_offset_basis is not None and str(provided_offset_basis) not in valid_offset_bases:
        warnings.append(
            "phase_offset_basis_invalid_normalised_from_"
            + str(provided_offset_basis)
            + "_to_"
            + phase_offset_basis
        )

    if phase_is_absolute and phase_basis != "geographic":
        warnings.append("phase_is_absolute_normalised_to_false_not_geographic")
        phase_is_absolute = False

    if phase_basis != "geographic" or not phase_is_absolute:
        phase_offset_geographic_deg = None

    if phase_basis == "unavailable":
        phase_is_absolute = False

    absolute_authority_keywords = ("go_runtime", "geographic", "trusted")
    if phase_is_absolute and phase_basis == "geographic" and not any(kw in phase_authority.lower() for kw in absolute_authority_keywords):
        warnings.append("phase_authority_phase_basis_mismatch")

    if not phase_is_absolute and phase_basis == "geographic" and phase_authority and any(kw in phase_authority.lower() for kw in absolute_authority_keywords):
        pass

    # Enforce phase_absolute_available consistency:
    # true only for geographic + absolute + finite geographic offset.
    geographic_offset_finite = (
        phase_offset_geographic_deg is not None
        and _is_finite_number(phase_offset_geographic_deg)
    )
    absolute_available_expected = (
        phase_basis == "geographic"
        and phase_is_absolute
        and geographic_offset_finite
    )
    if absolute_available_expected and not phase_absolute_available:
        warnings.append("phase_absolute_available_normalised_to_true_geographic_absolute_offset_present")
        phase_absolute_available = True
    if not absolute_available_expected and phase_absolute_available:
        warnings.append("phase_absolute_available_normalised_to_false_not_geographic_absolute")
        phase_absolute_available = False

    return {
        **payload,
        "phase_offset_basis": phase_offset_basis,
        "phase_offset_geographic_deg": phase_offset_geographic_deg,
        "phase_is_absolute": phase_is_absolute,
        "phase_absolute_available": phase_absolute_available,
        "consistency_warnings": warnings,
    }


class AircraftPositionTracker:
    """Lightweight tracker of latest ADS-B position + velocity per ICAO.

    Updated in real-time from DF17/18 messages. Provides instantaneous
    position lookup with optional velocity-based projection for DF11 messages
    that arrive between ADS-B position updates.

    This is separate from AircraftState — it exists solely to provide
    precise position-at-DF11-time for radar localisation.
    """
    __slots__ = ("_positions", "_lock")

    def __init__(self) -> None:
        import threading
        self._lock = threading.Lock()
        # {icao: {"lat", "lon", "groundspeed_kts", "track_deg", "ts"}}
        self._positions: dict[str, dict] = {}

    def prune_stale(self, max_age_s: float = _ADSB_POSITION_MAX_AGE_S * 2) -> int:
        """Remove entries older than max_age_s. Returns count removed."""
        cutoff = time.time() - max_age_s
        with self._lock:
            stale = [icao for icao, entry in self._positions.items()
                     if entry["ts"] < cutoff]
            for icao in stale:
                del self._positions[icao]
        return len(stale)

    def size(self) -> int:
        with self._lock:
            return len(self._positions)

    def update(self, icao: str, lat: float, lon: float,
               groundspeed_kts: float | None = None,
               track_deg: float | None = None,
               ts: float | None = None) -> None:
        """Update the latest position for an ICAO from an ADS-B message."""
        if ts is None:
            ts = time.time()
        with self._lock:
            self._positions[icao] = {
                "lat": lat,
                "lon": lon,
                "groundspeed_kts": groundspeed_kts,
                "track_deg": track_deg,
                "ts": ts,
            }

    def get_position_at(self, icao: str, wall_ts: float) -> dict | None:
        """Get aircraft position at a specific wall-clock time.

        Uses the latest ADS-B position and projects forward/backward using
        velocity vector if available. Falls back to raw position if no
        velocity data is available.
        """
        with self._lock:
            entry = self._positions.get(icao)
        if entry is None:
            return None

        projection_horizon_s = wall_ts - entry["ts"]
        source_age_s = abs(projection_horizon_s)
        if source_age_s > _ADSB_POSITION_MAX_AGE_S:
            return None  # Too stale

        lat = entry["lat"]
        lon = entry["lon"]
        groundspeed_kts = entry.get("groundspeed_kts")
        track_deg = entry.get("track_deg")

        # If within 1 second, use the source position directly. Freshness still
        # describes the source fix; no motion projection is applied.
        if source_age_s <= 1.0:
            return {
                "lat": lat,
                "lon": lon,
                "interpolated": False,
                "extrapolated": False,
                "position_age_seconds": source_age_s,
                "source_age_seconds": source_age_s,
                "source_time_offset_seconds": projection_horizon_s,
                "projection_horizon_seconds": 0.0,
                "source_wall_ts": entry["ts"],
            }

        # Try to project using velocity vector — this is interpolation, so report age
        if groundspeed_kts is not None and track_deg is not None and groundspeed_kts > 0:
            import math
            v_ms = groundspeed_kts * 0.514444
            dlat = (v_ms * projection_horizon_s * math.cos(math.radians(track_deg))) / 111_320
            dlon = (v_ms * projection_horizon_s * math.sin(math.radians(track_deg))) / (
                111_320 * max(math.cos(math.radians(lat)), 1e-6)
            )
            return {
                "lat": lat + dlat,
                "lon": lon + dlon,
                "interpolated": True,
                "extrapolated": True,
                "groundspeed_kts": groundspeed_kts,
                "track_deg": track_deg,
                "position_age_seconds": source_age_s,
                "source_age_seconds": source_age_s,
                "source_time_offset_seconds": projection_horizon_s,
                "projection_horizon_seconds": projection_horizon_s,
                "source_wall_ts": entry["ts"],
            }

        # No velocity data — use position directly if reasonably fresh
        # Most aircraft don't transmit gs/track, so this is the common case
        # 5 seconds at 200m/s = ~1km position error, acceptable for radar localisation
        if source_age_s <= 5.0:
            return {
                "lat": lat,
                "lon": lon,
                "interpolated": False,
                "extrapolated": False,
                "position_age_seconds": source_age_s,
                "source_age_seconds": source_age_s,
                "source_time_offset_seconds": projection_horizon_s,
                "projection_horizon_seconds": 0.0,
                "source_wall_ts": entry["ts"],
            }

        return None  # Stale with no velocity vector


def _periods_match(period_a: float | None, period_b: float | None, tolerance: float = PERIOD_MATCH_TOLERANCE) -> bool:
    if period_a is None or period_b is None or period_a <= 0 or period_b <= 0:
        return False
    return abs(period_a - period_b) / max(period_a, period_b) <= tolerance


def _blend_period(existing_period: float | None, support_count: int, observed_period: float) -> tuple[float, int]:
    if existing_period is None or existing_period <= 0:
        return observed_period, 1
    weight = max(1, min(support_count, SUPPORT_CAP))
    blended = ((existing_period * weight) + observed_period) / (weight + 1)
    return blended, min(weight + 1, SUPPORT_CAP)


def _confidence_from_support(support_count: int, target: int) -> float:
    if target <= 0:
        return 0.0
    return round(min(support_count / target, 1.0), 3)


def _reinforce_period_slot(existing_period: float | None, support_count: int, observed_period: float | None) -> tuple[float | None, int]:
    if observed_period is None:
        return existing_period, support_count
    if existing_period is None:
        return observed_period, 1
    if _periods_match(existing_period, observed_period):
        return _blend_period(existing_period, support_count, observed_period)
    return existing_period, support_count


def _reinforce_radar_characteristics(radar_iid: RadarIID, model: RotationModel) -> None:
    """Maintain a long-term reinforced primary/secondary characteristic per IID."""
    observed_periods = [period for period in (model.dominant_period_s,) if period is not None]

    primary_period = radar_iid.period_s
    primary_support = radar_iid.primary_support_count

    for observed_period in observed_periods:
        support_gain = 0
        if model.dominant_period_s is not None and _periods_match(model.dominant_period_s, observed_period):
            support_gain = max(support_gain, model.primary_direct_count)

        if primary_period is not None and _periods_match(primary_period, observed_period):
            if support_gain > 0:
                primary_period, blended_support = _blend_period(primary_period, primary_support, observed_period)
                primary_support = min(blended_support + support_gain - 1, SUPPORT_CAP)
            continue
        if primary_period is None:
            if support_gain > 0:
                primary_period, primary_support = observed_period, support_gain
            continue

        if support_gain > 0:
            primary_support = max(primary_support - 1, 0)
            replacement_threshold = max(MIN_QUALIFYING_ICAOS, primary_support + 1)
            if support_gain >= replacement_threshold:
                primary_period = observed_period
                primary_support = min(support_gain, SUPPORT_CAP)
            continue

    radar_iid.period_s = primary_period
    radar_iid.secondary_period_s = None
    radar_iid.primary_support_count = primary_support
    radar_iid.secondary_support_count = 0
    radar_iid.period_std_s = model.period_std_s
    radar_iid.rpm = round(60.0 / primary_period, 3) if primary_period else None

    primary_confidence = _confidence_from_support(primary_support, PRIMARY_CONFIDENCE_TARGET)

    if primary_period is not None and primary_confidence >= 0.75:
        radar_iid.status = "SINGLE_RADAR"
        radar_iid.multi_radar_flag = False
    elif primary_period is not None and primary_confidence >= 0.35:
        radar_iid.status = "LIKELY_SINGLE"
        radar_iid.multi_radar_flag = False
    else:
        radar_iid.status = model.status
        radar_iid.multi_radar_flag = model.status in ("MULTI_RADAR", "CHECK_MULTI")


class RadarState:
    """In-process IID event accumulator and rotation model store.

    Consumes raw Beast frames via on_frame(), accumulates DF11 events,
    and builds per-IID rotation models on a background schedule.
    """

    def __init__(
        self,
        aircraft_state: Optional["AircraftState"] = None,
        track_store: Optional[Any] = None,
        receiver_lat: Optional[float] = None,
        receiver_lon: Optional[float] = None,
    ) -> None:
        self._aircraft_state = aircraft_state
        self._track_store = track_store
        self._receiver_lat: float = receiver_lat or 0.0
        self._receiver_lon: float = receiver_lon or 0.0

        # Diagnostics flag: controls whether expensive debug structures are populated.
        # Read once at startup from config so the hot path avoids attribute lookup cost.
        try:
            import config as _cfg
            self._diagnostics_enabled: bool = bool(getattr(_cfg, "RADAR_DIAGNOSTICS", False))
        except Exception:
            self._diagnostics_enabled = False

        # When True, FRAME_READY messages from radar-core are routed to the FM
        # mailbox and Python's own frame-finalization step is suppressed.
        # Set via enable_radar_core_frames() from main.py after startup.
        self._radar_core_frames_enabled: bool = False
        self._radar_core_frames_injected: int = 0
        self._radar_core_frame_inject_errors: int = 0
        self._radar_core_frames_injected_by_iid: dict[int, int] = {}
        self._python_frames_finalized_total: int = 0
        self._python_frames_finalized_by_iid: dict[int, int] = {}
        self._go_fm_states: dict[int, dict] = {}
        self._go_fm_pipeline_stats: dict[int, dict] = {}
        self._retired_go_fm_epochs_by_iid: dict[int, set[int]] = {}
        self._GO_FRAME_POSITIONS_MAX = 5000
        self._go_frame_positions: dict[int, deque] = {}
        self._go_frame_positions_revision: dict[int, int] = {}
        self._GO_TRACK_OBSERVATIONS_MAX = 8_000
        # Evidence-event retention: count-cap is a safety bound; time-based
        # pruning at DF11_RESIDUAL_EVENT_MAX_AGE_S (360s) is the actual governor
        # so the burst-residual chart honours the 300s display window even at
        # high burst rates. Previous 12_000 cap held only ~30s at typical rates,
        # which is why points rolled off after about 30s on the chart.
        self._GO_EVIDENCE_EVENTS_MAX = 60_000
        self._GO_SWEEP_FRAMES_MAX = 256
        self._go_sync_states_by_iid: dict[int, dict] = {}
        self._go_operational_contract_by_iid: dict[int, dict] = {}
        self._go_operational_contract_error_by_iid: dict[int, str] = {}
        self._go_operational_by_iid: dict[int, bool] = {}
        self._go_operational_ready_streak_by_iid: dict[int, int] = {}
        self._go_operational_ready_streak_started_ts_by_iid: dict[int, float] = {}
        self._go_operational_soft_failure_until_by_iid: dict[int, float] = {}
        # Hysteresis hold for population-based anchor demotion.
        # Maps (iid, anchor_icao) -> expiry_wall_ts.  Once an anchor is demoted
        # it stays demoted until expiry passes, even if the population agrees
        # on the next sweep.
        self._population_demotion_hold: dict[tuple[int, str], float] = {}
        self._py_shadow_sync_states: dict[int, dict] = {}
        self._period_authority_transitions: dict[int, list[dict]] = {}
        self._go_multi_sync_admission_by_iid: dict[int, dict] = {}
        self._go_sync_diagnostic_history_revision: dict[int, int] = {}
        self._compact_sync_debug_by_iid: dict[int, dict] = {}
        self._go_iid_state_revision: dict[int, int] = {}
        self._go_track_observations: deque = deque(maxlen=self._GO_TRACK_OBSERVATIONS_MAX)
        self._go_evidence_events: deque = deque(maxlen=self._GO_EVIDENCE_EVENTS_MAX)
        self._go_sweep_frames_by_iid: dict[int, deque] = {}
        self._go_sweep_frames_revision: dict[int, int] = {}
        self._go_reference_aircraft_by_iid: dict[int, dict] = {}
        self._go_snapshot_payload: dict | None = None

        # Lightweight ADS-B position tracker for real-time position capture
        self._adsb_tracker = AircraftPositionTracker()

        # Long-lived DF11 event deque: (arrival_us, iid, icao, signal_dbfs)
        # Pruned by age in update_rotation_models(); maxlen caps worst-case growth
        # between pruning cycles at high DF11 rates (oldest events evicted first).
        self._iid_events: deque[tuple[float, int, str, float | None]] = deque(maxlen=_IID_EVENTS_MAX)
        self._df11_residual_events: deque[tuple[float, int, str, float | None]] = deque(maxlen=_IID_EVENTS_MAX)
        self._df11_residual_events_by_iid: dict[
            int, deque[tuple[float, int, str, float | None]]
        ] = {}
        self._iid_latest_arrival_us: dict[int, float] = {}

        # Per-IID compact burst records: {iid: deque[BurstRecord]}
        # One record per fired burst; replaces _iid_events as the source for
        # rotation analysis. Pruned to BURST_RECORD_MAX_AGE_S plus a bounded
        # density-aware per-IID count cap in _append_burst_record().
        self._burst_records: dict[int, deque] = {}

        # Wrap-around unwrapping state (mirrors IIDAccumulator in probe tool)
        self._base_ticks: int | None = None
        self._last_raw: int = 0
        self._wrap_offset: int = 0
        self._timing_epoch: int = 0

        # Per-IID rotation models {iid: RadarIID}
        self._models: dict[int, RadarIID] = {}
        self._dirty_iids: set[int] = set()

        # Per-IID burst lists for the sweep waterfall endpoint
        # {iid: deque[(centroid_us, n_aircraft, [{icao, signal_dbfs}])]}
        self._sweep_history: dict[int, deque] = {}
        self._SWEEP_HISTORY_MAX = 200  # keep last 200 sweeps per IID

        # Pending calibration pairs not yet flushed to DB
        self._pending_pairs: list[CalibrationPair] = []
        self._seen_pair_keys: set[tuple] = set()

        # ------------------------------------------------------------------
        # Per-IID live SweepFrame builder — processes each DF11 as it arrives.
        # ------------------------------------------------------------------
        # Per-IID per-aircraft pending burst replies: {iid: {icao: [(arrival_us, signal), ...]}}
        self._live_bursts: dict[int, dict[str, list[tuple[float, float | None]]]] = {}
        # Diagnostic-only mirror of pending burst replies for the native burst path.
        # The operational native processor still owns burst firing and centroid
        # selection; this mirror only preserves reply timing so sync-debug can
        # compare alternate timestamp definitions on the same fired bursts.
        self._live_burst_diagnostic_replies: dict[int, dict[str, list[tuple[float, float | None]]]] = {}
        # Per-IID last arrival time per aircraft (for gap detection): {iid: {icao: arrival_us}}
        self._live_last_arrival: dict[int, dict[str, float]] = {}
        # Per-IID per-aircraft completed burst centroid history: {iid: {icao: [centroid_us, ...]}}
        # Used by reference selection — inter-centroid intervals are radar-period-sized.
        self._live_burst_centroids: dict[int, dict[str, list[float]]] = {}
        # Per-IID current frame being built: {iid: LiveFrameState | None}
        self._live_frames: dict[int, "LiveFrameState | None"] = {}
        # Per-IID last accepted frame-start timestamp to suppress near-duplicate openings.
        self._live_last_frame_start_us: dict[int, float] = {}
        # Per-IID completed frames: {iid: deque of SweepFrame} — bounded to FM working window.
        # FM scorer uses last 100 frames; 120 gives 20 frames headroom for quality filtering.
        self._LIVE_FRAMES_MAX = 120
        self._live_completed_frames: dict[int, deque] = {}
        # Monotonically increasing frame counter per IID — never resets when the deque wraps,
        # so frame_index stays unique even after the ring buffer fills.
        self._live_frame_counters: dict[int, int] = {}
        self._native_burst_processors: dict[int, Any] = {}
        # Diagnostic-only completed burst replies for dwell-profile lookup after
        # sweep history is rebuilt from compact BurstRecord summaries.
        self._dwell_profiles: dict[int, deque] = {}
        self._DWELL_PROFILE_MAX = 1_000

        # Real-time DF11 flash events for the sweep diagram.
        # Written from the decoder thread; read from the async event loop.
        # Sequence counter lets the frontend poll for new events since last fetch.
        # Bounded deque prevents unbounded growth; 2000 events ≈ a few seconds at high rate.
        self._flash_events: deque[tuple[int, int, str, int]] = deque(maxlen=2000)
        self._flash_seq: int = 0

        # ------------------------------------------------------------------
        # Stage 3 live state — sync states and detection buffer.
        # These are updated from the decoder thread and read by the localiser.
        # ------------------------------------------------------------------
        # Per-IID live sync state; updated each time a sweep frame is completed.
        self._live_sync_states: dict[int, LiveSyncState] = {}
        self._SYNC_EVENT_HISTORY_MAX = 50
        self._SYNC_EVENT_DELTA_EPSILON_S = 1e-9
        self._sync_event_history_by_iid: dict[int, deque] = {}
        self._sync_event_last_signature_by_iid: dict[int, dict] = {}
        self._shadow_freeze_monitor_history_by_iid: dict[int, deque] = {}
        self._shadow_freeze_monitor_last_by_iid: dict[int, dict] = {}
        self._shadow_freeze_monitor_revision_by_iid: dict[int, int] = {}
        self._geographic_phase_calibration_by_iid: dict[int, dict] = {}
        self._geographic_phase_store_path = (
            Path(__file__).resolve().parents[1] / "data" / "geographic_phase_calibration.json"
        )
        # Per-IID rolling buffer of aligned burst observations for the Python sync solver.
        # Each entry is one dominant-family burst with a known ADS-B position and
        # pre-computed geometric bearing.
        # Retention is time-window-first: keep enough depth to satisfy the largest
        # supported sync window requests under normal burst rates, then bound memory
        # with a high count cap.
        # API/websocket window_s allows up to 300s; keep 6 minutes in-memory so
        # 300s windows survive normal burst-rate variation and reconnect jitter.
        self._LIVE_SYNC_OBS_RETENTION_S = 360.0
        # Hard caps remain as safety bounds.  Sized for ~8–15 burst observations/s
        # with retention headroom while avoiding unbounded growth.
        self._MULTI_SYNC_OBS_MAX = 6_000
        self._live_aligned_burst_obs: dict[int, deque] = {}  # {iid: deque[AlignedBurstSyncObs]}
        # Per-IID burst observation buffer for UI timeline rendering. This is broader
        # than _live_aligned_burst_obs: it includes all burst-centre observations that
        # can be compared against the maintained sync model, even when they are not
        # eligible to steer sync updates.
        # Keep a higher cap than sync-maintenance so 60–300s timeline/debug windows
        # remain populated at real traffic rates.
        self._BURST_SYNC_TIMELINE_OBS_MAX = 8_000
        self._live_burst_timeline_obs: dict[int, deque] = {}  # {iid: deque[AlignedBurstSyncObs]}
        self._LIVE_BURST_RESIDUAL_EVENTS_RETENTION_S = 360.0
        self._BURST_SYNC_RESIDUAL_EVENTS_MAX = 12_000
        self._live_burst_residual_events: dict[int, deque] = {}  # {iid: deque[dict]}
        self._live_df11_recorded_residual_events: dict[int, deque] = {}  # {iid: deque[dict]}
        self._recorded_event_counters_by_iid: dict[int, dict] = {}
        self._recorded_event_diag_last_by_iid: dict[int, dict] = {}
        # Bounded buffer of recent Stage 3-usable live detections.
        # One entry per fired burst; Stage 3 solver queries with max_age_s=30.
        # At Pi density (~50 aircraft, 15 bursts/min each = ~12/s × 30s ≈ 375 entries).
        self._LIVE_DETECTION_BUFFER_MAX = 2_000
        self._live_detection_buffer: deque[Stage3LiveDetection] = deque(maxlen=self._LIVE_DETECTION_BUFFER_MAX)

        import threading
        self._lock = ProfilingLock()
        self._update_active = threading.Event()

        # Injected at startup; called outside _lock for each completed good/marginal frame.
        # Signature: (iid: int, frame: SweepFrame, period_s: float) -> None
        # Kept for backwards-compat / tests, but the hot path now uses the per-IID
        # mailbox below rather than invoking this callback inline.
        self._load_geographic_phase_calibration_store_locked()
        self.per_frame_solve_callback = None

        # Shadow tap for radar-core Stage 1.
        # If set, called with (arrival_us: float, iid: int, icao: int, signal_dbfs: float|None)
        # for each unwrapped DF11 event, outside any lock.
        # The tap must be non-blocking; failures are silently swallowed.
        self.radar_core_event_sink = None
        self.radar_core_config_sink = None
        self.radar_core_reset_sink = None

        # Per-IID latest-frame mailbox: a background FM worker consumes frames
        # from here so the radar worker thread is never blocked by FM solves.
        # "Latest wins": a newer frame for the same IID overwrites an unsolved
        # older frame — we only care about the most recent estimate.
        self._fm_mailbox_lock = threading.Lock()
        self._fm_mailbox: dict[int, tuple] = {}  # {iid: (frame, period_s)}
        self._fm_mailbox_event = threading.Event()

        # Per-IID throttle timestamps for the Python sync solver.
        # Rolling-fit work is skipped if the last update fired recently; the
        # observation buffer keeps growing in the meantime so the next update
        # sees the full set.
        self._SIMPLE_SYNC_UPDATE_MIN_INTERVAL_S = 0.25
        self._last_simple_sync_update_ts: dict[int, float] = {}

        # Per-IID per-ICAO residual quality memory, used to downweight
        # repeatedly noisy aircraft in slope fitting.
        self._live_icao_sync_quality: dict[int, dict[str, IcaoSyncQuality]] = {}
        # Per-IID short histories for convergence diagnostics.
        self._live_period_update_history: dict[int, deque] = {}
        self._live_slope_history: dict[int, deque] = {}
        self._live_period_history: dict[int, deque] = {}
        self._live_period_clean_update_streak: dict[int, int] = {}
        self._live_sync_snapshot_cache: dict[int, tuple[tuple, dict]] = {}
        self._live_sync_snapshot_seq: dict[int, int] = {}
        self._live_sync_snapshot_last_cache_hit: dict[int, bool] = {}
        self._chart_burst_residual_seq: dict[int, int] = {}
        self._chart_df11_residual_seq: dict[int, int] = {}
        self._chart_history_cache: dict[tuple, tuple[float, dict]] = {}
        self._chart_history_last_cache_hit: dict[int, bool] = {}
        self._live_sweep_frame_summary_cache: dict[int, dict] = {}
        self._live_sweep_frame_summary_signature: dict[int, tuple] = {}
        self._live_sweep_frame_summary_revision: dict[int, int] = {}
        self._live_sweep_frame_summary_last_cache_hit: dict[int, bool] = {}

        # Per-IID rotation-analysis gating: (last event count, last run ts).
        # update_rotation_models() uses these to skip _analyse_iid_events for
        # IIDs whose event stream has not meaningfully grown since last run.
        self._rotation_analysis_meta: dict[int, tuple[int, float]] = {}
        # Dynamic retention observability for burst-record and analysis caps.
        self._burst_record_dynamic_cap_by_iid: dict[int, int] = {}
        self._burst_record_cap_hits_by_iid: dict[int, int] = {}
        self._burst_record_last_active_aircraft_by_iid: dict[int, int] = {}
        self._rotation_analysis_dynamic_cap_by_iid: dict[int, int] = {}
        self._rotation_analysis_cap_hits_by_iid: dict[int, int] = {}
        self._rotation_analysis_last_active_aircraft_by_iid: dict[int, int] = {}
        # Minimum new-event delta required to re-run analysis for an already
        # established IID.  Lower deltas are deferred until the next cycle.
        self._ROTATION_ANALYSIS_MIN_DELTA = 40
        self._lock_timing_samples: deque = deque(maxlen=500)
        self._lock_timing_seq: int = 0

    # ------------------------------------------------------------------
    # Frame ingestion
    # ------------------------------------------------------------------

    @staticmethod
    def _normalise_manual_geographic_offset_deg(offset_deg: float) -> float:
        return float(offset_deg) % 360.0

    @staticmethod
    def _manual_geographic_receiver_context(receiver_lat: float, receiver_lon: float) -> dict:
        return {
            "receiver_source": "radar_state_receiver",
            "location_lat": float(receiver_lat),
            "location_lon": float(receiver_lon),
        }

    def _load_geographic_phase_calibration_store_locked(self) -> None:
        try:
            raw = json.loads(self._geographic_phase_store_path.read_text(encoding="utf-8"))
        except FileNotFoundError:
            self._geographic_phase_calibration_by_iid = {}
            return
        except Exception as exc:
            log.warning("geographic phase calibration store unreadable, starting empty: %s", exc)
            self._geographic_phase_calibration_by_iid = {}
            return
        if not isinstance(raw, dict):
            self._geographic_phase_calibration_by_iid = {}
            return
        records = raw.get("records")
        if not isinstance(records, dict):
            self._geographic_phase_calibration_by_iid = {}
            return
        out: dict[int, dict] = {}
        for iid_key, rec in records.items():
            try:
                iid = int(iid_key)
            except Exception:
                continue
            if isinstance(rec, dict):
                out[iid] = dict(rec)
        self._geographic_phase_calibration_by_iid = out

    def _save_geographic_phase_calibration_store_locked(self) -> None:
        try:
            self._geographic_phase_store_path.parent.mkdir(parents=True, exist_ok=True)
            payload = {
                "version": 1,
                "offset_convention": _GEOGRAPHIC_PHASE_OFFSET_CONVENTION,
                "updated_ts": time.time(),
                "records": {str(iid): rec for iid, rec in self._geographic_phase_calibration_by_iid.items()},
            }
            self._geographic_phase_store_path.write_text(
                json.dumps(payload, indent=2, sort_keys=True),
                encoding="utf-8",
            )
        except Exception as exc:
            log.warning("failed writing geographic phase calibration store: %s", exc)

    def get_geographic_phase_calibration(self, iid: int) -> dict | None:
        with self._lock:
            rec = self._geographic_phase_calibration_by_iid.get(iid)
            return dict(rec) if isinstance(rec, dict) else None

    def set_geographic_phase_calibration(self, iid: int, record: dict) -> dict:
        now_ts = time.time()
        offset_deg = record.get("offset_deg")
        if not _is_finite_number(offset_deg):
            raise ValueError("offset_deg_must_be_finite")
        normalized_offset = self._normalise_manual_geographic_offset_deg(float(offset_deg))
        valid_until_ts = record.get("valid_until_ts")
        max_age_s = record.get("max_age_s")
        if valid_until_ts is not None and not _is_finite_number(valid_until_ts):
            raise ValueError("valid_until_ts_must_be_finite")
        if max_age_s is not None and (not _is_finite_number(max_age_s) or float(max_age_s) <= 0.0):
            raise ValueError("max_age_s_must_be_positive_finite")
        if valid_until_ts is None and max_age_s is None:
            raise ValueError("either_valid_until_ts_or_max_age_s_required")
        if valid_until_ts is not None and float(valid_until_ts) <= now_ts:
            raise ValueError("valid_until_ts_must_be_future")
        confidence = record.get("confidence_operator")
        if confidence is not None and (not _is_finite_number(confidence) or not (0.0 <= float(confidence) <= 1.0)):
            raise ValueError("confidence_operator_must_be_0_to_1")
        notes = record.get("notes")
        if notes is not None and not isinstance(notes, str):
            raise ValueError("notes_must_be_string")
        lat = record.get("location_lat")
        lon = record.get("location_lon")
        if lat is not None and (not _is_finite_number(lat) or not (-90.0 <= float(lat) <= 90.0)):
            raise ValueError("location_lat_invalid")
        if lon is not None and (not _is_finite_number(lon) or not (-180.0 <= float(lon) <= 180.0)):
            raise ValueError("location_lon_invalid")

        context = self._manual_geographic_receiver_context(self._receiver_lat, self._receiver_lon)
        rec = {
            "geographic_phase_calibrated": True,
            "geographic_phase_offset_deg": normalized_offset,
            "geographic_phase_offset_convention": _GEOGRAPHIC_PHASE_OFFSET_CONVENTION,
            "geographic_phase_source": "manual_calibration",
            "geographic_phase_calibrated_at_ts": now_ts,
            "geographic_phase_valid_until_ts": float(valid_until_ts) if valid_until_ts is not None else None,
            "geographic_phase_max_age_s": float(max_age_s) if max_age_s is not None else None,
            "geographic_phase_confidence_operator": float(confidence) if confidence is not None else None,
            "geographic_phase_notes": notes.strip() if isinstance(notes, str) and notes.strip() else None,
            "geographic_phase_location_lat": float(lat) if lat is not None else context["location_lat"],
            "geographic_phase_location_lon": float(lon) if lon is not None else context["location_lon"],
            "geographic_phase_receiver_id": str(record.get("receiver_id") or "") or None,
            "geographic_phase_receiver_source": str(record.get("receiver_source") or context["receiver_source"]),
            "geographic_phase_epoch_us": float(record["epoch_us"]) if _is_finite_number(record.get("epoch_us")) else None,
            "created_by": "api_manual_put",
        }
        with self._lock:
            self._geographic_phase_calibration_by_iid[iid] = rec
            self._save_geographic_phase_calibration_store_locked()
        return dict(rec)

    def clear_geographic_phase_calibration(self, iid: int) -> bool:
        with self._lock:
            existed = iid in self._geographic_phase_calibration_by_iid
            if existed:
                self._geographic_phase_calibration_by_iid.pop(iid, None)
                self._save_geographic_phase_calibration_store_locked()
            return existed

    def evaluate_geographic_phase_calibration(
        self,
        iid: int,
        sync: LiveSyncState | None,
        go_sync: dict | None = None,
    ) -> dict:
        gates = {
            "geographic_phase_gate_calibration_record_present": False,
            "geographic_phase_gate_offset_finite": False,
            "geographic_phase_gate_convention_valid": False,
            "geographic_phase_gate_not_stale": False,
            "geographic_phase_gate_context_match": False,
            "geographic_phase_gate_sync_present": False,
            "geographic_phase_gate_sync_usable": False,
            "geographic_phase_gate_go_operational_active": False,
            "geographic_phase_gate_period_authority_go_refined": False,
            "geographic_phase_gate_not_holdover": False,
            "geographic_phase_gate_all_pass": False,
        }
        raw_values = {
            "geographic_phase_raw_sync_usable": bool(getattr(sync, "usable", False)) if sync is not None else None,
            "geographic_phase_raw_go_operational_active": bool(getattr(sync, "go_operational_active", False)) if sync is not None else None,
            "geographic_phase_raw_period_authority": (str(getattr(sync, "period_authority", "") or "") if sync is not None else None),
            "geographic_phase_raw_sync_authority": (str(getattr(sync, "sync_authority", "") or "") if sync is not None else None),
            "geographic_phase_raw_holdover": bool(getattr(sync, "holdover", False)) if sync is not None else None,
            "geographic_phase_raw_handoff_state": (str(getattr(sync, "handoff_state", "") or "") if sync is not None else None),
            "geographic_phase_raw_handoff_reason": (str(getattr(sync, "handoff_reason", "") or "") if sync is not None else None),
            "geographic_phase_raw_go_operational_blocking_gate": (
                str(getattr(sync, "go_operational_blocking_gate", "") or "") if sync is not None else None
            ),
            "geographic_phase_raw_source": (str(getattr(sync, "source", "") or "") if sync is not None else None),
            "geographic_phase_raw_phase_basis_before_overlay": (
                str(getattr(sync, "phase_basis", "") or "") if sync is not None else None
            ),
            "geographic_phase_operational_predicate_source": "live_sync_state",
        }

        def _result(
            *,
            active: bool,
            status: str,
            reason: str,
            record: dict | None,
            age_s: float | None = None,
            phase_offset_geographic_deg: float | None = None,
            first_failed_gate: str | None = None,
        ) -> dict:
            output = {
                "active": active,
                "status": status,
                "reason": reason,
                "record": record,
                "age_s": age_s,
                "gates": dict(gates),
                "first_failed_gate": first_failed_gate,
                "raw": dict(raw_values),
            }
            if phase_offset_geographic_deg is not None:
                output["phase_offset_geographic_deg"] = phase_offset_geographic_deg
            return output

        with self._lock:
            rec = dict(self._geographic_phase_calibration_by_iid.get(iid) or {})
        if not rec:
            return _result(
                active=False,
                status="absent",
                reason="calibration_absent",
                record=None,
                first_failed_gate="geographic_phase_gate_calibration_record_present",
            )
        gates["geographic_phase_gate_calibration_record_present"] = True
        if not sync:
            return _result(
                active=False,
                status="invalid",
                reason="sync_state_missing",
                record=rec,
                first_failed_gate="geographic_phase_gate_sync_present",
            )
        gates["geographic_phase_gate_sync_present"] = True
        if not bool(rec.get("geographic_phase_calibrated", False)):
            return _result(
                active=False,
                status="invalid",
                reason="calibration_flag_false",
                record=rec,
                first_failed_gate="geographic_phase_gate_calibration_record_present",
            )
        if str(rec.get("geographic_phase_offset_convention") or "") != _GEOGRAPHIC_PHASE_OFFSET_CONVENTION:
            return _result(
                active=False,
                status="invalid",
                reason="unsupported_convention",
                record=rec,
                first_failed_gate="geographic_phase_gate_convention_valid",
            )
        gates["geographic_phase_gate_convention_valid"] = True
        offset = rec.get("geographic_phase_offset_deg")
        if not _is_finite_number(offset):
            return _result(
                active=False,
                status="invalid",
                reason="invalid_offset",
                record=rec,
                first_failed_gate="geographic_phase_gate_offset_finite",
            )
        gates["geographic_phase_gate_offset_finite"] = True
        now_ts = time.time()
        calibrated_at = rec.get("geographic_phase_calibrated_at_ts")
        valid_until = rec.get("geographic_phase_valid_until_ts")
        max_age_s = rec.get("geographic_phase_max_age_s")
        age_s = None
        if _is_finite_number(calibrated_at):
            age_s = max(0.0, now_ts - float(calibrated_at))
        if _is_finite_number(valid_until) and now_ts > float(valid_until):
            return _result(
                active=False,
                status="stale",
                reason="calibration_expired",
                record=rec,
                age_s=age_s,
                first_failed_gate="geographic_phase_gate_not_stale",
            )
        if _is_finite_number(max_age_s):
            if not _is_finite_number(calibrated_at):
                return _result(
                    active=False,
                    status="invalid",
                    reason="calibration_missing_timestamp",
                    record=rec,
                    first_failed_gate="geographic_phase_gate_not_stale",
                )
            if age_s is not None and age_s > float(max_age_s):
                return _result(
                    active=False,
                    status="stale",
                    reason="calibration_stale",
                    record=rec,
                    age_s=age_s,
                    first_failed_gate="geographic_phase_gate_not_stale",
                )
        gates["geographic_phase_gate_not_stale"] = True

        stored_lat = rec.get("geographic_phase_location_lat")
        stored_lon = rec.get("geographic_phase_location_lon")
        if _is_finite_number(stored_lat) and abs(float(stored_lat) - float(self._receiver_lat)) > 1e-6:
            return _result(
                active=False,
                status="invalid",
                reason="context_mismatch_receiver_lat",
                record=rec,
                age_s=age_s,
                first_failed_gate="geographic_phase_gate_context_match",
            )
        if _is_finite_number(stored_lon) and abs(float(stored_lon) - float(self._receiver_lon)) > 1e-6:
            return _result(
                active=False,
                status="invalid",
                reason="context_mismatch_receiver_lon",
                record=rec,
                age_s=age_s,
                first_failed_gate="geographic_phase_gate_context_match",
            )
        gates["geographic_phase_gate_context_match"] = True

        if bool(getattr(sync, "holdover", False)):
            return _result(
                active=False,
                status="invalid",
                reason="holdover_active",
                record=rec,
                age_s=age_s,
                first_failed_gate="geographic_phase_gate_not_holdover",
            )
        gates["geographic_phase_gate_not_holdover"] = True
        if not bool(getattr(sync, "usable", False)):
            return _result(
                active=False,
                status="invalid",
                reason="sync_not_usable",
                record=rec,
                age_s=age_s,
                first_failed_gate="geographic_phase_gate_sync_usable",
            )
        gates["geographic_phase_gate_sync_usable"] = True
        if not bool(getattr(sync, "go_operational_active", False)):
            return _result(
                active=False,
                status="invalid",
                reason="go_not_operational",
                record=rec,
                age_s=age_s,
                first_failed_gate="geographic_phase_gate_go_operational_active",
            )
        gates["geographic_phase_gate_go_operational_active"] = True
        if str(getattr(sync, "period_authority", "") or "") != "go_refined":
            return _result(
                active=False,
                status="invalid",
                reason="period_authority_not_go_refined",
                record=rec,
                age_s=age_s,
                first_failed_gate="geographic_phase_gate_period_authority_go_refined",
            )
        gates["geographic_phase_gate_period_authority_go_refined"] = True

        predicted_sync_phase_deg = float(getattr(sync, "phase_offset_deg", 0.0) or 0.0)
        geographic_offset = self._normalise_manual_geographic_offset_deg(predicted_sync_phase_deg + float(offset))
        gates["geographic_phase_gate_all_pass"] = True
        return _result(
            active=True,
            status="valid",
            reason="ok",
            record=rec,
            age_s=age_s,
            phase_offset_geographic_deg=geographic_offset,
            first_failed_gate=None,
        )

    def get_geographic_phase_calibration_status(self, iid: int) -> dict:
        sync = self.get_live_sync_state(iid)
        go_sync = self.get_go_live_sync_state(iid)
        eval_result = self.evaluate_geographic_phase_calibration(iid, sync, go_sync)
        record = eval_result.get("record") if isinstance(eval_result.get("record"), dict) else {}
        return {
            "iid": iid,
            "status": eval_result.get("status"),
            "reason": eval_result.get("reason"),
            "active": bool(eval_result.get("active", False)),
            "age_s": eval_result.get("age_s"),
            "localisation_safe_phase": bool(eval_result.get("active", False)),
            "localisation_safe_phase_reason": eval_result.get("reason"),
            "calibration": record or None,
            "phase_offset_geographic_deg": eval_result.get("phase_offset_geographic_deg"),
            "geographic_phase_gate_calibration_record_present": bool(
                (eval_result.get("gates") or {}).get("geographic_phase_gate_calibration_record_present", False)
            ),
            "geographic_phase_gate_offset_finite": bool(
                (eval_result.get("gates") or {}).get("geographic_phase_gate_offset_finite", False)
            ),
            "geographic_phase_gate_convention_valid": bool(
                (eval_result.get("gates") or {}).get("geographic_phase_gate_convention_valid", False)
            ),
            "geographic_phase_gate_not_stale": bool(
                (eval_result.get("gates") or {}).get("geographic_phase_gate_not_stale", False)
            ),
            "geographic_phase_gate_context_match": bool(
                (eval_result.get("gates") or {}).get("geographic_phase_gate_context_match", False)
            ),
            "geographic_phase_gate_sync_present": bool(
                (eval_result.get("gates") or {}).get("geographic_phase_gate_sync_present", False)
            ),
            "geographic_phase_gate_sync_usable": bool(
                (eval_result.get("gates") or {}).get("geographic_phase_gate_sync_usable", False)
            ),
            "geographic_phase_gate_go_operational_active": bool(
                (eval_result.get("gates") or {}).get("geographic_phase_gate_go_operational_active", False)
            ),
            "geographic_phase_gate_period_authority_go_refined": bool(
                (eval_result.get("gates") or {}).get("geographic_phase_gate_period_authority_go_refined", False)
            ),
            "geographic_phase_gate_not_holdover": bool(
                (eval_result.get("gates") or {}).get("geographic_phase_gate_not_holdover", False)
            ),
            "geographic_phase_gate_all_pass": bool(
                (eval_result.get("gates") or {}).get("geographic_phase_gate_all_pass", False)
            ),
            "geographic_phase_first_failed_gate": eval_result.get("first_failed_gate"),
            "geographic_phase_operational_predicate_source": (eval_result.get("raw") or {}).get(
                "geographic_phase_operational_predicate_source"
            ),
            "geographic_phase_raw_sync_usable": (eval_result.get("raw") or {}).get("geographic_phase_raw_sync_usable"),
            "geographic_phase_raw_go_operational_active": (eval_result.get("raw") or {}).get(
                "geographic_phase_raw_go_operational_active"
            ),
            "geographic_phase_raw_period_authority": (eval_result.get("raw") or {}).get(
                "geographic_phase_raw_period_authority"
            ),
            "geographic_phase_raw_sync_authority": (eval_result.get("raw") or {}).get(
                "geographic_phase_raw_sync_authority"
            ),
            "geographic_phase_raw_holdover": (eval_result.get("raw") or {}).get("geographic_phase_raw_holdover"),
            "geographic_phase_raw_handoff_state": (eval_result.get("raw") or {}).get(
                "geographic_phase_raw_handoff_state"
            ),
            "geographic_phase_raw_handoff_reason": (eval_result.get("raw") or {}).get(
                "geographic_phase_raw_handoff_reason"
            ),
            "geographic_phase_raw_go_operational_blocking_gate": (eval_result.get("raw") or {}).get(
                "geographic_phase_raw_go_operational_blocking_gate"
            ),
            "geographic_phase_raw_source": (eval_result.get("raw") or {}).get("geographic_phase_raw_source"),
            "geographic_phase_raw_phase_basis_before_overlay": (eval_result.get("raw") or {}).get(
                "geographic_phase_raw_phase_basis_before_overlay"
            ),
        }

    @staticmethod
    def _sync_quality_bucket(sync_quality: object) -> str:
        if not _is_finite_number(sync_quality):
            return "unknown"
        value = float(sync_quality)
        if value < 0.3:
            return "low"
        if value < 0.7:
            return "medium"
        return "high"

    @staticmethod
    def _compute_slope_target_movement_metrics(
        update_history: list[dict] | deque,
        now_ts: float,
    ) -> dict:
        windows = (10.0, 30.0, 60.0)
        metrics: dict[str, object] = {}
        samples: list[dict] = []
        for row in list(update_history or ()):
            ts = row.get("ts")
            if not _is_finite_number(ts):
                continue
            samples.append({
                "ts": float(ts),
                "retained": row.get("retained_go_delta_s"),
                "proposed": row.get("proposed_delta_s"),
                "applied": row.get("applied_delta_s"),
            })

        def _movement_for(field: str, window_s: float) -> tuple[float | None, float | None]:
            in_window = [r for r in samples if (now_ts - r["ts"]) <= window_s]
            if len(in_window) < 2:
                return None, None
            in_window.sort(key=lambda r: r["ts"])
            first = next((r for r in in_window if _is_finite_number(r.get(field))), None)
            last = next((r for r in reversed(in_window) if _is_finite_number(r.get(field))), None)
            if first is None or last is None:
                return None, None
            dt = max(0.0, float(last["ts"]) - float(first["ts"]))
            if dt <= 0.0:
                return None, None
            delta = float(last[field]) - float(first[field])
            return (delta / dt), abs(delta)

        reasons: list[str] = []
        for window_s in windows:
            win = int(window_s)
            retained_rate, retained_abs = _movement_for("retained", window_s)
            proposed_rate, proposed_abs = _movement_for("proposed", window_s)
            applied_rate, applied_abs = _movement_for("applied", window_s)
            metrics[f"retained_go_delta_rate_s_per_s_{win}s"] = retained_rate
            metrics[f"retained_go_delta_abs_movement_s_{win}s"] = retained_abs
            metrics[f"proposed_delta_rate_s_per_s_{win}s"] = proposed_rate
            metrics[f"proposed_delta_abs_movement_s_{win}s"] = proposed_abs
            metrics[f"applied_delta_rate_s_per_s_{win}s"] = applied_rate
            metrics[f"applied_delta_abs_movement_s_{win}s"] = applied_abs
            moving = any(
                _is_finite_number(v) and abs(float(v)) > 0.0
                for v in (retained_abs, proposed_abs, applied_abs)
            )
            metrics[f"slope_target_moving_{win}s"] = bool(moving)
            if moving:
                reasons.append(f"nonzero_delta_movement_{win}s")
            elif all(v is None for v in (retained_abs, proposed_abs, applied_abs)):
                reasons.append(f"insufficient_delta_history_{win}s")
        metrics["slope_target_movement_reason"] = ",".join(reasons) if reasons else "no_movement_detected"
        return metrics

    @staticmethod
    def _classify_shadow_delta_freeze_safety(
        *,
        strict_ok: bool,
        support_ok: bool,
        holdover: bool,
        transition_contaminated: bool,
        residual_abs: float | None,
        hard_reject_streak: int,
    ) -> str:
        if not strict_ok or not support_ok:
            return "insufficient_support_or_strict"
        if holdover or transition_contaminated:
            return "transition_contaminated"
        if residual_abs is not None and residual_abs > 45.0:
            return "unsafe_residual_risk"
        if hard_reject_streak > 0:
            return "unsafe_hard_reject_risk"
        return "safe_candidate"

    def _compute_shadow_delta_freeze_monitor_sample_locked(
        self,
        iid: int,
        *,
        now_ts: float,
        sync: LiveSyncState | None,
        go_sync: dict | None,
        movement: dict,
    ) -> dict:
        go = go_sync or {}
        strict_ok = bool(go.get("go_sync_usable_strict_gate_pass", getattr(sync, "update_epoch_last_strict_gate_pass", False)))
        fit_obs = int(go.get("fit_observation_count") or getattr(sync, "fit_total_observations", 0) or 0)
        fit_icaos = int(go.get("fit_icao_count") or getattr(sync, "fit_icao_count", 0) or 0)
        support_ok = fit_obs >= 120 and fit_icaos >= 20
        holdover = bool(go.get("holdover", getattr(sync, "holdover", False)))
        slope_near_zero_pass = bool(go.get("slope_near_zero_window_pass", False))
        slope_regression_pass = bool(go.get("slope_regression_pass", False))
        slope_converged = slope_near_zero_pass or slope_regression_pass
        near_zero_short = str(go.get("slope_near_zero_fail_reason") or "") == "near_zero_window_short"
        reg_not_dec = str(go.get("slope_regression_fail_reason") or "") == "regression_not_decreasing"
        moving10 = bool(movement.get("slope_target_moving_10s"))
        moving30 = bool(movement.get("slope_target_moving_30s"))

        # Approximation note: this is a bounded-cost runtime proxy, not a full
        # residual recomputation under counterfactual frozen delta.
        variant_a_pass = bool(slope_converged or (support_ok and strict_ok and ((near_zero_short and moving10) or (reg_not_dec and moving30))))
        variant_b_pass = bool(slope_converged or (support_ok and strict_ok and (moving30 and (near_zero_short or reg_not_dec))))
        retained_abs_30 = (
            float(movement.get("retained_go_delta_abs_movement_s_30s"))
            if _is_finite_number(movement.get("retained_go_delta_abs_movement_s_30s"))
            else 0.0
        )
        applied_abs_30 = (
            float(movement.get("applied_delta_abs_movement_s_30s"))
            if _is_finite_number(movement.get("applied_delta_abs_movement_s_30s"))
            else 0.0
        )
        stable_30s = retained_abs_30 <= 0.01 and applied_abs_30 <= 0.01
        variant_c_pass = bool(stable_30s and slope_converged)

        recent_events = list(self._sync_event_history_by_iid.get(iid, ()))
        recent_10m = [
            e for e in recent_events
            if _is_finite_number(e.get("ts")) and (now_ts - float(e.get("ts"))) <= 600.0
        ]
        recent_30m = [
            e for e in recent_events
            if _is_finite_number(e.get("ts")) and (now_ts - float(e.get("ts"))) <= 1800.0
        ]
        recent_holdover = any(bool(e.get("holdover")) for e in recent_10m)
        recent_hard_reject = any(int(e.get("hard_bound_reject_count") or 0) > 0 for e in recent_10m)
        recent_transition = any(str(e.get("event_type") or "") in {"handoff_state", "handoff_reason"} for e in recent_10m)
        hard_reject_streak = int(go.get("consecutive_hard_residual_rejects") or 0)
        residual_abs = (
            abs(float(go.get("last_update_epoch_residual_deg")))
            if _is_finite_number(go.get("last_update_epoch_residual_deg"))
            else None
        )

        transition_contaminated = bool(recent_holdover or recent_transition)
        safety_class = self._classify_shadow_delta_freeze_safety(
            strict_ok=strict_ok,
            support_ok=support_ok,
            holdover=holdover,
            transition_contaminated=transition_contaminated,
            residual_abs=residual_abs,
            hard_reject_streak=hard_reject_streak,
        )
        would_promote = bool((variant_a_pass or variant_b_pass) and strict_ok and support_ok and safety_class == "safe_candidate")
        blocker = None
        if not would_promote:
            if not strict_ok:
                blocker = "strict_gate_failed"
            elif not support_ok:
                blocker = "insufficient_support"
            elif holdover:
                blocker = "holdover"
            elif safety_class == "transition_contaminated":
                blocker = "transition_contaminated"
            elif safety_class == "unsafe_residual_risk":
                blocker = "unsafe_residual_risk"
            elif safety_class == "unsafe_hard_reject_risk":
                blocker = "unsafe_hard_reject_risk"
            elif not (variant_a_pass or variant_b_pass):
                blocker = "shadow_slope_not_converged"
            else:
                blocker = "unknown"

        sample = {
            "ts": now_ts,
            "shadow_delta_freeze_variant_a_would_pass": variant_a_pass,
            "shadow_delta_freeze_variant_b_would_pass": variant_b_pass,
            "shadow_delta_stability_variant_c_would_pass": variant_c_pass,
            "shadow_delta_freeze_would_promote": would_promote,
            "shadow_delta_freeze_blocker_if_not": blocker,
            "shadow_delta_freeze_safety_class": safety_class,
            "shadow_delta_freeze_safety_flags": {
                "strict_ok": strict_ok,
                "support_ok": support_ok,
                "holdover": holdover,
                "recent_transition_contamination": transition_contaminated,
                "recent_hard_reject": recent_hard_reject,
                "approximation": "proxy_based_no_counterfactual_residual_recompute",
            },
            "shadow_delta_freeze_residual_abs_p95": residual_abs,
            "shadow_delta_freeze_recent_holdover": recent_holdover,
            "shadow_delta_freeze_recent_hard_reject": recent_hard_reject,
            "shadow_delta_freeze_recent_transition": recent_transition,
            "shadow_delta_freeze_support_ok": support_ok,
            "shadow_delta_freeze_strict_ok": strict_ok,
            "shadow_freeze_candidate_count_10m": sum(1 for e in recent_10m if bool(e.get("strict_gate_pass"))),
            "shadow_freeze_candidate_count_30m": sum(1 for e in recent_30m if bool(e.get("strict_gate_pass"))),
            "shadow_freeze_safe_candidate_count_10m": 0,
            "shadow_freeze_safe_candidate_count_30m": 0,
            "shadow_freeze_unsafe_candidate_count_10m": 0,
            "shadow_freeze_unsafe_candidate_count_30m": 0,
            "shadow_freeze_transition_contaminated_count_10m": 0,
            "shadow_freeze_transition_contaminated_count_30m": 0,
            "shadow_freeze_promote_opportunity_count_10m": 0,
            "shadow_freeze_promote_opportunity_count_30m": 0,
            "shadow_freeze_false_positive_risk_count_10m": 0,
            "shadow_freeze_false_positive_risk_count_30m": 0,
        }
        return sample

    @staticmethod
    def _shadow_freeze_rollup_counts(samples: list[dict], window_s: float) -> dict[str, int]:
        now_ts = time.time()
        rows = [s for s in samples if _is_finite_number(s.get("ts")) and (now_ts - float(s.get("ts"))) <= window_s]
        out = {
            "shadow_freeze_candidate_count": 0,
            "shadow_freeze_safe_candidate_count": 0,
            "shadow_freeze_unsafe_candidate_count": 0,
            "shadow_freeze_transition_contaminated_count": 0,
            "shadow_freeze_promote_opportunity_count": 0,
            "shadow_freeze_false_positive_risk_count": 0,
        }
        for row in rows:
            strict_ok = bool(row.get("shadow_delta_freeze_strict_ok"))
            support_ok = bool(row.get("shadow_delta_freeze_support_ok"))
            if strict_ok and support_ok:
                out["shadow_freeze_candidate_count"] += 1
            if row.get("shadow_delta_freeze_safety_class") == "safe_candidate":
                out["shadow_freeze_safe_candidate_count"] += 1
            if row.get("shadow_delta_freeze_safety_class") in {"unsafe_residual_risk", "unsafe_hard_reject_risk"}:
                out["shadow_freeze_unsafe_candidate_count"] += 1
            if row.get("shadow_delta_freeze_safety_class") == "transition_contaminated":
                out["shadow_freeze_transition_contaminated_count"] += 1
            if bool(row.get("shadow_delta_freeze_would_promote")):
                out["shadow_freeze_promote_opportunity_count"] += 1
            if (
                bool(row.get("shadow_delta_freeze_would_promote"))
                and bool(row.get("shadow_delta_freeze_recent_hard_reject"))
            ):
                out["shadow_freeze_false_positive_risk_count"] += 1
        return out

    def _sync_event_snapshot_locked(self, iid: int, sync: LiveSyncState | None, go_sync: dict | None) -> dict:
        movement = self._compute_slope_target_movement_metrics(
            self._live_period_update_history.get(iid) or (),
            now_ts=time.time(),
        )
        fit_obs = int((go_sync or {}).get("fit_observation_count") or getattr(sync, "fit_total_observations", 0) or 0)
        fit_icaos = int((go_sync or {}).get("fit_icao_count") or getattr(sync, "fit_icao_count", 0) or 0)
        fit_span = (go_sync or {}).get("fit_span_s")
        if fit_span is None:
            fit_span = getattr(sync, "fit_span_s", None)
        return {
            "ts": time.time(),
            "iid": iid,
            "handoff_state": str(getattr(sync, "handoff_state", "") or "") if sync else None,
            "handoff_reason": str(getattr(sync, "handoff_reason", "") or "") if sync else None,
            "blocking_gate": str(getattr(sync, "go_operational_blocking_gate", "") or "") if sync else None,
            "go_operational_active": bool(getattr(sync, "go_operational_active", False)) if sync else False,
            "sync_authority": str(getattr(sync, "sync_authority", "") or "") if sync else None,
            "period_authority": str(getattr(sync, "period_authority", "") or "") if sync else None,
            "effective_period_source": str(getattr(sync, "effective_period_source", "") or "") if sync else None,
            "base_period_s": getattr(sync, "base_period_s", None) if sync else None,
            "operational_period_s": getattr(sync, "period_s", None) if sync else None,
            "retained_go_delta_s": (go_sync or {}).get("current_delta_s"),
            "proposed_delta_s": (go_sync or {}).get("proposed_delta_s"),
            "applied_delta_s": (go_sync or {}).get("applied_delta_s"),
            "slope_ema": getattr(sync, "residual_slope_ema_deg_per_s", None) if sync else None,
            "slope_std": getattr(sync, "residual_slope_std_deg_per_s", None) if sync else None,
            "slope_regression_r2": (go_sync or {}).get("slope_regression_r2"),
            "slope_regression_trend_deg_s2": (go_sync or {}).get("slope_regression_trend_deg_s2"),
            "slope_near_zero_window_duration_s": (go_sync or {}).get("slope_near_zero_window_duration_s"),
            "slope_near_zero_max_abs_slope_deg_s": (go_sync or {}).get("slope_near_zero_max_abs_slope_deg_s"),
            "slope_not_converged_subreason": (go_sync or {}).get("slope_not_converged_subreason"),
            "fit_obs": fit_obs,
            "fit_icaos": fit_icaos,
            "fit_span_s": fit_span,
            "fit_epoch_id": (go_sync or {}).get("fit_epoch_id"),
            "fit_epoch_reset_reason": (go_sync or {}).get("fit_epoch_reset_reason"),
            "strict_gate_pass": (go_sync or {}).get("go_sync_usable_strict_gate_pass"),
            "holdover": bool(getattr(sync, "holdover", False)) if sync else bool((go_sync or {}).get("holdover", False)),
            "holdover_reason": str(getattr(sync, "holdover_reason", "") or "") if sync else str((go_sync or {}).get("holdover_reason") or ""),
            "reacquire_decision": (go_sync or {}).get("sync_reacquired_provisional"),
            "last_update_epoch_abs_residual_deg": getattr(sync, "last_update_epoch_abs_residual_deg", None) if sync else None,
            "hard_bound_reject_count": (go_sync or {}).get("hard_bound_reject_count"),
            "slew_limited_count": (go_sync or {}).get("slew_limited_count"),
            "phase_offset_discontinuity_count": (go_sync or {}).get("phase_offset_discontinuity_count"),
            "phase_offset_discontinuity_rebased_gradual_drift_count": (go_sync or {}).get("phase_offset_discontinuity_rebased_gradual_drift_count"),
            "phase_basis": str(getattr(sync, "phase_basis", "") or "") if sync else None,
            "phase_authority": str(getattr(sync, "phase_authority", "") or "") if sync else None,
            "phase_is_absolute": bool(getattr(sync, "phase_is_absolute", False)) if sync else False,
            "sync_quality": getattr(sync, "sync_quality", None) if sync else None,
            **movement,
        }

    def _append_sync_event_locked(
        self,
        iid: int,
        event_type: str,
        previous_value: object,
        new_value: object,
        sync: LiveSyncState | None,
        go_sync: dict | None,
    ) -> None:
        history = self._sync_event_history_by_iid.get(iid)
        if history is None:
            history = deque(maxlen=self._SYNC_EVENT_HISTORY_MAX)
            self._sync_event_history_by_iid[iid] = history
        event = self._sync_event_snapshot_locked(iid, sync, go_sync)
        event.update({
            "event_type": event_type,
            "previous_value": previous_value,
            "new_value": new_value,
        })
        history.append(event)

    def _record_sync_convergence_events_locked(self, iid: int) -> None:
        sync = self._live_sync_states.get(iid)
        go_sync = self._go_sync_states_by_iid.get(iid)
        current = {
            "handoff_state": str(getattr(sync, "handoff_state", "") or "") if sync else None,
            "handoff_reason": str(getattr(sync, "handoff_reason", "") or "") if sync else None,
            "go_operational_blocking_gate": str(getattr(sync, "go_operational_blocking_gate", "") or "") if sync else None,
            "go_operational_active": bool(getattr(sync, "go_operational_active", False)) if sync else False,
            "sync_authority": str(getattr(sync, "sync_authority", "") or "") if sync else None,
            "period_authority": str(getattr(sync, "period_authority", "") or "") if sync else None,
            "effective_period_source": str(getattr(sync, "effective_period_source", "") or "") if sync else None,
            "slope_not_converged_subreason": (go_sync or {}).get("slope_not_converged_subreason"),
            "slope_near_zero_fail_reason": (go_sync or {}).get("slope_near_zero_fail_reason"),
            "slope_regression_fail_reason": (go_sync or {}).get("slope_regression_fail_reason"),
            "fit_epoch_id": (go_sync or {}).get("fit_epoch_id"),
            "fit_epoch_reset_reason": (go_sync or {}).get("fit_epoch_reset_reason"),
            "phase_offset_discontinuity_count": int((go_sync or {}).get("phase_offset_discontinuity_count") or 0),
            "phase_offset_discontinuity_rebased_gradual_drift_count": int((go_sync or {}).get("phase_offset_discontinuity_rebased_gradual_drift_count") or 0),
            "hard_bound_reject_count": int((go_sync or {}).get("hard_bound_reject_count") or 0),
            "slew_limited_count": int((go_sync or {}).get("slew_limited_count") or 0),
            "retained_go_delta_s": (go_sync or {}).get("current_delta_s"),
            "proposed_delta_s": (go_sync or {}).get("proposed_delta_s"),
            "applied_delta_s": (go_sync or {}).get("applied_delta_s"),
            "holdover": bool(getattr(sync, "holdover", False)) if sync else bool((go_sync or {}).get("holdover", False)),
            "reacquire_decision": (go_sync or {}).get("sync_reacquired_provisional"),
            "strict_gate_pass": (go_sync or {}).get("go_sync_usable_strict_gate_pass"),
            "sync_quality_bucket": self._sync_quality_bucket(getattr(sync, "sync_quality", None) if sync else None),
            "phase_basis": str(getattr(sync, "phase_basis", "") or "") if sync else None,
            "phase_authority": str(getattr(sync, "phase_authority", "") or "") if sync else None,
            "phase_is_absolute": bool(getattr(sync, "phase_is_absolute", False)) if sync else False,
            **self._compute_slope_target_movement_metrics(
                self._live_period_update_history.get(iid) or (),
                now_ts=time.time(),
            ),
        }
        previous = self._sync_event_last_signature_by_iid.get(iid)
        self._sync_event_last_signature_by_iid[iid] = dict(current)
        if previous is None:
            self._append_sync_event_locked(iid, "sync_event_seed", None, current, sync, go_sync)
            return
        for key, value in current.items():
            prev = previous.get(key)
            if key in {"retained_go_delta_s", "proposed_delta_s", "applied_delta_s"}:
                if _is_finite_number(prev) and _is_finite_number(value):
                    if abs(float(value) - float(prev)) <= self._SYNC_EVENT_DELTA_EPSILON_S:
                        continue
                elif prev is None and value is None:
                    continue
            elif prev == value:
                continue
            self._append_sync_event_locked(iid, key, prev, value, sync, go_sync)

    def get_sync_event_history(
        self,
        iid: int,
        *,
        limit: int | None = None,
        event_type: str | None = None,
        since_s: float | None = None,
    ) -> list[dict]:
        with self._lock:
            rows = list(self._sync_event_history_by_iid.get(iid, ()))
        now_ts = time.time()
        out: list[dict] = []
        for row in reversed(rows):
            if event_type and str(row.get("event_type") or "") != event_type:
                continue
            ts = row.get("ts")
            if since_s is not None and _is_finite_number(ts):
                if (now_ts - float(ts)) > float(since_s):
                    continue
            out.append(dict(row))
            if limit is not None and limit > 0 and len(out) >= int(limit):
                break
        return out

    def _record_lock_timing(self, op: str, wait_s: float, hold_s: float) -> None:
        self._lock_timing_seq += 1
        self._lock_timing_samples.append({
            "seq": self._lock_timing_seq,
            "ts": time.time(),
            "op": op,
            "wait_ms": round(wait_s * 1000.0, 3),
            "hold_ms": round(hold_s * 1000.0, 3),
        })

    def get_lock_timing_stats(self) -> dict:
        with self._lock:
            samples = list(self._lock_timing_samples)
        if not samples:
            return {
                "samples": 0,
                "wait_ms": {"p50": 0.0, "p95": 0.0, "max": 0.0},
                "hold_ms": {"p50": 0.0, "p95": 0.0, "max": 0.0},
                "top_ops_by_hold_ms": [],
            }
        waits = sorted(float(s.get("wait_ms", 0.0)) for s in samples)
        holds = sorted(float(s.get("hold_ms", 0.0)) for s in samples)
        per_op: dict[str, float] = {}
        for sample in samples:
            op = str(sample.get("op") or "unknown")
            per_op[op] = per_op.get(op, 0.0) + float(sample.get("hold_ms", 0.0))

        def _pct(vals: list[float], q: float) -> float:
            return round(vals[min(len(vals) - 1, int(len(vals) * q))], 3)

        top_ops = sorted(per_op.items(), key=lambda kv: kv[1], reverse=True)[:8]
        return {
            "samples": len(samples),
            "wait_ms": {"p50": _pct(waits, 0.50), "p95": _pct(waits, 0.95), "max": round(waits[-1], 3)},
            "hold_ms": {"p50": _pct(holds, 0.50), "p95": _pct(holds, 0.95), "max": round(holds[-1], 3)},
            "top_ops_by_hold_ms": [{"op": op, "hold_ms_total": round(total, 3)} for op, total in top_ops],
            "last_samples": samples[-30:],
            "runtime_lock": self._lock.snapshot() if hasattr(self._lock, "snapshot") else {},
        }

    def _unwrap(self, raw_ticks: int) -> int:
        """Unwrap Beast 48-bit counter to a monotonic tick count."""
        raw_ticks &= BEAST_TS_MODULUS - 1
        if self._base_ticks is None:
            self._base_ticks = raw_ticks
            self._last_raw = raw_ticks
            return 0

        if raw_ticks < self._last_raw:
            backward = self._last_raw - raw_ticks
            if backward > BEAST_TS_MODULUS // 2:
                self._wrap_offset += BEAST_TS_MODULUS
                self._timing_epoch += 1
                # Reset base to avoid huge monotonic values after wrap
                self._base_ticks = raw_ticks + self._wrap_offset

        self._last_raw = raw_ticks
        return (raw_ticks + self._wrap_offset - self._base_ticks + BEAST_TS_MODULUS) % BEAST_TS_MODULUS

    def on_frame(self, frame: dict) -> None:
        """Process one raw Beast frame dict.

        Only DF11 frames are processed; all others return immediately.
        ADS-B positions are fetched in bulk via get_position_histories_bulk()
        inside update_rotation_models() (every 30s), matched to each burst
        by Beast timestamp for sub-second precision.
        """
        try:
            import decode_cffi  # imported lazily — avoids top-level import issues
            raw = frame.get("raw")
            if raw is None:
                return

            timestamp = frame.get("timestamp", 0)
            signal = frame.get("signal", 0)

            nd = decode_cffi.decode_message(raw, signal=signal)
            if nd is None:
                return

            df = nd.get("df")
            icao = nd.get("addr")
            if not icao:
                return
            icao_hex = f"{icao:06X}"

            # Capture DF11 IID events
            if df != 11:
                return

            iid = int(nd.get("iid", 0))
            if iid == 0:
                return

            signal_dbfs = -(signal / 2.0) if signal else None

            ticks = self._unwrap(timestamp)
            arrival_us = ticks / BEAST_TICKS_PER_US

            with self._lock:
                self._iid_events.append((arrival_us, iid, icao_hex, signal_dbfs))
                self._append_df11_residual_event_locked(arrival_us, iid, icao_hex, signal_dbfs)
                self._iid_latest_arrival_us[iid] = arrival_us
                self._dirty_iids.add(iid)

            if self._diagnostics_enabled:
                self._flash_seq += 1
                self._flash_events.append((self._flash_seq, iid, icao_hex, int(arrival_us)))

            self._record_df11_residual_snapshot(iid, icao_hex, arrival_us, signal_dbfs)
            # Live frame building — process each DF11 as it arrives.
            self._on_df11_frame_builder(iid, icao_hex, arrival_us, signal_dbfs)

        except Exception:
            pass  # never let radar errors affect the main decode path

    def on_df11_event(self, timestamp: int, iid: int, icao_hex: str, signal_dbfs: float | None) -> None:
        """Process a pre-decoded DF11 event from the main decoder path.

        This avoids decoding the same Beast frame twice on the decoder thread.
        """
        self.on_df11_batch([(timestamp, iid, icao_hex, signal_dbfs)])

    def _append_df11_residual_event_locked(
        self,
        arrival_us: float,
        iid: int,
        icao_hex: str,
        signal_dbfs: float | None,
    ) -> None:
        event = (arrival_us, iid, icao_hex, signal_dbfs)
        self._df11_residual_events.append(event)
        per_iid = self._df11_residual_events_by_iid.get(iid)
        if per_iid is None:
            per_iid = deque(maxlen=_IID_EVENTS_MAX)
            self._df11_residual_events_by_iid[iid] = per_iid
        per_iid.append(event)

    def _ensure_live_builder_state(self, iid: int) -> None:
        if iid not in self._live_bursts:
            self._live_bursts[iid] = {}
            self._live_last_arrival[iid] = {}
            self._live_burst_centroids[iid] = {}
            self._live_frames[iid] = None
            self._live_completed_frames[iid] = deque(maxlen=self._LIVE_FRAMES_MAX)
            self._live_frame_counters[iid] = 0
        if iid not in self._live_burst_diagnostic_replies:
            self._live_burst_diagnostic_replies[iid] = {}
        if iid not in self._live_aligned_burst_obs:
            self._live_aligned_burst_obs[iid] = deque(maxlen=self._MULTI_SYNC_OBS_MAX)
        if iid not in self._live_burst_timeline_obs:
            self._live_burst_timeline_obs[iid] = deque(maxlen=self._BURST_SYNC_TIMELINE_OBS_MAX)
        if iid not in self._live_burst_residual_events:
            self._live_burst_residual_events[iid] = deque()
        if iid not in self._live_df11_recorded_residual_events:
            self._live_df11_recorded_residual_events[iid] = deque()

    @staticmethod
    def _density_scaled_cap(
        active_aircraft: int,
        *,
        target_sweeps_per_aircraft: float,
        headroom: float,
        min_cap: int,
        max_cap: int,
    ) -> int:
        active = max(int(active_aircraft), 1)
        scaled = int(round(active * target_sweeps_per_aircraft * headroom))
        return max(min_cap, min(max_cap, scaled))

    def _estimate_active_aircraft_for_iid(self, iid: int, now_us: float | None = None) -> int:
        """Estimate currently active aircraft for one IID from recent burst activity."""
        last_arrival = self._live_last_arrival.get(iid, {})
        pending = self._live_bursts.get(iid, {})
        try:
            last_arrivals = list(last_arrival.values())
        except RuntimeError:
            last_arrivals = []
        active = len(last_arrivals)
        if now_us is not None and now_us > 0 and last_arrivals:
            cutoff_us = now_us - (_ACTIVE_AIRCRAFT_LOOKBACK_S * 1_000_000.0)
            active = sum(1 for ts in last_arrivals if ts >= cutoff_us)
        active = max(active, len(pending))
        if active <= 0:
            br_deque = self._burst_records.get(iid)
            if br_deque:
                try:
                    active = len({rec.icao for rec in list(br_deque)})
                except RuntimeError:
                    active = 1
        return max(active, 1)

    def _burst_record_dynamic_cap(self, iid: int, *, now_us: float | None = None) -> int:
        active = self._estimate_active_aircraft_for_iid(iid, now_us=now_us)
        cap = self._density_scaled_cap(
            active,
            target_sweeps_per_aircraft=_BURST_RECORDS_TARGET_SWEEPS_PER_AIRCRAFT,
            headroom=_BURST_RECORDS_HEADROOM,
            min_cap=_BURST_RECORDS_MIN_PER_IID,
            max_cap=_BURST_RECORDS_MAX_PER_IID,
        )
        self._burst_record_dynamic_cap_by_iid[iid] = cap
        self._burst_record_last_active_aircraft_by_iid[iid] = active
        return cap

    def _rotation_analysis_dynamic_cap(self, iid: int, *, now_us: float | None = None) -> int:
        active = self._estimate_active_aircraft_for_iid(iid, now_us=now_us)
        cap = self._density_scaled_cap(
            active,
            target_sweeps_per_aircraft=_ROTATION_ANALYSIS_TARGET_SWEEPS_PER_AIRCRAFT,
            headroom=_ROTATION_ANALYSIS_HEADROOM,
            min_cap=_ROTATION_ANALYSIS_MIN_EVENTS_PER_IID,
            max_cap=_ROTATION_ANALYSIS_MAX_EVENTS_PER_IID,
        )
        self._rotation_analysis_dynamic_cap_by_iid[iid] = cap
        self._rotation_analysis_last_active_aircraft_by_iid[iid] = active
        return cap

    def _append_burst_record(self, iid: int, record: BurstRecord) -> None:
        """Append one BurstRecord and enforce age + density-aware bounded retention."""
        records = self._burst_records.setdefault(iid, deque())
        records.append(record)

        cutoff_us = record.centroid_us - (BURST_RECORD_MAX_AGE_S * 1_000_000.0)
        while records and records[0].centroid_us < cutoff_us:
            records.popleft()

        cap = self._burst_record_dynamic_cap(iid, now_us=record.centroid_us)
        if len(records) > cap:
            dropped = len(records) - cap
            for _ in range(dropped):
                records.popleft()
            self._burst_record_cap_hits_by_iid[iid] = (
                self._burst_record_cap_hits_by_iid.get(iid, 0) + dropped
            )

    _ICAO_STATE_PRUNE_INTERVAL_S = 120.0  # prune at most once every 2 minutes
    _icao_state_last_prune_ts: float = 0.0

    def _prune_live_icao_state(self, max_icao_age_s: float = 300.0) -> None:
        """Prune stale per-ICAO entries from per-IID-per-ICAO dicts.

        Called from update_rotation_models() to prevent indefinite growth as
        aircraft churn through the tracked set.  max_icao_age_s defaults to
        5 minutes — a generous window that keeps data for any aircraft still
        transmitting at ~1 Hz.
        """
        now = time.time()
        if now - self._icao_state_last_prune_ts < self._ICAO_STATE_PRUNE_INTERVAL_S:
            return
        self._icao_state_last_prune_ts = now
        icao_quality_cutoff = now - max_icao_age_s

        with self._lock:
            # _live_icao_sync_quality: {iid: {icao: IcaoSyncQuality}}
            # IcaoSyncQuality has a last_ts field set each time it is updated.
            for iid_quality in self._live_icao_sync_quality.values():
                stale = [icao for icao, q in iid_quality.items()
                         if q.last_ts < icao_quality_cutoff]
                for icao in stale:
                    del iid_quality[icao]

            # _live_last_arrival: {iid: {icao: arrival_us}} (Beast µs, not wall time).
            # Prune ICAOs absent from _live_icao_sync_quality (already confirmed stale).
            for iid, last_arr in self._live_last_arrival.items():
                quality_dict = self._live_icao_sync_quality.get(iid, {})
                stale = [icao for icao in last_arr if icao not in quality_dict]
                for icao in stale:
                    del last_arr[icao]

            # _live_burst_diagnostic_replies: {iid: {icao: [...]}}
            for iid, burst_map in self._live_burst_diagnostic_replies.items():
                quality_dict = self._live_icao_sync_quality.get(iid, {})
                stale = [icao for icao in burst_map if icao not in quality_dict]
                for icao in stale:
                    del burst_map[icao]

            # _seen_pair_keys size cap: keys are position+tdoa tuples that grow
            # monotonically with ICAO churn.  Reset when the set grows large;
            # within-call dedup via the local copy in generate_calibration_pairs()
            # still prevents duplicates within a single generation cycle.
            _SEEN_PAIR_KEYS_MAX = 20_000
            if len(self._seen_pair_keys) > _SEEN_PAIR_KEYS_MAX:
                self._seen_pair_keys = set()

        # _adsb_tracker: prune positions older than 2× _ADSB_POSITION_MAX_AGE_S
        self._adsb_tracker.prune_stale()

    def _prune_live_sync_observation_buffer(self, obs_buf: deque, *, now_ts: float) -> None:
        """Apply time-first retention to one live sync observation buffer."""
        cutoff_ts = now_ts - self._LIVE_SYNC_OBS_RETENTION_S
        while obs_buf and getattr(obs_buf[0], "ts", now_ts) < cutoff_ts:
            obs_buf.popleft()
        # Safety bound for deques that may have been reconstructed without maxlen.
        max_entries = obs_buf.maxlen
        if max_entries is not None and max_entries > 0:
            while len(obs_buf) > max_entries:
                obs_buf.popleft()

    def _prune_burst_residual_event_buffer(self, event_buf: deque, *, now_ts: float) -> None:
        cutoff_ts = now_ts - self._LIVE_BURST_RESIDUAL_EVENTS_RETENTION_S
        while event_buf and float(event_buf[0].get("wall_ts") or now_ts) < cutoff_ts:
            event_buf.popleft()
        while len(event_buf) > self._BURST_SYNC_RESIDUAL_EVENTS_MAX:
            event_buf.popleft()

    def _recorded_event_counters(self, iid: int) -> dict:
        return self._recorded_event_counters_by_iid.setdefault(
            iid,
            {
                "appended_total": 0,
                "appended_burst_total": 0,
                "appended_df11_total": 0,
                "pruned_total": 0,
                "dropped_reason_counts": {
                    "age_prune": 0,
                    "cap_prune": 0,
                    "duplicate_event_id": 0,
                    "missing_geometry": 0,
                },
            },
        )

    def _append_recorded_event(
        self,
        *,
        iid: int,
        event: dict,
        event_buf: deque,
        now_ts: float,
    ) -> bool:
        event_id = str(event.get("event_id") or "")
        counters = self._recorded_event_counters(iid)
        if event_id and event_buf:
            last_event_id = str(event_buf[-1].get("event_id") or "")
            # Recorded events arrive in chronological order from the live ingest
            # path. Guard only against adjacent duplicate replays so the hot path
            # stays O(1) instead of rescanning the whole retained deque for every
            # burst/DF11 event.
            if last_event_id == event_id:
                counters["dropped_reason_counts"]["duplicate_event_id"] += 1
                return False
        event_buf.append(event)
        counters["appended_total"] += 1
        event_kind = str(event.get("event_kind") or "")
        if event_kind == "burst":
            counters["appended_burst_total"] += 1
            seq = self._chart_burst_residual_seq.get(iid, 0) + 1
            self._chart_burst_residual_seq[iid] = seq
            event["event_seq"] = seq
            event["sync_seq"] = seq
        elif event_kind == "df11":
            counters["appended_df11_total"] += 1
            seq = self._chart_df11_residual_seq.get(iid, 0) + 1
            self._chart_df11_residual_seq[iid] = seq
            event["event_seq"] = seq
            event["sync_seq"] = seq
        cutoff_ts = now_ts - self._LIVE_BURST_RESIDUAL_EVENTS_RETENTION_S
        while event_buf and float(event_buf[0].get("wall_ts") or now_ts) < cutoff_ts:
            event_buf.popleft()
            counters["pruned_total"] += 1
            counters["dropped_reason_counts"]["age_prune"] += 1
        while len(event_buf) > self._BURST_SYNC_RESIDUAL_EVENTS_MAX:
            event_buf.popleft()
            counters["pruned_total"] += 1
            counters["dropped_reason_counts"]["cap_prune"] += 1
        return True

    @staticmethod
    def _summarise_live_sync_observation_buffer(obs_snapshot: list[AlignedBurstSyncObs], max_entries: int) -> dict:
        return _summarise_live_sync_observation_buffer_helper(obs_snapshot, max_entries)

    def _build_live_sync_retention_diagnostics(
        self,
        iid: int,
        aligned_snapshot: list[AlignedBurstSyncObs],
        timeline_snapshot: list[AlignedBurstSyncObs],
    ) -> dict:
        return _build_live_sync_retention_diagnostics_helper(self, iid, aligned_snapshot, timeline_snapshot)

    @staticmethod
    def _fit_window_s_for_period(period_s: float | None) -> float:
        """Return the short solver window used for local multi-sync fitting."""
        return _fit_window_s_for_period_helper(period_s)

    def _sync_horizons_payload(self, sync: "LiveSyncState | None", *, display_window_s: float | None = None) -> dict:
        """Expose the distinct solver, display, and authoritative horizons."""
        fit_window_s = self._fit_window_s_for_period(getattr(sync, "period_s", None))
        authoritative_age_s = getattr(sync, "authoritative_state_age_s", None) if sync is not None else None
        return {
            "fit_window_s": fit_window_s,
            "display_window_s": float(display_window_s or _SYNC_DISPLAY_HISTORY_WINDOW_S),
            "retained_history_window_s": self._LIVE_SYNC_OBS_RETENTION_S,
            "authoritative_state_age_s": authoritative_age_s,
            "authoritative_state_window_s": authoritative_age_s,
            "fit_source": "solver_fit_window",
            "display_source": "retained_diagnostic_history",
            "authoritative_source": "slow_damped_state",
        }

    def _append_go_sync_diagnostic_history_locked(self, iid: int, msg: dict, sync: "LiveSyncState") -> None:
        """Record retained trend diagnostics from Go-owned multi-sync updates."""
        ts = float(msg.get("ts") or sync.last_sync_update_ts or time.time())
        period_s = float(sync.period_s or 0.0)
        # Layer 5: prefer the solver-reported per-row fit window. Falling back
        # to the derived value would clobber actual per-row variance and break
        # the display vs fit-window separation contract — the chart needs the
        # solver's reported value at each row, not a snapshot-time derivation.
        msg_fw = msg.get("fw")
        if msg_fw is not None:
            fit_window_s = float(msg_fw)
        else:
            fit_window_s = self._fit_window_s_for_period(period_s)
        msg_dw = msg.get("dw")
        display_window_s = float(msg_dw) if msg_dw is not None else _SYNC_DISPLAY_HISTORY_WINDOW_S
        fit_span_s = float(msg.get("fs") or min(fit_window_s, max(0.0, fit_window_s)))
        fit_total = int(msg.get("ft") or 0)
        fit_eligible = int(msg.get("fe") or 0)
        source = sync.source

        self._live_period_update_history.setdefault(
            iid, deque(maxlen=_SYNC_DIAGNOSTIC_HISTORY_MAX)
        ).append({
            "ts": ts,
            "source": source,
            "fit_window_s": fit_window_s,
            "display_window_s": display_window_s,
            "period_s": period_s,
            "period_base_s": sync.period_base_s,
            "period_correction_ppm": sync.period_correction_ppm,
            "n_fit_observations": fit_eligible,
            "n_total_observations": fit_total,
            "n_fit_icaos": int(msg.get("fc") or 0),
            "fit_span_s": fit_span_s,
            "retained_go_delta_s": getattr(sync, "current_delta_s", None),
            "proposed_delta_s": getattr(sync, "proposed_delta_s", None),
            "applied_delta_s": getattr(sync, "applied_delta_s", None),
        })
        self._live_slope_history.setdefault(
            iid, deque(maxlen=_SYNC_DIAGNOSTIC_HISTORY_MAX)
        ).append({
            "ts": ts,
            "source": source,
            "fit_window_s": fit_window_s,
            "display_window_s": display_window_s,
            "residual_slope_deg_per_s": sync.residual_slope_deg_per_s,
            "raw_slope_deg_per_s": msg.get("rs"),
            "fit_span_s": fit_span_s,
            "n_fit_observations": fit_eligible,
        })
        self._live_period_history.setdefault(
            iid, deque(maxlen=_SYNC_DIAGNOSTIC_HISTORY_MAX)
        ).append({
            "ts": ts,
            "source": source,
            "fit_window_s": fit_window_s,
            "display_window_s": display_window_s,
            "period_s": period_s,
            "period_base_s": sync.period_base_s,
            "period_correction_ppm": sync.period_correction_ppm,
        })
        movement = self._compute_slope_target_movement_metrics(
            self._live_period_update_history.get(iid) or (),
            now_ts=ts,
        )
        go_sync = dict(self._go_sync_states_by_iid.get(iid) or {})
        shadow_sample = self._compute_shadow_delta_freeze_monitor_sample_locked(
            iid,
            now_ts=ts,
            sync=sync,
            go_sync=go_sync,
            movement=movement,
        )
        shadow_history = self._shadow_freeze_monitor_history_by_iid.setdefault(
            iid, deque(maxlen=_SYNC_DIAGNOSTIC_HISTORY_MAX)
        )
        shadow_history.append(shadow_sample)
        # Rolling counters over recent monitor samples.
        roll10 = self._shadow_freeze_rollup_counts(list(shadow_history), 600.0)
        roll30 = self._shadow_freeze_rollup_counts(list(shadow_history), 1800.0)
        shadow_sample.update({
            "shadow_freeze_candidate_count_10m": roll10["shadow_freeze_candidate_count"],
            "shadow_freeze_safe_candidate_count_10m": roll10["shadow_freeze_safe_candidate_count"],
            "shadow_freeze_unsafe_candidate_count_10m": roll10["shadow_freeze_unsafe_candidate_count"],
            "shadow_freeze_transition_contaminated_count_10m": roll10["shadow_freeze_transition_contaminated_count"],
            "shadow_freeze_promote_opportunity_count_10m": roll10["shadow_freeze_promote_opportunity_count"],
            "shadow_freeze_false_positive_risk_count_10m": roll10["shadow_freeze_false_positive_risk_count"],
            "shadow_freeze_candidate_count_30m": roll30["shadow_freeze_candidate_count"],
            "shadow_freeze_safe_candidate_count_30m": roll30["shadow_freeze_safe_candidate_count"],
            "shadow_freeze_unsafe_candidate_count_30m": roll30["shadow_freeze_unsafe_candidate_count"],
            "shadow_freeze_transition_contaminated_count_30m": roll30["shadow_freeze_transition_contaminated_count"],
            "shadow_freeze_promote_opportunity_count_30m": roll30["shadow_freeze_promote_opportunity_count"],
            "shadow_freeze_false_positive_risk_count_30m": roll30["shadow_freeze_false_positive_risk_count"],
        })
        self._shadow_freeze_monitor_last_by_iid[iid] = dict(shadow_sample)
        self._shadow_freeze_monitor_revision_by_iid[iid] = (
            self._shadow_freeze_monitor_revision_by_iid.get(iid, 0) + 1
        )
        self._go_sync_diagnostic_history_revision[iid] = (
            self._go_sync_diagnostic_history_revision.get(iid, 0) + 1
        )

    def get_memory_stats(self) -> dict:
        """Return current sizes of key in-memory structures for observability."""
        t_wait_start = time.perf_counter()
        self._lock.acquire()
        wait_s = time.perf_counter() - t_wait_start
        t_hold_start = time.perf_counter()
        try:
            n_icao_quality = sum(len(v) for v in self._live_icao_sync_quality.values())
            n_last_arrival = sum(len(v) for v in self._live_last_arrival.values())
            n_live_bursts  = sum(len(v) for v in self._live_bursts.values())
            burst_record_counts = [len(v) for v in self._burst_records.values()]
            non_empty_burst_counts = [count for count in burst_record_counts if count > 0]
            n_burst_records = sum(burst_record_counts)
            dynamic_caps = list(self._burst_record_dynamic_cap_by_iid.values())
            return {
                "models":              len(self._models),
                "iid_events":          len(self._iid_events),
                "iid_events_max":      _IID_EVENTS_MAX,
                "df11_residual_events": len(self._df11_residual_events),
                "df11_residual_events_max": _IID_EVENTS_MAX,
                "burst_records_total": n_burst_records,
                "burst_records_iids":  len(non_empty_burst_counts),
                "burst_records_max_per_iid": max(burst_record_counts, default=0),
                "burst_records_cap_per_iid": _BURST_RECORDS_MAX_PER_IID,
                "burst_records_dynamic_cap_min": min(dynamic_caps, default=_BURST_RECORDS_MIN_PER_IID),
                "burst_records_dynamic_cap_max": max(dynamic_caps, default=_BURST_RECORDS_MIN_PER_IID),
                "burst_records_cap_hits_total": sum(self._burst_record_cap_hits_by_iid.values()),
                "burst_records_avg_per_iid": (
                    round(n_burst_records / len(non_empty_burst_counts), 1)
                    if non_empty_burst_counts else 0.0
                ),
                "seen_pair_keys":      len(self._seen_pair_keys),
                "pending_pairs":       len(self._pending_pairs),
                "adsb_tracker_positions": self._adsb_tracker.size(),
                "live_icao_sync_quality_total": n_icao_quality,
                "live_last_arrival_total":      n_last_arrival,
                "live_bursts_total":            n_live_bursts,
                "live_iids":           len(self._live_bursts),
                "sweep_history_iids":  len(self._sweep_history),
                "radar_core_frames_enabled": self._radar_core_frames_enabled,
                "radar_core_frames_injected": self._radar_core_frames_injected,
                "radar_core_frame_inject_errors": self._radar_core_frame_inject_errors,
                "radar_core_frames_injected_iids": len(self._radar_core_frames_injected_by_iid),
                "python_frames_finalized_total": self._python_frames_finalized_total,
                "python_frames_finalized_iids": len(self._python_frames_finalized_by_iid),
                "sync_snapshot_cache_size": len(self._live_sync_snapshot_cache),
                "chart_history_cache_size": len(self._chart_history_cache),
                "chart_burst_residual_seqs": list(self._chart_burst_residual_seq.values()),
                "chart_df11_residual_seqs": list(self._chart_df11_residual_seq.values()),
            }
        finally:
            hold_s = time.perf_counter() - t_hold_start
            self._lock.release()
            self._record_lock_timing("get_memory_stats", wait_s, hold_s)

    def _process_fired_bursts(self, iid: int, fired_bursts: list[dict]) -> dict:
        metrics = _new_fired_burst_phase_metrics()
        t_setup = time.perf_counter()
        model = self._models.get(iid)
        # Compute authoritative period if a coarse model exists; may be None during
        # bootstrap before the first rotation model is established.
        period_s: float | None = None
        if model is not None and model.period_s is not None:
            period_s = self._get_authoritative_frame_period_s(iid, model.period_s)
        period_us = period_s * 1_000_000.0 if period_s is not None else None
        # native_processor and dominant-family checks require a valid period.
        native_processor = self._native_burst_processors.get(iid) if period_s is not None else None

        def _matches_dominant(icao: str) -> bool:
            rotation_model = getattr(model, "rotation_model", None)
            if rotation_model is not None:
                if icao in getattr(rotation_model, "folded", {}):
                    return True
                if icao in getattr(rotation_model, "residual", {}):
                    return False
                if icao in getattr(rotation_model, "secondary_folded", {}):
                    return False
            if native_processor is not None:
                return native_processor.matches_dominant_period(
                    icao,
                    period_s,
                    MIN_BURSTS,
                    PERIOD_MATCH_TOLERANCE,
                )
            return self._burst_matches_dominant_period_family(iid, icao, period_s)

        self._ensure_live_builder_state(iid)
        # Pre-compute radar position once for the batch (used by sync observation recording).
        # During bootstrap when no model exists yet, default to no-op position.
        _radar_pos_cache = _get_authoritative_radar_position(model) if model is not None else {"lat": None, "lon": None}
        metrics["setup_ms"] += (time.perf_counter() - t_setup) * 1000
        batch_ref_icao: str | None = None

        for fired_burst in fired_bursts:
            metrics["fired_burst_count"] += 1
            fired_icao = fired_burst["icao"]
            burst_centroid_us = fired_burst["burst_centroid_us"]
            burst_signal = fired_burst["burst_signal"]
            n_replies = fired_burst.get("n_replies", 1)
            trigger_arrival_us = fired_burst.get("trigger_arrival_us", burst_centroid_us)

            self._append_burst_record(
                iid,
                BurstRecord(
                    iid=iid,
                    icao=fired_icao,
                    centroid_us=burst_centroid_us,
                    n_replies=n_replies,
                    signal_dbfs=burst_signal,
                ),
            )
            self._record_dwell_profile(
                iid=iid,
                icao=fired_icao,
                beam_center_us=burst_centroid_us,
                replies=fired_burst.get("replies"),
            )

            t_centroid = time.perf_counter()
            centroid_hist = self._live_burst_centroids[iid].setdefault(fired_icao, [])
            centroid_hist.append(burst_centroid_us)
            if len(centroid_hist) > 30:
                centroid_hist.pop(0)
            metrics["centroid_ms"] += (time.perf_counter() - t_centroid) * 1000

            # Position lookup runs unconditionally: needed for sync obs and live
            # detections regardless of whether Python or Go builds frames.
            lat = lon = None
            interpolated = False
            position_age_seconds = 0.0
            position_extrapolated = False
            position_source_age_s = None
            position_source_time_offset_s = None
            position_projection_horizon_s = None
            pos: dict | None = None
            metrics["position_lookup_count"] += 1
            t_position_lookup = time.perf_counter()
            try:
                wall_ts = self._estimate_wall_time_from_arrival_us(burst_centroid_us, trigger_arrival_us)
                if wall_ts is not None:
                    pos = self._adsb_tracker.get_position_at(fired_icao, wall_ts)
                    if pos:
                        lat = pos.get("lat")
                        lon = pos.get("lon")
                        interpolated = pos.get("interpolated", False)
                        position_age_seconds = pos.get("position_age_seconds", 0.0)
                        position_extrapolated = bool(pos.get("extrapolated", False))
                        position_source_age_s = pos.get("source_age_seconds")
                        position_source_time_offset_s = pos.get("source_time_offset_seconds")
                        position_projection_horizon_s = pos.get("projection_horizon_seconds")
            except Exception:
                pass
            finally:
                metrics["position_lookup_ms"] += (time.perf_counter() - t_position_lookup) * 1000

            # Record one burst-centre Stage3LiveDetection per fired burst.
            # This replaces the per-message detection recording in on_df11_batch()
            # so that bearing observations are built from burst-centre timestamps.
            self._record_live_burst_detection(iid, fired_icao, burst_centroid_us, burst_signal, pos)

            # Sync obs and frame building require a usable period; skip during bootstrap.
            if period_us is None:
                continue

            # Record burst-centre observations for sync timeline plotting.
            # This is broader than sync maintenance: include all bursts that have
            # usable geometry so the UI is not limited to only sync-driving updates.
            if (
                lat is not None
                and lon is not None
                and _radar_pos_cache["lat"] is not None
                and _radar_pos_cache["lon"] is not None
            ):
                matches_dominant_for_sync = _matches_dominant(fired_icao)
                self._record_burst_sync_timeline_obs(
                    iid=iid,
                    icao=fired_icao,
                    burst_centroid_us=burst_centroid_us,
                    radar_lat=_radar_pos_cache["lat"],
                    radar_lon=_radar_pos_cache["lon"],
                    aircraft_lat=lat,
                    aircraft_lon=lon,
                    n_replies=n_replies,
                    signal_dbfs=burst_signal,
                    pos_age_s=position_age_seconds,
                    sync_update_eligible=matches_dominant_for_sync,
                    burst_center_method=fired_burst.get("burst_center_method", "centroid"),
                    burst_center_simple_us=fired_burst.get("burst_center_simple_us"),
                    burst_center_weighted_us=fired_burst.get("burst_center_weighted_us"),
                    burst_center_delta_us=fired_burst.get("burst_center_delta_us"),
                    burst_ts_first_reply_beast_us=fired_burst.get("burst_ts_first_reply_beast_us"),
                    burst_ts_strongest_reply_beast_us=fired_burst.get("burst_ts_strongest_reply_beast_us"),
                    burst_ts_simple_centroid_beast_us=fired_burst.get("burst_ts_simple_centroid_beast_us"),
                    burst_ts_weighted_centroid_beast_us=fired_burst.get("burst_ts_weighted_centroid_beast_us"),
                    burst_ts_mid_strong_window_beast_us=fired_burst.get("burst_ts_mid_strong_window_beast_us"),
                    burst_ts_last_reply_beast_us=fired_burst.get("burst_ts_last_reply_beast_us"),
                    burst_span_us=fired_burst.get("burst_span_us"),
                    peak_amplitude=fired_burst.get("peak_amplitude"),
                    position_interpolated=interpolated,
                    position_extrapolated=position_extrapolated,
                    position_source_age_s=position_source_age_s,
                    position_projection_horizon_s=position_projection_horizon_s,
                    truth_position_ts_beast_us=(
                        burst_centroid_us - position_source_time_offset_s * 1_000_000.0
                        if position_source_time_offset_s is not None else None
                    ),
                )
                if matches_dominant_for_sync:
                    self._record_aligned_burst_sync_obs(
                        iid=iid,
                        icao=fired_icao,
                        burst_centroid_us=burst_centroid_us,
                        radar_lat=_radar_pos_cache["lat"],
                        radar_lon=_radar_pos_cache["lon"],
                        aircraft_lat=lat,
                        aircraft_lon=lon,
                        n_replies=n_replies,
                        signal_dbfs=burst_signal,
                        pos_age_s=position_age_seconds,
                        period_s=period_s,
                    )

            # Frame building: skipped when radar-core is the primary frame source.
            # Sync obs and live detections (above) still run in all modes.
            if self._radar_core_frames_enabled:
                continue

            from .models import SweepFrameObservation, LiveFrameState

            current_frame = self._live_frames.get(iid)
            if current_frame is not None and burst_centroid_us >= current_frame.ref_arrival_us + period_us:
                t_finalize = time.perf_counter()
                finalize_metrics = self._finalize_live_frame(iid, period_s)
                metrics["finalize_ms"] += (time.perf_counter() - t_finalize) * 1000
                _add_fired_burst_phase_metrics(metrics, finalize_metrics)
                current_frame = None

            if current_frame is not None:
                ref_icao = current_frame.ref_icao
            else:
                t_reference_select = time.perf_counter()
                try:
                    override = model.reference_aircraft_override
                    prev_ref_icao = model.reference_aircraft.ref_icao if model.reference_aircraft else None
                    if override is not None:
                        metrics["reference_select_count"] += 1
                        ref_icao = override
                        if prev_ref_icao != override:
                            from .models import ReferenceAircraftInfo
                            model.reference_aircraft = ReferenceAircraftInfo(
                                ref_icao=override,
                                ref_score=None,
                                ref_since_sweep=0,
                                hysteresis_margin=0.0,
                            )
                    else:
                        current_ref_icao = model.reference_aircraft.ref_icao if model.reference_aircraft else None
                        if batch_ref_icao is not None:
                            metrics["reference_select_count"] += 1
                            metrics["reference_reuse_count"] += 1
                            ref_icao = batch_ref_icao
                        elif native_processor is not None:
                            metrics["reference_select_count"] += 1
                            metrics["reference_rescore_count"] += 1
                            ref_icao = native_processor.select_reference(
                                period_s=period_s,
                                now_us=burst_centroid_us,
                                min_bursts_for_ref=4,
                                recency_periods=5.0,
                                hysteresis=0.25,
                                current_ref_icao=current_ref_icao,
                            )
                            if ref_icao is not None:
                                from .models import ReferenceAircraftInfo
                                model.reference_aircraft = ReferenceAircraftInfo(
                                    ref_icao=ref_icao,
                                    ref_score=None,
                                    ref_since_sweep=0,
                                    hysteresis_margin=0.25,
                                )
                                batch_ref_icao = ref_icao
                        else:
                            metrics["reference_select_count"] += 1
                            metrics["reference_rescore_count"] += 1
                            ref_icao = self._select_reference_from_live_bursts(
                                iid, period_s, now_us=burst_centroid_us
                            )
                            if ref_icao is not None:
                                batch_ref_icao = ref_icao
                        if ref_icao is None:
                            continue
                finally:
                    metrics["reference_select_ms"] += (time.perf_counter() - t_reference_select) * 1000

            if fired_icao == ref_icao:
                if current_frame is not None:
                    continue
                metrics["dominant_check_count"] += 1
                t_dominant = time.perf_counter()
                matches_dominant = _matches_dominant(fired_icao)
                metrics["dominant_check_ms"] += (time.perf_counter() - t_dominant) * 1000
                if not matches_dominant:
                    continue
                t_suppression = time.perf_counter()
                suppress_frame_start = self._should_suppress_frame_start(iid, burst_centroid_us, period_s)
                metrics["suppression_ms"] += (time.perf_counter() - t_suppression) * 1000
                if suppress_frame_start:
                    continue
                if lat is None or lon is None:
                    self._live_frames[iid] = None
                    continue
                t_frame_mutation = time.perf_counter()
                self._live_frames[iid] = LiveFrameState(
                    ref_icao=ref_icao,
                    ref_lat=lat,
                    ref_lon=lon,
                    ref_arrival_us=burst_centroid_us,
                    seen_icaos={ref_icao},
                    ref_pos_age_s=position_age_seconds,
                )
                self._live_last_frame_start_us[iid] = burst_centroid_us
                metrics["frame_start_count"] += 1
                metrics["frame_mutation_ms"] += (time.perf_counter() - t_frame_mutation) * 1000
            else:
                current_frame = self._live_frames.get(iid)
                if current_frame is None:
                    continue
                if burst_centroid_us < current_frame.ref_arrival_us:
                    continue
                if burst_centroid_us >= current_frame.ref_arrival_us + period_us:
                    continue
                if lat is None or lon is None:
                    continue
                metrics["dominant_check_count"] += 1
                t_dominant = time.perf_counter()
                matches_dominant = _matches_dominant(fired_icao)
                metrics["dominant_check_ms"] += (time.perf_counter() - t_dominant) * 1000
                if not matches_dominant:
                    continue
                metrics["phase_check_count"] += 1
                t_phase_check = time.perf_counter()
                if native_processor is not None:
                    phase_tolerance_us = max(
                        CO_SWEEP_WINDOW_US,
                        period_us * _PHASE_FAMILY_TOLERANCE_FRACTION,
                    )
                    matches_phase = native_processor.matches_phase_family(
                        current_frame.ref_icao,
                        current_frame.ref_arrival_us,
                        fired_icao,
                        burst_centroid_us,
                        period_s,
                        _PHASE_FAMILY_HISTORY_MIN,
                        phase_tolerance_us,
                    )
                else:
                    matches_phase = self._burst_matches_reference_phase_family(
                        iid,
                        current_frame.ref_icao,
                        current_frame.ref_arrival_us,
                        fired_icao,
                        burst_centroid_us,
                        period_s,
                    )
                metrics["phase_check_ms"] += (time.perf_counter() - t_phase_check) * 1000
                if not matches_phase:
                    continue
                if fired_icao in current_frame.seen_icaos:
                    continue
                t_frame_mutation = time.perf_counter()
                current_frame.observations.append(SweepFrameObservation(
                    icao=fired_icao,
                    lat=lat,
                    lon=lon,
                    arrival_us=burst_centroid_us,
                    signal_dbfs=burst_signal,
                    interpolated=interpolated,
                    n_replies=n_replies,
                    position_age_seconds=position_age_seconds,
                ))
                current_frame.seen_icaos.add(fired_icao)
                current_frame.n_aircraft_seen += 1
                metrics["observation_count"] += 1
                metrics["frame_mutation_ms"] += (time.perf_counter() - t_frame_mutation) * 1000
        return metrics

    def _finalize_diagnostic_burst(
        self,
        iid: int,
        icao: str,
        trigger_arrival_us: float,
    ) -> dict | None:
        """Finalize the diagnostic-only reply mirror for one native-fired burst."""
        pending_by_icao = self._live_burst_diagnostic_replies.get(iid)
        if pending_by_icao is None:
            return None
        replies = pending_by_icao.pop(icao, [])
        if not replies:
            return None

        refinement = refine_burst_center(replies)
        timestamp_candidates = _compute_burst_timestamp_candidates(replies)
        burst_signal = max((s for _, s in replies if s is not None), default=None)
        has_signal = burst_signal is not None
        fired = {
            "icao": icao,
            "trigger_arrival_us": trigger_arrival_us,
            "n_replies": len(replies),
            "burst_signal": burst_signal,
            "burst_center_method": "diagnostic_weighted" if has_signal else "centroid",
            "burst_center_simple_us": refinement.get("beam_center_simple_us"),
            "burst_center_weighted_us": refinement.get("beam_center_weighted_us"),
            "burst_center_delta_us": refinement.get("beam_center_delta_us"),
            **timestamp_candidates,
        }
        if self._diagnostics_enabled:
            fired["replies"] = [
                {"arrival_us": arrival_us, "signal_dbfs": signal_dbfs}
                for arrival_us, signal_dbfs in replies
            ]
        return fired

    def _collect_native_burst_diagnostics(
        self,
        iid: int,
        iid_events: list[tuple[float, str, float | None]],
    ) -> list[dict]:
        """Mirror native burst grouping so diagnostics retain reply-level timestamps.

        The native burst processor intentionally remains authoritative for which
        bursts fire and what operational `burst_centroid_us` is used.  This
        mirror follows the same gap rule and only attaches candidate timestamps
        to the fired burst dictionaries for sync-debug comparison.
        """
        pending_by_icao = self._live_burst_diagnostic_replies.setdefault(iid, {})
        fired: list[dict] = []
        for arrival_us, icao, signal_dbfs in iid_events:
            replies = pending_by_icao.get(icao)
            if replies and arrival_us - replies[-1][0] > BURST_GAP_US:
                diagnostic = self._finalize_diagnostic_burst(iid, icao, trigger_arrival_us=arrival_us)
                if diagnostic is not None:
                    fired.append(diagnostic)
                replies = []
                pending_by_icao[icao] = replies
            pending_by_icao.setdefault(icao, replies or []).append((arrival_us, signal_dbfs))
        fired.sort(key=lambda burst: (
            burst.get("burst_ts_weighted_centroid_beast_us")
            or burst.get("burst_ts_simple_centroid_beast_us")
            or 0.0
        ))
        return fired

    @staticmethod
    def _enrich_native_fired_bursts_with_diagnostics(
        fired_bursts: list[dict],
        diagnostic_bursts: list[dict],
    ) -> list[dict]:
        """Attach diagnostic candidate timestamps to native fired-burst records."""
        by_key: dict[tuple[str, int, int], list[dict]] = defaultdict(list)
        for diagnostic in diagnostic_bursts:
            trigger = diagnostic.get("trigger_arrival_us")
            if trigger is None:
                continue
            key = (
                diagnostic.get("icao"),
                int(round(float(trigger))),
                int(diagnostic.get("n_replies") or 0),
            )
            by_key[key].append(diagnostic)

        enriched: list[dict] = []
        for fired in fired_bursts:
            row = dict(fired)
            trigger = row.get("trigger_arrival_us")
            key = (
                row.get("icao"),
                int(round(float(trigger))) if trigger is not None else 0,
                int(row.get("n_replies") or 0),
            )
            matches = by_key.get(key) or []
            diagnostic = matches.pop(0) if matches else None
            if diagnostic is None and int(row.get("n_replies") or 0) == 1:
                # A one-reply native burst has enough information in the native
                # output itself: the operational centroid is the reply timestamp.
                # This fallback is diagnostic-only and does not alter the solver.
                ts = row.get("burst_centroid_us")
                diagnostic = {
                    "burst_center_method": "centroid",
                    "burst_center_simple_us": ts,
                    "burst_center_weighted_us": ts if row.get("burst_signal") is not None else None,
                    "burst_center_delta_us": 0.0,
                    "burst_ts_first_reply_beast_us": ts,
                    "burst_ts_strongest_reply_beast_us": ts if row.get("burst_signal") is not None else None,
                    "burst_ts_simple_centroid_beast_us": ts,
                    "burst_ts_weighted_centroid_beast_us": ts if row.get("burst_signal") is not None else None,
                    "burst_ts_mid_strong_window_beast_us": ts if row.get("burst_signal") is not None else None,
                    "burst_ts_last_reply_beast_us": ts,
                    "burst_span_us": 0.0,
                    "peak_amplitude": row.get("burst_signal"),
                }
            if diagnostic is not None:
                for key_name, value in diagnostic.items():
                    if key_name in {"icao", "trigger_arrival_us", "n_replies", "burst_signal"}:
                        continue
                    row.setdefault(key_name, value)
            enriched.append(row)
        return enriched

    def on_df11_batch(self, events: list[tuple[int, int, str, float | None]]) -> None:
        """Process a batch of pre-decoded DF11 events from the radar worker."""
        if not events:
            return
        t0 = time.perf_counter()
        t_cpu0 = time.thread_time()
        builder_s = 0.0
        prepare_s = 0.0
        append_s = 0.0
        group_s = 0.0
        native_burst_s = 0.0
        process_burst_s = 0.0
        builder_cpu_s = 0.0
        processed_count = 0
        fired_burst_count = 0
        active_iid_count = 0
        fired_phase_metrics = _new_fired_burst_phase_metrics()
        try:
            t_prepare = time.perf_counter()
            prepared: list[tuple[int, str, float | None, float]] = []
            for timestamp, iid, icao_hex, signal_dbfs in events:
                if iid == 0:
                    continue
                ticks = self._unwrap(timestamp)
                arrival_us = ticks / BEAST_TICKS_PER_US
                prepared.append((iid, icao_hex, signal_dbfs, arrival_us))
            prepare_s = time.perf_counter() - t_prepare
            if not prepared:
                return

            # Shadow tap: forward unwrapped events to radar-core (non-blocking).
            sink = self.radar_core_event_sink
            if sink is not None:
                try:
                    for iid, icao_hex, signal_dbfs, arrival_us in prepared:
                        sink(arrival_us, iid, int(icao_hex, 16), signal_dbfs)
                except Exception:
                    pass

            t_append = time.perf_counter()
            with self._lock:
                for iid, icao_hex, signal_dbfs, arrival_us in prepared:
                    self._iid_events.append((arrival_us, iid, icao_hex, signal_dbfs))
                    self._append_df11_residual_event_locked(arrival_us, iid, icao_hex, signal_dbfs)
                    self._iid_latest_arrival_us[iid] = arrival_us
                    self._dirty_iids.add(iid)
            append_s = time.perf_counter() - t_append
            for iid, icao_hex, signal_dbfs, arrival_us in prepared:
                self._record_df11_residual_snapshot(iid, icao_hex, arrival_us, signal_dbfs)

            # In radar-core mode Go owns DF11 burst detection; skip Python's
            # accumulator entirely.  _iid_events and _dirty_iids (above) are
            # still populated so update_rotation_models() continues to run via
            # its raw-event bootstrap path.
            if self.radar_core_event_sink is None:
                t_group = time.perf_counter()
                grouped_events: dict[int, list[tuple[float, str, float | None]]] = defaultdict(list)
                for iid, icao_hex, signal_dbfs, arrival_us in prepared:
                    if self._diagnostics_enabled:
                        self._flash_seq += 1
                        self._flash_events.append((self._flash_seq, iid, icao_hex, int(arrival_us)))
                    grouped_events[iid].append((arrival_us, icao_hex, signal_dbfs))
                group_s = time.perf_counter() - t_group

                t_builder = time.perf_counter()
                t_builder_cpu = time.thread_time()
                native_available = _decode_cffi is not None and hasattr(_decode_cffi, "RadarBurstProcessor")
                for iid, iid_events in grouped_events.items():
                    model = self._models.get(iid)
                    # active_iid_count reflects IIDs with a working period (for metrics).
                    # Burst accumulation proceeds even during bootstrap (no model/period yet).
                    if model is not None and model.period_s is not None:
                        active_iid_count += 1
                    self._ensure_live_builder_state(iid)
                    iid_events.sort(key=lambda event: event[0])
                    if native_available:
                        processor = self._native_burst_processors.get(iid)
                        if processor is None:
                            processor = _decode_cffi.RadarBurstProcessor()
                            self._native_burst_processors[iid] = processor
                        diagnostic_bursts = self._collect_native_burst_diagnostics(iid, iid_events)
                        t_native_burst = time.perf_counter()
                        fired_bursts = processor.process_batch(iid_events, BURST_GAP_US)
                        fired_bursts = self._enrich_native_fired_bursts_with_diagnostics(
                            fired_bursts,
                            diagnostic_bursts,
                        )
                        native_burst_s += time.perf_counter() - t_native_burst
                        fired_burst_count += len(fired_bursts)
                        t_process_burst = time.perf_counter()
                        iid_fired_phase_metrics = self._process_fired_bursts(iid, fired_bursts)
                        process_burst_s += time.perf_counter() - t_process_burst
                        _add_fired_burst_phase_metrics(fired_phase_metrics, iid_fired_phase_metrics)
                    else:
                        t_process_burst = time.perf_counter()
                        for arrival_us, icao_hex, signal_dbfs in iid_events:
                            self._on_df11_frame_builder(iid, icao_hex, arrival_us, signal_dbfs)
                        process_burst_s += time.perf_counter() - t_process_burst
                    processed_count += len(iid_events)
                builder_s = time.perf_counter() - t_builder
                builder_cpu_s = time.thread_time() - t_builder_cpu

            # Stage 3 live detections are now recorded at burst-fire time inside
            # _process_fired_bursts() (native path) and _on_df11_frame_builder()
            # (Python fallback).  Each fired burst produces exactly one
            # Stage3LiveDetection with arrival_us = burst_centroid_us so that
            # bearing observations are built from burst-centre timestamps rather
            # than individual message arrivals.
        except Exception:
            pass
        finally:
            if processed_count <= 0:
                processed_count = max(1, len(events))
            total_s = time.perf_counter() - t0
            total_cpu_s = time.thread_time() - t_cpu0
            per_total_s = total_s / processed_count
            per_builder_s = builder_s / processed_count if builder_s > 0 else 0.0
            for _ in range(processed_count):
                record_df11_event_timing(per_total_s, per_builder_s)
            sample = {
                "ts_s": time.time(),
                "input_count": len(events),
                "processed_count": processed_count,
                "active_iid_count": active_iid_count,
                "fired_burst_count": fired_burst_count,
                "prepare_ms": round(prepare_s * 1000, 2),
                "append_ms": round(append_s * 1000, 2),
                "group_ms": round(group_s * 1000, 2),
                "builder_wall_ms": round(builder_s * 1000, 2),
                "builder_cpu_ms": round(builder_cpu_s * 1000, 2),
                "builder_offcpu_ms": round(max(0.0, builder_s - builder_cpu_s) * 1000, 2),
                "native_burst_ms": round(native_burst_s * 1000, 2),
                "process_burst_ms": round(process_burst_s * 1000, 2),
                "total_wall_ms": round(total_s * 1000, 2),
                "total_cpu_ms": round(total_cpu_s * 1000, 2),
                "total_offcpu_ms": round(max(0.0, total_s - total_cpu_s) * 1000, 2),
            }
            for key in _FIRED_BURST_PHASE_KEYS:
                value = fired_phase_metrics.get(key, 0.0)
                sample[key] = round(value, 2) if key.endswith("_ms") else value
            record_df11_batch_phase_timing(sample)

    # ------------------------------------------------------------------
    # Live SweepFrame builder — called for every DF11 as it arrives.
    # ------------------------------------------------------------------

    def _finalize_live_frame(self, iid: int, period_s: float) -> dict:
        metrics = _new_fired_burst_phase_metrics()
        current_frame = self._live_frames.get(iid)
        if current_frame is None:
            return metrics

        n_obs = len(current_frame.observations)
        n_aircraft = n_obs + 1
        if n_aircraft >= 3:
            metrics["frame_finalized_count"] += 1
            quality = "good" if n_aircraft >= 4 else "marginal"
            from .models import SweepFrame
            next_index = self._live_frame_counters.get(iid, 0)
            self._live_frame_counters[iid] = next_index + 1
            frame = SweepFrame(
                frame_index=next_index,
                sweep_start_us=current_frame.ref_arrival_us,
                ref_icao=current_frame.ref_icao,
                ref_lat=current_frame.ref_lat,
                ref_lon=current_frame.ref_lon,
                ref_arrival_us=current_frame.ref_arrival_us,
                observations=list(current_frame.observations),
                quality=quality,
                period_s=period_s,
            )
            self._live_completed_frames[iid].append(frame)
            self._python_frames_finalized_total += 1
            self._python_frames_finalized_by_iid[iid] = (
                self._python_frames_finalized_by_iid.get(iid, 0) + 1
            )
            if quality in ("good", "marginal") and not self._radar_core_frames_enabled:
                metrics["fm_callback_count"] += 1
                t_fm_callback = time.perf_counter()
                try:
                    # Non-blocking hand-off to the FM worker — latest frame wins.
                    with self._fm_mailbox_lock:
                        self._fm_mailbox[iid] = (frame, period_s)
                    self._fm_mailbox_event.set()
                finally:
                    metrics["fm_callback_ms"] += (time.perf_counter() - t_fm_callback) * 1000

        # Update live sync state for Stage 3 when a usable frame is completed.
        # Bootstrap only: seed the first sync state from the reference aircraft bearing so
        # the multi-aircraft estimator has an initial model to compute residuals against.
        # Once bootstrapped, sync is driven entirely by _record_aligned_burst_sync_obs →
        # _update_simple_live_sync_state, which fires on every aligned burst arrival.
        if n_aircraft >= 3:
            self._seed_live_sync_from_frame(
                iid, frame, period_s, ref_pos_age_s=current_frame.ref_pos_age_s
            )

        self._live_frames[iid] = None
        return metrics

    def claim_pending_fm_frames(self) -> list[tuple]:
        """Atomically drain the per-IID FM mailbox.

        Returns a list of (iid, frame, period_s) for each IID with a pending
        frame at call time.  "Latest wins": each IID appears at most once, with
        its most recent frame.  Clears the wake event.
        """
        with self._fm_mailbox_lock:
            if not self._fm_mailbox:
                self._fm_mailbox_event.clear()
                return []
            items = [(iid, frame, period_s) for iid, (frame, period_s) in self._fm_mailbox.items()]
            self._fm_mailbox.clear()
            self._fm_mailbox_event.clear()
        return items

    def wait_for_pending_fm_frames(self, timeout: float | None = None) -> bool:
        """Block until the mailbox has pending frames, or timeout."""
        return self._fm_mailbox_event.wait(timeout=timeout)

    def enable_radar_core_frames(self, enabled: bool = True) -> None:
        """Switch the FM frame source between Python (False) and radar-core (True).

        When enabled, _finalize_live_frame() skips the FM mailbox injection so
        only FRAME_READY messages from radar-core reach the FM worker.
        Call once at startup after the RadarCoreClient is connected.
        """
        self._radar_core_frames_enabled = enabled

    def inject_frame_from_go(self, frame_dict: dict) -> None:
        """Convert a FRAME_READY dict from radar-core into a SweepFrame and
        inject it into the FM worker mailbox.  Called from the RadarCoreClient
        receiver thread when RADAR_CORE_FRAMES_ENABLED is True.
        """
        from .models import SweepFrame, SweepFrameObservation
        try:
            iid = int(frame_dict["i"])
            period_s = float(frame_dict["p"])
            ref_icao = f"{int(frame_dict['rc']):06X}"
            ref_arrival_us = float(frame_dict["ra"])
            quality = str(frame_dict.get("q", "marginal"))

            obs_list = []
            for obs in (frame_dict.get("obs") or []):
                obs_list.append(SweepFrameObservation(
                    icao=f"{int(obs['c']):06X}",
                    lat=float(obs["la"]),
                    lon=float(obs["lo"]),
                    arrival_us=float(obs["a"]),
                    n_replies=int(obs.get("n", 1)),
                    position_age_seconds=float(obs.get("pa", 0.0)),
                    interpolated=bool(obs.get("ip", False)),
                    position_source_timestamp=(
                        float(obs["pts"]) if obs.get("pts") is not None else None
                    ),
                ))

            frame = SweepFrame(
                frame_index=int(frame_dict.get("fi", 0)),
                sweep_start_us=ref_arrival_us,
                ref_icao=ref_icao,
                ref_lat=float(frame_dict["rla"]),
                ref_lon=float(frame_dict["rlo"]),
                ref_arrival_us=ref_arrival_us,
                observations=obs_list,
                quality=quality,
                period_s=period_s,
                ref_interpolated=bool(frame_dict.get("rip", False)),
                ref_position_age_seconds=float(frame_dict.get("rpa") or 0.0),
                ref_position_source_timestamp=(
                    float(frame_dict["rpts"]) if frame_dict.get("rpts") is not None else None
                ),
            )

            with self._fm_mailbox_lock:
                self._fm_mailbox[iid] = (frame, period_s)
            self._fm_mailbox_event.set()
            # Store in the completed-frames buffer so _fm_loop() can count Go
            # frames and trigger run_full_pipeline() without the Python builder.
            buf = self._live_completed_frames.setdefault(
                iid, deque(maxlen=self._LIVE_FRAMES_MAX)
            )
            buf.append(frame)
            self._radar_core_frames_injected += 1
            self._radar_core_frames_injected_by_iid[iid] = (
                self._radar_core_frames_injected_by_iid.get(iid, 0) + 1
            )

        except Exception:
            self._radar_core_frame_inject_errors += 1
            log.debug("RadarState: malformed radar-core FRAME_READY ignored", exc_info=True)

    def update_forward_model_from_go(self, state_dict: dict) -> None:
        """Project radar-core FM_STATE into Python's compatibility model fields.

        Go is authoritative for operational FM when this callback is wired.
        Python keeps the existing RadarIID.fm_* fields populated so APIs and
        coincident-illumination seeding do not need a parallel lookup path.
        """
        try:
            iid = int(state_dict["i"])
            centroid_available = bool(state_dict.get("ca"))
            lat = state_dict.get("la")
            lon = state_dict.get("lo")
            cep_m = state_dict.get("cep")
            updated_ts = float(state_dict.get("ts") or time.time())

            pipeline = {
                "frames_reaching_solver": int(state_dict.get("fr", 0)),
                "solver_success": int(state_dict.get("sc", 0)),
                "candidate_positions": int(state_dict.get("cp", 0)),
                "solver_no_candidate": int(state_dict.get("nc", 0)),
                "accumulation_rejected": int(state_dict.get("ar", 0)),
                "accumulation_rejection_reasons": dict(state_dict.get("rr") or {}),
                "accumulation_accepted": int(state_dict.get("aa", 0)),
                "accumulation_acceptance_tiers": dict(state_dict.get("at") or {}),
                "accumulation_written": int(state_dict.get("aw", 0)),
                "storage_errors": 0,
                "last_rejection_reason": state_dict.get("lr") or None,
                "last_admission_tier": state_dict.get("lt") or None,
                "accumulated_frame_positions": int(state_dict.get("af", 0)),
                "centroid_available": centroid_available,
                "centroid_rejection_counts": dict(state_dict.get("cr") or {}),
                "centroid_inliers": int(state_dict.get("ci", 0)),
                "centroid_stage0_survivors": int(state_dict.get("cs", 0)),
                "source": "go_radar_core",
            }

            with self._lock:
                if iid not in self._models:
                    self._models[iid] = RadarIID(iid=iid)
                model = self._models[iid]
                config_epoch = int(state_dict.get("ce") or 0)
                solve_epoch = int(state_dict.get("se") or 0)
                raw_last_valid_ts = state_dict.get("va")
                last_valid_ts = (
                    float(raw_last_valid_ts)
                    if _is_finite_number(raw_last_valid_ts)
                    else None
                )
                reported_valid = bool(state_dict.get("v"))
                quality = str(state_dict.get("q") or "unavailable")
                retired_epochs = set(self._retired_go_fm_epochs_by_iid.get(iid, set()))
                if model.fm_retired_config_epoch is not None:
                    retired_epochs.add(int(model.fm_retired_config_epoch))
                epoch_current = config_epoch > 0 and config_epoch not in retired_epochs
                authority_valid = bool(
                    centroid_available
                    and reported_valid
                    and lat is not None
                    and lon is not None
                    and last_valid_ts is not None
                    and solve_epoch > 0
                    and epoch_current
                )
                if authority_valid:
                    model.fm_lat = float(lat)
                    model.fm_lon = float(lon)
                    model.fm_cep_m = float(cep_m) if cep_m is not None else None
                    model.fm_source = "go_frame_accumulation"
                    model.fm_n_observations = int(state_dict.get("ci", 0))
                    model.fm_window_s = float(state_dict.get("iw") or 0.0)
                    model.fm_updated_ts = last_valid_ts
                    model.fm_valid = True
                    model.fm_quality = quality
                    model.fm_config_epoch = config_epoch
                    model.fm_solve_epoch = solve_epoch
                    model.position_config_epoch = config_epoch
                    model.fm_provenance = {
                        "engine": "go_radar_core",
                        "solver_source": model.fm_source,
                        "n_observations": model.fm_n_observations,
                        "input_window_s": model.fm_window_s,
                    }
                    model.last_updated = updated_ts
                    entry = {
                        "ts": last_valid_ts,
                        "lat": model.fm_lat,
                        "lon": model.fm_lon,
                        "cep_m": model.fm_cep_m,
                        "n_observations": model.fm_n_observations,
                        "source": model.fm_source,
                        "authoritative_engine": "go_radar_core",
                    }
                    model.fm_convergence_history.append(entry)
                    if len(model.fm_convergence_history) > 50:
                        model.fm_convergence_history = model.fm_convergence_history[-50:]
                else:
                    # FM_STATE is a current-state projection, not an append-only
                    # success event. Once Go reports that no centroid is
                    # available, retaining the previous coordinates would keep
                    # a stale Go solve eligible for operational authority.
                    model.fm_lat = None
                    model.fm_lon = None
                    model.fm_cep_m = None
                    model.fm_source = None
                    model.fm_n_observations = 0
                    model.fm_valid = False
                    model.fm_quality = quality
                    model.fm_updated_ts = last_valid_ts
                    if config_epoch > 0 and epoch_current:
                        model.fm_config_epoch = config_epoch
                        model.fm_solve_epoch = solve_epoch
                        model.position_config_epoch = config_epoch
                    model.fm_provenance = {
                        "engine": "go_radar_core",
                        "reported_valid": reported_valid,
                        "epoch_current": epoch_current,
                    }
                model.fm_last_run = {
                    "ts": updated_ts,
                    "success": bool(state_dict.get("fs")),
                    "stage": state_dict.get("lss") or "go_frame_solve",
                    "reason": state_dict.get("frr") or state_dict.get("lsr"),
                    "source": "go_radar_core",
                    "authoritative_engine": "go_radar_core",
                    "lat": model.fm_lat,
                    "lon": model.fm_lon,
                    "cep_m": model.fm_cep_m,
                    "detail": {
                        "last_frame_index": state_dict.get("fi"),
                        "last_candidate_position": bool(state_dict.get("fh")),
                        "last_ambiguity_same_lobe_bypass": bool(state_dict.get("lsl")),
                        "last_cluster_member_count": state_dict.get("lcm"),
                        "last_second_cluster_member_count": state_dict.get("lsm"),
                        "last_support_dominance_ratio": state_dict.get("lsd"),
                        "last_pairwise_rms_deg": state_dict.get("lpr"),
                    },
                }
                self._go_fm_states[iid] = dict(state_dict)
                self._go_fm_pipeline_stats[iid] = pipeline
        except Exception:
            log.debug("RadarState: malformed radar-core FM_STATE ignored", exc_info=True)

    def get_go_fm_pipeline_stats(self, iid: int) -> dict | None:
        with self._lock:
            stats = self._go_fm_pipeline_stats.get(iid)
            return dict(stats) if stats is not None else None

    @staticmethod
    def _normalise_go_frame_position(entry: dict) -> dict | None:
        return _normalise_go_frame_position_helper(entry)

    @staticmethod
    def _go_frame_position_signature(entry: dict) -> tuple:
        return _go_frame_position_signature_helper(entry)

    def _set_go_frame_positions_locked(self, iid: int, entries: list[dict]) -> bool:
        return _set_go_frame_positions_locked_helper(self, iid, entries)

    def update_go_frame_position_result(self, result_dict: dict) -> None:
        try:
            iid = int(result_dict["i"])
        except Exception:
            log.debug("RadarState: malformed radar-core FM_FRAME_RESULT ignored", exc_info=True)
            return

        if not bool(result_dict.get("aa")):
            return

        entry = self._normalise_go_frame_position({
            "frame_index": result_dict.get("fi"),
            "sweep_start_us": result_dict.get("su"),
            "lat": result_dict.get("la"),
            "lon": result_dict.get("lo"),
            "cep_km": (
                (float(result_dict["cep"]) / 1000.0)
                if result_dict.get("cep") is not None else None
            ),
            "n_contributing_arcs": result_dict.get("na"),
            "azimuth_spread_deg": result_dict.get("az"),
            "weight": result_dict.get("w"),
        })
        if entry is None:
            return

        with self._lock:
            buf = self._go_frame_positions.setdefault(
                iid,
                deque(maxlen=self._GO_FRAME_POSITIONS_MAX),
            )
            for idx, existing in enumerate(buf):
                if existing.get("frame_index") != entry["frame_index"]:
                    continue
                if self._go_frame_position_signature(existing) == self._go_frame_position_signature(entry):
                    return
                buf[idx] = entry
                self._go_frame_positions_revision[iid] = self._go_frame_positions_revision.get(iid, 0) + 1
                return
            buf.append(entry)
            self._go_frame_positions_revision[iid] = self._go_frame_positions_revision.get(iid, 0) + 1

    def update_go_snapshot(self, snapshot: dict) -> None:
        iids_payload = snapshot.get("iids")
        if not isinstance(iids_payload, dict):
            iids_payload = {}

        with self._lock:
            self._go_snapshot_payload = dict(snapshot)
            seen_go_sync_iids: set[int] = set()
            for iid_key, iid_payload in iids_payload.items():
                if not isinstance(iid_payload, dict):
                    continue
                try:
                    iid = int(iid_payload.get("iid", iid_key))
                except Exception:
                    continue
                ref_icao = iid_payload.get("reference_icao")
                has_ref = bool(iid_payload.get("has_reference_icao")) and ref_icao is not None
                if has_ref:
                    ref_text = f"{int(ref_icao):06X}" if not isinstance(ref_icao, str) else ref_icao.upper()
                    self._go_reference_aircraft_by_iid[iid] = {
                        "status": "SELECTED",
                        "ref_icao": ref_text,
                        "ref_score": None,
                        "ref_since_sweep": None,
                        "hysteresis_margin": None,
                        "challengers": [],
                        "source": "go_snapshot",
                    }
                elif iid in self._go_reference_aircraft_by_iid:
                    self._go_reference_aircraft_by_iid.pop(iid, None)
                    ref_text = None
                else:
                    ref_text = None

                go_sync = self._normalise_go_sync_state(iid_payload)
                if go_sync is not None:
                    self._go_sync_states_by_iid[iid] = go_sync
                    self._record_compact_sync_transition_locked(
                        iid,
                        ref_icao=ref_text,
                        sync_present=True,
                        phase_epoch_us=go_sync.get("phase_epoch_us"),
                        holdover=go_sync.get("holdover"),
                        event_ts=go_sync.get("last_updated"),
                        source="go_frame_sync",
                    )
                    self._ingest_go_frame_sync_diagnostic_locked(iid, go_sync)
                    seen_go_sync_iids.add(iid)
                elif iid in self._go_sync_states_by_iid:
                    self._go_sync_states_by_iid.pop(iid, None)
                    self._record_compact_sync_transition_locked(
                        iid,
                        ref_icao=ref_text,
                        sync_present=False,
                        event_ts=time.time(),
                        source="go_frame_sync",
                    )

                admission = self._normalise_go_multi_sync_admission(iid_payload.get("multi_sync_admission"))
                if admission is not None:
                    self._go_multi_sync_admission_by_iid[iid] = admission
                elif iid in self._go_multi_sync_admission_by_iid:
                    self._go_multi_sync_admission_by_iid.pop(iid, None)

                if "frame_positions" in iid_payload:
                    entries = []
                    for raw_entry in iid_payload.get("frame_positions") or []:
                        if not isinstance(raw_entry, dict):
                            continue
                        entry = self._normalise_go_frame_position(raw_entry)
                        if entry is not None:
                            entries.append(entry)
                    self._set_go_frame_positions_locked(iid, entries)
                elif (
                    iid in self._go_frame_positions
                    and (
                        "frame_position_pipeline" in iid_payload
                        or "forward_model" in iid_payload
                    )
                ):
                    self._set_go_frame_positions_locked(iid, [])
            track_entries = []
            for raw_entry in snapshot.get("track_observations") or []:
                entry = self._normalise_go_track_observation(raw_entry)
                if entry is not None:
                    track_entries.append(entry)
            if "track_observations" in snapshot:
                self._go_track_observations = deque(
                    track_entries[-self._GO_TRACK_OBSERVATIONS_MAX:],
                    maxlen=self._GO_TRACK_OBSERVATIONS_MAX,
                )
            evidence_entries = []
            for raw_entry in snapshot.get("evidence_events") or []:
                entry = self._normalise_go_evidence_event(raw_entry)
                if entry is not None:
                    evidence_entries.append(entry)
            if "evidence_events" in snapshot:
                self._go_evidence_events = deque(
                    evidence_entries[-self._GO_EVIDENCE_EVENTS_MAX:],
                    maxlen=self._GO_EVIDENCE_EVENTS_MAX,
                )
            sweep_frames_payload = snapshot.get("sweep_frames")
            if sweep_frames_payload is None and isinstance(snapshot.get("radar_snapshot"), dict):
                sweep_frames_payload = snapshot["radar_snapshot"].get("sweep_frames")
            if sweep_frames_payload is not None:
                frames_by_iid: dict[int, list] = defaultdict(list)
                for raw_entry in sweep_frames_payload or []:
                    frame = self._normalise_go_sweep_frame(raw_entry)
                    if frame is not None:
                        frames_by_iid[frame.iid].append(frame.frame)
                seen_iids = set(self._go_sweep_frames_by_iid.keys()) | set(frames_by_iid.keys())
                for iid in seen_iids:
                    next_frames = frames_by_iid.get(iid, [])
                    next_sig = self._go_sweep_frame_signature(next_frames)
                    existing = list(self._go_sweep_frames_by_iid.get(iid, ()))
                    existing_sig = self._go_sweep_frame_signature(existing)
                    if existing_sig == next_sig:
                        continue
                    self._go_sweep_frames_by_iid[iid] = deque(
                        next_frames[-self._GO_SWEEP_FRAMES_MAX:],
                        maxlen=self._GO_SWEEP_FRAMES_MAX,
                    )
                    self._go_sweep_frames_revision[iid] = self._go_sweep_frames_revision.get(iid, 0) + 1
            stale_go_sync_iids = set(self._go_sync_states_by_iid.keys()) - seen_go_sync_iids
            for iid in stale_go_sync_iids:
                self._go_sync_states_by_iid.pop(iid, None)

    @staticmethod
    def _normalise_go_sync_state(entry: dict) -> dict | None:
        if not isinstance(entry, dict) or not bool(entry.get("sync_state_present")):
            return None
        try:
            payload = {
                "period_s": (
                    float(entry["sync_period_s"])
                    if entry.get("sync_period_s") is not None else None
                ),
                "phase_epoch_us": (
                    float(entry["sync_phase_epoch_us"])
                    if entry.get("sync_phase_epoch_us") is not None else None
                ),
                "phase_offset_deg": (
                    float(entry["sync_phase_offset_deg"])
                    if entry.get("sync_phase_offset_deg") is not None else None
                ),
                "sync_quality": float(entry.get("sync_quality") or 0.0),
                "usable": bool(entry.get("sync_state_usable", False)),
                "sync_jitter_deg": (
                    float(entry["sync_jitter_deg"])
                    if entry.get("sync_jitter_deg") is not None else None
                ),
                "residual_ema_deg": (
                    float(entry["sync_residual_ema_deg"])
                    if entry.get("sync_residual_ema_deg") is not None else None
                ),
                "last_residual_deg": (
                    float(entry["sync_last_residual_deg"])
                    if entry.get("sync_last_residual_deg") is not None else None
                ),
                "n_sync_frames": int(entry.get("sync_n_frames") or 0),
                "n_rejected_frames": int(entry.get("sync_n_rejected_frames") or 0),
                "holdover": bool(entry.get("sync_holdover", False)),
                "last_updated": (
                    float(entry["sync_last_updated"])
                    if entry.get("sync_last_updated") is not None else None
                ),
                "period_source": str(entry.get("period_source") or ""),
                "base_period_s": (
                    float(entry["base_period_s"])
                    if entry.get("base_period_s") is not None else None
                ),
                "period_delta_s": (
                    float(entry["period_delta_s"])
                    if entry.get("period_delta_s") is not None else None
                ),
                "effective_period_s": (
                    float(entry["effective_period_s"])
                    if entry.get("effective_period_s") is not None else None
                ),
                "refined_state": str(entry.get("refined_state") or ""),
                "refined_state_reason": str(entry.get("refined_state_reason") or ""),
                "candidate_delta_s": (
                    float(entry["candidate_delta_s"])
                    if entry.get("candidate_delta_s") is not None else None
                ),
                "candidate_effective_period_s": (
                    float(entry["candidate_effective_period_s"])
                    if entry.get("candidate_effective_period_s") is not None else None
                ),
                "locked_delta_s": (
                    float(entry["locked_delta_s"])
                    if entry.get("locked_delta_s") is not None else None
                ),
                "locked_effective_period_s": (
                    float(entry["locked_effective_period_s"])
                    if entry.get("locked_effective_period_s") is not None else None
                ),
                "drift_delta_s": (
                    float(entry["drift_delta_s"])
                    if entry.get("drift_delta_s") is not None else None
                ),
                "operational_effective_period_s": (
                    float(entry["operational_effective_period_s"])
                    if entry.get("operational_effective_period_s") is not None else None
                ),
                "operational_period_source": str(entry.get("operational_period_source") or ""),
                "candidate_delta_drives_operational_period": bool(
                    entry.get("candidate_delta_drives_operational_period", False)
                ),
                "refined_lock_epoch_us": (
                    float(entry["refined_lock_epoch_us"])
                    if entry.get("refined_lock_epoch_us") is not None else None
                ),
                "refined_lock_age_s": (
                    float(entry["refined_lock_age_s"])
                    if entry.get("refined_lock_age_s") is not None else None
                ),
                "refined_lock_acquired": bool(entry.get("refined_lock_acquired", False)),
                "refined_lock_lost": bool(entry.get("refined_lock_lost", False)),
                "refined_lock_reason": str(entry.get("refined_lock_reason") or ""),
                "refined_lock_lost_reason": str(entry.get("refined_lock_lost_reason") or ""),
                "refined_lock_df11_score_delta": (
                    float(entry["refined_lock_df11_score_delta"])
                    if entry.get("refined_lock_df11_score_delta") is not None else None
                ),
                "refined_lock_df11_sample_count": int(entry.get("refined_lock_df11_sample_count") or 0),
                "refined_lock_candidate_delta_s": (
                    float(entry["refined_lock_candidate_delta_s"])
                    if entry.get("refined_lock_candidate_delta_s") is not None else None
                ),
                "refined_lock_locked_delta_s": (
                    float(entry["refined_lock_locked_delta_s"])
                    if entry.get("refined_lock_locked_delta_s") is not None else None
                ),
                "refined_lock_candidate_locked_delta_diff_s": (
                    float(entry["refined_lock_candidate_locked_delta_diff_s"])
                    if entry.get("refined_lock_candidate_locked_delta_diff_s") is not None else None
                ),
                "refined_lock_demote_to_base": bool(entry.get("refined_lock_demote_to_base", False)),
                "refined_degraded_reason": str(entry.get("refined_degraded_reason") or ""),
                "candidate_internal_gate_pass": (
                    bool(entry.get("candidate_internal_gate_pass"))
                    if entry.get("candidate_internal_gate_pass") is not None else None
                ),
                "candidate_internal_gate_first_failed": (
                    str(entry.get("candidate_internal_gate_first_failed") or "")
                    if entry.get("candidate_internal_gate_first_failed") is not None else None
                ),
                "candidate_lock_eligible": (
                    bool(entry.get("candidate_lock_eligible"))
                    if entry.get("candidate_lock_eligible") is not None else None
                ),
                "candidate_observing_reason": (
                    str(entry.get("candidate_observing_reason") or "")
                    if entry.get("candidate_observing_reason") is not None else None
                ),
                "candidate_verify_entry_reason": (
                    str(entry.get("candidate_verify_entry_reason") or "")
                    if entry.get("candidate_verify_entry_reason") is not None else None
                ),
                "candidate_observing_age_s": (
                    float(entry["candidate_observing_age_s"])
                    if entry.get("candidate_observing_age_s") is not None else None
                ),
                "candidate_verify_age_s": (
                    float(entry["candidate_verify_age_s"])
                    if entry.get("candidate_verify_age_s") is not None else None
                ),
                "candidate_reset_rebase_invalidated": (
                    bool(entry.get("candidate_reset_rebase_invalidated"))
                    if entry.get("candidate_reset_rebase_invalidated") is not None else None
                ),
                "candidate_strict_gate_pass": (
                    bool(entry.get("candidate_strict_gate_pass"))
                    if entry.get("candidate_strict_gate_pass") is not None else None
                ),
                "candidate_refinement_gate_pass": (
                    bool(entry.get("candidate_refinement_gate_pass"))
                    if entry.get("candidate_refinement_gate_pass") is not None else None
                ),
                "candidate_df11_gate_pass": (
                    bool(entry.get("candidate_df11_gate_pass"))
                    if entry.get("candidate_df11_gate_pass") is not None else None
                ),
                "period_refinement_status": str(
                    entry.get("refinement_status_display")
                    or entry.get("period_refinement_status")
                    or ""
                ),
                "refinement_status_raw": str(entry.get("refinement_status_raw") or ""),
                "refinement_status_display": str(entry.get("refinement_status_display") or ""),
                "refinement_fit_status": str(entry.get("refinement_fit_status") or ""),
                "refinement_lock_eligible": (
                    bool(entry.get("refinement_lock_eligible"))
                    if entry.get("refinement_lock_eligible") is not None else None
                ),
                "refinement_lock_block_reason": (
                    str(entry.get("refinement_lock_block_reason") or "")
                    if entry.get("refinement_lock_block_reason") is not None else None
                ),
                "refinement_gate_pass": (
                    bool(entry.get("refinement_gate_pass"))
                    if entry.get("refinement_gate_pass") is not None else None
                ),
                "refinement_gate_first_failed": (
                    str(entry.get("refinement_gate_first_failed") or "")
                    if entry.get("refinement_gate_first_failed") is not None else None
                ),
                "refinement_reset_rebase_active": (
                    bool(entry.get("refinement_reset_rebase_active"))
                    if entry.get("refinement_reset_rebase_active") is not None else None
                ),
                "refinement_out_of_bounds_active": (
                    bool(entry.get("refinement_out_of_bounds_active"))
                    if entry.get("refinement_out_of_bounds_active") is not None else None
                ),
                "refinement_slope_gate_pass": (
                    bool(entry.get("refinement_slope_gate_pass"))
                    if entry.get("refinement_slope_gate_pass") is not None else None
                ),
                "refinement_candidate_stability_pass": (
                    bool(entry.get("refinement_candidate_stability_pass"))
                    if entry.get("refinement_candidate_stability_pass") is not None else None
                ),
                "period_agrees_with_df": bool(entry.get("period_agrees_with_df", False)),
                "period_reject_reason": str(entry.get("period_reject_reason") or ""),
                "fit_observation_count": int(entry.get("fit_observation_count") or 0),
                "fit_span_s": (float(entry["fit_span_s"]) if entry.get("fit_span_s") is not None else None),
                "fit_icao_count": int(entry.get("fit_icao_count") or 0),
                "fit_observations_per_icao_min": int(entry.get("fit_observations_per_icao_min") or 0),
                "fit_observations_per_icao_median": (
                    float(entry["fit_observations_per_icao_median"])
                    if entry.get("fit_observations_per_icao_median") is not None else None
                ),
                "fit_observations_per_icao_max": int(entry.get("fit_observations_per_icao_max") or 0),
                "fit_retention_window_s": (
                    float(entry["fit_retention_window_s"]) if entry.get("fit_retention_window_s") is not None else None
                ),
                "fit_global_cap_hit": bool(entry.get("fit_global_cap_hit", False)),
                "fit_last_eviction_reason": str(entry.get("fit_last_eviction_reason") or ""),
                "fit_inlier_ratio": (
                    float(entry["fit_inlier_ratio"])
                    if entry.get("fit_inlier_ratio") is not None else None
                ),
                "suspicious_icao_count": int(entry.get("suspicious_icao_count") or 0),
                "suspicious_icao_last_reason": str(entry.get("suspicious_icao_last_reason") or ""),
                "residual_slope_deg_per_s": (
                    float(entry["residual_slope_deg_per_s"])
                    if entry.get("residual_slope_deg_per_s") is not None else None
                ),
                "slope_ema_deg_per_s": (
                    float(entry["slope_ema_deg_per_s"])
                    if entry.get("slope_ema_deg_per_s") is not None else None
                ),
                "slope_std_deg_per_s": (
                    float(entry["slope_std_deg_per_s"])
                    if entry.get("slope_std_deg_per_s") is not None else None
                ),
                "proposed_delta_s": (
                    float(entry["proposed_delta_s"]) if entry.get("proposed_delta_s") is not None else None
                ),
                "applied_delta_s": (
                    float(entry["applied_delta_s"]) if entry.get("applied_delta_s") is not None else None
                ),
                "last_slew_limited": bool(entry.get("last_slew_limited", False)),
                "last_hard_bound": bool(entry.get("last_hard_bound", False)),
                "hard_bound_reason": str(entry.get("hard_bound_reason") or ""),
                "hard_bound_limit_s": (
                    float(entry["hard_bound_limit_s"]) if entry.get("hard_bound_limit_s") is not None else None
                ),
                "hard_bound_limit_ppm": (
                    float(entry["hard_bound_limit_ppm"]) if entry.get("hard_bound_limit_ppm") is not None else None
                ),
                "requested_delta_s": (
                    float(entry["requested_delta_s"]) if entry.get("requested_delta_s") is not None else None
                ),
                "requested_delta_ppm": (
                    float(entry["requested_delta_ppm"]) if entry.get("requested_delta_ppm") is not None else None
                ),
                "current_delta_s": (
                    float(entry["current_delta_s"]) if entry.get("current_delta_s") is not None else None
                ),
                "current_delta_ppm": (
                    float(entry["current_delta_ppm"]) if entry.get("current_delta_ppm") is not None else None
                ),
                "delta_to_base_s": (
                    float(entry["delta_to_base_s"]) if entry.get("delta_to_base_s") is not None else None
                ),
                "delta_to_base_ppm": (
                    float(entry["delta_to_base_ppm"]) if entry.get("delta_to_base_ppm") is not None else None
                ),
                "df_base_period_s": (
                    float(entry["df_base_period_s"]) if entry.get("df_base_period_s") is not None else None
                ),
                "period_disagreement_s": (
                    float(entry["period_disagreement_s"]) if entry.get("period_disagreement_s") is not None else None
                ),
                "period_disagreement_ppm": (
                    float(entry["period_disagreement_ppm"]) if entry.get("period_disagreement_ppm") is not None else None
                ),
                "fit_epoch_id": int(entry.get("fit_epoch_id") or 0),
                "fit_epoch_started_ts": (
                    float(entry["fit_epoch_started_ts"]) if entry.get("fit_epoch_started_ts") is not None else None
                ),
                "fit_epoch_reset_reason": str(entry.get("fit_epoch_reset_reason") or ""),
                "fit_epoch_observation_count": int(entry.get("fit_epoch_observation_count") or 0),
                "fit_epoch_span_s": (
                    float(entry["fit_epoch_span_s"]) if entry.get("fit_epoch_span_s") is not None else None
                ),
                "fit_dropped_on_epoch_reset": int(entry.get("fit_dropped_on_epoch_reset") or 0),
                "fit_segment_count": int(entry.get("fit_segment_count") or 0),
                "slope_sign_convention": str(entry.get("slope_sign_convention") or ""),
                "holdover_reason": str(entry.get("holdover_reason") or ""),
                "go_holdover_active": bool(entry.get("go_holdover_active", entry.get("sync_holdover", False))),
                "go_holdover_reason": str(entry.get("go_holdover_reason") or entry.get("holdover_reason") or ""),
                "go_holdover_entered_ts": (
                    float(entry["go_holdover_entered_ts"]) if entry.get("go_holdover_entered_ts") is not None else None
                ),
                "go_holdover_age_s": (
                    float(entry["go_holdover_age_s"]) if entry.get("go_holdover_age_s") is not None else None
                ),
                "holdover_quality_gate_failed": int(entry.get("holdover_quality_gate_failed") or 0),
                "holdover_missing_df_base_period": int(entry.get("holdover_missing_df_base_period") or 0),
                "holdover_hard_residual_reject": int(entry.get("holdover_hard_residual_reject") or 0),
                "holdover_no_reference": int(entry.get("holdover_no_reference") or 0),
                "holdover_stale_reference_position": int(entry.get("holdover_stale_reference_position") or 0),
                "holdover_period_disagreement": int(entry.get("holdover_period_disagreement") or 0),
                "holdover_insufficient_aircraft": int(entry.get("holdover_insufficient_aircraft") or 0),
                "holdover_no_dominant_family": int(entry.get("holdover_no_dominant_family") or 0),
                "holdover_sync_state_missing": int(entry.get("holdover_sync_state_missing") or 0),
                "update_epoch_attempts": int(entry.get("update_epoch_attempts") or 0),
                "update_epoch_accepts": int(entry.get("update_epoch_accepts") or 0),
                "update_epoch_rejects": int(entry.get("update_epoch_rejects") or 0),
                "last_update_epoch_reject_reason": str(entry.get("last_update_epoch_reject_reason") or ""),
                "last_update_epoch_n_aircraft": int(entry.get("last_update_epoch_n_aircraft") or 0),
                "last_update_epoch_ref_pos_age_s": (
                    float(entry["last_update_epoch_ref_pos_age_s"]) if entry.get("last_update_epoch_ref_pos_age_s") is not None else None
                ),
                "last_update_epoch_ref_icao": str(entry.get("last_update_epoch_ref_icao") or ""),
                "update_epoch_reject_quality_gate": int(entry.get("update_epoch_reject_quality_gate") or 0),
                "update_epoch_reject_missing_base": int(entry.get("update_epoch_reject_missing_base") or 0),
                "update_epoch_reject_hard_residual": int(entry.get("update_epoch_reject_hard_residual") or 0),
                "update_epoch_reject_no_reference": int(entry.get("update_epoch_reject_no_reference") or 0),
                "update_epoch_reject_stale_ref_pos": int(entry.get("update_epoch_reject_stale_ref_pos") or 0),
                "update_epoch_reject_insufficient_aircraft": int(entry.get("update_epoch_reject_insufficient_aircraft") or 0),
                "update_epoch_last_strict_gate_pass": bool(entry.get("update_epoch_last_strict_gate_pass", False)),
                "last_update_epoch_residual_deg": (
                    float(entry["last_update_epoch_residual_deg"]) if entry.get("last_update_epoch_residual_deg") is not None else None
                ),
                "last_update_epoch_predicted_deg": (
                    float(entry["last_update_epoch_predicted_deg"]) if entry.get("last_update_epoch_predicted_deg") is not None else None
                ),
                "last_update_epoch_observed_deg": (
                    float(entry["last_update_epoch_observed_deg"]) if entry.get("last_update_epoch_observed_deg") is not None else None
                ),
                "last_update_epoch_outcome": str(entry.get("last_update_epoch_outcome") or ""),
                "last_update_epoch_candidate_epoch_age_s": (
                    float(entry["last_update_epoch_candidate_epoch_age_s"]) if entry.get("last_update_epoch_candidate_epoch_age_s") is not None else None
                ),
                "last_update_epoch_raw_candidate_aircraft_count": int(entry.get("last_update_epoch_raw_candidate_aircraft_count") or 0),
                "last_update_epoch_positioned_aircraft_count": int(entry.get("last_update_epoch_positioned_aircraft_count") or 0),
                "last_update_epoch_dominant_aircraft_count": int(entry.get("last_update_epoch_dominant_aircraft_count") or 0),
                "last_update_epoch_frame_observation_count": int(entry.get("last_update_epoch_frame_observation_count") or 0),
                "last_update_epoch_input_reference_icao": str(entry.get("last_update_epoch_input_reference_icao") or ""),
                "last_update_epoch_input_reference_burst_us": (
                    float(entry["last_update_epoch_input_reference_burst_us"]) if entry.get("last_update_epoch_input_reference_burst_us") is not None else None
                ),
                "last_update_epoch_input_reference_pos_age_s": (
                    float(entry["last_update_epoch_input_reference_pos_age_s"]) if entry.get("last_update_epoch_input_reference_pos_age_s") is not None else None
                ),
                "last_update_epoch_excluded_missing_position": int(entry.get("last_update_epoch_excluded_missing_position") or 0),
                "last_update_epoch_excluded_stale_position": int(entry.get("last_update_epoch_excluded_stale_position") or 0),
                "last_update_epoch_excluded_not_dominant": int(entry.get("last_update_epoch_excluded_not_dominant") or 0),
                "last_update_epoch_excluded_outside_window": int(entry.get("last_update_epoch_excluded_outside_window") or 0),
                "phase_offset_candidate_raw_deg": (
                    float(entry["phase_offset_candidate_raw_deg"]) if entry.get("phase_offset_candidate_raw_deg") is not None else None
                ),
                "phase_offset_candidate_wrapped_deg": (
                    float(entry["phase_offset_candidate_wrapped_deg"]) if entry.get("phase_offset_candidate_wrapped_deg") is not None else None
                ),
                "phase_offset_blended_deg": (
                    float(entry["phase_offset_blended_deg"]) if entry.get("phase_offset_blended_deg") is not None else None
                ),
                "phase_offset_blend_delta_deg": (
                    float(entry["phase_offset_blend_delta_deg"]) if entry.get("phase_offset_blend_delta_deg") is not None else None
                ),
                "phase_offset_delta_before_blend_deg": (
                    float(entry["phase_offset_delta_before_blend_deg"]) if entry.get("phase_offset_delta_before_blend_deg") is not None else None
                ),
                "phase_offset_delta_after_blend_deg": (
                    float(entry["phase_offset_delta_after_blend_deg"]) if entry.get("phase_offset_delta_after_blend_deg") is not None else None
                ),
                "phase_offset_previous_deg": (
                    float(entry["phase_offset_previous_deg"]) if entry.get("phase_offset_previous_deg") is not None else None
                ),
                "phase_offset_previous_fit_epoch_deg": (
                    float(entry["phase_offset_previous_fit_epoch_deg"]) if entry.get("phase_offset_previous_fit_epoch_deg") is not None else None
                ),
                "consecutive_hard_residual_rejects": int(entry.get("consecutive_hard_residual_rejects") or 0),
                "sync_epoch_age_s": (
                    float(entry["sync_epoch_age_s"]) if entry.get("sync_epoch_age_s") is not None else None
                ),
                "current_phase_epoch_us": (
                    float(entry["current_phase_epoch_us"]) if entry.get("current_phase_epoch_us") is not None else None
                ),
                "candidate_epoch_us": (
                    float(entry["candidate_epoch_us"]) if entry.get("candidate_epoch_us") is not None else None
                ),
                "sync_reacquired_provisional": bool(entry.get("sync_reacquired_provisional", False)),
                "reacquire_support_obs_count": int(entry.get("reacquire_support_obs_count") or 0),
                "reacquire_support_icao_count": int(entry.get("reacquire_support_icao_count") or 0),
                "go_reacquire_exit_decision": str(entry.get("go_reacquire_exit_decision") or ""),
                "go_reacquire_exit_decision_reason": str(entry.get("go_reacquire_exit_decision_reason") or ""),
                "go_reacquire_first_failed_gate": str(entry.get("go_reacquire_first_failed_gate") or ""),
                "go_reacquire_hidden_gate_name": str(entry.get("go_reacquire_hidden_gate_name") or ""),
                "go_reacquire_temporal_pending": bool(entry.get("go_reacquire_temporal_pending", False)),
                "go_reacquire_valid_ref_icao": bool(entry.get("go_reacquire_valid_ref_icao", False)),
                "go_reacquire_ref_position_present": bool(entry.get("go_reacquire_ref_position_present", False)),
                "go_reacquire_ref_pos_age_s": (
                    float(entry["go_reacquire_ref_pos_age_s"]) if entry.get("go_reacquire_ref_pos_age_s") is not None else None
                ),
                "go_reacquire_ref_pos_age_limit_s": (
                    float(entry["go_reacquire_ref_pos_age_limit_s"]) if entry.get("go_reacquire_ref_pos_age_limit_s") is not None else None
                ),
                "go_reacquire_ref_pos_fresh": bool(entry.get("go_reacquire_ref_pos_fresh", False)),
                "go_reacquire_n_aircraft": int(entry.get("go_reacquire_n_aircraft") or 0),
                "go_reacquire_min_aircraft": int(entry.get("go_reacquire_min_aircraft") or 0),
                "go_reacquire_aircraft_count_ok": bool(entry.get("go_reacquire_aircraft_count_ok", False)),
                "go_reacquire_support_obs_count": int(entry.get("go_reacquire_support_obs_count") or 0),
                "go_reacquire_support_icao_count": int(entry.get("go_reacquire_support_icao_count") or 0),
                "go_reacquire_fit_support_ok": bool(entry.get("go_reacquire_fit_support_ok", False)),
                "go_reacquire_hard_reject_streak": int(entry.get("go_reacquire_hard_reject_streak") or 0),
                "go_reacquire_min_hard_reject_streak": int(entry.get("go_reacquire_min_hard_reject_streak") or 0),
                "go_reacquire_hard_reject_condition_ok": bool(entry.get("go_reacquire_hard_reject_condition_ok", False)),
                "go_operational_ready_streak": int(entry.get("go_operational_ready_streak") or 0),
                "go_operational_promotion_threshold": int(entry.get("go_operational_promotion_threshold") or 0),
                "go_operational_hysteresis_decision": str(entry.get("go_operational_hysteresis_decision") or ""),
                "go_operational_hysteresis_reason": str(entry.get("go_operational_hysteresis_reason") or ""),
                "go_operational_hysteresis_blocking": bool(entry.get("go_operational_hysteresis_blocking", False)),
                "go_operational_hysteresis_required_consecutive": int(entry.get("go_operational_hysteresis_required_consecutive") or 0),
                "go_operational_hysteresis_current_consecutive": int(entry.get("go_operational_hysteresis_current_consecutive") or 0),
                "go_operational_hysteresis_gate_ready": bool(entry.get("go_operational_hysteresis_gate_ready", False)),
                "go_operational_hysteresis_gate_reason": str(entry.get("go_operational_hysteresis_gate_reason") or ""),
                "phase_offset_discontinuity_old_deg": (
                    float(entry["phase_offset_discontinuity_old_deg"]) if entry.get("phase_offset_discontinuity_old_deg") is not None else None
                ),
                "phase_offset_discontinuity_new_deg": (
                    float(entry["phase_offset_discontinuity_new_deg"]) if entry.get("phase_offset_discontinuity_new_deg") is not None else None
                ),
                "phase_offset_discontinuity_delta_deg": (
                    float(entry["phase_offset_discontinuity_delta_deg"]) if entry.get("phase_offset_discontinuity_delta_deg") is not None else None
                ),
                "phase_offset_discontinuity_threshold_deg": (
                    float(entry["phase_offset_discontinuity_threshold_deg"]) if entry.get("phase_offset_discontinuity_threshold_deg") is not None else None
                ),
                "phase_offset_discontinuity_fit_epoch_id": int(entry.get("phase_offset_discontinuity_fit_epoch_id") or 0),
                "phase_offset_discontinuity_current_phase_epoch_us": (
                    float(entry["phase_offset_discontinuity_current_phase_epoch_us"]) if entry.get("phase_offset_discontinuity_current_phase_epoch_us") is not None else None
                ),
                "phase_offset_discontinuity_candidate_epoch_us": (
                    float(entry["phase_offset_discontinuity_candidate_epoch_us"]) if entry.get("phase_offset_discontinuity_candidate_epoch_us") is not None else None
                ),
                "phase_offset_discontinuity_previous_ref_icao": str(entry.get("phase_offset_discontinuity_previous_ref_icao") or ""),
                "phase_offset_discontinuity_current_ref_icao": str(entry.get("phase_offset_discontinuity_current_ref_icao") or ""),
                "phase_offset_discontinuity_reference_changed": bool(entry.get("phase_offset_discontinuity_reference_changed", False)),
                "phase_offset_discontinuity_basis_note": str(entry.get("phase_offset_discontinuity_basis_note") or ""),
                "weak_fit_discontinuity_ignored_count": int(entry.get("weak_fit_discontinuity_ignored_count") or 0),
                "last_weak_fit_discontinuity_delta_deg": (
                    float(entry["last_weak_fit_discontinuity_delta_deg"]) if entry.get("last_weak_fit_discontinuity_delta_deg") is not None else None
                ),
                "last_weak_fit_discontinuity_old_deg": (
                    float(entry["last_weak_fit_discontinuity_old_deg"]) if entry.get("last_weak_fit_discontinuity_old_deg") is not None else None
                ),
                "last_weak_fit_discontinuity_new_deg": (
                    float(entry["last_weak_fit_discontinuity_new_deg"]) if entry.get("last_weak_fit_discontinuity_new_deg") is not None else None
                ),
                "last_weak_fit_discontinuity_fit_obs": int(entry.get("last_weak_fit_discontinuity_fit_obs") or 0),
                "last_weak_fit_discontinuity_fit_icaos": int(entry.get("last_weak_fit_discontinuity_fit_icaos") or 0),
                "go_sync_unusable_reason": str(entry.get("go_sync_unusable_reason") or ""),
                "go_sync_usable_quality_ok": bool(entry.get("go_sync_usable_quality_ok", False)),
                "go_sync_usable_quality_value": (
                    float(entry["go_sync_usable_quality_value"]) if entry.get("go_sync_usable_quality_value") is not None else None
                ),
                "go_sync_usable_holdover_ok": bool(entry.get("go_sync_usable_holdover_ok", False)),
                "go_sync_usable_period_agrees": bool(entry.get("go_sync_usable_period_agrees", False)),
                "go_sync_usable_period_reject_reason": str(entry.get("go_sync_usable_period_reject_reason") or ""),
                "go_sync_usable_strict_gate_pass": bool(entry.get("go_sync_usable_strict_gate_pass", False)),
                "go_readiness_state": str(entry.get("go_readiness_state") or ""),
                "go_readiness_reason": str(entry.get("go_readiness_reason") or ""),
                "go_readiness_blocking_gate": str(entry.get("go_readiness_blocking_gate") or ""),
                "go_readiness_source_version": str(entry.get("go_readiness_source_version") or ""),
                "go_df11_verification_state": str(entry.get("go_df11_verification_state") or ""),
                "go_df11_verification_reason": str(entry.get("go_df11_verification_reason") or ""),
                "go_df11_verification_confidence": str(entry.get("go_df11_verification_confidence") or ""),
                "go_df11_verification_sample_count": int(entry.get("go_df11_verification_sample_count") or 0),
                "go_df11_verification_window_s": (
                    float(entry["go_df11_verification_window_s"])
                    if entry.get("go_df11_verification_window_s") is not None else None
                ),
                "go_df11_verification_base_alignment_score": (
                    float(entry["go_df11_verification_base_alignment_score"])
                    if entry.get("go_df11_verification_base_alignment_score") is not None else None
                ),
                "go_df11_verification_candidate_alignment_score": (
                    float(entry["go_df11_verification_candidate_alignment_score"])
                    if entry.get("go_df11_verification_candidate_alignment_score") is not None else None
                ),
                "go_df11_verification_score_delta": (
                    float(entry["go_df11_verification_score_delta"])
                    if entry.get("go_df11_verification_score_delta") is not None else None
                ),
                "go_df11_alignment_delta": (
                    float(entry["go_df11_alignment_delta"])
                    if entry.get("go_df11_alignment_delta") is not None else None
                ),
                "go_df11_base_on_time_count": int(entry.get("go_df11_base_on_time_count") or 0),
                "go_df11_candidate_on_time_count": int(entry.get("go_df11_candidate_on_time_count") or 0),
                "go_df11_base_residual_spread_deg": (
                    float(entry["go_df11_base_residual_spread_deg"])
                    if entry.get("go_df11_base_residual_spread_deg") is not None else None
                ),
                "go_df11_candidate_residual_spread_deg": (
                    float(entry["go_df11_candidate_residual_spread_deg"])
                    if entry.get("go_df11_candidate_residual_spread_deg") is not None else None
                ),
                "go_df11_verification_candidate_better_than_base": (
                    None
                    if entry.get("go_df11_verification_candidate_better_than_base") is None
                    else bool(entry.get("go_df11_verification_candidate_better_than_base"))
                ),
                "status_at_quality_eval": str(entry.get("status_at_quality_eval") or ""),
                "exported_rotation_status": str(entry.get("exported_rotation_status") or ""),
                "has_base_period_at_quality_eval": (
                    None
                    if entry.get("has_base_period_at_quality_eval") is None
                    else bool(entry.get("has_base_period_at_quality_eval"))
                ),
                "quality_formula_path": str(entry.get("quality_formula_path") or ""),
                "quality_status_mismatch": bool(entry.get("quality_status_mismatch", False)),
                "quality_expected_from_exported_status": (
                    float(entry["quality_expected_from_exported_status"])
                    if entry.get("quality_expected_from_exported_status") is not None else None
                ),
                "go_diagnostic_sync_quality": (
                    float(entry["go_diagnostic_sync_quality"])
                    if entry.get("go_diagnostic_sync_quality") is not None else None
                ),
                "quality_eval_seq": int(entry.get("quality_eval_seq") or 0),
                "quality_eval_age_s": (
                    float(entry["quality_eval_age_s"])
                    if entry.get("quality_eval_age_s") is not None else None
                ),
                "quality_demoted_df_period_disagree": (
                    None
                    if entry.get("quality_demoted_df_period_disagree") is None
                    else bool(entry.get("quality_demoted_df_period_disagree"))
                ),
                "quality_demoted_df_period_disagree_reason": str(entry.get("quality_demoted_df_period_disagree_reason") or ""),
                "quality_original_status": str(entry.get("quality_original_status") or ""),
                "quality_effective_status": str(entry.get("quality_effective_status") or ""),
                "quality_original_value": (
                    float(entry["quality_original_value"])
                    if entry.get("quality_original_value") is not None else None
                ),
                "quality_effective_value": (
                    float(entry["quality_effective_value"])
                    if entry.get("quality_effective_value") is not None else None
                ),
                "operational_contract": (
                    dict(entry["operational_contract"])
                    if isinstance(entry.get("operational_contract"), dict)
                    else None
                ),
            }
            payload.update({
                key: value
                for key, value in _derive_go_readiness_compat_fields(payload).items()
                if value not in (None, "")
            })
            return payload
        except Exception:
            return None

    @staticmethod
    def _normalise_go_multi_sync_admission(entry: dict) -> dict | None:
        return _normalise_go_multi_sync_admission_helper(entry)

    @staticmethod
    def _normalise_go_anchor_candidates(entries: list | None) -> list[dict]:
        return _normalise_go_anchor_candidates_helper(entries)

    def _record_compact_sync_transition_locked(
        self,
        iid: int,
        *,
        ref_icao: str | None = None,
        sync_present: bool | None = None,
        phase_epoch_us: float | None = None,
        holdover: bool | None = None,
        event_ts: float | None = None,
        source: str | None = None,
    ) -> dict:
        now_ts = float(event_ts or time.time())
        entry = dict(self._compact_sync_debug_by_iid.get(iid) or {})
        entry.setdefault("current_reference_icao", None)
        entry.setdefault("last_reference_icao", None)
        entry.setdefault("reference_change_count", 0)
        entry.setdefault("last_reference_change_ts", None)
        entry.setdefault("reference_changed_recently", False)
        entry.setdefault("sync_reset_count", 0)
        entry.setdefault("last_sync_reset_ts", None)
        entry.setdefault("last_sync_reset_reason", None)
        entry.setdefault("sync_present", None)
        entry.setdefault("current_phase_epoch_us", None)
        entry.setdefault("last_phase_epoch_us", None)
        entry.setdefault("last_phase_epoch_change_ts", None)
        entry.setdefault("phase_epoch_changed_recently", False)
        entry.setdefault("holdover", None)
        entry.setdefault("last_holdover_transition_ts", None)
        entry.setdefault("last_holdover_transition", None)
        entry.setdefault("transition_quarantine_count", 0)
        entry.setdefault("transition_quarantine_fit_excluded_count", 0)
        entry.setdefault("transition_quarantine_hard_reject_suppressed_count", 0)
        entry.setdefault("transition_quarantine_last_ts", None)
        entry.setdefault("transition_quarantine_last_reason", None)
        entry.setdefault("source", None)

        if source:
            entry["source"] = source
        if ref_icao is not None and ref_icao != entry.get("current_reference_icao"):
            entry["last_reference_icao"] = entry.get("current_reference_icao")
            entry["current_reference_icao"] = ref_icao
            entry["reference_change_count"] = int(entry.get("reference_change_count") or 0) + 1
            entry["last_reference_change_ts"] = now_ts
            entry["reference_changed_recently"] = True
        elif entry.get("last_reference_change_ts") is not None:
            entry["reference_changed_recently"] = (now_ts - float(entry["last_reference_change_ts"])) <= 30.0

        if phase_epoch_us is not None:
            prev_epoch = entry.get("current_phase_epoch_us")
            if prev_epoch is not None and abs(float(phase_epoch_us) - float(prev_epoch)) > 1e-6:
                entry["last_phase_epoch_us"] = prev_epoch
                entry["last_phase_epoch_change_ts"] = now_ts
                entry["phase_epoch_changed_recently"] = True
            elif entry.get("last_phase_epoch_change_ts") is not None:
                entry["phase_epoch_changed_recently"] = (now_ts - float(entry["last_phase_epoch_change_ts"])) <= 30.0
            entry["current_phase_epoch_us"] = float(phase_epoch_us)

        if sync_present is False and entry.get("sync_present") is not False:
            entry["sync_reset_count"] = int(entry.get("sync_reset_count") or 0) + 1
            entry["last_sync_reset_ts"] = now_ts
            entry["last_sync_reset_reason"] = "sync_state_missing"
        if sync_present is not None:
            entry["sync_present"] = bool(sync_present)
        if holdover is not None and holdover != entry.get("holdover"):
            entry["last_holdover_transition_ts"] = now_ts
            entry["last_holdover_transition"] = "entered_holdover" if holdover else "exited_holdover"
            entry["holdover"] = bool(holdover)

        self._compact_sync_debug_by_iid[iid] = entry
        return dict(entry)

    def _evaluate_period_stability_gate_locked(self, iid: int) -> dict:
        """Gate: period_base_s values in _live_period_history must be stable.

        Passes only when rolling_stdev(period_candidates) < 0.01 * mean_period
        across at least _PERIOD_STABILITY_MIN_SAMPLES finite positive samples.
        All non-pass states (insufficient_history, stdev_too_high,
        invalid_period_history) block GO_REFINED_READY and sync_authority=go_runtime.

        This does not prevent frame accumulation or diagnostic Go shadow operation.
        """
        history = self._live_period_history.get(iid)
        if not history:
            return _gate_value(False, "insufficient_history")
        values = [
            float(e["period_base_s"])
            for e in history
            if _finite_positive(e.get("period_base_s"))
        ]
        if len(values) < _PERIOD_STABILITY_MIN_SAMPLES:
            return _gate_value(False, "insufficient_history")
        n = len(values)
        mean = sum(values) / n
        if mean <= 0.0:
            return _gate_value(False, "invalid_period_history")
        variance = sum((v - mean) ** 2 for v in values) / n
        stdev = variance ** 0.5
        if stdev < 0.01 * mean:
            return _gate_value(True, None)
        return _gate_value(False, "stdev_too_high")

    def _evaluate_slope_trend_gate_locked(self, iid: int) -> dict:
        """Gate: residual slope EMA is converging toward zero.

        All non-pass states (insufficient_slope_history, slope_not_converged,
        invalid_slope_history) block GO_REFINED_READY and sync_authority=go_runtime.

        This does not prevent frame accumulation or diagnostic Go shadow operation.

        Two acceptance conditions:
        1. All entries in the last 10 s have |slope| < 0.5 deg/s and the window
           spans at least 9.5 s (slack for timer jitter).
        2. Linear regression over the last 30 s shows decreasing |slope| magnitude
           with R² >= 0.5.
        """
        history = self._live_slope_history.get(iid)
        if not history:
            return {
                **_gate_value(False, "insufficient_slope_history"),
                "slope_converged": False,
                "slope_not_converged_subreason": "insufficient_slope_samples",
                "slope_near_zero_window_pass": False,
                "slope_near_zero_window_duration_s": 0.0,
                "slope_near_zero_required_duration_s": _SLOPE_TREND_NEAR_ZERO_MIN_S,
                "slope_near_zero_threshold_deg_s": _SLOPE_TREND_NEAR_ZERO_THRESHOLD_DEG_S,
                "slope_near_zero_max_abs_slope_deg_s": None,
                "slope_near_zero_sample_count": 0,
                "slope_near_zero_fail_reason": "insufficient_slope_samples",
                "slope_regression_pass": False,
                "slope_regression_window_s": _SLOPE_TREND_REGRESSION_WINDOW_S,
                "slope_regression_r2": None,
                "slope_regression_r2_min": _SLOPE_TREND_REGRESSION_R2_MIN,
                "slope_regression_trend_deg_s2": None,
                "slope_regression_trend_direction": "unknown",
                "slope_regression_sample_count": 0,
                "slope_regression_fail_reason": "insufficient_slope_samples",
            }

        now_ts = time.time()

        # Condition 1: near-zero sustained for >= 10 seconds.
        recent_10s = [
            e for e in history
            if (now_ts - float(e.get("ts") or 0.0)) <= _SLOPE_TREND_NEAR_ZERO_MIN_S
        ]
        near_zero_sample_count = len(recent_10s)
        near_zero_oldest_ts = min((float(e.get("ts") or 0.0) for e in recent_10s), default=None)
        near_zero_window_duration_s = (
            max(0.0, now_ts - near_zero_oldest_ts) if near_zero_oldest_ts is not None else 0.0
        )
        near_zero_slack_required_s = _SLOPE_TREND_NEAR_ZERO_MIN_S - 0.5
        near_zero_max_abs_slope_deg_s = max(
            (abs(float(e.get("residual_slope_deg_per_s") or 0.0)) for e in recent_10s),
            default=None,
        )
        near_zero_window_pass = False
        near_zero_fail_reason = "unknown"
        if near_zero_sample_count < 2 or near_zero_window_duration_s < near_zero_slack_required_s:
            near_zero_fail_reason = "near_zero_window_short"
        elif (
            near_zero_max_abs_slope_deg_s is not None
            and near_zero_max_abs_slope_deg_s >= _SLOPE_TREND_NEAR_ZERO_THRESHOLD_DEG_S
        ):
            near_zero_fail_reason = "near_zero_slope_too_large"
        else:
            near_zero_window_pass = True
            near_zero_fail_reason = None

        # Condition 2: regression over last 30s shows decreasing magnitude with R² >= 0.5.
        recent_30s = [
            e for e in history
            if (now_ts - float(e.get("ts") or 0.0)) <= _SLOPE_TREND_REGRESSION_WINDOW_S
        ]
        regression_sample_count = len(recent_30s)
        regression_pass = False
        regression_r2 = None
        regression_trend_deg_s2 = None
        regression_trend_direction = "unknown"
        regression_fail_reason = "unknown"
        if regression_sample_count >= 3:
            xs = [float(e.get("ts") or 0.0) for e in recent_30s]
            ys = [abs(float(e.get("residual_slope_deg_per_s") or 0.0)) for e in recent_30s]
            n = len(xs)
            mean_x = sum(xs) / n
            mean_y = sum(ys) / n
            ss_xy = sum((x - mean_x) * (y - mean_y) for x, y in zip(xs, ys))
            ss_xx = sum((x - mean_x) ** 2 for x in xs)
            ss_yy = sum((y - mean_y) ** 2 for y in ys)
            if ss_xx > 0 and ss_yy > 0:
                regression_r2 = (ss_xy ** 2) / (ss_xx * ss_yy)
                regression_trend_deg_s2 = ss_xy / ss_xx  # negative = decreasing over time
                if regression_trend_deg_s2 < 0:
                    regression_trend_direction = "decreasing"
                elif regression_trend_deg_s2 > 0:
                    regression_trend_direction = "increasing"
                else:
                    regression_trend_direction = "flat"
                if (
                    regression_trend_deg_s2 < 0
                    and regression_r2 >= _SLOPE_TREND_REGRESSION_R2_MIN
                ):
                    regression_pass = True
                    regression_fail_reason = None
                elif regression_trend_deg_s2 >= 0:
                    regression_fail_reason = "regression_not_decreasing"
                else:
                    regression_fail_reason = "regression_r2_too_low"
            else:
                regression_fail_reason = "regression_r2_too_low"
        else:
            regression_fail_reason = "insufficient_slope_samples"

        if near_zero_window_pass:
            return {
                **_gate_value(True, "near_zero_sustained"),
                "slope_converged": True,
                "slope_not_converged_subreason": None,
                "slope_near_zero_window_pass": True,
                "slope_near_zero_window_duration_s": near_zero_window_duration_s,
                "slope_near_zero_required_duration_s": _SLOPE_TREND_NEAR_ZERO_MIN_S,
                "slope_near_zero_threshold_deg_s": _SLOPE_TREND_NEAR_ZERO_THRESHOLD_DEG_S,
                "slope_near_zero_max_abs_slope_deg_s": near_zero_max_abs_slope_deg_s,
                "slope_near_zero_sample_count": near_zero_sample_count,
                "slope_near_zero_fail_reason": None,
                "slope_regression_pass": regression_pass,
                "slope_regression_window_s": _SLOPE_TREND_REGRESSION_WINDOW_S,
                "slope_regression_r2": regression_r2,
                "slope_regression_r2_min": _SLOPE_TREND_REGRESSION_R2_MIN,
                "slope_regression_trend_deg_s2": regression_trend_deg_s2,
                "slope_regression_trend_direction": regression_trend_direction,
                "slope_regression_sample_count": regression_sample_count,
                "slope_regression_fail_reason": regression_fail_reason,
            }
        if regression_pass:
            return {
                **_gate_value(True, "slope_magnitude_decreasing"),
                "slope_converged": True,
                "slope_not_converged_subreason": None,
                "slope_near_zero_window_pass": False,
                "slope_near_zero_window_duration_s": near_zero_window_duration_s,
                "slope_near_zero_required_duration_s": _SLOPE_TREND_NEAR_ZERO_MIN_S,
                "slope_near_zero_threshold_deg_s": _SLOPE_TREND_NEAR_ZERO_THRESHOLD_DEG_S,
                "slope_near_zero_max_abs_slope_deg_s": near_zero_max_abs_slope_deg_s,
                "slope_near_zero_sample_count": near_zero_sample_count,
                "slope_near_zero_fail_reason": near_zero_fail_reason,
                "slope_regression_pass": True,
                "slope_regression_window_s": _SLOPE_TREND_REGRESSION_WINDOW_S,
                "slope_regression_r2": regression_r2,
                "slope_regression_r2_min": _SLOPE_TREND_REGRESSION_R2_MIN,
                "slope_regression_trend_deg_s2": regression_trend_deg_s2,
                "slope_regression_trend_direction": regression_trend_direction,
                "slope_regression_sample_count": regression_sample_count,
                "slope_regression_fail_reason": None,
            }

        # Insufficient history: blocking.
        if len(history) < 2:
            subreason = "insufficient_slope_samples"
            reason = "insufficient_slope_history"
        elif regression_fail_reason == "regression_not_decreasing":
            subreason = "regression_not_decreasing"
            reason = "slope_not_converged"
        elif near_zero_fail_reason == "near_zero_slope_too_large":
            subreason = "near_zero_slope_too_large"
            reason = "slope_not_converged"
        elif near_zero_fail_reason == "near_zero_window_short" and regression_sample_count < 3:
            subreason = "near_zero_window_short"
            reason = "slope_not_converged"
        elif regression_fail_reason == "regression_r2_too_low":
            subreason = "regression_r2_too_low"
            reason = "slope_not_converged"
        elif near_zero_fail_reason == "near_zero_window_short":
            subreason = "near_zero_window_short"
            reason = "slope_not_converged"
        elif regression_fail_reason == "insufficient_slope_samples":
            subreason = "insufficient_slope_samples"
            reason = "insufficient_slope_history"
        else:
            subreason = "unknown"
            reason = "slope_not_converged"

        return {
            **_gate_value(False, reason),
            "slope_converged": False,
            "slope_not_converged_subreason": subreason,
            "slope_near_zero_window_pass": False,
            "slope_near_zero_window_duration_s": near_zero_window_duration_s,
            "slope_near_zero_required_duration_s": _SLOPE_TREND_NEAR_ZERO_MIN_S,
            "slope_near_zero_threshold_deg_s": _SLOPE_TREND_NEAR_ZERO_THRESHOLD_DEG_S,
            "slope_near_zero_max_abs_slope_deg_s": near_zero_max_abs_slope_deg_s,
            "slope_near_zero_sample_count": near_zero_sample_count,
            "slope_near_zero_fail_reason": near_zero_fail_reason,
            "slope_regression_pass": False,
            "slope_regression_window_s": _SLOPE_TREND_REGRESSION_WINDOW_S,
            "slope_regression_r2": regression_r2,
            "slope_regression_r2_min": _SLOPE_TREND_REGRESSION_R2_MIN,
            "slope_regression_trend_deg_s2": regression_trend_deg_s2,
            "slope_regression_trend_direction": regression_trend_direction,
            "slope_regression_sample_count": regression_sample_count,
            "slope_regression_fail_reason": regression_fail_reason,
        }

    def _evaluate_python_base_validity_gates_locked(self, iid: int) -> dict:
        sync = self._live_sync_states.get(iid)
        model = self._models.get(iid)
        now_ts = time.time()
        sync_is_python = bool(sync is not None and str(getattr(sync, "source", "") or "") == "multi_aircraft_burst")
        gates: dict[str, dict] = {}
        enough_icaos = None
        if sync_is_python:
            enough_icaos = int(getattr(sync, "contributing_icao_count", 0) or 0) >= MIN_QUALIFYING_ICAOS
        elif model is not None:
            enough_icaos = int(getattr(model, "primary_support_count", 0) or 0) >= MIN_QUALIFYING_ICAOS
        gates["enough_icaos"] = _gate_value(enough_icaos, None if enough_icaos is not False else "insufficient_contributing_icaos")
        confidence_ok = None
        if model is not None and _is_finite_number(getattr(model, "primary_confidence", None)):
            confidence_ok = float(model.primary_confidence) >= 0.35
        gates["dominant_confidence"] = _gate_value(confidence_ok, None if confidence_ok is not False else "dominant_period_confidence_low")
        fresh_data = None
        if sync_is_python and _is_finite_number(getattr(sync, "last_sync_update_ts", None)):
            fresh_data = (now_ts - float(sync.last_sync_update_ts)) <= self._LIVE_SYNC_OBS_RETENTION_S
        gates["fresh_data"] = _gate_value(fresh_data, None if fresh_data is not False else "python_sync_stale")
        gates["harmonic_ambiguity"] = {
            **_gate_value(None, "not_implemented_non_blocking"),
            "state": "not_implemented_non_blocking",
            "blocking": False,
        }
        py_base = None
        if (
            sync_is_python
            and _finite_positive(getattr(sync, "period_base_s", None))
        ):
            py_base = float(sync.period_base_s)
        elif model is not None and _finite_positive(getattr(model, "period_s", None)):
            py_base = float(model.period_s)
        finite_base = _finite_positive(py_base)
        gates["python_base_period_finite_positive"] = _gate_value(
            finite_base,
            None if finite_base else "missing_python_base_period",
        )
        base_period_valid = all(v["passed"] is not False for v in gates.values()) and finite_base
        return {"base_period_valid": bool(base_period_valid), "python_base_period_s": py_base, "gates": gates}

    def _evaluate_fit_inlier_ratio_gate_locked(self, iid: int) -> dict:
        """Evaluate the minimum fit-quality evidence required for Go authority."""
        go_sync = self._go_sync_states_by_iid.get(iid)
        if go_sync is None:
            return {
                **_gate_value(None, "go_sync_state_absent"),
                "state": "unavailable",
                "blocking": False,
                "fit_inlier_ratio": None,
                "fit_observation_count": 0,
                "threshold": _GO_FIT_INLIER_RATIO_MIN,
                "minimum_observations": _GO_FIT_INLIER_MIN_OBSERVATIONS,
            }

        sync = self._live_sync_states.get(iid)
        ratio_raw = go_sync.get("fit_inlier_ratio")
        if ratio_raw is None and sync is not None:
            ratio_raw = getattr(sync, "fit_inlier_ratio", None)
        ratio = float(ratio_raw) if _is_finite_number(ratio_raw) else None
        fit_observation_count = int(
            go_sync.get("fit_observation_count")
            or (getattr(sync, "fit_total_observations", 0) if sync is not None else 0)
            or 0
        )

        if ratio is None:
            state = "missing_fit_inlier_ratio"
            reason = state
            passed = False
        elif fit_observation_count < _GO_FIT_INLIER_MIN_OBSERVATIONS:
            state = "insufficient_fit_observations"
            reason = state
            passed = False
        elif ratio < _GO_FIT_INLIER_RATIO_MIN:
            state = "fit_inlier_ratio_too_low"
            reason = state
            passed = False
        else:
            state = "pass"
            reason = "fit_inlier_ratio_sufficient"
            passed = True

        return {
            **_gate_value(passed, reason),
            "state": state,
            "blocking": True,
            "fit_inlier_ratio": ratio,
            "fit_observation_count": fit_observation_count,
            "threshold": _GO_FIT_INLIER_RATIO_MIN,
            "minimum_observations": _GO_FIT_INLIER_MIN_OBSERVATIONS,
        }

    def _evaluate_go_readiness_gates_locked(self, iid: int, python_base_period_s: float | None) -> dict:
        go_sync = self._go_sync_states_by_iid.get(iid)
        gates: dict[str, dict] = {}
        present = go_sync is not None
        gates["go_state_present"] = _gate_value(present, None if present else "go_sync_state_absent")
        go_base = float(go_sync["base_period_s"]) if present and _finite_positive(go_sync.get("base_period_s")) else None
        gates["go_mirrored_base_period_valid"] = _gate_value(
            _finite_positive(go_base),
            None if _finite_positive(go_base) else "go_mirrored_base_period_invalid",
        )
        base_agrees = None
        if _finite_positive(python_base_period_s) and _finite_positive(go_base):
            base_agrees = abs(float(go_base) - float(python_base_period_s)) <= _GO_BASE_AGREE_TOL_S
        gates["go_base_agrees_with_python_base"] = _gate_value(
            base_agrees,
            None if base_agrees is not False else "go_base_disagrees_with_python_base",
        )
        usable = bool(go_sync.get("usable", False)) if present else False
        gates["go_sync_state_usable"] = _gate_value(usable if present else None, None if usable else "go_sync_unusable")
        evidence_fresh = bool(go_sync.get("evidence_fresh", True)) if present else None
        gates["go_evidence_fresh"] = _gate_value(
            evidence_fresh if present else None,
            None if evidence_fresh else "stale_go_evidence",
        )
        period_agrees = bool(go_sync.get("period_agrees_with_df", False)) if present else False
        gates["go_period_agrees_with_df"] = _gate_value(period_agrees if present else None, None if period_agrees else "go_period_disagrees_with_df")
        n_sync_frames = int(go_sync.get("n_sync_frames") or 0) if present else 0
        history_sufficient = n_sync_frames >= 3 if present else None
        gates["go_refinement_history_sufficient"] = _gate_value(history_sufficient, None if history_sufficient is not False else "go_refinement_history_insufficient")
        holdover = bool(go_sync.get("holdover", False)) if present else False
        gates["go_not_holdover"] = _gate_value((not holdover) if present else None, None if not holdover else "go_holdover")
        refined_state = str(go_sync.get("refined_state") or "") if present else ""
        if refined_state:
            refined_operational = refined_state in {"REFINED_LOCKED", "REFINED_DRIFT_TRACKING"}
            gates["go_refined_state_operational"] = _gate_value(
                refined_operational,
                None if refined_operational else f"go_refined_state_{refined_state.lower()}_not_operational",
            )
        else:
            gates["go_refined_state_operational"] = _gate_value(None, "go_refined_state_unavailable")
        gates["fit_inlier_ratio_ok"] = self._evaluate_fit_inlier_ratio_gate_locked(iid)
        # Stage 8: real phase-family contamination detection.
        contamination = self._detect_contamination_locked(iid)
        c_state = contamination["state"]
        c_reason = contamination["reason"]
        if c_state == "disabled":
            contamination_gate = _gate_value(None, c_reason or "contamination_detection_disabled")
        elif c_state == "single_family":
            contamination_gate = _gate_value(True, c_reason or "single_family")
        elif c_state == "insufficient_data":
            contamination_gate = _gate_value(None, c_reason or "insufficient_family_data")
        elif c_state in {"multi_family_possible", "contaminated"}:
            contamination_gate = _gate_value(False, c_reason or c_state)
        else:
            contamination_gate = _gate_value(False, "invalid_contamination_state")
        gates["go_contamination_state"] = {
            **contamination_gate,
            "state": c_state,
            "blocking": c_state in {"multi_family_possible", "contaminated"},
        }
        sync = self._live_sync_states.get(iid)
        if sync is not None:
            typed_state = c_state
            typed_reason = str(c_reason) if c_reason else None
            if c_state not in self._CONTAMINATION_STATES:
                typed_state = "insufficient_data"
                typed_reason = typed_reason or "invalid_contamination_state"
            sync.contamination_state = typed_state
            sync.contamination_reason = typed_reason
            sync.contamination_total_observations = contamination["total_observations"]
            sync.contamination_distinct_icaos = contamination["distinct_icaos"]
            sync.contamination_primary_observations = contamination["primary_observations"]
            sync.contamination_secondary_observations = contamination["secondary_observations"]
            sync.contamination_secondary_icaos = contamination["secondary_icaos"]
            sync.contamination_family_separation_deg = contamination["family_separation_deg"]
            sync.contamination_secondary_support_ratio = contamination["secondary_support_ratio"]
            sync.contamination_family_count = int(contamination.get("family_count") or 0)
            sync.contamination_confidence = contamination.get("confidence")
            sync.contamination_dominant_family_id = contamination.get("dominant_family_id")
            sync.contamination_secondary_family_id = contamination.get("secondary_family_id")
            sync.contamination_primary_icaos = int(contamination.get("primary_icaos") or 0)
            sync.contamination_primary_spread_deg = contamination.get("primary_spread_deg")
            sync.contamination_secondary_spread_deg = contamination.get("secondary_spread_deg")
            sync.contamination_inlier_count = int(contamination.get("inlier_count") or 0)
            sync.contamination_outlier_count = int(contamination.get("outlier_count") or 0)
        gates["go_period_stable"] = self._evaluate_period_stability_gate_locked(iid)
        gates["go_slope_converged"] = self._evaluate_slope_trend_gate_locked(iid)
        effective = float(go_sync["effective_period_s"]) if present and _finite_positive(go_sync.get("effective_period_s")) else None
        gates["go_effective_period_finite_positive"] = _gate_value(
            _finite_positive(effective),
            None if _finite_positive(effective) else "go_effective_period_invalid",
        )
        effective_agrees = None
        if _finite_positive(python_base_period_s) and _finite_positive(effective):
            effective_agrees = abs(float(effective) - float(python_base_period_s)) <= _GO_EFFECTIVE_AGREE_TOL_S
        gates["go_effective_agrees_with_python_base"] = _gate_value(
            effective_agrees,
            None if effective_agrees is not False else "go_effective_disagrees_with_python_base",
        )
        ready = all(v["passed"] is not False for v in gates.values())
        return {"go_ready": bool(ready), "go_base_period_s": go_base, "go_effective_period_s": effective, "gates": gates}

    # ── Stage 8 contamination thresholds ──────────────────────────────────────
    _CONTAMINATION_MIN_TOTAL_OBS = 12
    _CONTAMINATION_MIN_DISTINCT_ICAOS = 3
    _CONTAMINATION_SECONDARY_MIN_OBS = 4
    _CONTAMINATION_SECONDARY_MIN_ICAOS = 2
    _CONTAMINATION_FAMILY_SEPARATION_DEG = 25.0
    _CONTAMINATION_SECONDARY_SUPPORT_RATIO = 0.25
    _CONTAMINATION_DETECTION_WINDOW_BASE_S = 120.0
    _CONTAMINATION_PRIMARY_TOLERANCE_DEG = 15.0
    _CONTAMINATION_PER_ICAO_MIN_OBS = 2
    _CONTAMINATION_STATES = frozenset({
        "disabled", "insufficient_data", "single_family", "multi_family_possible", "contaminated",
    })

    def _detect_contamination_locked(self, iid: int) -> dict:
        """Stage 8: detect phase-family contamination from recent residual observations.

        Returns a dict with state, reason, and diagnostic fields suitable for
        gate evaluation and snapshot exposure.

        States:
            disabled         — feature flag is off
            single_family    — one coherent residual phase family
            multi_family_possible — secondary-family evidence is present but not
                                    strong enough to classify as contaminated
            contaminated     — evidence of >=2 stable residual phase families
            insufficient_data — not enough observations or ICAOs to decide

        The detector groups recent fit-eligible burst residuals by ICAO, computes
        per-ICAO circular median residuals, finds the dominant cluster, and checks
        whether a secondary cluster is coherent and well-supported.
        """
        import config as _cfg
        enabled = bool(getattr(_cfg, "RADAR_SYNC_CONTAMINATION_DETECTION_ENABLED", False))

        if not enabled:
            return {
                "state": "disabled", "reason": "contamination_detection_disabled",
                "total_observations": 0, "distinct_icaos": 0,
                "primary_observations": 0, "secondary_observations": 0,
                "secondary_icaos": 0, "family_separation_deg": None,
                "secondary_support_ratio": None, "family_count": 0,
                "confidence": None, "enabled": False,
                "dominant_family_id": None, "secondary_family_id": None,
                "primary_icaos": 0, "primary_spread_deg": None, "secondary_spread_deg": None,
                "inlier_count": 0, "outlier_count": 0,
            }

        sync = self._live_sync_states.get(iid)
        event_buf = self._live_burst_residual_events.get(iid)
        if not event_buf:
            return {
                "state": "insufficient_data", "reason": "no_recorded_burst_residual_events",
                "total_observations": 0, "distinct_icaos": 0,
                "primary_observations": 0, "secondary_observations": 0,
                "secondary_icaos": 0, "family_separation_deg": None,
                "secondary_support_ratio": None, "family_count": 0,
                "confidence": None, "enabled": enabled,
                "dominant_family_id": None, "secondary_family_id": None,
                "primary_icaos": 0, "primary_spread_deg": None, "secondary_spread_deg": None,
                "inlier_count": 0, "outlier_count": 0,
            }

        period_s = float(getattr(sync, "period_s", 0.0) or 0.0) if sync else 0.0
        window_s = self._CONTAMINATION_DETECTION_WINDOW_BASE_S
        if period_s > 0:
            window_s = max(period_s * 6.0 * 3.0, self._CONTAMINATION_DETECTION_WINDOW_BASE_S)
        now_ts = time.time()
        cutoff_ts = now_ts - window_s

        by_icao: dict[str, list[float]] = defaultdict(list)
        for event in event_buf:
            if not event.get("fit_eligible", False):
                continue
            if float(event.get("wall_ts", 0)) < cutoff_ts:
                continue
            icao = str(event.get("icao") or "")
            if not icao or icao == "000000":
                continue
            residual = float(event.get("residual_deg", 0))
            by_icao[icao].append(residual)

        distinct_icaos = len(by_icao)
        total_obs = sum(len(v) for v in by_icao.values())
        if total_obs < self._CONTAMINATION_MIN_TOTAL_OBS:
            return {
                "state": "insufficient_data", "reason": f"insufficient_observations_{total_obs}_lt_{self._CONTAMINATION_MIN_TOTAL_OBS}",
                "total_observations": total_obs, "distinct_icaos": distinct_icaos,
                "primary_observations": 0, "secondary_observations": 0,
                "secondary_icaos": 0, "family_separation_deg": None,
                "secondary_support_ratio": None, "family_count": 0,
                "confidence": None, "enabled": enabled,
                "dominant_family_id": None, "secondary_family_id": None,
                "primary_icaos": 0, "primary_spread_deg": None, "secondary_spread_deg": None,
                "inlier_count": 0, "outlier_count": total_obs,
            }

        icaos_with_enough = [icao for icao, residuals in by_icao.items()
                             if len(residuals) >= self._CONTAMINATION_PER_ICAO_MIN_OBS]
        if len(icaos_with_enough) < self._CONTAMINATION_MIN_DISTINCT_ICAOS:
            return {
                "state": "insufficient_data", "reason": f"insufficient_distinct_icaos_{len(icaos_with_enough)}_lt_{self._CONTAMINATION_MIN_DISTINCT_ICAOS}",
                "total_observations": total_obs, "distinct_icaos": len(icaos_with_enough),
                "primary_observations": 0, "secondary_observations": 0,
                "secondary_icaos": 0, "family_separation_deg": None,
                "secondary_support_ratio": None, "family_count": 0,
                "confidence": None, "enabled": enabled,
                "dominant_family_id": None, "secondary_family_id": None,
                "primary_icaos": 0, "primary_spread_deg": None, "secondary_spread_deg": None,
                "inlier_count": 0, "outlier_count": total_obs,
            }

        per_icao_median: dict[str, float] = {}
        per_icao_count: dict[str, int] = {}
        for icao in icaos_with_enough:
            residuals = by_icao[icao]
            med = _median_float(residuals)
            if med is not None:
                per_icao_median[icao] = med
                per_icao_count[icao] = len(residuals)

        if len(per_icao_median) < self._CONTAMINATION_MIN_DISTINCT_ICAOS:
            return {
                "state": "insufficient_data", "reason": f"insufficient_computable_icaos_{len(per_icao_median)}_lt_{self._CONTAMINATION_MIN_DISTINCT_ICAOS}",
                "total_observations": total_obs, "distinct_icaos": len(per_icao_median),
                "primary_observations": 0, "secondary_observations": 0,
                "secondary_icaos": 0, "family_separation_deg": None,
                "secondary_support_ratio": None, "family_count": 0,
                "confidence": None, "enabled": enabled,
                "dominant_family_id": None, "secondary_family_id": None,
                "primary_icaos": 0, "primary_spread_deg": None, "secondary_spread_deg": None,
                "inlier_count": 0, "outlier_count": total_obs,
            }

        # Find the dominant ICAO by observation count and use its median as
        # the primary cluster reference.  This avoids the midpoint problem
        # where a circular weighted mean of two well-separated families
        # lands between them.
        sorted_icaos = sorted(per_icao_median, key=lambda icao: per_icao_count[icao], reverse=True)
        dominant_icao = sorted_icaos[0]
        primary_seed = per_icao_median[dominant_icao]
        if primary_seed is None:
            return {
                "state": "insufficient_data", "reason": "unable_to_compute_primary_center",
                "total_observations": total_obs, "distinct_icaos": len(per_icao_median),
                "primary_observations": 0, "secondary_observations": 0,
                "secondary_icaos": 0, "family_separation_deg": None,
                "secondary_support_ratio": None, "family_count": 0,
                "confidence": None, "enabled": enabled,
                "dominant_family_id": None, "secondary_family_id": None,
                "primary_icaos": 0, "primary_spread_deg": None, "secondary_spread_deg": None,
                "inlier_count": 0, "outlier_count": total_obs,
            }

        # Build primary cluster: all ICAOs with median within tolerance of
        # the dominant-ICAO median.  Iterate once to collect, then recompute
        # the primary centre from only the primary-cluster members.
        primary_icaos: set[str] = set()
        secondary_icaos: set[str] = set()
        primary_count: int = 0
        secondary_count: int = 0
        for icao in per_icao_median:
            delta = abs(_circular_delta_deg(per_icao_median[icao], primary_seed) or 0.0)
            if delta <= self._CONTAMINATION_PRIMARY_TOLERANCE_DEG:
                primary_icaos.add(icao)
                primary_count += per_icao_count[icao]
            else:
                secondary_icaos.add(icao)
                secondary_count += per_icao_count[icao]

        primary_medians = [per_icao_median[icao] for icao in primary_icaos]
        primary_counts = [per_icao_count[icao] for icao in primary_icaos]
        primary_center = _circular_weighted_mean_deg(primary_medians, primary_counts)
        if primary_center is None:
            return {
                "state": "insufficient_data", "reason": "unable_to_compute_primary_center_from_cluster",
                "total_observations": total_obs, "distinct_icaos": len(per_icao_median),
                "primary_observations": primary_count, "secondary_observations": secondary_count,
                "secondary_icaos": len(secondary_icaos), "family_separation_deg": None,
                "secondary_support_ratio": None, "family_count": 1,
                "confidence": None, "enabled": enabled,
                "dominant_family_id": "primary", "secondary_family_id": None,
                "primary_icaos": len(primary_icaos), "primary_spread_deg": None, "secondary_spread_deg": None,
                "inlier_count": primary_count + secondary_count, "outlier_count": max(0, total_obs - (primary_count + secondary_count)),
            }

        computable_obs = sum(per_icao_count.values())
        outlier_count = max(0, total_obs - computable_obs)
        primary_spread = _circular_mad_deg(primary_medians, primary_center)

        secondary_n_icaos = len(secondary_icaos)
        if secondary_n_icaos < self._CONTAMINATION_SECONDARY_MIN_ICAOS:
            state = "multi_family_possible" if secondary_n_icaos else "single_family"
            return {
                "state": state, "reason": f"secondary_icaos_{secondary_n_icaos}_lt_{self._CONTAMINATION_SECONDARY_MIN_ICAOS}",
                "total_observations": total_obs, "distinct_icaos": len(per_icao_median),
                "primary_observations": primary_count, "secondary_observations": secondary_count,
                "secondary_icaos": secondary_n_icaos, "family_separation_deg": None,
                "secondary_support_ratio": round(secondary_count / max(total_obs, 1), 3),
                "family_count": 1, "confidence": round(primary_count / max(total_obs, 1), 3), "enabled": enabled,
                "dominant_family_id": "primary", "secondary_family_id": None,
                "primary_icaos": len(primary_icaos), "primary_spread_deg": primary_spread, "secondary_spread_deg": None,
                "inlier_count": primary_count + secondary_count, "outlier_count": outlier_count,
            }

        if secondary_count < self._CONTAMINATION_SECONDARY_MIN_OBS:
            return {
                "state": "multi_family_possible", "reason": f"secondary_observations_{secondary_count}_lt_{self._CONTAMINATION_SECONDARY_MIN_OBS}",
                "total_observations": total_obs, "distinct_icaos": len(per_icao_median),
                "primary_observations": primary_count, "secondary_observations": secondary_count,
                "secondary_icaos": secondary_n_icaos, "family_separation_deg": None,
                "secondary_support_ratio": round(secondary_count / max(total_obs, 1), 3),
                "family_count": 1, "confidence": round(primary_count / max(total_obs, 1), 3), "enabled": enabled,
                "dominant_family_id": "primary", "secondary_family_id": None,
                "primary_icaos": len(primary_icaos), "primary_spread_deg": primary_spread, "secondary_spread_deg": None,
                "inlier_count": primary_count + secondary_count, "outlier_count": outlier_count,
            }

        support_ratio = secondary_count / max(total_obs, 1)
        if support_ratio < self._CONTAMINATION_SECONDARY_SUPPORT_RATIO:
            return {
                "state": "multi_family_possible", "reason": f"secondary_support_ratio_{support_ratio:.3f}_lt_{self._CONTAMINATION_SECONDARY_SUPPORT_RATIO}",
                "total_observations": total_obs, "distinct_icaos": len(per_icao_median),
                "primary_observations": primary_count, "secondary_observations": secondary_count,
                "secondary_icaos": secondary_n_icaos, "family_separation_deg": None,
                "secondary_support_ratio": round(support_ratio, 3),
                "family_count": 1, "confidence": round(primary_count / max(total_obs, 1), 3), "enabled": enabled,
                "dominant_family_id": "primary", "secondary_family_id": None,
                "primary_icaos": len(primary_icaos), "primary_spread_deg": primary_spread, "secondary_spread_deg": None,
                "inlier_count": primary_count + secondary_count, "outlier_count": outlier_count,
            }

        secondary_medians = [per_icao_median[icao] for icao in secondary_icaos]
        secondary_counts = [per_icao_count[icao] for icao in secondary_icaos]
        secondary_center = _circular_weighted_mean_deg(secondary_medians, secondary_counts)
        if secondary_center is None:
            return {
                "state": "multi_family_possible", "reason": "secondary_center_not_computable",
                "total_observations": total_obs, "distinct_icaos": len(per_icao_median),
                "primary_observations": primary_count, "secondary_observations": secondary_count,
                "secondary_icaos": secondary_n_icaos, "family_separation_deg": None,
                "secondary_support_ratio": round(support_ratio, 3),
                "family_count": 1, "confidence": round(primary_count / max(total_obs, 1), 3), "enabled": enabled,
                "dominant_family_id": "primary", "secondary_family_id": None,
                "primary_icaos": len(primary_icaos), "primary_spread_deg": primary_spread, "secondary_spread_deg": None,
                "inlier_count": primary_count + secondary_count, "outlier_count": outlier_count,
            }

        family_sep = abs(_circular_delta_deg(secondary_center, primary_center) or 0.0)
        if family_sep < self._CONTAMINATION_FAMILY_SEPARATION_DEG:
            return {
                "state": "single_family", "reason": f"family_separation_{family_sep:.1f}deg_lt_{self._CONTAMINATION_FAMILY_SEPARATION_DEG}deg",
                "total_observations": total_obs, "distinct_icaos": len(per_icao_median),
                "primary_observations": primary_count, "secondary_observations": secondary_count,
                "secondary_icaos": secondary_n_icaos, "family_separation_deg": round(family_sep, 1),
                "secondary_support_ratio": round(support_ratio, 3),
                "family_count": 1, "confidence": round(primary_count / max(total_obs, 1), 3), "enabled": enabled,
                "dominant_family_id": "primary", "secondary_family_id": None,
                "primary_icaos": len(primary_icaos), "primary_spread_deg": primary_spread, "secondary_spread_deg": None,
                "inlier_count": primary_count + secondary_count, "outlier_count": outlier_count,
            }

        secondary_spread = _circular_mad_deg(secondary_medians, secondary_center)
        if secondary_spread is not None and secondary_spread > 30.0:
            return {
                "state": "single_family", "reason": f"secondary_incoherent_spread_{secondary_spread:.1f}deg",
                "total_observations": total_obs, "distinct_icaos": len(per_icao_median),
                "primary_observations": primary_count, "secondary_observations": secondary_count,
                "secondary_icaos": secondary_n_icaos, "family_separation_deg": round(family_sep, 1),
                "secondary_support_ratio": round(support_ratio, 3),
                "family_count": 1, "confidence": round(primary_count / max(total_obs, 1), 3), "enabled": enabled,
                "dominant_family_id": "primary", "secondary_family_id": None,
                "primary_icaos": len(primary_icaos), "primary_spread_deg": primary_spread, "secondary_spread_deg": secondary_spread,
                "inlier_count": primary_count + secondary_count, "outlier_count": outlier_count,
            }

        separation_conf = min(1.0, family_sep / max(self._CONTAMINATION_FAMILY_SEPARATION_DEG, 1.0))
        support_conf = min(1.0, support_ratio / max(self._CONTAMINATION_SECONDARY_SUPPORT_RATIO, 0.001))
        icao_conf = min(1.0, secondary_n_icaos / max(float(self._CONTAMINATION_SECONDARY_MIN_ICAOS), 1.0))
        contamination_confidence = round(min(separation_conf, support_conf, icao_conf), 3)

        return {
            "state": "contaminated", "reason": f"secondary_family_detected_sep_{family_sep:.1f}deg_{secondary_n_icaos}icaos",
            "total_observations": total_obs, "distinct_icaos": len(per_icao_median),
            "primary_observations": primary_count, "secondary_observations": secondary_count,
            "secondary_icaos": secondary_n_icaos, "family_separation_deg": round(family_sep, 1),
            "secondary_support_ratio": round(support_ratio, 3),
            "family_count": 2, "confidence": contamination_confidence, "enabled": enabled,
            "dominant_family_id": "primary", "secondary_family_id": "secondary",
            "primary_icaos": len(primary_icaos), "primary_spread_deg": primary_spread, "secondary_spread_deg": secondary_spread,
            "inlier_count": primary_count + secondary_count, "outlier_count": outlier_count,
        }

    def _evaluate_phase_authority_gates_locked(self, iid: int, sync: LiveSyncState | None) -> dict:
        gates: dict[str, dict] = {}
        if sync is None:
            gates["phase_basis_supported"] = _gate_value(False, "sync_state_absent")
            gates["phase_anchor_age_fresh"] = _gate_value(None, "insufficient_data")
            gates["population_validated"] = _gate_value(None, "insufficient_data")
            gates["phase_state_trusted"] = _gate_value(False, "phase_state_unavailable")
            return {"phase_ready": False, "gates": gates, "phase_basis": "sweep_epoch_only"}

        # Derive phase_basis from typed field or anchor state.
        typed_phase_basis = str(getattr(sync, "phase_basis", "") or "")
        if typed_phase_basis in {"sweep_epoch_only", "anchor_relative", "geographic"}:
            phase_basis = typed_phase_basis
        elif getattr(sync, "phase_anchor_icao", None) and str(getattr(sync, "phase_anchor_status", "") or "") in {"selected", "anchor_only"}:
            phase_basis = "anchor_relative"
        else:
            phase_basis = "sweep_epoch_only"

        gates["phase_basis_supported"] = _gate_value(
            phase_basis in {"anchor_relative", "geographic"},
            None if phase_basis in {"anchor_relative", "geographic"} else "phase_basis_not_supported",
        )

        # Freshness gate: use typed phase_anchor_age_s directly.
        if phase_basis in {"anchor_relative", "geographic"}:
            phase_anchor_age_s = getattr(sync, "phase_anchor_age_s", None)
            if phase_anchor_age_s is not None:
                anchor_fresh = float(phase_anchor_age_s) < _PHASE_FRESH_MAX_AGE_S
            else:
                anchor_fresh = False  # missing age blocks phase authority
        else:
            anchor_fresh = None  # not applicable
        gates["phase_anchor_age_fresh"] = _gate_value(
            anchor_fresh,
            None if anchor_fresh is not False else "anchor_age_stale_or_missing",
        )

        # Fresh evidence gate: requires recent sync-driving/anchor-validation evidence
        # for anchor/geographic phase to be considered current.
        if phase_basis in {"anchor_relative", "geographic"}:
            phase_evidence_age_s = None
            if _is_finite_number(getattr(sync, "last_sync_driving_fit_observation_age_s", None)):
                phase_evidence_age_s = float(getattr(sync, "last_sync_driving_fit_observation_age_s"))
            elif _is_finite_number(getattr(sync, "anchor_last_validation_age_s", None)):
                phase_evidence_age_s = float(getattr(sync, "anchor_last_validation_age_s"))
            burst_rows_absence_reason = str(getattr(sync, "burst_rows_absence_reason", "") or "")
            explicit_stale_absence = burst_rows_absence_reason in {"no_burst_sync_rows", "burst_rows_stale"}
            if phase_evidence_age_s is not None:
                phase_evidence_fresh = phase_evidence_age_s <= _PHASE_FRESH_MAX_AGE_S
            elif explicit_stale_absence:
                phase_evidence_fresh = False
            else:
                phase_evidence_fresh = None
        else:
            phase_evidence_fresh = None
        gates["phase_evidence_fresh"] = _gate_value(
            phase_evidence_fresh,
            None if phase_evidence_fresh is not False else "stale_phase_evidence",
        )

        # Population validation gate.
        pop_state = str(getattr(sync, "population_validation_state", "") or "")
        if pop_state == "pass":
            pop_gate = _gate_value(True, None)
        elif pop_state == "fail":
            pop_gate = _gate_value(False, "population_validation_failed")
        elif pop_state == "disabled":
            # Intentionally non-blocking: RADAR_SYNC_POPULATION_MONITOR_ENABLED=False
            # is an explicit rollback / degraded-mode setting where phase authority
            # is allowed to proceed without population validation.  This is a
            # conscious operator choice, not a missing implementation.  See test
            # test_population_validation_disabled_allows_phase_authority in
            # test_stage3r_handoff.py for the contract.
            pop_gate = _gate_value(None, "population_monitor_disabled")  # non-blocking
        else:
            pop_gate = _gate_value(None, "population_validation_unavailable")  # insufficient_data, empty, None
        gates["population_validated"] = pop_gate

        # Anchor status gate — only for anchor-based phase.
        if phase_basis in {"anchor_relative", "geographic"}:
            anchor_status = str(getattr(sync, "phase_anchor_status", "") or "")
            blocked_statuses = {"population_demoted", "stale_anchor", "no_anchor"}
            if anchor_status in blocked_statuses:
                gates["phase_anchor_status_ok"] = _gate_value(False, f"anchor_status_{anchor_status}")
            elif anchor_status:
                gates["phase_anchor_status_ok"] = _gate_value(True, None)
            else:
                gates["phase_anchor_status_ok"] = _gate_value(None, "anchor_status_unknown")

        trusted = str(getattr(sync, "phase_status", "") or "") == "trusted"
        if phase_basis in {"anchor_relative", "geographic"} and phase_evidence_fresh is False:
            trusted = False
        gates["phase_state_trusted"] = _gate_value(trusted, None if trusted else "phase_untrusted")

        c_state = str(getattr(sync, "contamination_state", "") or "")
        if c_state in {"multi_family_possible", "contaminated"}:
            gates["phase_not_contaminated"] = _gate_value(False, f"phase_family_{c_state}")
        elif c_state == "disabled":
            gates["phase_not_contaminated"] = _gate_value(None, "contamination_detection_disabled")
        elif c_state == "insufficient_data":
            gates["phase_not_contaminated"] = _gate_value(None, "contamination_insufficient_data")
        elif c_state == "single_family":
            gates["phase_not_contaminated"] = _gate_value(True, "single_family")
        else:
            gates["phase_not_contaminated"] = _gate_value(False, "invalid_contamination_state")

        ready = all(v["passed"] is not False for v in gates.values())
        blocking_gate = None
        if not ready:
            for gate_name, gv in gates.items():
                if gv["passed"] is False:
                    blocking_gate = {"gate": gate_name, "reason": gv.get("reason", "unknown")}
                    break
        return {"phase_ready": bool(ready), "gates": gates, "phase_basis": phase_basis, "blocking_gate": blocking_gate}

    def _set_handoff_state_locked(
        self,
        iid: int,
        sync: LiveSyncState,
        *,
        handoff_state: str,
        handoff_reason: str,
        handoff_gate_failures: dict,
        period_authority: str,
        sync_authority: str,
        phase_authority: str,
    ) -> None:
        previous = str(getattr(sync, "handoff_state", "") or "")
        prev_authority = str(getattr(sync, "period_authority", "") or "")
        if previous != handoff_state:
            now_ts = time.time()
            sync.last_handoff_transition_ts = now_ts
            log.info(
                "radar_sync_handoff_transition iid=%s old_state=%s new_state=%s reason=%s",
                iid,
                previous or "unset",
                handoff_state,
                handoff_reason,
            )
        if prev_authority != period_authority:
            now_ts = time.time()
            transition = {
                "ts": now_ts,
                "from": prev_authority or "unset",
                "to": period_authority,
                "reason": handoff_reason,
            }
            self._period_authority_transitions.setdefault(iid, [])
            self._period_authority_transitions[iid].append(transition)
            log.info(
                "radar_period_authority_transition iid=%s from=%s to=%s reason=%s",
                iid,
                transition["from"],
                transition["to"],
                transition["reason"],
            )
        sync.handoff_state = handoff_state
        sync.handoff_reason = handoff_reason
        sync.handoff_gate_failures = handoff_gate_failures
        sync.period_authority = period_authority
        sync.sync_authority = sync_authority
        sync.phase_authority = phase_authority

    def _apply_go_handoff_state_locked(self, iid: int) -> None:
        sync = self._live_sync_states.get(iid)
        if sync is None or str(getattr(sync, "source", "") or "") != "go_frame_sync":
            return
        contract_error = self._go_operational_contract_error_by_iid.get(iid)
        if contract_error:
            sync.usable = False
            sync.holdover = False
            sync.go_operational_enabled = False
            sync.go_operational_active = False
            sync.blocking_gate = "go_operational.contract_valid"
            sync.phase_basis = "unavailable"
            sync.phase_is_absolute = False
            sync.phase_absolute_available = False
            self._go_operational_by_iid[iid] = False
            self._set_handoff_state_locked(
                iid,
                sync,
                handoff_state="UNAVAILABLE",
                handoff_reason=contract_error,
                handoff_gate_failures={},
                period_authority="unavailable",
                sync_authority="unavailable",
                phase_authority="unavailable",
            )
            return
        operational = self._go_operational_contract_by_iid.get(iid)
        if isinstance(operational, dict):
            sync.usable = bool(operational["usable"])
            sync.holdover = bool(operational["holdover"])
            sync.go_operational_enabled = bool(operational["owner_enabled"])
            sync.go_operational_active = bool(operational["operational"])
            sync.blocking_gate = operational.get("readiness_blocking_gate")
            self._go_operational_by_iid[iid] = bool(operational["operational"])
            sync.phase_basis = str(operational["phase_basis"])
            sync.phase_is_absolute = False
            sync.phase_absolute_available = False
            self._set_handoff_state_locked(
                iid,
                sync,
                handoff_state=str(operational["handoff_state"]),
                handoff_reason=str(operational["readiness_reason"]),
                handoff_gate_failures={},
                period_authority=str(operational["period_authority"]),
                sync_authority=str(operational["sync_authority"]),
                phase_authority=str(operational["phase_authority"]),
            )
            return
        py_gates = self._evaluate_python_base_validity_gates_locked(iid)
        go_gates = self._evaluate_go_readiness_gates_locked(iid, py_gates.get("python_base_period_s"))
        phase_eval = self._evaluate_phase_authority_gates_locked(iid, sync)
        failures = {
            "python_base": py_gates["gates"],
            "go_readiness": go_gates["gates"],
            "phase_readiness": phase_eval["gates"],
        }
        readiness_source = dict(self._go_sync_states_by_iid.get(iid) or {})
        readiness_source.update(vars(sync))
        readiness_source["handoff_gate_failures"] = failures
        typed_readiness = build_stage10_readiness(readiness_source)
        sync.period_readiness = typed_readiness["period"]
        sync.phase_readiness = typed_readiness["phase"]
        if phase_eval.get("blocking_gate"):
            sync.phase_blocking_gate = phase_eval["blocking_gate"]["gate"]
            sync.phase_blocking_reason = phase_eval["blocking_gate"]["reason"]
        else:
            sync.phase_blocking_gate = None
            sync.phase_blocking_reason = None
        sync.blocking_gate = None
        sync.go_operational_enabled = False
        sync.go_operational_active = False
        import config as _cfg
        _go_operational_enabled = bool(getattr(_cfg, "RADAR_SYNC_GO_REFINER_OPERATIONAL", False))
        sync.go_operational_enabled = _go_operational_enabled
        sync.go_operational_promotion_threshold = _GO_OPERATIONAL_PROMOTION_CONSECUTIVE
        sync.go_operational_ready_streak = int(self._go_operational_ready_streak_by_iid.get(iid, 0) or 0)
        sync.go_operational_hysteresis_decision = "blocked"
        sync.go_operational_soft_failure_until_ts = None
        sync.go_operational_soft_failure_remaining_s = None
        sync.go_operational_soft_failure_active = False
        sync.go_operational_soft_failure_reason = None

        def _first_blocking_reason(gates: dict, default_reason: str) -> tuple[str, str]:
            for gate_name, gate_state in gates.items():
                if gate_state.get("passed") is False:
                    return gate_name, str(gate_state.get("reason") or gate_name)
            return "unknown", default_reason

        def _apply_state(
            *,
            handoff_state: str,
            handoff_reason: str,
            period_authority: str,
            sync_authority: str,
            phase_authority: str,
            blocking_gate: str | None = None,
            operational_active: bool = False,
        ) -> None:
            now_state_ts = time.time()
            streak_started_ts = self._go_operational_ready_streak_started_ts_by_iid.get(iid)
            streak = int(self._go_operational_ready_streak_by_iid.get(iid, 0) or 0)
            soft_until = self._go_operational_soft_failure_until_by_iid.get(iid)
            sync.blocking_gate = blocking_gate
            sync.go_operational_active = operational_active
            sync.go_operational_ready_streak = streak
            sync.go_operational_promotion_threshold = _GO_OPERATIONAL_PROMOTION_CONSECUTIVE
            sync.go_operational_ready_streak_age_s = (
                max(0.0, now_state_ts - float(streak_started_ts))
                if streak_started_ts is not None else None
            )
            sync.go_operational_soft_failure_until_ts = (
                float(soft_until) if soft_until is not None else None
            )
            sync.go_operational_soft_failure_active = bool(
                soft_until is not None and now_state_ts < float(soft_until)
            )
            sync.go_operational_soft_failure_remaining_s = (
                max(0.0, float(soft_until) - now_state_ts)
                if soft_until is not None and now_state_ts < float(soft_until)
                else None
            )
            self._set_handoff_state_locked(
                iid, sync,
                handoff_state=handoff_state,
                handoff_reason=handoff_reason,
                handoff_gate_failures=failures,
                period_authority=period_authority,
                sync_authority=sync_authority,
                phase_authority=phase_authority,
            )

        # Step 1: Python must have a valid base period.
        if not py_gates["base_period_valid"]:
            gate_name, reason = _first_blocking_reason(py_gates["gates"], "missing_python_base_period")
            sync.usable = False
            self._go_operational_by_iid[iid] = False
            prev_streak = int(self._go_operational_ready_streak_by_iid.get(iid, 0) or 0)
            self._go_operational_ready_streak_by_iid[iid] = 0
            self._go_operational_ready_streak_started_ts_by_iid.pop(iid, None)
            self._go_operational_soft_failure_until_by_iid.pop(iid, None)
            now_ts = time.time()
            sync.go_operational_last_not_ready_ts = now_ts
            if prev_streak > 0:
                sync.go_operational_streak_reset_reason = reason
                sync.go_operational_streak_reset_gate = gate_name
                sync.go_operational_streak_reset_handoff_reason = reason
                sync.go_operational_hysteresis_decision = "reset"
            else:
                sync.go_operational_hysteresis_decision = "blocked"
            _apply_state(
                handoff_state="BOOTSTRAPPING_PY",
                handoff_reason=reason,
                period_authority="py_bootstrap",
                sync_authority="py_bootstrap",
                phase_authority="py_bootstrap",
                blocking_gate=gate_name,
            )
            return

        go_sync = self._go_sync_states_by_iid.get(iid)
        go_present = go_sync is not None
        go_holdover = bool((go_sync or {}).get("holdover", False))

        # Step 2: Go sync not yet present.
        if not go_present:
            sync.usable = False
            self._go_operational_by_iid[iid] = False
            prev_streak = int(self._go_operational_ready_streak_by_iid.get(iid, 0) or 0)
            self._go_operational_ready_streak_by_iid[iid] = 0
            self._go_operational_ready_streak_started_ts_by_iid.pop(iid, None)
            self._go_operational_soft_failure_until_by_iid.pop(iid, None)
            now_ts = time.time()
            sync.go_operational_last_not_ready_ts = now_ts
            if prev_streak > 0:
                sync.go_operational_streak_reset_reason = "go_sync_absent"
                sync.go_operational_streak_reset_gate = "go_state_present"
                sync.go_operational_streak_reset_handoff_reason = "go_sync_absent"
                sync.go_operational_hysteresis_decision = "reset"
            else:
                sync.go_operational_hysteresis_decision = "blocked"
            _apply_state(
                handoff_state="BASE_PERIOD_READY",
                handoff_reason="go_sync_absent",
                period_authority="py_base",
                sync_authority="py_bootstrap",
                phase_authority="py_bootstrap",
                blocking_gate="go_state_present",
            )
            return

        # Step 3: Go is in holdover — previously valid operational state temporarily lost.
        if go_holdover:
            sync.usable = False
            self._go_operational_by_iid[iid] = False
            prev_streak = int(self._go_operational_ready_streak_by_iid.get(iid, 0) or 0)
            self._go_operational_ready_streak_by_iid[iid] = 0
            self._go_operational_ready_streak_started_ts_by_iid.pop(iid, None)
            self._go_operational_soft_failure_until_by_iid.pop(iid, None)
            now_ts = time.time()
            sync.go_operational_last_not_ready_ts = now_ts
            if prev_streak > 0:
                sync.go_operational_streak_reset_reason = "go_holdover"
                sync.go_operational_streak_reset_gate = "go_not_holdover"
                sync.go_operational_streak_reset_handoff_reason = "go_holdover"
                sync.go_operational_hysteresis_decision = "reset"
            else:
                sync.go_operational_hysteresis_decision = "blocked"
            _apply_state(
                handoff_state="HOLDOVER",
                handoff_reason="go_holdover",
                period_authority="holdover",
                sync_authority="holdover",
                phase_authority="holdover",
                blocking_gate="go_not_holdover",
            )
            return

        # Step 4: Check whether Go base agrees with Python base.
        # UNTRUSTED only when Go has a *valid* base that *disagrees* with Python — this
        # implies Go is producing incorrect period estimates.  If Go has no valid base yet
        # (hasn't accepted Python's base), that is a "not yet ready" situation → Step 5.
        go_base_valid = go_gates["gates"].get("go_mirrored_base_period_valid", {}).get("passed")
        go_base_agrees = go_gates["gates"].get("go_base_agrees_with_python_base", {}).get("passed")
        if go_base_valid is True and go_base_agrees is False:
            gate_name, reason = _first_blocking_reason(go_gates["gates"], "go_base_disagrees_with_python_base")
            sync.usable = False
            self._go_operational_by_iid[iid] = False
            prev_streak = int(self._go_operational_ready_streak_by_iid.get(iid, 0) or 0)
            self._go_operational_ready_streak_by_iid[iid] = 0
            self._go_operational_ready_streak_started_ts_by_iid.pop(iid, None)
            self._go_operational_soft_failure_until_by_iid.pop(iid, None)
            now_ts = time.time()
            sync.go_operational_last_not_ready_ts = now_ts
            if prev_streak > 0:
                sync.go_operational_streak_reset_reason = reason
                sync.go_operational_streak_reset_gate = gate_name
                sync.go_operational_streak_reset_handoff_reason = reason
                sync.go_operational_hysteresis_decision = "reset"
            else:
                sync.go_operational_hysteresis_decision = "blocked"
            _apply_state(
                handoff_state="UNTRUSTED",
                handoff_reason=reason,
                period_authority="py_base",
                sync_authority="py_bootstrap",
                phase_authority="py_bootstrap",
                blocking_gate=gate_name,
            )
            return

        # Step 5: Go base accepted (valid + agrees) but refinement gates not yet
        # satisfied → GO_REFINING.  If Go has no valid base yet → BASE_PERIOD_READY.
        ready_streak = int(self._go_operational_ready_streak_by_iid.get(iid, 0) or 0)
        soft_failure_until = float(self._go_operational_soft_failure_until_by_iid.get(iid, 0.0) or 0.0)
        now_ts = time.time()

        hard_blocking_gate = None
        hard_failure = False
        if not go_gates["go_ready"]:
            for gate_name, gate_state in go_gates["gates"].items():
                if gate_state.get("passed") is False:
                    hard_blocking_gate = gate_name
                    hard_failure = gate_name in {
                        "go_sync_state_usable",
                        "go_not_holdover",
                        "go_base_agrees_with_python_base",
                        "go_mirrored_base_period_valid",
                        "go_effective_period_finite_positive",
                        "go_contamination_state",
                        "go_refined_state_operational",
                    }
                    break

        go_base_accepted = go_base_valid is True and go_base_agrees is True
        if not go_gates["go_ready"]:
            gate_name, reason = _first_blocking_reason(go_gates["gates"], "go_not_ready")
            prev_streak = int(self._go_operational_ready_streak_by_iid.get(iid, 0) or 0)
            self._go_operational_ready_streak_by_iid[iid] = 0
            self._go_operational_ready_streak_started_ts_by_iid.pop(iid, None)
            sync.go_operational_last_not_ready_ts = now_ts
            if prev_streak > 0:
                sync.go_operational_streak_reset_reason = reason
                sync.go_operational_streak_reset_gate = gate_name
                sync.go_operational_streak_reset_handoff_reason = reason
                sync.go_operational_hysteresis_decision = "reset"
            else:
                sync.go_operational_hysteresis_decision = "blocked"
            if hard_failure:
                self._go_operational_soft_failure_until_by_iid.pop(iid, None)
            elif self._go_operational_by_iid.get(iid, False):
                if soft_failure_until <= now_ts:
                    soft_failure_until = now_ts + _GO_OPERATIONAL_SOFT_FAILURE_HOLD_S
                    self._go_operational_soft_failure_until_by_iid[iid] = soft_failure_until
                if now_ts < soft_failure_until:
                    sync.usable = True
                    self._go_operational_by_iid[iid] = True
                    sync.go_operational_hysteresis_decision = "soft_hold"
                    sync.go_operational_soft_failure_active = True
                    sync.go_operational_soft_failure_until_ts = soft_failure_until
                    sync.go_operational_soft_failure_remaining_s = max(0.0, soft_failure_until - now_ts)
                    sync.go_operational_soft_failure_reason = reason
                    phase_authority = "go_runtime" if phase_eval["phase_ready"] else "py_anchor_relative"
                    _apply_state(
                        handoff_state="GO_REFINED_READY",
                        handoff_reason=f"go_soft_failure_holdover:{reason}",
                        period_authority="go_refined",
                        sync_authority="go_runtime",
                        phase_authority=phase_authority,
                        blocking_gate=gate_name,
                        operational_active=True,
                    )
                    return
            if go_base_accepted:
                sync.usable = False
                self._go_operational_by_iid[iid] = False
                _apply_state(
                    handoff_state="GO_REFINING",
                    handoff_reason=reason,
                    period_authority="py_base",
                    sync_authority="py_bootstrap",
                    phase_authority="py_bootstrap",
                    blocking_gate=gate_name,
                )
            else:
                # Go present but hasn't yet accepted Python base → BASE_PERIOD_READY.
                sync.usable = False
                self._go_operational_by_iid[iid] = False
                _apply_state(
                    handoff_state="BASE_PERIOD_READY",
                    handoff_reason=reason,
                    period_authority="py_base",
                    sync_authority="py_bootstrap",
                    phase_authority="py_bootstrap",
                    blocking_gate=gate_name,
                )
            return

        # Step 6: All Go gates pass. Operational flag determines whether Go is used.
        self._go_operational_soft_failure_until_by_iid.pop(iid, None)
        sync.go_operational_soft_failure_active = False
        sync.go_operational_soft_failure_until_ts = None
        sync.go_operational_soft_failure_remaining_s = None
        sync.go_operational_soft_failure_reason = None
        if not _go_operational_enabled:
            sync.usable = False
            self._go_operational_by_iid[iid] = False
            self._go_operational_ready_streak_by_iid[iid] = 0
            self._go_operational_ready_streak_started_ts_by_iid.pop(iid, None)
            sync.go_operational_last_not_ready_ts = now_ts
            sync.go_operational_hysteresis_decision = "blocked"
            _apply_state(
                handoff_state="GO_REFINED_READY",
                handoff_reason="go_ready_flag_disabled",
                period_authority="py_base",
                sync_authority="py_bootstrap",
                phase_authority="py_bootstrap",
            )
            return

        ready_streak += 1
        if ready_streak == 1:
            self._go_operational_ready_streak_started_ts_by_iid[iid] = now_ts
        sync.go_operational_last_ready_ts = now_ts
        self._go_operational_ready_streak_by_iid[iid] = ready_streak
        if ready_streak < _GO_OPERATIONAL_PROMOTION_CONSECUTIVE:
            sync.usable = False
            self._go_operational_by_iid[iid] = False
            sync.go_operational_hysteresis_decision = "pending"
            _apply_state(
                handoff_state="GO_REFINED_READY",
                handoff_reason="go_ready_pending_hysteresis",
                period_authority="py_base",
                sync_authority="py_bootstrap",
                phase_authority="py_bootstrap",
                blocking_gate="go_readiness_hysteresis",
            )
            return

        # Operational: Go is period authority. Phase authority is separate.
        sync.usable = True
        self._go_operational_by_iid[iid] = True
        sync.go_operational_hysteresis_decision = "promoted"
        phase_authority = "go_runtime" if phase_eval["phase_ready"] else "py_anchor_relative"
        _apply_state(
            handoff_state="GO_REFINED_READY",
            handoff_reason="go_runtime_operational",
            period_authority="go_refined",
            sync_authority="go_runtime",
            phase_authority=phase_authority,
            operational_active=True,
        )
        sync.go_operational_ready_streak = int(self._go_operational_ready_streak_by_iid.get(iid, 0) or 0)
        streak_started_ts = self._go_operational_ready_streak_started_ts_by_iid.get(iid)
        sync.go_operational_ready_streak_age_s = (
            max(0.0, now_ts - float(streak_started_ts))
            if streak_started_ts is not None else None
        )

    @staticmethod
    def _normalise_go_track_observation(entry: dict) -> dict | None:
        return _normalise_go_track_observation_helper(entry)

    _GoSweepFrame = _DiagGoSweepFrame

    @staticmethod
    def _normalise_go_sweep_frame(entry: dict) -> "RadarState._GoSweepFrame | None":
        return _normalise_go_sweep_frame_helper(entry)

    @staticmethod
    def _go_sweep_frame_signature(frames: list) -> tuple:
        return _go_sweep_frame_signature_helper(frames)

    def _store_go_sweep_frame_locked(self, iid: int, frame) -> None:
        buf = self._go_sweep_frames_by_iid.setdefault(
            iid,
            deque(maxlen=self._GO_SWEEP_FRAMES_MAX),
        )
        for idx, existing in enumerate(buf):
            if int(existing.frame_index) != int(frame.frame_index):
                continue
            if self._go_sweep_frame_signature([existing]) == self._go_sweep_frame_signature([frame]):
                return
            buf[idx] = frame
            self._go_sweep_frames_revision[iid] = self._go_sweep_frames_revision.get(iid, 0) + 1
            return
        buf.append(frame)
        self._go_sweep_frames_revision[iid] = self._go_sweep_frames_revision.get(iid, 0) + 1

    def update_go_frame_ready(self, frame_dict: dict) -> None:
        normalised = self._normalise_go_sweep_frame({
            "iid": frame_dict.get("i"),
            "frame_index": frame_dict.get("fi"),
            "period_s": frame_dict.get("p"),
            "ref_icao": frame_dict.get("rc"),
            "ref_lat": frame_dict.get("rla"),
            "ref_lon": frame_dict.get("rlo"),
            "ref_arrival_us": frame_dict.get("ra"),
            "quality": frame_dict.get("q"),
            "observations": [
                {
                    "icao": obs.get("c"),
                    "lat": obs.get("la"),
                    "lon": obs.get("lo"),
                    "arrival_us": obs.get("a"),
                    "n_replies": obs.get("n"),
                    "position_age_s": obs.get("pa"),
                }
                for obs in (frame_dict.get("obs") or [])
            ],
        })
        if normalised is None:
            return
        with self._lock:
            self._store_go_sweep_frame_locked(normalised.iid, normalised.frame)
            self._go_reference_aircraft_by_iid[normalised.iid] = {
                "status": "SELECTED",
                "ref_icao": normalised.frame.ref_icao,
                "ref_score": None,
                "ref_since_sweep": normalised.frame.frame_index,
                "hysteresis_margin": None,
                "challengers": [],
                "source": "go_frame_ready",
            }

    @staticmethod
    def _normalise_go_evidence_event(entry: dict) -> dict | None:
        return _normalise_go_evidence_event_helper(entry)

    def update_go_burst_fired(self, burst_dict: dict) -> None:
        _common = {
            "iid": burst_dict.get("i"),
            "icao": burst_dict.get("c"),
        }
        entry = self._normalise_go_track_observation({
            **_common,
            "arrival_us": burst_dict.get("cu"),
            "wall_ts": time.time(),
            "signal_dbfs": burst_dict.get("s"),
            "truth_lat": burst_dict.get("la"),
            "truth_lon": burst_dict.get("lo"),
            "position_age_s": burst_dict.get("pa"),
            "association_confidence": 1.0 if burst_dict.get("la") is not None and burst_dict.get("lo") is not None else 0.0,
            "dominant_family": burst_dict.get("df"),
            "family_eligibility": burst_dict.get("fe"),
        })
        if entry is None:
            return
        evidence = self._normalise_go_evidence_event({
            **_common,
            "kind": "burst_fired",
            "arrival_us": burst_dict.get("cu"),
            "simple_centroid_us": burst_dict.get("cs"),
            "weighted_centroid_us": burst_dict.get("cw"),
            "centroid_delta_us": burst_dict.get("cd"),
            "first_reply_us": burst_dict.get("cf"),
            "strongest_reply_us": burst_dict.get("ct"),
            "mid_strong_window_us": burst_dict.get("cm"),
            "last_reply_us": burst_dict.get("cl"),
            "span_us": burst_dict.get("cp"),
            "peak_amplitude": burst_dict.get("pk"),
            "wall_ts": entry["wall_ts"],
            "n_replies": burst_dict.get("n"),
            "signal_dbfs": burst_dict.get("s"),
            "truth_lat": burst_dict.get("la"),
            "truth_lon": burst_dict.get("lo"),
            "position_age_s": burst_dict.get("pa"),
            "association_confidence": entry["association_confidence"],
            "dominant_family": burst_dict.get("df"),
            "family_eligibility": burst_dict.get("fe"),
        })
        with self._lock:
            self._go_track_observations.append(entry)
            if evidence is not None:
                self._go_evidence_events.append(evidence)
        if evidence is not None:
            self._record_go_burst_residual_snapshot(evidence)

    def _go_track_observation_snapshot(self) -> list[dict]:
        return _go_track_observation_snapshot_helper(self)

    def _go_evidence_event_snapshot(self, iid: int | None = None) -> list[dict]:
        return _go_evidence_event_snapshot_helper(self, iid)

    def _go_multi_sync_admission_snapshot(self, iid: int) -> dict | None:
        return _go_multi_sync_admission_snapshot_helper(self, iid)

    def _compute_go_evidence_freshness_locked(
        self,
        iid: int,
        *,
        now_ts: float,
        fit_observation_count: int,
        phase_anchor_icao: str | None,
    ) -> dict:
        live_window_s = float(self._LIVE_SYNC_OBS_RETENTION_S)

        go_evidence = [entry for entry in self._go_evidence_events if int(entry.get("iid", -1)) == iid]
        last_go_evidence_event_ts = None
        if go_evidence:
            last_go_evidence_event_ts = float(go_evidence[-1].get("wall_ts") or 0.0) or None

        burst_rows = list(self._live_burst_timeline_obs.get(iid, ()))
        last_burst_sync_observation_ts = None
        if burst_rows:
            last_burst_sync_observation_ts = float(getattr(burst_rows[-1], "ts", 0.0) or 0.0) or None

        aligned_rows = list(self._live_aligned_burst_obs.get(iid, ()))
        eligible_ts = [
            float(getattr(obs, "ts", 0.0) or 0.0)
            for obs in aligned_rows
            if bool(getattr(obs, "sync_update_eligible", False))
        ]
        last_eligible_ts = max(eligible_ts) if eligible_ts else None
        last_eligible_burst_observation_age_s = (
            max(0.0, now_ts - last_eligible_ts) if last_eligible_ts is not None else None
        )

        evidence_anchor_ts_candidates = [
            ts for ts in (last_go_evidence_event_ts, last_burst_sync_observation_ts, last_eligible_ts)
            if ts is not None
        ]
        latest_evidence_ts = max(evidence_anchor_ts_candidates) if evidence_anchor_ts_candidates else None

        evidence_known = latest_evidence_ts is not None
        evidence_fresh = (
            (now_ts - latest_evidence_ts) <= live_window_s
            if evidence_known else True
        )
        fit_epoch_retained_without_current_evidence = bool(
            fit_observation_count > 0 and evidence_known and not evidence_fresh
        )
        anchor_retained_without_current_evidence = bool(
            phase_anchor_icao and evidence_known and not evidence_fresh
        )

        if last_burst_sync_observation_ts is None:
            burst_rows_absence_reason = (
                "no_display_burst_sync_rows"
                if evidence_known and evidence_fresh
                else "no_burst_sync_rows"
            )
        elif (now_ts - last_burst_sync_observation_ts) > live_window_s:
            burst_rows_absence_reason = "burst_rows_stale"
        else:
            burst_rows_absence_reason = None

        if not evidence_known:
            fit_counters_source = "unknown_no_local_evidence"
        else:
            fit_counters_source = "live_current" if evidence_fresh else "retained"

        fit_epoch_last_observation_age_s = last_eligible_burst_observation_age_s
        if fit_epoch_last_observation_age_s is None and latest_evidence_ts is not None:
            fit_epoch_last_observation_age_s = max(0.0, now_ts - latest_evidence_ts)

        return {
            "last_go_evidence_event_ts": last_go_evidence_event_ts,
            "last_burst_sync_observation_ts": last_burst_sync_observation_ts,
            "last_eligible_burst_observation_age_s": last_eligible_burst_observation_age_s,
            "last_sync_driving_fit_observation_age_s": last_eligible_burst_observation_age_s,
            "fit_epoch_last_observation_age_s": fit_epoch_last_observation_age_s,
            "anchor_last_validation_age_s": (
                max(0.0, now_ts - latest_evidence_ts) if latest_evidence_ts is not None else None
            ),
            "anchor_retained_without_current_evidence": anchor_retained_without_current_evidence,
            "fit_epoch_retained_without_current_evidence": fit_epoch_retained_without_current_evidence,
            "burst_rows_absence_reason": burst_rows_absence_reason,
            "fit_counters_source": fit_counters_source,
            "evidence_fresh": evidence_fresh,
            "evidence_known": evidence_known,
        }

    def _ingest_go_frame_sync_diagnostic_locked(self, iid: int, go_sync: dict) -> None:
        existing = self._live_sync_states.get(iid)
        effective_period_s = go_sync.get("effective_period_s") or go_sync.get("period_s")
        base_period_s = go_sync.get("base_period_s") or effective_period_s
        if effective_period_s is None or base_period_s is None:
            return
        phase_epoch_us = go_sync.get("phase_epoch_us")
        phase_offset_deg = go_sync.get("phase_offset_deg")
        if phase_epoch_us is None or phase_offset_deg is None:
            return
        last_updated = float(go_sync.get("last_updated") or time.time())
        now_ts = time.time()
        previous_phase_anchor_icao = getattr(existing, "phase_anchor_icao", None) if existing is not None else None
        previous_phase_status = str(getattr(existing, "phase_status", "") or "") if existing is not None else None
        previous_phase_basis = str(getattr(existing, "phase_basis", "") or "") if existing is not None else ""
        previous_phase_anchor_since_ts = getattr(existing, "phase_anchor_since_ts", None) if existing is not None else None
        previous_phase_anchor_age_s = None
        if previous_phase_anchor_icao and previous_phase_anchor_since_ts is not None:
            try:
                previous_phase_anchor_age_s = max(0.0, last_updated - float(previous_phase_anchor_since_ts))
            except (TypeError, ValueError):
                previous_phase_anchor_age_s = None

        go_sync_unusable_reason = str(go_sync.get("go_sync_unusable_reason") or "")
        holdover = bool(go_sync.get("holdover", False))
        prev_holdover = bool(getattr(existing, "holdover", False)) if existing is not None else False
        prev_holdover_entered_ts = getattr(existing, "holdover_entered_ts", None) if existing is not None else None
        prev_holdover_last_transition_ts = getattr(existing, "holdover_last_transition_ts", None) if existing is not None else None
        holdover_entered_ts = (
            float(prev_holdover_entered_ts)
            if holdover and prev_holdover and prev_holdover_entered_ts is not None
            else (last_updated if holdover else None)
        )
        holdover_last_transition_ts = (
            last_updated
            if existing is None or holdover != prev_holdover
            else (
                float(prev_holdover_last_transition_ts)
                if prev_holdover_last_transition_ts is not None
                else None
            )
        )
        period_agrees = bool(go_sync.get("go_sync_usable_period_agrees", False))
        strict_gate_pass = bool(go_sync.get("go_sync_usable_strict_gate_pass", False))
        population_state = str(getattr(existing, "population_validation_state", "") or "") if existing is not None else ""
        anchor_status = str(getattr(existing, "phase_anchor_status", "") or "") if existing is not None else ""
        anchor_fresh = previous_phase_anchor_age_s is not None and previous_phase_anchor_age_s <= _PHASE_FRESH_MAX_AGE_S
        previous_anchor_relative = (
            previous_phase_basis == "anchor_relative"
            or (
                previous_phase_anchor_icao is not None
                and anchor_status in {"selected", "anchor_only"}
            )
        )
        retain_anchor = (
            go_sync_unusable_reason == "quality_below_threshold"
            and previous_anchor_relative
            and previous_phase_status == "trusted"
            and previous_phase_anchor_icao is not None
            and anchor_fresh
            and not holdover
            and period_agrees
            and strict_gate_pass
            and population_state != "fail"
            and anchor_status not in {"population_demoted", "stale_anchor", "no_anchor"}
        )
        if retain_anchor:
            phase_anchor_icao = previous_phase_anchor_icao
            phase_anchor_status = anchor_status or "selected"
            phase_anchor_score = float(getattr(existing, "phase_anchor_score", 0.0) or 0.0)
            phase_anchor_obs_count = int(getattr(existing, "phase_anchor_obs_count", 0) or 0)
            phase_anchor_spread_deg = getattr(existing, "phase_anchor_spread_deg", None)
            phase_anchor_since_ts = previous_phase_anchor_since_ts
            phase_basis = "anchor_relative"
            phase_status = "provisional"
            phase_anchor_retention_reason = "transient_go_quality_below_threshold"
            phase_anchor_clear_reason = None
            phase_basis_override_reason = "retained_anchor_relative_due_to_transient_go_quality"
            last_phase_anchor_clear_ts = getattr(existing, "last_phase_anchor_clear_ts", None) if existing is not None else None
            go_sync_unusable_reason_at_clear = getattr(existing, "go_sync_unusable_reason_at_clear", None) if existing is not None else None
        else:
            phase_anchor_icao = None
            phase_anchor_status = "no_anchor"
            phase_anchor_score = 0.0
            phase_anchor_obs_count = 0
            phase_anchor_spread_deg = None
            phase_anchor_since_ts = None
            phase_basis = "sweep_epoch_only"
            phase_anchor_retention_reason = None
            last_phase_anchor_clear_ts = getattr(existing, "last_phase_anchor_clear_ts", None) if existing is not None else None
            go_sync_unusable_reason_at_clear = getattr(existing, "go_sync_unusable_reason_at_clear", None) if existing is not None else None
            if previous_phase_anchor_icao:
                phase_status = "untrusted"
                if holdover:
                    phase_anchor_clear_reason = "holdover"
                elif not period_agrees:
                    phase_anchor_clear_reason = "period_disagreement"
                elif not anchor_fresh:
                    phase_anchor_clear_reason = "stale_anchor"
                elif population_state == "fail" or anchor_status == "population_demoted":
                    phase_anchor_clear_reason = "population_demoted"
                elif go_sync_unusable_reason:
                    phase_anchor_clear_reason = (
                        "quality_below_threshold"
                        if go_sync_unusable_reason == "quality_below_threshold"
                        else "go_sync_unusable"
                    )
                else:
                    phase_anchor_clear_reason = "serialization_fallback"
                phase_basis_override_reason = "anchor_cleared_to_sweep_epoch_only"
                last_phase_anchor_clear_ts = last_updated
                go_sync_unusable_reason_at_clear = go_sync_unusable_reason or None
            else:
                phase_status = previous_phase_status or None
                phase_anchor_clear_reason = "no_anchor"
                phase_basis_override_reason = "serialization_fallback_no_anchor"

        evidence_diag = self._compute_go_evidence_freshness_locked(
            iid,
            now_ts=now_ts,
            fit_observation_count=int(go_sync.get("fit_observation_count") or 0),
            phase_anchor_icao=phase_anchor_icao,
        )
        if bool(evidence_diag.get("evidence_known", False)) and not evidence_diag.get("evidence_fresh", False):
            # Keep retained diagnostics, but do not allow stale evidence to appear
            # as live-trusted/usable for authority or handoff promotion.
            go_sync["usable"] = False
            go_sync["go_sync_unusable_reason"] = "stale_go_evidence"
            go_sync["go_sync_usable_quality_ok"] = False
            go_sync["go_sync_usable_strict_gate_pass"] = False
            phase_status = "untrusted"
            if phase_anchor_icao is not None:
                phase_anchor_clear_reason = phase_anchor_clear_reason or "stale_go_evidence"
                phase_basis_override_reason = "anchor_retained_stale_go_evidence"

        go_sync.update({
            "last_go_evidence_event_ts": evidence_diag.get("last_go_evidence_event_ts"),
            "last_burst_sync_observation_ts": evidence_diag.get("last_burst_sync_observation_ts"),
            "last_eligible_burst_observation_age_s": evidence_diag.get("last_eligible_burst_observation_age_s"),
            "last_sync_driving_fit_observation_age_s": evidence_diag.get("last_sync_driving_fit_observation_age_s"),
            "fit_epoch_last_observation_age_s": evidence_diag.get("fit_epoch_last_observation_age_s"),
            "anchor_last_validation_age_s": evidence_diag.get("anchor_last_validation_age_s"),
            "anchor_retained_without_current_evidence": evidence_diag.get("anchor_retained_without_current_evidence"),
            "fit_epoch_retained_without_current_evidence": evidence_diag.get("fit_epoch_retained_without_current_evidence"),
            "burst_rows_absence_reason": evidence_diag.get("burst_rows_absence_reason"),
            "fit_counters_source": evidence_diag.get("fit_counters_source"),
        })
        self._live_sync_states[iid] = LiveSyncState(
            iid=iid,
            period_s=float(effective_period_s),
            phase_epoch_us=float(phase_epoch_us),
            phase_offset_deg=float(phase_offset_deg),
            sync_quality=float(go_sync.get("sync_quality") or 0.0),
            sync_jitter_deg=float(go_sync.get("sync_jitter_deg") or 5.0),
            last_sync_update_ts=last_updated,
            source="go_frame_sync",
            usable=False,
            residual_ema_deg=float(go_sync.get("residual_ema_deg") or 5.0),
            n_sync_frames=int(go_sync.get("n_sync_frames") or 0),
            n_rejected_frames=int(go_sync.get("n_rejected_frames") or 0),
            last_residual_deg=float(go_sync.get("last_residual_deg") or 0.0),
            holdover=holdover,
            period_base_s=float(base_period_s),
            fit_total_observations=int(go_sync.get("fit_observation_count") or 0),
            fit_span_s=float(go_sync.get("fit_span_s") or 0.0),
            fit_icao_count=int(go_sync.get("fit_icao_count") or 0),
            fit_observations_per_icao_min=int(go_sync.get("fit_observations_per_icao_min") or 0),
            fit_observations_per_icao_median=(
                float(go_sync["fit_observations_per_icao_median"])
                if go_sync.get("fit_observations_per_icao_median") is not None else None
            ),
            fit_observations_per_icao_max=int(go_sync.get("fit_observations_per_icao_max") or 0),
            fit_retention_window_s=(
                float(go_sync["fit_retention_window_s"])
                if go_sync.get("fit_retention_window_s") is not None else None
            ),
            fit_global_cap_hit=bool(go_sync.get("fit_global_cap_hit", False)),
            fit_last_eviction_reason=str(go_sync.get("fit_last_eviction_reason") or ""),
            fit_inlier_ratio=(
                float(go_sync["fit_inlier_ratio"])
                if go_sync.get("fit_inlier_ratio") is not None else None
            ),
            suspicious_icao_count=int(go_sync.get("suspicious_icao_count") or 0),
            suspicious_icao_last_reason=str(go_sync.get("suspicious_icao_last_reason") or ""),
            residual_slope_deg_per_s=float(go_sync.get("residual_slope_deg_per_s") or 0.0),
            slope_ema_deg_per_s=(
                float(go_sync["slope_ema_deg_per_s"])
                if go_sync.get("slope_ema_deg_per_s") is not None else None
            ),
            slope_std_deg_per_s=(
                float(go_sync["slope_std_deg_per_s"])
                if go_sync.get("slope_std_deg_per_s") is not None else None
            ),
            proposed_delta_s=(
                float(go_sync["proposed_delta_s"])
                if go_sync.get("proposed_delta_s") is not None else None
            ),
            applied_delta_s=(
                float(go_sync["applied_delta_s"])
                if go_sync.get("applied_delta_s") is not None else None
            ),
            last_slew_limited=bool(go_sync.get("last_slew_limited", False)),
            last_hard_bound=bool(go_sync.get("last_hard_bound", False)),
            hard_bound_reason=str(go_sync.get("hard_bound_reason") or "") or None,
            hard_bound_limit_s=(
                float(go_sync["hard_bound_limit_s"])
                if go_sync.get("hard_bound_limit_s") is not None else None
            ),
            hard_bound_limit_ppm=(
                float(go_sync["hard_bound_limit_ppm"])
                if go_sync.get("hard_bound_limit_ppm") is not None else None
            ),
            requested_delta_s=(
                float(go_sync["requested_delta_s"])
                if go_sync.get("requested_delta_s") is not None else None
            ),
            requested_delta_ppm=(
                float(go_sync["requested_delta_ppm"])
                if go_sync.get("requested_delta_ppm") is not None else None
            ),
            current_delta_s=(
                float(go_sync["current_delta_s"])
                if go_sync.get("current_delta_s") is not None else None
            ),
            current_delta_ppm=(
                float(go_sync["current_delta_ppm"])
                if go_sync.get("current_delta_ppm") is not None else None
            ),
            delta_to_base_s=(
                float(go_sync["delta_to_base_s"])
                if go_sync.get("delta_to_base_s") is not None else None
            ),
            delta_to_base_ppm=(
                float(go_sync["delta_to_base_ppm"])
                if go_sync.get("delta_to_base_ppm") is not None else None
            ),
            df_base_period_s=(
                float(go_sync["df_base_period_s"])
                if go_sync.get("df_base_period_s") is not None else None
            ),
            period_disagreement_s=(
                float(go_sync["period_disagreement_s"])
                if go_sync.get("period_disagreement_s") is not None else None
            ),
            period_disagreement_ppm=(
                float(go_sync["period_disagreement_ppm"])
                if go_sync.get("period_disagreement_ppm") is not None else None
            ),
            fit_epoch_id=int(go_sync.get("fit_epoch_id") or 0),
            fit_epoch_started_ts=(
                float(go_sync["fit_epoch_started_ts"])
                if go_sync.get("fit_epoch_started_ts") is not None else None
            ),
            fit_epoch_reset_reason=str(go_sync.get("fit_epoch_reset_reason") or "") or None,
            fit_epoch_observation_count=int(go_sync.get("fit_epoch_observation_count") or 0),
            fit_epoch_span_s=(
                float(go_sync["fit_epoch_span_s"])
                if go_sync.get("fit_epoch_span_s") is not None else None
            ),
            fit_dropped_on_epoch_reset=int(go_sync.get("fit_dropped_on_epoch_reset") or 0),
            fit_segment_count=int(go_sync.get("fit_segment_count") or 0),
            slope_sign_convention=str(go_sync.get("slope_sign_convention") or "") or None,
            holdover_reason=str(go_sync.get("holdover_reason") or "") or None,
            holdover_entered_ts=holdover_entered_ts,
            holdover_last_transition_ts=holdover_last_transition_ts,
            holdover_quality_gate_failed=int(go_sync.get("holdover_quality_gate_failed") or 0),
            holdover_missing_df_base_period=int(go_sync.get("holdover_missing_df_base_period") or 0),
            holdover_hard_residual_reject=int(go_sync.get("holdover_hard_residual_reject") or 0),
            holdover_no_reference=int(go_sync.get("holdover_no_reference") or 0),
            holdover_stale_reference_position=int(go_sync.get("holdover_stale_reference_position") or 0),
            holdover_period_disagreement=int(go_sync.get("holdover_period_disagreement") or 0),
            holdover_insufficient_aircraft=int(go_sync.get("holdover_insufficient_aircraft") or 0),
            holdover_no_dominant_family=int(go_sync.get("holdover_no_dominant_family") or 0),
            holdover_sync_state_missing=int(go_sync.get("holdover_sync_state_missing") or 0),
            update_epoch_attempts=int(go_sync.get("update_epoch_attempts") or 0),
            update_epoch_accepts=int(go_sync.get("update_epoch_accepts") or 0),
            update_epoch_rejects=int(go_sync.get("update_epoch_rejects") or 0),
            last_update_epoch_reject_reason=str(go_sync.get("last_update_epoch_reject_reason") or "") or None,
            last_update_epoch_n_aircraft=int(go_sync.get("last_update_epoch_n_aircraft") or 0),
            last_update_epoch_ref_pos_age_s=(
                float(go_sync["last_update_epoch_ref_pos_age_s"])
                if go_sync.get("last_update_epoch_ref_pos_age_s") is not None else None
            ),
            last_update_epoch_ref_icao=str(go_sync.get("last_update_epoch_ref_icao") or "") or None,
            update_epoch_reject_quality_gate=int(go_sync.get("update_epoch_reject_quality_gate") or 0),
            update_epoch_reject_missing_base=int(go_sync.get("update_epoch_reject_missing_base") or 0),
            update_epoch_reject_hard_residual=int(go_sync.get("update_epoch_reject_hard_residual") or 0),
            update_epoch_reject_no_reference=int(go_sync.get("update_epoch_reject_no_reference") or 0),
            update_epoch_reject_stale_ref_pos=int(go_sync.get("update_epoch_reject_stale_ref_pos") or 0),
            update_epoch_reject_insufficient_aircraft=int(go_sync.get("update_epoch_reject_insufficient_aircraft") or 0),
            update_epoch_last_strict_gate_pass=bool(go_sync.get("update_epoch_last_strict_gate_pass", False)),
            last_update_epoch_residual_deg=(
                float(go_sync["last_update_epoch_residual_deg"])
                if go_sync.get("last_update_epoch_residual_deg") is not None else None
            ),
            last_update_epoch_predicted_deg=(
                float(go_sync["last_update_epoch_predicted_deg"])
                if go_sync.get("last_update_epoch_predicted_deg") is not None else None
            ),
            last_update_epoch_observed_deg=(
                float(go_sync["last_update_epoch_observed_deg"])
                if go_sync.get("last_update_epoch_observed_deg") is not None else None
            ),
            consecutive_hard_residual_rejects=int(go_sync.get("consecutive_hard_residual_rejects") or 0),
            sync_epoch_age_s=(
                float(go_sync["sync_epoch_age_s"])
                if go_sync.get("sync_epoch_age_s") is not None else None
            ),
            current_phase_epoch_us=(
                float(go_sync["current_phase_epoch_us"])
                if go_sync.get("current_phase_epoch_us") is not None else None
            ),
            candidate_epoch_us=(
                float(go_sync["candidate_epoch_us"])
                if go_sync.get("candidate_epoch_us") is not None else None
            ),
            sync_reacquired_provisional=bool(go_sync.get("sync_reacquired_provisional", False)),
            last_update_epoch_raw_candidate_aircraft_count=int(go_sync.get("last_update_epoch_raw_candidate_aircraft_count") or 0),
            last_update_epoch_positioned_aircraft_count=int(go_sync.get("last_update_epoch_positioned_aircraft_count") or 0),
            last_update_epoch_dominant_aircraft_count=int(go_sync.get("last_update_epoch_dominant_aircraft_count") or 0),
            last_update_epoch_frame_observation_count=int(go_sync.get("last_update_epoch_frame_observation_count") or 0),
            last_update_epoch_input_reference_icao=str(go_sync.get("last_update_epoch_input_reference_icao") or "") or None,
            last_update_epoch_input_reference_burst_us=(
                float(go_sync["last_update_epoch_input_reference_burst_us"])
                if go_sync.get("last_update_epoch_input_reference_burst_us") is not None else None
            ),
            last_update_epoch_input_reference_pos_age_s=(
                float(go_sync["last_update_epoch_input_reference_pos_age_s"])
                if go_sync.get("last_update_epoch_input_reference_pos_age_s") is not None else None
            ),
            last_update_epoch_excluded_missing_position=int(go_sync.get("last_update_epoch_excluded_missing_position") or 0),
            last_update_epoch_excluded_stale_position=int(go_sync.get("last_update_epoch_excluded_stale_position") or 0),
            last_update_epoch_excluded_not_dominant=int(go_sync.get("last_update_epoch_excluded_not_dominant") or 0),
            last_update_epoch_excluded_outside_window=int(go_sync.get("last_update_epoch_excluded_outside_window") or 0),
            handoff_state=(
                str(getattr(existing, "handoff_state", "") or "UNTRUSTED")
                if existing is not None else
                "UNTRUSTED"
            ),
            handoff_reason=(
                str(getattr(existing, "handoff_reason", "") or "diagnostic_frame_accumulation_only")
                if existing is not None else
                "diagnostic_frame_accumulation_only"
            ),
            last_handoff_transition_ts=getattr(existing, "last_handoff_transition_ts", None) if existing is not None else None,
            handoff_gate_failures=dict(getattr(existing, "handoff_gate_failures", {}) or {}) if existing is not None else {},
            phase_anchor_icao=phase_anchor_icao,
            phase_anchor_status=phase_anchor_status,
            phase_anchor_score=phase_anchor_score,
            phase_anchor_obs_count=phase_anchor_obs_count,
            phase_anchor_spread_deg=phase_anchor_spread_deg,
            phase_anchor_since_ts=phase_anchor_since_ts,
            phase_basis=phase_basis,
            phase_status=phase_status,
            previous_phase_anchor_icao=previous_phase_anchor_icao,
            previous_phase_anchor_age_s=previous_phase_anchor_age_s,
            previous_phase_status=previous_phase_status,
            phase_anchor_clear_reason=phase_anchor_clear_reason,
            phase_basis_override_reason=phase_basis_override_reason,
            last_phase_anchor_clear_ts=last_phase_anchor_clear_ts,
            go_sync_unusable_reason_at_clear=go_sync_unusable_reason_at_clear,
            phase_anchor_retention_reason=phase_anchor_retention_reason,
            last_go_evidence_event_ts=evidence_diag.get("last_go_evidence_event_ts"),
            last_burst_sync_observation_ts=evidence_diag.get("last_burst_sync_observation_ts"),
            last_eligible_burst_observation_age_s=evidence_diag.get("last_eligible_burst_observation_age_s"),
            last_sync_driving_fit_observation_age_s=evidence_diag.get("last_sync_driving_fit_observation_age_s"),
            fit_epoch_last_observation_age_s=evidence_diag.get("fit_epoch_last_observation_age_s"),
            anchor_last_validation_age_s=evidence_diag.get("anchor_last_validation_age_s"),
            anchor_retained_without_current_evidence=bool(evidence_diag.get("anchor_retained_without_current_evidence", False)),
            fit_epoch_retained_without_current_evidence=bool(evidence_diag.get("fit_epoch_retained_without_current_evidence", False)),
            burst_rows_absence_reason=evidence_diag.get("burst_rows_absence_reason"),
            fit_counters_source=evidence_diag.get("fit_counters_source"),
        )
        for key in (
            "refined_state",
            "refined_state_reason",
            "candidate_delta_s",
            "candidate_effective_period_s",
            "locked_delta_s",
            "locked_effective_period_s",
            "drift_delta_s",
            "operational_effective_period_s",
            "operational_period_source",
            "candidate_delta_drives_operational_period",
            "refined_lock_epoch_us",
            "refined_lock_age_s",
            "refined_degraded_reason",
        ):
            setattr(self._live_sync_states[iid], key, go_sync.get(key))
        fit_total = int(go_sync.get("fit_observation_count") or 0)
        fit_span = float(go_sync.get("fit_span_s") or 0.0)
        fit_icao = int(go_sync.get("fit_icao_count") or 0)
        fit_window = self._fit_window_s_for_period(float(effective_period_s))
        self._append_go_sync_diagnostic_history_locked(
            iid,
            msg={
                "ts": last_updated,
                "fw": fit_window,
                "dw": _SYNC_DISPLAY_HISTORY_WINDOW_S,
                "fs": fit_span,
                "ft": fit_total,
                "fe": fit_total,
                "fc": fit_icao,
                "rs": float(go_sync.get("residual_slope_deg_per_s") or 0.0),
            },
            sync=self._live_sync_states[iid],
        )
        self._apply_go_handoff_state_locked(iid)

    def update_go_iid_state(self, iid_state: dict) -> None:
        wire_contract = iid_state.get("op")
        operational_envelope = (
            isinstance(wire_contract, dict)
            and set(iid_state).issubset({"t", "op"})
        )
        try:
            iid = int(
                iid_state["i"]
                if "i" in iid_state
                else wire_contract["i"]
            )
        except Exception:
            log.debug("RadarState: malformed radar-core IID_STATE ignored", exc_info=True)
            return
        revision = int(
            iid_state.get("rv")
            or (wire_contract.get("rv") if isinstance(wire_contract, dict) else 0)
            or 0
        )
        with self._lock:
            if revision and revision < self._go_iid_state_revision.get(iid, 0):
                return
            if revision:
                self._go_iid_state_revision[iid] = revision
            operational_contract = _normalise_operational_iid_contract(
                iid_state.get("op"),
                expected_iid=iid,
                expected_revision=revision,
            )
            if operational_contract is not None:
                self._go_operational_contract_by_iid[iid] = operational_contract
                self._go_operational_contract_error_by_iid.pop(iid, None)
            else:
                self._go_operational_contract_by_iid.pop(iid, None)
                if "op" in iid_state:
                    self._go_operational_contract_error_by_iid[iid] = "invalid_operational_contract"
                else:
                    self._go_operational_contract_error_by_iid.pop(iid, None)
            go_sync_entry = (
                _go_sync_entry_from_operational_contract(
                    operational_contract,
                    self._go_sync_states_by_iid.get(iid),
                )
                if operational_envelope and operational_contract is not None
                else {
                "sync_state_present": iid_state.get("sp"),
                "sync_state_usable": iid_state.get("su"),
                "sync_period_s": iid_state.get("sps"),
                "sync_phase_epoch_us": iid_state.get("sep"),
                "sync_phase_offset_deg": iid_state.get("sod"),
                "sync_quality": iid_state.get("sq"),
                "sync_jitter_deg": iid_state.get("sj"),
                "sync_residual_ema_deg": iid_state.get("sre"),
                "sync_last_residual_deg": iid_state.get("slr"),
                "sync_n_frames": iid_state.get("snf"),
                "sync_n_rejected_frames": iid_state.get("snr"),
                "sync_holdover": iid_state.get("sh"),
                "sync_last_updated": iid_state.get("lu"),
                "period_source": iid_state.get("psrc"),
                "base_period_s": iid_state.get("bps"),
                "period_delta_s": iid_state.get("pds"),
                "effective_period_s": iid_state.get("eps"),
                "refined_state": iid_state.get("rfs"),
                "refined_state_reason": iid_state.get("rfr"),
                "candidate_delta_s": iid_state.get("cdt"),
                "candidate_effective_period_s": iid_state.get("cep"),
                "locked_delta_s": iid_state.get("ldt"),
                "locked_effective_period_s": iid_state.get("lep"),
                "drift_delta_s": iid_state.get("ddt"),
                "operational_effective_period_s": iid_state.get("oep"),
                "operational_period_source": iid_state.get("ops"),
                "candidate_delta_drives_operational_period": iid_state.get("cdo"),
                "refined_lock_epoch_us": iid_state.get("rlu"),
                "refined_lock_age_s": iid_state.get("rla"),
                "refined_lock_acquired": iid_state.get("rla2"),
                "refined_lock_lost": iid_state.get("rll2"),
                "refined_lock_reason": iid_state.get("rlr"),
                "refined_lock_lost_reason": iid_state.get("rllr"),
                "refined_lock_df11_score_delta": iid_state.get("rlds"),
                "refined_lock_df11_sample_count": iid_state.get("rldc"),
                "refined_lock_candidate_delta_s": iid_state.get("rlcd"),
                "refined_lock_locked_delta_s": iid_state.get("rlld"),
                "refined_lock_candidate_locked_delta_diff_s": iid_state.get("rlcf"),
                "refined_lock_demote_to_base": iid_state.get("rldb"),
                "refined_degraded_reason": iid_state.get("rdr"),
                "candidate_internal_gate_pass": iid_state.get("cigp"),
                "candidate_internal_gate_first_failed": iid_state.get("cigf"),
                "candidate_lock_eligible": iid_state.get("clke"),
                "candidate_observing_reason": iid_state.get("caor"),
                "candidate_verify_entry_reason": iid_state.get("cver"),
                "candidate_observing_age_s": iid_state.get("caoa"),
                "candidate_verify_age_s": iid_state.get("cvaa"),
                "candidate_reset_rebase_invalidated": iid_state.get("crri"),
                "candidate_strict_gate_pass": iid_state.get("csgp"),
                "candidate_refinement_gate_pass": iid_state.get("crgp"),
                "candidate_df11_gate_pass": iid_state.get("cdfp"),
                "period_refinement_status": iid_state.get("rdis") or iid_state.get("prs"),
                "refinement_status_raw": iid_state.get("rraw"),
                "refinement_status_display": iid_state.get("rdis"),
                "refinement_fit_status": iid_state.get("rfit"),
                "refinement_lock_eligible": iid_state.get("rleg"),
                "refinement_lock_block_reason": iid_state.get("rblk"),
                "refinement_gate_pass": iid_state.get("rgps"),
                "refinement_gate_first_failed": iid_state.get("rgff"),
                "refinement_reset_rebase_active": iid_state.get("rrst"),
                "refinement_out_of_bounds_active": iid_state.get("roob"),
                "refinement_slope_gate_pass": iid_state.get("rsgp"),
                "refinement_candidate_stability_pass": iid_state.get("rcsp"),
                "period_agrees_with_df": iid_state.get("pag"),
                "period_reject_reason": iid_state.get("prr"),
                "residual_slope_deg_per_s": iid_state.get("rsps"),
                "slope_ema_deg_per_s": iid_state.get("rse"),
                "slope_std_deg_per_s": iid_state.get("rss"),
                "proposed_delta_s": iid_state.get("ppd"),
                "applied_delta_s": iid_state.get("pad"),
                "last_slew_limited": iid_state.get("lsl"),
                "last_hard_bound": iid_state.get("lhb"),
                "hard_bound_reason": iid_state.get("hbr"),
                "hard_bound_limit_s": iid_state.get("hls"),
                "hard_bound_limit_ppm": iid_state.get("hlp"),
                "requested_delta_s": iid_state.get("rds"),
                "requested_delta_ppm": iid_state.get("rdp"),
                "current_delta_s": iid_state.get("cds"),
                "current_delta_ppm": iid_state.get("cdp"),
                "delta_to_base_s": iid_state.get("dbs"),
                "delta_to_base_ppm": iid_state.get("dbp"),
                "df_base_period_s": iid_state.get("dfb"),
                "period_disagreement_s": iid_state.get("pgs"),
                "period_disagreement_ppm": iid_state.get("pgp"),
                "fit_observation_count": iid_state.get("foc"),
                "fit_span_s": iid_state.get("fsp"),
                "fit_icao_count": iid_state.get("fic"),
                "fit_observations_per_icao_min": iid_state.get("fmn"),
                "fit_observations_per_icao_median": iid_state.get("fmd"),
                "fit_observations_per_icao_max": iid_state.get("fmx"),
                "fit_retention_window_s": iid_state.get("frw"),
                "fit_global_cap_hit": iid_state.get("fgh"),
                "fit_last_eviction_reason": iid_state.get("fer"),
                "fit_inlier_ratio": iid_state.get("fir"),
                "suspicious_icao_count": iid_state.get("sic"),
                "suspicious_icao_last_reason": iid_state.get("sir"),
                "fit_epoch_id": iid_state.get("fei"),
                "fit_epoch_started_ts": iid_state.get("fes"),
                "fit_epoch_reset_reason": iid_state.get("frr"),
                "fit_epoch_observation_count": iid_state.get("feo"),
                "fit_epoch_span_s": iid_state.get("fep"),
                "fit_dropped_on_epoch_reset": iid_state.get("fdr"),
                "fit_segment_count": iid_state.get("fsg"),
                "slope_sign_convention": iid_state.get("ssc"),
                "holdover_reason": iid_state.get("shr"),
                "holdover_quality_gate_failed": iid_state.get("shq"),
                "holdover_missing_df_base_period": iid_state.get("shm"),
                "holdover_hard_residual_reject": iid_state.get("shh"),
                "holdover_no_reference": iid_state.get("shn"),
                "holdover_stale_reference_position": iid_state.get("shs"),
                "holdover_period_disagreement": iid_state.get("shp"),
                "holdover_insufficient_aircraft": iid_state.get("shi"),
                "holdover_no_dominant_family": iid_state.get("shd"),
                "holdover_sync_state_missing": iid_state.get("shx"),
                "update_epoch_attempts": iid_state.get("uea"),
                "update_epoch_accepts": iid_state.get("uec"),
                "update_epoch_rejects": iid_state.get("uer"),
                "last_update_epoch_reject_reason": iid_state.get("uel"),
                "last_update_epoch_n_aircraft": iid_state.get("uen"),
                "last_update_epoch_ref_pos_age_s": iid_state.get("uep"),
                "last_update_epoch_ref_icao": iid_state.get("uei"),
                "update_epoch_reject_quality_gate": iid_state.get("ueq"),
                "update_epoch_reject_missing_base": iid_state.get("uem"),
                "update_epoch_reject_hard_residual": iid_state.get("ueh"),
                "update_epoch_reject_no_reference": iid_state.get("uenr"),
                "update_epoch_reject_stale_ref_pos": iid_state.get("ues"),
                "update_epoch_reject_insufficient_aircraft": iid_state.get("uei2"),
                "update_epoch_last_strict_gate_pass": iid_state.get("uesp"),
                "last_update_epoch_residual_deg": iid_state.get("ued"),
                "last_update_epoch_predicted_deg": iid_state.get("ueg"),
                "last_update_epoch_observed_deg": iid_state.get("ueo"),
                "last_update_epoch_outcome": iid_state.get("ueou"),
                "last_update_epoch_candidate_epoch_age_s": iid_state.get("ueca"),
                "phase_offset_candidate_raw_deg": iid_state.get("pocr"),
                "phase_offset_candidate_wrapped_deg": iid_state.get("pocw"),
                "phase_offset_blended_deg": iid_state.get("pobd"),
                "phase_offset_blend_delta_deg": iid_state.get("podd"),
                "phase_offset_delta_before_blend_deg": iid_state.get("podb"),
                "phase_offset_delta_after_blend_deg": iid_state.get("poda"),
                "phase_offset_previous_deg": iid_state.get("popr"),
                "phase_offset_previous_fit_epoch_deg": iid_state.get("pofe"),
                "consecutive_hard_residual_rejects": iid_state.get("uek"),
                "sync_epoch_age_s": iid_state.get("ues2"),
                "current_phase_epoch_us": iid_state.get("uec2"),
                "candidate_epoch_us": iid_state.get("uen2"),
                "sync_reacquired_provisional": iid_state.get("uerp"),
                "reacquire_support_obs_count": iid_state.get("rso"),
                "reacquire_support_icao_count": iid_state.get("rsi"),
                "phase_offset_discontinuity_old_deg": iid_state.get("pdo"),
                "phase_offset_discontinuity_new_deg": iid_state.get("pdn"),
                "phase_offset_discontinuity_delta_deg": iid_state.get("pdd"),
                "phase_offset_discontinuity_threshold_deg": iid_state.get("pdt"),
                "phase_offset_discontinuity_fit_epoch_id": iid_state.get("pdf"),
                "phase_offset_discontinuity_current_phase_epoch_us": iid_state.get("pdc"),
                "phase_offset_discontinuity_candidate_epoch_us": iid_state.get("pdx"),
                "phase_offset_discontinuity_previous_ref_icao": iid_state.get("pdp"),
                "phase_offset_discontinuity_current_ref_icao": iid_state.get("pdr"),
                "phase_offset_discontinuity_reference_changed": iid_state.get("pdrc"),
                "phase_offset_discontinuity_basis_note": iid_state.get("pdb"),
                "weak_fit_discontinuity_ignored_count": iid_state.get("wfdc"),
                "last_weak_fit_discontinuity_delta_deg": iid_state.get("wfdd"),
                "last_weak_fit_discontinuity_old_deg": iid_state.get("wfdo"),
                "last_weak_fit_discontinuity_new_deg": iid_state.get("wfdn"),
                "last_weak_fit_discontinuity_fit_obs": iid_state.get("wfob"),
                "last_weak_fit_discontinuity_fit_icaos": iid_state.get("wfio"),
                "go_sync_unusable_reason": iid_state.get("gsur"),
                "go_sync_usable_quality_ok": iid_state.get("gsuq"),
                "go_sync_usable_quality_value": iid_state.get("gsuv"),
                "go_sync_usable_holdover_ok": iid_state.get("gsuh"),
                "go_sync_usable_period_agrees": iid_state.get("gsup"),
                "go_sync_usable_period_reject_reason": iid_state.get("gsupr"),
                "go_sync_usable_strict_gate_pass": iid_state.get("gsus"),
                "go_holdover_active": iid_state.get("ghoa"),
                "go_holdover_reason": iid_state.get("ghor"),
                "go_holdover_entered_ts": iid_state.get("ghot"),
                "go_holdover_age_s": iid_state.get("ghag"),
                "go_reacquire_exit_decision": iid_state.get("grxd"),
                "go_reacquire_exit_decision_reason": iid_state.get("grxr"),
                "go_reacquire_first_failed_gate": iid_state.get("grfg"),
                "go_reacquire_hidden_gate_name": iid_state.get("grhg"),
                "go_reacquire_temporal_pending": iid_state.get("grtp"),
                "go_reacquire_valid_ref_icao": iid_state.get("grvr"),
                "go_reacquire_ref_position_present": iid_state.get("grpp"),
                "go_reacquire_ref_pos_age_s": iid_state.get("grpa"),
                "go_reacquire_ref_pos_age_limit_s": iid_state.get("gral"),
                "go_reacquire_ref_pos_fresh": iid_state.get("grfr"),
                "go_reacquire_n_aircraft": iid_state.get("grna"),
                "go_reacquire_min_aircraft": iid_state.get("grma"),
                "go_reacquire_aircraft_count_ok": iid_state.get("grac"),
                "go_reacquire_support_obs_count": iid_state.get("grso"),
                "go_reacquire_support_icao_count": iid_state.get("grsi"),
                "go_reacquire_fit_support_ok": iid_state.get("grfo"),
                "go_reacquire_hard_reject_streak": iid_state.get("grhs"),
                "go_reacquire_min_hard_reject_streak": iid_state.get("grmh"),
                "go_reacquire_hard_reject_condition_ok": iid_state.get("grho"),
                "go_operational_ready_streak": iid_state.get("gors"),
                "go_operational_promotion_threshold": iid_state.get("gopt"),
                "go_operational_hysteresis_decision": iid_state.get("gohd"),
                "go_operational_hysteresis_reason": iid_state.get("gohr"),
                "go_operational_hysteresis_blocking": iid_state.get("gohb"),
                "go_operational_hysteresis_required_consecutive": iid_state.get("gohrc"),
                "go_operational_hysteresis_current_consecutive": iid_state.get("gohcc"),
                "go_operational_hysteresis_gate_ready": iid_state.get("gohg"),
                "go_operational_hysteresis_gate_reason": iid_state.get("gohgr"),
                "go_readiness_state": iid_state.get("grs"),
                "go_readiness_reason": iid_state.get("grr"),
                "go_readiness_blocking_gate": iid_state.get("grbg"),
                "go_readiness_source_version": iid_state.get("grsv"),
                "go_df11_verification_state": iid_state.get("gdfs"),
                "go_df11_verification_reason": iid_state.get("gdfr"),
                "go_df11_verification_confidence": iid_state.get("gdfc"),
                "go_df11_verification_sample_count": iid_state.get("gdfn"),
                "go_df11_verification_window_s": iid_state.get("gdfw"),
                "go_df11_verification_base_alignment_score": iid_state.get("gdfb"),
                "go_df11_verification_candidate_alignment_score": iid_state.get("gdfa"),
                "go_df11_verification_score_delta": iid_state.get("gdfd"),
                "go_df11_alignment_delta": iid_state.get("gdfx"),
                "go_df11_base_on_time_count": iid_state.get("gdfot"),
                "go_df11_candidate_on_time_count": iid_state.get("gdfct"),
                "go_df11_base_residual_spread_deg": iid_state.get("gdfbs"),
                "go_df11_candidate_residual_spread_deg": iid_state.get("gdfcs"),
                "go_df11_verification_candidate_better_than_base": iid_state.get("gdfg"),
                "status_at_quality_eval": iid_state.get("qst"),
                "exported_rotation_status": iid_state.get("qrs"),
                "has_base_period_at_quality_eval": iid_state.get("qbp"),
                "quality_formula_path": iid_state.get("qfp"),
                "quality_status_mismatch": iid_state.get("qsm"),
                "quality_expected_from_exported_status": iid_state.get("qex"),
                "go_diagnostic_sync_quality": iid_state.get("qdq"),
                "quality_eval_seq": iid_state.get("qev"),
                "quality_eval_age_s": iid_state.get("qea"),
                "quality_demoted_df_period_disagree": iid_state.get("qdd"),
                "quality_demoted_df_period_disagree_reason": iid_state.get("qdr"),
                "quality_original_status": iid_state.get("qos"),
                "quality_effective_status": iid_state.get("qes"),
                "quality_original_value": iid_state.get("qov"),
                "quality_effective_value": iid_state.get("qef"),
                    "operational_contract": operational_contract,
                }
            )
            go_sync = (
                go_sync_entry
                if operational_envelope and operational_contract is not None
                else self._normalise_go_sync_state(go_sync_entry)
            )
            if (
                operational_envelope
                and operational_contract is not None
                and not operational_contract["phase_timing_usable"]
            ):
                go_sync = None
            if go_sync is not None:
                # Carry forward last_update_epoch_* exclusion counters from any
                # previously-stored go_sync when the compact protocol IIDState
                # does not supply them (it lacks these diagnostic fields).
                _prev = self._go_sync_states_by_iid.get(iid)
                _excl_fields = (
                    "last_update_epoch_raw_candidate_aircraft_count",
                    "last_update_epoch_positioned_aircraft_count",
                    "last_update_epoch_dominant_aircraft_count",
                    "last_update_epoch_frame_observation_count",
                    "last_update_epoch_input_reference_icao",
                    "last_update_epoch_input_reference_burst_us",
                    "last_update_epoch_input_reference_pos_age_s",
                    "last_update_epoch_excluded_missing_position",
                    "last_update_epoch_excluded_stale_position",
                    "last_update_epoch_excluded_not_dominant",
                    "last_update_epoch_excluded_outside_window",
                )
                if isinstance(_prev, dict):
                    for _f in _excl_fields:
                        _prev_val = _prev.get(_f)
                        if _prev_val is not None and not go_sync.get(_f):
                            go_sync[_f] = _prev_val
                self._go_sync_states_by_iid[iid] = go_sync
                existing_ref = (self._go_reference_aircraft_by_iid.get(iid) or {}).get("ref_icao")
                self._record_compact_sync_transition_locked(
                    iid,
                    ref_icao=existing_ref,
                    sync_present=True,
                    phase_epoch_us=go_sync.get("phase_epoch_us"),
                    holdover=go_sync.get("holdover"),
                    event_ts=go_sync.get("last_updated"),
                    source="go_frame_sync",
                )
                self._ingest_go_frame_sync_diagnostic_locked(iid, go_sync)
                self._record_sync_convergence_events_locked(iid)
            else:
                self._go_sync_states_by_iid.pop(iid, None)
                existing_ref = (self._go_reference_aircraft_by_iid.get(iid) or {}).get("ref_icao")
                self._record_compact_sync_transition_locked(
                    iid,
                    ref_icao=existing_ref,
                    sync_present=False,
                    event_ts=float(iid_state.get("lu") or time.time()),
                    source="go_frame_sync",
                )
                self._record_sync_convergence_events_locked(iid)

    def _stage3_detection_from_go_observation(self, entry: dict) -> Stage3LiveDetection:
        return Stage3LiveDetection(
            iid=int(entry["iid"]),
            icao=entry.get("icao"),
            arrival_us=float(entry["arrival_us"]),
            wall_ts=float(entry["wall_ts"]),
            df=11,
            signal_dbfs=entry.get("signal_dbfs"),
            receiver_lat=self._receiver_lat,
            receiver_lon=self._receiver_lon,
            truth_lat=entry.get("truth_lat"),
            truth_lon=entry.get("truth_lon"),
            position_age_seconds=entry.get("position_age_seconds"),
            association_confidence=float(entry.get("association_confidence") or 0.0),
        )

    def get_go_frame_positions(self, iid: int) -> list[dict]:
        with self._lock:
            return [dict(entry) for entry in self._go_frame_positions.get(iid, ())]

    def get_go_frame_positions_revision(self, iid: int) -> int:
        with self._lock:
            return int(self._go_frame_positions_revision.get(iid, 0))

    def clear_go_frame_positions(self, iid: int) -> None:
        with self._lock:
            existing = self._go_frame_positions.get(iid)
            if existing:
                self._go_frame_positions.pop(iid, None)
                self._go_frame_positions_revision[iid] = self._go_frame_positions_revision.get(iid, 0) + 1

    def _seed_live_sync_from_frame(
        self,
        iid: int,
        frame: "SweepFrame",
        period_s: float,
        ref_pos_age_s: float | None = None,
    ) -> bool:
        """Seed the live sync state from a completed SweepFrame.

        Shared bootstrap logic used by _finalize_live_frame, inject_frame_from_go,
        and _bootstrap_live_sync_from_recent_frame_if_possible.  No-op if sync
        already exists, radar position is unavailable, ref position is absent, or
        the frame has fewer than 3 aircraft.  Returns True if sync was seeded.
        """
        if self._live_sync_states.get(iid) is not None:
            return False
        model = self._models.get(iid)
        if model is None:
            return False
        radar_pos = _get_authoritative_radar_position(model)
        if radar_pos["lat"] is None or frame.ref_lat is None or frame.ref_lon is None:
            return False
        n_aircraft = 1 + len(frame.observations)
        if n_aircraft < 3:
            return False
        sync_quality = _sync_quality_from_model(model)
        ref_bearing = _bearing_deg_simple(
            radar_pos["lat"], radar_pos["lon"],
            frame.ref_lat, frame.ref_lon,
        )
        self._update_live_sync_state_filtered(
            iid=iid,
            period_s=period_s,
            new_epoch_us=frame.ref_arrival_us,
            new_offset_deg=ref_bearing,
            sync_quality=sync_quality,
            n_aircraft=n_aircraft,
            ref_pos_age_s=ref_pos_age_s,
        )
        return self._live_sync_states.get(iid) is not None

    def _bootstrap_live_sync_from_recent_frame_if_possible(self, iid: int) -> bool:
        """Bootstrap live sync immediately from an existing completed frame.

        Called when a radar position becomes available for an IID that has no
        current sync state.  Without this, refined sync would be absent until
        the next frame completes — even though FM/CI may already have localised
        the radar and recent frames already exist in the completed-frames buffer.

        Scans _live_completed_frames[iid] from newest to oldest and seeds sync
        from the first frame that satisfies:
          - ref lat/lon present
          - at least 3 aircraft total (ref + observations)
          - usable period (frame.period_s, falling back to model.period_s)

        Returns True if sync was bootstrapped.
        """
        if self._live_sync_states.get(iid) is not None:
            return False
        model = self._models.get(iid)
        if model is None:
            return False
        radar_pos = _get_authoritative_radar_position(model)
        if radar_pos["lat"] is None:
            return False
        frames = self._live_completed_frames.get(iid)
        if not frames:
            return False
        for frame in reversed(frames):
            if frame.ref_lat is None or frame.ref_lon is None:
                continue
            if 1 + len(frame.observations) < 3:
                continue
            period_s = frame.period_s if frame.period_s is not None else model.period_s
            if period_s is None:
                continue
            # Age is unknown for frames in the completed-frames buffer (SweepFrame
            # does not carry ref_pos_age_s).  Treat as unknown rather than fresh so
            # the 3-aircraft shortcut does not fire spuriously.
            return self._seed_live_sync_from_frame(iid, frame, period_s, ref_pos_age_s=None)
        return False

    def _update_live_sync_state_filtered(
        self,
        iid: int,
        period_s: float,
        new_epoch_us: float,
        new_offset_deg: float,
        sync_quality: float,
        n_aircraft: int,
        ref_pos_age_s: float | None,
    ) -> None:
        """Update the live sync state with residual-aware smoothing.

        For the initial sync, accept unconditionally.  For subsequent frames,
        compute the circular residual between the new observation and the
        current prediction and apply a weighted update:
          - residual <= 20°: standard EMA update (alpha = 1 / inertia)
          - 20° < residual <= 50°: soft/damped update (alpha = 0.1)
          - residual > 50°: reject — do not move the phase anchor

        The phase epoch is always advanced to the new frame's epoch on accept,
        preventing accumulated error from large (arrival_us - epoch) distances.

        sync_jitter_deg is derived from the residual EMA so bearing uncertainty
        reflects actual sync scatter rather than a fixed constant.

        Quality gate: frames with fewer than 4 aircraft and a stale reference
        position are too weak to steer the sync anchor.
        """
        # Sync-update quality gate — stricter than the localisation permit gate.
        # Marginal frames (n_aircraft == 3) may still trigger the FM callback and
        # produce live bearing observations; they just do not steer the sync anchor
        # unless the reference position is very fresh.
        # A None ref_pos_age_s means the age is unknown; it must not qualify the
        # freshness shortcut (treat as stale for gate purposes).
        sync_eligible = (
            n_aircraft >= 4
            or (n_aircraft >= 3 and ref_pos_age_s is not None and ref_pos_age_s <= 2.0)
        )

        now_ts = time.time()
        existing = self._live_sync_states.get(iid)

        if not sync_eligible:
            # Frame is too weak to steer sync; enter holdover if state exists.
            if existing is not None:
                existing.holdover = True
            return

        if existing is None:
            # First sync for this IID — accept unconditionally.
            self._live_sync_states[iid] = LiveSyncState(
                iid=iid,
                period_s=period_s,
                phase_epoch_us=new_epoch_us,
                phase_offset_deg=new_offset_deg,
                sync_quality=sync_quality,
                sync_jitter_deg=5.0,
                last_sync_update_ts=now_ts,
                source="sweep_frame",
                usable=sync_quality >= 0.3,
                residual_ema_deg=5.0,
                n_sync_frames=1,
                n_rejected_frames=0,
                last_residual_deg=0.0,
                holdover=False,
                period_base_s=period_s,
                residual_slope_deg_per_s=0.0,
                period_correction_ppm=0.0,
                prop_delay_enabled=bool(RADAR_SYNC_PROP_DELAY_ENABLED),
                motion_comp_phase_enabled=bool(RADAR_SYNC_MOTION_COMP_PHASE_ENABLED),
                motion_comp_fit_enabled=bool(RADAR_SYNC_MOTION_COMP_FIT_ENABLED),
            )
            return

        period_us = period_s * 1e6
        residual_deg = _compute_sync_residual_deg(existing, new_epoch_us, new_offset_deg, period_us)
        abs_residual = abs(residual_deg)

        # Rolling EMA of |residual| — always updated for diagnostics, even on reject.
        _RESIDUAL_EMA_ALPHA = 0.2
        new_residual_ema = (
            (1.0 - _RESIDUAL_EMA_ALPHA) * existing.residual_ema_deg
            + _RESIDUAL_EMA_ALPHA * abs_residual
        )

        # Hard-reject threshold: frame is too inconsistent to trust.
        _RESIDUAL_REJECT_DEG = 50.0
        if abs_residual > _RESIDUAL_REJECT_DEG:
            existing.n_rejected_frames += 1
            existing.last_residual_deg = residual_deg
            existing.residual_ema_deg = new_residual_ema
            existing.sync_jitter_deg = min(max(new_residual_ema, 2.0), 20.0)
            existing.holdover = True
            return

        # Soft-accept threshold: large but survivable residual.
        # Heavily damped alpha prevents one bad frame from jumping the anchor.
        _RESIDUAL_SOFT_DEG = 20.0
        inertia = min(existing.n_sync_frames + 1, 30)
        if abs_residual > _RESIDUAL_SOFT_DEG:
            alpha = 0.1
        else:
            alpha = 1.0 / max(inertia, 2)

        # Express the existing state at the new epoch, then blend the bearing.
        existing_at_new_epoch = (
            (new_epoch_us - existing.phase_epoch_us) / period_us * 360.0
            + existing.phase_offset_deg
        ) % 360.0
        blended_offset = (existing_at_new_epoch + alpha * residual_deg) % 360.0

        new_jitter = min(max(new_residual_ema, 1.5), 15.0)

        self._live_sync_states[iid] = LiveSyncState(
            iid=iid,
            period_s=period_s,
            phase_epoch_us=new_epoch_us,   # advance epoch to keep phase reference fresh
            phase_offset_deg=blended_offset,
            sync_quality=sync_quality,
            sync_jitter_deg=new_jitter,
            last_sync_update_ts=now_ts,
            source="sweep_frame",
            usable=sync_quality >= 0.3,
            residual_ema_deg=new_residual_ema,
            n_sync_frames=existing.n_sync_frames + 1,
            n_rejected_frames=existing.n_rejected_frames,
            last_residual_deg=residual_deg,
            holdover=False,
            # Carry forward current simple-sync diagnostics from the prior state.
            period_base_s=existing.period_base_s or period_s,
            residual_slope_deg_per_s=existing.residual_slope_deg_per_s,
            period_correction_ppm=existing.period_correction_ppm,
            fit_total_observations=existing.fit_total_observations,
            fit_eligible_observations=existing.fit_eligible_observations,
            fit_span_s=existing.fit_span_s,
            prop_delay_enabled=existing.prop_delay_enabled,
            motion_comp_phase_enabled=existing.motion_comp_phase_enabled,
            motion_comp_fit_enabled=existing.motion_comp_fit_enabled,
            phase_anchor_icao=existing.phase_anchor_icao,
            phase_anchor_score=existing.phase_anchor_score,
            phase_anchor_obs_count=existing.phase_anchor_obs_count,
            phase_anchor_spread_deg=existing.phase_anchor_spread_deg,
            phase_anchor_status=existing.phase_anchor_status,
            phase_anchor_since_ts=existing.phase_anchor_since_ts,
            phase_anchor_replacement_reason=existing.phase_anchor_replacement_reason,
            phase_anchor_candidate_count=existing.phase_anchor_candidate_count,
            phase_anchor_no_candidate_reason=existing.phase_anchor_no_candidate_reason,
            phase_validation_contributors=existing.phase_validation_contributors,
            phase_validation_reject_count=existing.phase_validation_reject_count,
            phase_validation_median_error_deg=existing.phase_validation_median_error_deg,
            phase_validation_status=existing.phase_validation_status,
            phase_anchor_candidates=list(existing.phase_anchor_candidates),
        )

    def _record_live_burst_detection(
        self,
        iid: int,
        icao: str,
        burst_centroid_us: float,
        signal_dbfs: float | None,
        pos: dict | None,
    ) -> None:
        """Record one burst-centre Stage3LiveDetection into the live detection buffer.

        Called once per fired burst so the bearing observation path receives
        burst-centre timestamps rather than individual message arrivals.  Only
        buffers detections for IIDs that have a usable sync state.
        """
        sync_state = self._live_sync_states.get(iid)
        if sync_state is None or not sync_state.usable:
            return

        truth_lat = pos.get("lat") if pos else None
        truth_lon = pos.get("lon") if pos else None
        pos_age = pos.get("position_age_seconds") if pos else None
        assoc_conf = 1.0 if pos is not None else 0.0
        bearing_rate_deg_s = None
        motion_comp_dt_us = None
        motion_comp_block_reason = None
        if truth_lat is not None and truth_lon is not None:
            model = self._models.get(iid)
            radar_pos = _get_authoritative_radar_position(model)
            if radar_pos.get("lat") is not None and radar_pos.get("lon") is not None:
                bearing_deg = _bearing_deg_simple(radar_pos["lat"], radar_pos["lon"], truth_lat, truth_lon)
                history = list(self._live_burst_timeline_obs.get(iid) or self._live_aligned_burst_obs.get(iid) or [])
                motion_estimate = _estimate_aircraft_bearing_rate(
                    icao=icao,
                    bearing_deg=bearing_deg,
                    burst_centroid_us=burst_centroid_us,
                    pos_age_s=pos_age or 0.0,
                    history=history,
                )
                bearing_rate_deg_s = motion_estimate.get("bearing_rate_deg_s")
                motion_comp_block_reason = motion_estimate.get("motion_comp_block_reason")
                motion_comp_dt_us = _compute_motion_comp_dt_us(sync_state.period_s, bearing_rate_deg_s)

        det = Stage3LiveDetection(
            iid=iid,
            icao=icao,
            arrival_us=burst_centroid_us,   # burst-centre timestamp, not raw arrival
            wall_ts=time.time(),
            df=11,
            signal_dbfs=signal_dbfs,
            receiver_lat=self._receiver_lat,
            receiver_lon=self._receiver_lon,
            truth_lat=truth_lat,
            truth_lon=truth_lon,
            position_age_seconds=pos_age,
            association_confidence=assoc_conf,
            bearing_rate_deg_s=bearing_rate_deg_s,
            motion_comp_dt_us=motion_comp_dt_us,
            motion_comp_block_reason=motion_comp_block_reason,
        )
        # deque.append is GIL-safe; no lock needed for single-threaded DF11 path.
        self._live_detection_buffer.append(det)

    def _record_aligned_burst_sync_obs(
        self,
        iid: int,
        icao: str,
        burst_centroid_us: float,
        radar_lat: float,
        radar_lon: float,
        aircraft_lat: float,
        aircraft_lon: float,
        n_replies: int,
        signal_dbfs: float | None,
        pos_age_s: float,
        period_s: float = 0.0,
    ) -> None:
        """Record one burst-centre bearing observation for the Python sync solver.

        Called for every dominant-family burst that has an ADS-B position, from
        both burst processing paths.  The pre-computed geometric bearing is stored
        so the solver can compute residuals without re-fetching positions.

        After inserting the observation, immediately drives _update_simple_live_sync_state
        so sync evolves continuously as bursts arrive rather than waiting for frame
        completion.  period_s must be non-zero for the sync update to fire.
        """
        bearing_deg = _bearing_deg_simple(radar_lat, radar_lon, aircraft_lat, aircraft_lon)
        range_nm = _haversine_nm_simple(radar_lat, radar_lon, aircraft_lat, aircraft_lon)
        prop_delay_us = _compute_propagation_delay_us(range_nm)
        prop_corrected_us = (burst_centroid_us - prop_delay_us) if RADAR_SYNC_PROP_DELAY_ENABLED else burst_centroid_us
        obs_buf = self._live_aligned_burst_obs.setdefault(
            iid, deque(maxlen=self._MULTI_SYNC_OBS_MAX)
        )
        motion_estimate = _estimate_aircraft_bearing_rate(
            icao=icao,
            bearing_deg=bearing_deg,
            burst_centroid_us=burst_centroid_us,
            pos_age_s=pos_age_s,
            history=list(obs_buf),
        )
        bearing_rate_deg_s = motion_estimate.get("bearing_rate_deg_s")
        motion_comp_dt_us = _compute_motion_comp_dt_us(period_s, bearing_rate_deg_s) if period_s > 0 else None
        motion_block_reason = motion_estimate.get("motion_comp_block_reason")
        motion_applied = bool(
            RADAR_SYNC_MOTION_COMP_PHASE_ENABLED
            and motion_comp_dt_us is not None
            and motion_block_reason is None
        )
        if not RADAR_SYNC_MOTION_COMP_PHASE_ENABLED:
            motion_block_reason = "disabled"
        elif motion_comp_dt_us is None and motion_block_reason is None:
            motion_block_reason = "bearing_rate_unavailable"
        effective_us = prop_corrected_us - motion_comp_dt_us if motion_applied else prop_corrected_us
        obs = AlignedBurstSyncObs(
            burst_centroid_us=burst_centroid_us,
            icao=icao,
            bearing_deg=bearing_deg,
            n_replies=n_replies,
            signal_dbfs=signal_dbfs,
            pos_age_s=pos_age_s,
            range_nm=range_nm,
            ts=time.time(),
            sync_update_eligible=True,
            raw_arrival_us=burst_centroid_us,
            prop_delay_aircraft_to_receiver_us=prop_delay_us,
            prop_delay_radar_to_aircraft_us=None,
            effective_arrival_us=effective_us,
            bearing_rate_deg_s=bearing_rate_deg_s,
            motion_comp_dt_us=motion_comp_dt_us,
            motion_corrected_beast_us=effective_us,
            motion_comp_applied=motion_applied,
            motion_comp_block_reason=motion_block_reason,
        )
        obs_buf.append(obs)
        self._prune_live_sync_observation_buffer(obs_buf, now_ts=obs.ts)

        # Drive sync update — throttled per IID so repeated bursts do not trigger
        # a rolling fit on every single arrival.  Observations keep accumulating
        # in obs_buf, so the next update sees the full recent window.
        if period_s > 0.0:
            now_mono = time.monotonic()
            last = self._last_simple_sync_update_ts.get(iid, 0.0)
            if (now_mono - last) >= self._SIMPLE_SYNC_UPDATE_MIN_INTERVAL_S:
                self._last_simple_sync_update_ts[iid] = now_mono
                self._update_simple_live_sync_state(iid=iid, period_s=period_s)

    def _record_burst_sync_timeline_obs(
        self,
        iid: int,
        icao: str,
        burst_centroid_us: float,
        radar_lat: float,
        radar_lon: float,
        aircraft_lat: float,
        aircraft_lon: float,
        n_replies: int,
        signal_dbfs: float | None,
        pos_age_s: float,
        *,
        sync_update_eligible: bool,
        burst_center_method: str = "centroid",
        burst_center_simple_us: float | None = None,
        burst_center_weighted_us: float | None = None,
        burst_center_delta_us: float | None = None,
        burst_ts_first_reply_beast_us: float | None = None,
        burst_ts_strongest_reply_beast_us: float | None = None,
        burst_ts_simple_centroid_beast_us: float | None = None,
        burst_ts_weighted_centroid_beast_us: float | None = None,
        burst_ts_mid_strong_window_beast_us: float | None = None,
        burst_ts_last_reply_beast_us: float | None = None,
        burst_span_us: float | None = None,
        peak_amplitude: float | None = None,
        position_interpolated: bool = False,
        position_extrapolated: bool = False,
        position_source_age_s: float | None = None,
        position_projection_horizon_s: float | None = None,
        truth_position_ts_beast_us: float | None = None,
    ) -> None:
        """Record one burst-centre observation for sync timeline visualisation.

        This buffer is intentionally broader than sync-maintenance updates: it
        includes non-dominant/non-steering observations so the UI can render all
        relevant burst-centre comparisons against the maintained sync model.
        """
        bearing_deg = _bearing_deg_simple(radar_lat, radar_lon, aircraft_lat, aircraft_lon)
        range_nm = _haversine_nm_simple(radar_lat, radar_lon, aircraft_lat, aircraft_lon)
        prop_delay_us = _compute_propagation_delay_us(range_nm)
        prop_corrected_us = (burst_centroid_us - prop_delay_us) if RADAR_SYNC_PROP_DELAY_ENABLED else burst_centroid_us
        timeline_buf = self._live_burst_timeline_obs.setdefault(
            iid, deque(maxlen=self._BURST_SYNC_TIMELINE_OBS_MAX)
        )
        sync = self._live_sync_states.get(iid)
        period_s = sync.period_s if sync is not None and sync.period_s > 0 else 0.0
        motion_estimate = _estimate_aircraft_bearing_rate(
            icao=icao,
            bearing_deg=bearing_deg,
            burst_centroid_us=burst_centroid_us,
            pos_age_s=pos_age_s,
            history=list(timeline_buf),
        )
        bearing_rate_deg_s = motion_estimate.get("bearing_rate_deg_s")
        motion_comp_dt_us = _compute_motion_comp_dt_us(period_s, bearing_rate_deg_s) if period_s > 0 else None
        motion_block_reason = motion_estimate.get("motion_comp_block_reason")
        motion_applied = bool(
            RADAR_SYNC_MOTION_COMP_PHASE_ENABLED
            and motion_comp_dt_us is not None
            and motion_block_reason is None
        )
        if not RADAR_SYNC_MOTION_COMP_PHASE_ENABLED:
            motion_block_reason = "disabled"
        elif motion_comp_dt_us is None and motion_block_reason is None:
            motion_block_reason = "bearing_rate_unavailable"
        effective_us = prop_corrected_us - motion_comp_dt_us if motion_applied else prop_corrected_us
        obs = AlignedBurstSyncObs(
            burst_centroid_us=burst_centroid_us,
            icao=icao,
            bearing_deg=bearing_deg,
            n_replies=n_replies,
            signal_dbfs=signal_dbfs,
            pos_age_s=pos_age_s,
            range_nm=range_nm,
            ts=time.time(),
            sync_update_eligible=sync_update_eligible,
            raw_arrival_us=burst_centroid_us,
            prop_delay_aircraft_to_receiver_us=prop_delay_us,
            prop_delay_radar_to_aircraft_us=None,
            effective_arrival_us=effective_us,
            bearing_rate_deg_s=bearing_rate_deg_s,
            motion_comp_dt_us=motion_comp_dt_us,
            motion_corrected_beast_us=effective_us,
            motion_comp_applied=motion_applied,
            motion_comp_block_reason=motion_block_reason,
            burst_center_simple_us=burst_center_simple_us,
            burst_center_weighted_us=burst_center_weighted_us,
            burst_center_delta_us=burst_center_delta_us,
            burst_center_method=burst_center_method,
            burst_ts_first_reply_beast_us=burst_ts_first_reply_beast_us,
            burst_ts_strongest_reply_beast_us=burst_ts_strongest_reply_beast_us,
            burst_ts_simple_centroid_beast_us=burst_ts_simple_centroid_beast_us,
            burst_ts_weighted_centroid_beast_us=burst_ts_weighted_centroid_beast_us,
            burst_ts_mid_strong_window_beast_us=burst_ts_mid_strong_window_beast_us,
            burst_ts_last_reply_beast_us=burst_ts_last_reply_beast_us,
            burst_span_us=burst_span_us,
            peak_amplitude=peak_amplitude,
            position_interpolated=position_interpolated,
            position_extrapolated=position_extrapolated,
            position_source_age_s=position_source_age_s,
            position_projection_horizon_s=position_projection_horizon_s,
            truth_position_ts_beast_us=truth_position_ts_beast_us,
        )
        timeline_buf.append(obs)
        self._prune_live_sync_observation_buffer(timeline_buf, now_ts=obs.ts)
        if sync is not None and sync.period_s > 0:
            prediction = predict_sync_observation(
                sync,
                obs.burst_centroid_us,
                range_nm=obs.range_nm,
                bearing_rate_deg_s=obs.bearing_rate_deg_s,
                motion_comp_dt_us=obs.motion_comp_dt_us,
                motion_comp_block_reason=obs.motion_comp_block_reason,
            )
            residual_deg = (obs.bearing_deg - prediction.predicted_bearing_deg + 540.0) % 360.0 - 180.0
            abs_res = abs(residual_deg)
            residual_class = self._classify_sync_residual(abs_res)
            if abs_res <= _DF11_RESIDUAL_ON_TIME_THRESHOLD_DEG:
                timing_class = "on_time"
            elif residual_deg > 0:
                timing_class = "early"
            else:
                timing_class = "late"
            fit_reject_reason = None
            if not sync_update_eligible:
                fit_reject_reason = "not_sync_update_eligible"
            elif abs_res >= 150.0:
                fit_reject_reason = "near_wrap_residual"
            elif abs_res > 35.0:
                fit_reject_reason = "residual_gate"
            elif pos_age_s > 8.0:
                fit_reject_reason = "stale_position"
            elif residual_class == "rejected" or self._score_sync_burst_observation(obs) <= 0:
                fit_reject_reason = "zero_weight"
            fit_eligible = fit_reject_reason is None
            event_buf = self._live_burst_residual_events.setdefault(
                iid, deque()
            )
            sync_snapshot = self.get_live_sync_state_payload(
                iid,
                sync=sync,
                go_sync=dict(self._go_sync_states_by_iid.get(iid) or {}),
                suppress_consistency_logging=True,
            )
            event = self._build_recorded_residual_event(
                iid=iid,
                icao=icao,
                wall_ts=obs.ts,
                arrival_beast_us=obs.raw_arrival_us,
                beam_center_us=obs.burst_centroid_us,
                centroid_timestamp_us=obs.burst_centroid_us,
                residual_deg=residual_deg,
                display_residual_class=f"burst_{residual_class}",
                sync_snapshot=sync_snapshot,
                sync_revision=int(self._go_sync_diagnostic_history_revision.get(iid, 0)),
                reject_reason=fit_reject_reason,
                predicted_deg=prediction.predicted_bearing_deg,
                bearing_deg=obs.bearing_deg,
                range_nm=obs.range_nm,
                n_replies=obs.n_replies,
                signal_dbfs=obs.signal_dbfs,
                sync_update_eligible=bool(sync_update_eligible),
                fit_eligible=bool(fit_eligible),
                classification=residual_class,
                timing_class=timing_class,
                event_kind="burst",
                corrected_residual_deg=residual_deg,
                pos_age_s=obs.pos_age_s,
                dominant_family=bool(sync_update_eligible),
            )
            self._append_recorded_event(iid=iid, event=event, event_buf=event_buf, now_ts=obs.ts)

    def _build_recorded_residual_event(
        self,
        *,
        iid: int,
        icao: str,
        wall_ts: float,
        arrival_beast_us: float,
        beam_center_us: float,
        centroid_timestamp_us: float,
        residual_deg: float,
        display_residual_class: str,
        sync_snapshot: dict,
        sync_revision: int,
        reject_reason: str | None,
        predicted_deg: float | None,
        bearing_deg: float | None,
        range_nm: float | None,
        n_replies: int | None,
        signal_dbfs: float | None,
        sync_update_eligible: bool,
        fit_eligible: bool,
        classification: str | None,
        timing_class: str | None,
        event_kind: str,
        corrected_residual_deg: float | None = None,
        pos_age_s: float | None = None,
        dominant_family: bool | None = None,
        prefer_go_runtime: bool = False,
    ) -> dict:
        timestamp_component = f"{float(centroid_timestamp_us):.3f}"
        event_id = f"{int(iid)}:{event_kind}:{str(icao)}:{timestamp_component}"
        event_time_basis = "beam_center_us" if event_kind == "burst" else "arrival_beast_us"
        period_authority = sync_snapshot.get("period_authority")
        sync_authority = sync_snapshot.get("sync_authority")
        phase_authority = sync_snapshot.get("phase_authority")
        phase_basis = sync_snapshot.get("phase_basis")
        phase_offset_deg = float(sync_snapshot.get("phase_offset_deg") or 0.0)
        effective_period_s = sync_snapshot.get("effective_period_s")
        base_period_s = sync_snapshot.get("base_period_s")
        reference_icao = (
            sync_snapshot.get("strict_gate_ref_icao")
            or sync_snapshot.get("last_update_epoch_ref_icao")
            or sync_snapshot.get("go_diagnostic_last_update_epoch_ref_icao")
        )
        anchor_icao = sync_snapshot.get("phase_anchor_icao")
        anchor_status = sync_snapshot.get("phase_anchor_status")
        phase_status = sync_snapshot.get("phase_status")
        phase_status_display = sync_snapshot.get("phase_status_display")
        residual_class = classification
        hard_reject_reason = "wrapped_abs_residual_gt_50deg" if classification == "rejected" else None
        soft_reason = "soft_residual_weighting" if classification == "soft" else None
        return {
            "event_id": event_id,
            "event_kind": event_kind,
            "event_key": event_id,
            "wall_ts": float(wall_ts),
            "timestamp": float(wall_ts),
            "arrival_beast_us": float(arrival_beast_us),
            "beam_center_us": float(beam_center_us),
            "iid": int(iid),
            "icao": str(icao),
            "centroid_timestamp_us": float(centroid_timestamp_us),
            "event_time_basis": event_time_basis,
            "residual_deg": float(residual_deg),
            "residual_class": residual_class,
            "residual_basis": "runtime_effective",
            "residual_basis_period_s": effective_period_s,
            "residual_basis_phase_offset_deg": phase_offset_deg,
            "residual_basis_authority": period_authority,
            "display_residual_class": display_residual_class,
            "classification": classification,
            "timing_class": timing_class,
            "bearing_deg": float(bearing_deg) if bearing_deg is not None else None,
            "predicted_deg": float(predicted_deg) if predicted_deg is not None else None,
            "range_nm": float(range_nm) if range_nm is not None else None,
            "corrected_residual_deg": (
                float(corrected_residual_deg)
                if corrected_residual_deg is not None
                else (float(residual_deg) if bearing_deg is not None else None)
            ),
            "pos_age_s": float(pos_age_s) if pos_age_s is not None else None,
            "position_age_s": float(pos_age_s) if pos_age_s is not None else None,
            "aircraft_position_age_s": float(pos_age_s) if pos_age_s is not None else None,
            "n_replies": int(n_replies) if n_replies is not None else None,
            "signal_dbfs": float(signal_dbfs) if signal_dbfs is not None else None,
            "sync_update_eligible": bool(sync_update_eligible),
            "fit_eligible": bool(fit_eligible),
            "classifier_input": bool(fit_eligible),
            "chart_only_diagnostic": not bool(fit_eligible),
            "dominant_family": bool(dominant_family) if dominant_family is not None else bool(sync_update_eligible),
            "refinement_status": (
                sync_snapshot.get("refinement_status_display")
                or sync_snapshot.get("period_refinement_status")
            ),
            "refinement_status_raw": sync_snapshot.get("refinement_status_raw"),
            "refinement_status_display": sync_snapshot.get("refinement_status_display"),
            "refinement_fit_status": sync_snapshot.get("refinement_fit_status"),
            "refinement_lock_eligible": sync_snapshot.get("refinement_lock_eligible"),
            "refinement_lock_block_reason": sync_snapshot.get("refinement_lock_block_reason"),
            "refinement_gate_pass": sync_snapshot.get("refinement_gate_pass"),
            "refinement_gate_first_failed": sync_snapshot.get("refinement_gate_first_failed"),
            "refinement_reset_rebase_active": sync_snapshot.get("refinement_reset_rebase_active"),
            "refinement_out_of_bounds_active": sync_snapshot.get("refinement_out_of_bounds_active"),
            "refinement_slope_gate_pass": sync_snapshot.get("refinement_slope_gate_pass"),
            "refinement_candidate_stability_pass": sync_snapshot.get("refinement_candidate_stability_pass"),
            "reject_reason": reject_reason,
            "exclusion_reason": reject_reason,
            "hard_reject_reason": hard_reject_reason,
            "soft_reason": soft_reason,
            "base_period_s": base_period_s,
            "period_delta_s": sync_snapshot.get("period_delta_s"),
            "effective_period_s": effective_period_s,
            "period_authority": period_authority,
            "sync_authority": sync_authority,
            "phase_authority": phase_authority,
            "event_base_period_s": base_period_s,
            "event_period_delta_s": sync_snapshot.get("period_delta_s"),
            "event_effective_period_s": effective_period_s,
            "event_period_authority": period_authority,
            "event_sync_authority": sync_authority,
            "event_phase_authority": phase_authority,
            "phase_basis": phase_basis,
            "event_phase_basis": phase_basis,
            "phase_is_absolute": bool(sync_snapshot.get("phase_is_absolute", False)),
            "event_phase_is_absolute": bool(sync_snapshot.get("phase_is_absolute", False)),
            "phase_offset_deg": phase_offset_deg,
            "event_phase_offset_deg": phase_offset_deg,
            "phase_offset_basis": sync_snapshot.get("phase_offset_basis"),
            "event_phase_offset_basis": sync_snapshot.get("phase_offset_basis"),
            "phase_offset_geographic_deg": sync_snapshot.get("phase_offset_geographic_deg"),
            "event_phase_offset_geographic_deg": sync_snapshot.get("phase_offset_geographic_deg"),
            "phase_anchor_icao": anchor_icao,
            "event_phase_anchor_icao": anchor_icao,
            "phase_anchor_status": anchor_status,
            "event_phase_anchor_status": anchor_status,
            "anchor_icao": anchor_icao,
            "anchor_status": anchor_status,
            "anchor_trust": phase_status_display or phase_status,
            "reference_icao": reference_icao,
            "phase_epoch_us": float(sync_snapshot.get("phase_epoch_us") or 0.0),
            "event_phase_epoch_us": float(sync_snapshot.get("phase_epoch_us") or 0.0),
            "effective_period_source": sync_snapshot.get("effective_period_source"),
            "period_delta_source": sync_snapshot.get("period_delta_source"),
            "source_path": _recorded_source_path(
                event_kind=event_kind,
                sync_snapshot=sync_snapshot,
                prefer_go_runtime=prefer_go_runtime,
            ),
            "recording_path_kind": (
                "recorded_df11_timing" if event_kind == "df11" else "recorded_burst_alignment"
            ),
            "handoff_state": sync_snapshot.get("handoff_state"),
            "handoff_reason": sync_snapshot.get("handoff_reason"),
            "event_handoff_state": sync_snapshot.get("handoff_state"),
            "event_handoff_reason": sync_snapshot.get("handoff_reason"),
            "sync_revision": int(sync_revision),
            "sync_seq": None,
            "family_id": "unclassified",
            "family_role": "unclassified",
            "family_assignment_reason": "pending_stage8_family_assignment",
            "contamination_state": sync_snapshot.get("contamination_state"),
            "contamination_reason": sync_snapshot.get("contamination_reason"),
            "contamination_gate_reason": sync_snapshot.get("contamination_gate_reason"),
            "dominant_family_id": sync_snapshot.get("contamination_dominant_family_id"),
            "secondary_family_id": sync_snapshot.get("contamination_secondary_family_id"),
        }

    def _annotate_stage8_family_roles(self, iid: int, rows: list[dict]) -> dict:
        """Annotate rows with per-residual Stage 8 family role diagnostics."""
        with self._lock:
            contamination = self._detect_contamination_locked(iid)
            sync = self._live_sync_states.get(iid)
        state = str(contamination.get("state") or "insufficient_data")
        reason = str(contamination.get("reason") or "insufficient_data")
        gate_reason = (
            "contamination_detected"
            if state == "contaminated"
            else reason
        )
        now_ts = time.time()
        period_s = float(getattr(sync, "period_s", 0.0) or 0.0) if sync else 0.0
        window_s = self._CONTAMINATION_DETECTION_WINDOW_BASE_S
        if period_s > 0:
            window_s = max(period_s * 6.0 * 3.0, self._CONTAMINATION_DETECTION_WINDOW_BASE_S)
        cutoff_ts = now_ts - window_s

        by_icao: dict[str, list[float]] = defaultdict(list)
        for row in rows:
            wall_ts = float(row.get("wall_ts") or 0.0)
            if wall_ts < cutoff_ts:
                continue
            if not bool(row.get("fit_eligible")):
                continue
            icao = str(row.get("icao") or "")
            if not icao or icao == "000000":
                continue
            residual = row.get("residual_deg")
            if not _is_finite_number(residual):
                continue
            by_icao[icao].append(float(residual))

        per_icao_median: dict[str, float] = {}
        per_icao_count: dict[str, int] = {}
        for icao, residuals in by_icao.items():
            if len(residuals) < self._CONTAMINATION_PER_ICAO_MIN_OBS:
                continue
            med = _median_float(residuals)
            if med is None:
                continue
            per_icao_median[icao] = med
            per_icao_count[icao] = len(residuals)

        primary_icaos: set[str] = set()
        secondary_icaos: set[str] = set()
        if per_icao_median:
            sorted_icaos = sorted(per_icao_median, key=lambda icao: per_icao_count[icao], reverse=True)
            primary_seed = per_icao_median[sorted_icaos[0]]
            for icao in per_icao_median:
                delta = abs(_circular_delta_deg(per_icao_median[icao], primary_seed) or 0.0)
                if delta <= self._CONTAMINATION_PRIMARY_TOLERANCE_DEG:
                    primary_icaos.add(icao)
                else:
                    secondary_icaos.add(icao)

        for row in rows:
            row["contamination_state"] = state
            row["contamination_reason"] = reason
            row["contamination_gate_reason"] = gate_reason
            row["dominant_family"] = bool(row.get("sync_update_eligible", False))
            row["classifier_input"] = bool(row.get("fit_eligible", False))
            row["chart_only_diagnostic"] = not bool(row.get("fit_eligible", False))
            row["exclusion_reason"] = (
                str(row.get("reject_reason") or "not_fit_eligible")
                if not bool(row.get("fit_eligible", False))
                else None
            )

            icao = str(row.get("icao") or "")
            if not bool(row.get("fit_eligible", False)):
                row["family_id"] = "unclassified"
                row["family_role"] = "unclassified"
                row["family_assignment_reason"] = "not_fit_eligible_for_stage8"
                continue
            if icao in primary_icaos:
                row["family_id"] = "primary"
                row["family_role"] = "dominant"
                row["family_assignment_reason"] = "icao_median_within_primary_tolerance"
                continue
            if icao in secondary_icaos:
                row["family_id"] = "secondary"
                row["family_role"] = "secondary"
                row["family_assignment_reason"] = "icao_median_outside_primary_tolerance"
                continue
            row["family_id"] = "unclassified"
            row["family_role"] = "outlier"
            row["family_assignment_reason"] = "insufficient_icao_support_or_missing_median"
        return contamination

    def _build_recorded_event_diagnostics(
        self,
        *,
        iid: int,
        recorded_burst_events: list[dict],
        recorded_df11_events: list[dict],
        latest_arrival_us: float | None,
        window_s: float,
    ) -> dict:
        with self._lock:
            counters = dict(self._recorded_event_counters(iid))
            dropped_reason_counts = dict(counters.get("dropped_reason_counts") or {})
            diag_last = dict(self._recorded_event_diag_last_by_iid.get(iid) or {})
        burst_total = len(recorded_burst_events)
        df11_total = len(recorded_df11_events)
        all_events = list(recorded_burst_events) + list(recorded_df11_events)
        newest_event_us = max(
            [
                float(latest_arrival_us)
                if _is_finite_number(latest_arrival_us) else 0.0,
                *[
                    float(ev.get("beam_center_us") or 0.0)
                    for ev in recorded_burst_events
                ],
                *[
                    float(ev.get("arrival_beast_us") or 0.0)
                    for ev in recorded_df11_events
                ],
            ]
        )
        cutoff_us = newest_event_us - float(window_s) * 1_000_000.0 if newest_event_us > 0.0 else None
        burst_in_window = [
            event for event in recorded_burst_events
            if cutoff_us is None or float(event.get("beam_center_us") or 0.0) >= cutoff_us
        ]
        df11_in_window = [
            event for event in recorded_df11_events
            if cutoff_us is None or float(event.get("arrival_beast_us") or 0.0) >= cutoff_us
        ]
        window_events = burst_in_window + df11_in_window
        now_ts = time.time()
        wall_ages = [
            max(0.0, now_ts - float(event.get("wall_ts") or now_ts))
            for event in all_events
            if event.get("wall_ts") is not None
        ]
        appended_total = int(counters.get("appended_total") or 0)
        pruned_total = int(counters.get("pruned_total") or 0)
        prev_appended_total = int(diag_last.get("appended_total") or 0)
        prev_pruned_total = int(diag_last.get("pruned_total") or 0)
        diagnostics = {
            "backend_recorded_burst_events_created_total": int(counters.get("appended_burst_total") or 0),
            "backend_recorded_df11_events_created_total": int(counters.get("appended_df11_total") or 0),
            "backend_recorded_events_omitted_missing_geometry_total": int(dropped_reason_counts.get("missing_geometry") or 0),
            "recorded_event_count_total": burst_total + df11_total,
            "recorded_event_count_in_window": len(window_events),
            "recorded_burst_event_count_total": burst_total,
            "recorded_df11_event_count_total": df11_total,
            "recorded_burst_event_count_in_window": len(burst_in_window),
            "recorded_df11_event_count_in_window": len(df11_in_window),
            "oldest_recorded_event_age_s": max(wall_ages) if wall_ages else None,
            "newest_recorded_event_age_s": min(wall_ages) if wall_ages else None,
            "last_recorded_event_age_s": min(wall_ages) if wall_ages else None,
            "recorded_events_appended_last_poll": max(0, appended_total - prev_appended_total),
            "recorded_events_pruned_last_poll": max(0, pruned_total - prev_pruned_total),
            "recorded_events_dropped_reason_counts": dropped_reason_counts,
            "recorded_events_missing_bearing": sum(1 for event in burst_in_window if event.get("bearing_deg") is None),
            "recorded_events_missing_range": sum(1 for event in burst_in_window if event.get("range_nm") is None),
            "recorded_events_missing_corrected_residual": sum(
                1 for event in burst_in_window if event.get("corrected_residual_deg") is None
            ),
            "window_pruning_status": (
                "normal_pruning"
                if window_events and len(window_events) < len(all_events)
                else "awaiting_new_events" if not window_events and all_events
                else "active"
            ),
        }
        with self._lock:
            self._recorded_event_diag_last_by_iid[iid] = {
                "appended_total": appended_total,
                "pruned_total": pruned_total,
            }
        return diagnostics

    def _record_df11_residual_snapshot(
        self,
        iid: int,
        icao: str,
        arrival_us: float,
        signal_dbfs: float | None,
    ) -> None:
        with self._lock:
            sync = self._live_sync_states.get(iid)
            latest_arrival_us = self._iid_latest_arrival_us.get(iid)
            go_sync = dict(self._go_sync_states_by_iid.get(iid) or {})
        if sync is None or not _finite_positive(getattr(sync, "period_s", None)):
            return
        wall_ts = self._estimate_wall_time_from_arrival_us(arrival_us, latest_arrival_us)
        if wall_ts is None:
            return
        pos = self._adsb_tracker.get_position_at(icao, wall_ts)
        if pos is None or pos.get("lat") is None or pos.get("lon") is None:
            return
        receiver_lat = self._receiver_lat
        receiver_lon = self._receiver_lon
        if receiver_lat is None or receiver_lon is None:
            return
        truth_lat = pos["lat"]
        truth_lon = pos["lon"]
        bearing_deg = _bearing_deg_simple(receiver_lat, receiver_lon, truth_lat, truth_lon)
        range_nm = _haversine_nm_simple(receiver_lat, receiver_lon, truth_lat, truth_lon)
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
        if abs_res <= _DF11_RESIDUAL_ON_TIME_THRESHOLD_DEG:
            timing_class = "on_time"
        elif residual_deg > 0:
            timing_class = "early"
        else:
            timing_class = "late"
        sync_snapshot = self.get_live_sync_state_payload(
            iid,
            sync=sync,
            go_sync=go_sync,
            suppress_consistency_logging=True,
        )
        event = self._build_recorded_residual_event(
            iid=iid,
            icao=icao,
            wall_ts=wall_ts,
            arrival_beast_us=arrival_us,
            beam_center_us=arrival_us,
            centroid_timestamp_us=arrival_us,
            residual_deg=residual_deg,
            display_residual_class=f"df11_{timing_class}",
            sync_snapshot=sync_snapshot,
            sync_revision=int(self._go_sync_diagnostic_history_revision.get(iid, 0)),
            reject_reason="individual_df11_arrival",
            predicted_deg=prediction.predicted_bearing_deg,
            bearing_deg=bearing_deg,
            range_nm=range_nm,
            n_replies=1,
            signal_dbfs=signal_dbfs,
            sync_update_eligible=False,
            fit_eligible=False,
            classification=None,
            timing_class=timing_class,
            event_kind="df11",
            corrected_residual_deg=residual_deg,
            pos_age_s=pos.get("position_age_seconds"),
            dominant_family=False,
        )
        with self._lock:
            event_buf = self._live_df11_recorded_residual_events.setdefault(
                iid, deque()
            )
            self._append_recorded_event(iid=iid, event=event, event_buf=event_buf, now_ts=wall_ts)

    def _record_go_burst_residual_snapshot(self, evidence: dict) -> None:
        iid = int(evidence.get("iid") or 0)
        if iid <= 0:
            return
        with self._lock:
            sync = self._live_sync_states.get(iid)
            go_sync = dict(self._go_sync_states_by_iid.get(iid) or {})
            model = self._models.get(iid)
        if sync is None or not _finite_positive(getattr(sync, "period_s", None)):
            return
        truth_lat = evidence.get("truth_lat")
        truth_lon = evidence.get("truth_lon")
        if truth_lat is None or truth_lon is None:
            self._recorded_event_counters(iid)["dropped_reason_counts"]["missing_geometry"] += 1
            return
        radar_pos = _get_authoritative_radar_position(model) if model is not None else {"lat": None, "lon": None}
        radar_lat = radar_pos.get("lat")
        radar_lon = radar_pos.get("lon")
        geometry_available = radar_lat is not None and radar_lon is not None
        if not geometry_available:
            self._recorded_event_counters(iid)["dropped_reason_counts"]["missing_geometry"] += 1
        # Alternate burst timestamps are diagnostic candidates only. The
        # canonical Go centroid is the operational timestamp on every path.
        centroid_us = evidence.get("arrival_us")
        if not _is_finite_number(centroid_us):
            return
        bearing_deg = (
            _bearing_deg_simple(radar_lat, radar_lon, float(truth_lat), float(truth_lon))
            if geometry_available else None
        )
        range_nm = (
            _haversine_nm_simple(radar_lat, radar_lon, float(truth_lat), float(truth_lon))
            if geometry_available else None
        )
        prediction = predict_sync_observation(
            sync,
            float(centroid_us),
            range_nm=range_nm,
            bearing_rate_deg_s=None,
            motion_comp_dt_us=None,
            motion_comp_block_reason="go_recorded_burst_alignment",
        )
        residual_deg = (
            (bearing_deg - prediction.predicted_bearing_deg + 540.0) % 360.0 - 180.0
            if bearing_deg is not None else 0.0
        )
        abs_res = abs(residual_deg)
        residual_class = self._classify_sync_residual(abs_res) if bearing_deg is not None else "rejected"
        fit_reject_reason = None
        family_eligibility = str(evidence.get("family_eligibility") or "unknown")
        sync_update_eligible = family_eligibility == "eligible"
        pos_age_s = evidence.get("position_age_seconds")
        if not sync_update_eligible:
            fit_reject_reason = "not_sync_update_eligible"
        elif bearing_deg is not None and abs_res >= 150.0:
            fit_reject_reason = "near_wrap_residual"
        elif bearing_deg is not None and abs_res > 35.0:
            fit_reject_reason = "residual_gate"
        elif _is_finite_number(pos_age_s) and float(pos_age_s) > 8.0:
            fit_reject_reason = "stale_position"
        elif bearing_deg is None:
            fit_reject_reason = "missing_geometry"
        fit_eligible = fit_reject_reason is None
        sync_snapshot = self.get_live_sync_state_payload(
            iid,
            sync=sync,
            go_sync=go_sync,
            suppress_consistency_logging=True,
        )
        event = self._build_recorded_residual_event(
            iid=iid,
            icao=str(evidence.get("icao") or ""),
            wall_ts=float(evidence.get("wall_ts") or time.time()),
            arrival_beast_us=float(evidence.get("arrival_us") or centroid_us),
            beam_center_us=float(centroid_us),
            centroid_timestamp_us=float(centroid_us),
            residual_deg=residual_deg,
            display_residual_class=f"burst_{residual_class}",
            sync_snapshot=sync_snapshot,
            sync_revision=int(self._go_sync_diagnostic_history_revision.get(iid, 0)),
            reject_reason=fit_reject_reason,
            predicted_deg=prediction.predicted_bearing_deg,
            bearing_deg=bearing_deg,
            range_nm=range_nm,
            n_replies=int(evidence.get("n_replies") or 0),
            signal_dbfs=evidence.get("signal_dbfs"),
            sync_update_eligible=sync_update_eligible,
            fit_eligible=fit_eligible,
            classification=residual_class,
            timing_class=None,
            event_kind="burst",
            corrected_residual_deg=residual_deg if bearing_deg is not None else None,
            pos_age_s=pos_age_s,
            dominant_family=bool(evidence.get("dominant_family", False)),
            prefer_go_runtime=True,
        )
        _obs_geometry_ok = geometry_available and bearing_deg is not None
        _obs_period_ok = sync is not None and _finite_positive(getattr(sync, "period_s", None))
        _obs_dominant = sync_update_eligible
        _bridge_aligned = _obs_geometry_ok and _obs_period_ok and _obs_dominant
        if _bridge_aligned:
            _aligned_period_s = float(getattr(sync, "period_s", 0.0))
        else:
            _aligned_period_s = 0.0
        with self._lock:
            event_buf = self._live_burst_residual_events.setdefault(iid, deque())
            self._append_recorded_event(
                iid=iid,
                event=event,
                event_buf=event_buf,
                now_ts=float(evidence.get("wall_ts") or time.time()),
            )
        if _bridge_aligned:
            self._record_aligned_burst_sync_obs(
                iid=iid,
                icao=str(evidence.get("icao") or ""),
                burst_centroid_us=float(centroid_us),
                radar_lat=float(radar_lat),
                radar_lon=float(radar_lon),
                aircraft_lat=float(truth_lat),
                aircraft_lon=float(truth_lon),
                n_replies=int(evidence.get("n_replies") or 0),
                signal_dbfs=evidence.get("signal_dbfs"),
                pos_age_s=float(pos_age_s or 0.0),
                period_s=_aligned_period_s,
            )
    @staticmethod
    def _score_sync_burst_observation(obs: AlignedBurstSyncObs) -> float:
        """Quality weight for one aligned burst observation. Higher = more influence.

        Combines reply count, signal strength, and position age into a single
        weight that reduces the influence of marginal or stale observations
        without blocking them entirely.
        """
        # Reply count: more replies → better burst-centre accuracy
        n_weight = min(obs.n_replies / 4.0, 1.0)

        # Signal weight: stronger signal → better amplitude-weighted centre
        if obs.signal_dbfs is not None:
            # Map [-50 dBFS, -10 dBFS] → [0.2, 1.0]; stronger signal gets more weight
            sig_weight = max(0.2, min(1.0, (obs.signal_dbfs + 50.0) / 40.0))
        else:
            sig_weight = 0.5  # neutral when signal strength is unavailable

        # Position age: fresher ADS-B position → more reliable geometric bearing
        if obs.pos_age_s <= 1.0:
            age_weight = 1.0
        elif obs.pos_age_s <= 5.0:
            age_weight = 0.8
        elif obs.pos_age_s <= 10.0:
            age_weight = 0.5
        else:
            age_weight = 0.2

        return n_weight * sig_weight * age_weight

    @staticmethod
    def _decimate_observations(
        entries: list[dict],
        max_points: int,
        *,
        class_key: str = "classification",
        time_key: str = "beam_center_us",
    ) -> list[dict]:
        """Deterministically decimate a list of residual observation dicts.

        When len(entries) > max_points, the list is downsampled with a stride
        that keeps point count <= max_points while preserving the oldest and
        newest entry.  Class-balanced mode is attempted first: each residual
        class (inlier/soft/rejected) gets a proportional share of the budget
        so rare rejected points are not erased by dense inlier bands.
        Falls back to uniform stride when class information is unavailable.
        """
        n = len(entries)
        max_points = max(1, int(max_points))
        if n <= max_points:
            return entries
        classes: dict[str, list[int]] = {}
        for i, entry in enumerate(entries):
            cls = str(entry.get(class_key) or "unclassified")
            classes.setdefault(cls, []).append(i)

        def strictly_bound(indices: set[int]) -> list[int]:
            ordered = sorted(indices | {0, n - 1})
            if len(ordered) <= max_points:
                return ordered
            if max_points == 1:
                return [n - 1]

            retained = {0, n - 1}
            for class_indices in sorted(classes.values(), key=len):
                if len(retained) >= max_points:
                    break
                retained.add(class_indices[-1])

            candidates = [index for index in ordered if index not in retained]
            remaining = max_points - len(retained)
            if remaining > 0 and candidates:
                if remaining >= len(candidates):
                    retained.update(candidates)
                elif remaining == 1:
                    retained.add(candidates[len(candidates) // 2])
                else:
                    last = len(candidates) - 1
                    for slot in range(remaining):
                        retained.add(candidates[round(slot * last / (remaining - 1))])
            return sorted(retained)[:max_points]

        n_classes = sum(1 for idxs in classes.values() if idxs)
        if n_classes <= 1:
            stride = max(1, (n + max_points - 1) // max_points)
            indices = strictly_bound(set(range(0, n, stride)))
            return [entries[i] for i in indices]
        budget = max(n_classes, max_points)
        per_class = max(1, budget // n_classes)
        selected: set[int] = set()
        for idxs in classes.values():
            n_cls = len(idxs)
            if n_cls <= per_class:
                selected.update(idxs)
                continue
            stride = max(1, n_cls // per_class)
            for j in range(0, n_cls, stride):
                selected.add(idxs[j])
            selected.add(idxs[0])
            selected.add(idxs[-1])
        return [entries[i] for i in strictly_bound(selected)]

    @staticmethod
    def _classify_sync_residual(abs_residual_deg: float) -> str:
        """Classify a sync residual magnitude as 'inlier', 'soft', or 'rejected'.

        Used by the Python sync solver to weight observations.
        Sync maintenance uses stricter thresholds than localisation candidate
        acceptance so weak data does not aggressively steer the phase anchor.
        """
        if abs_residual_deg <= 20.0:
            return "inlier"
        if abs_residual_deg <= 50.0:
            return "soft"
        return "rejected"

    @staticmethod
    def _implied_phase_offset_deg(
        entry: dict,
        sync: LiveSyncState,
        epoch_us: float,
    ) -> float:
        """Return the offset implied by one observation at epoch_us.

        The timestamp is the same Beast-relative effective timestamp used by
        predict_sync_observation().  Waveform correction is inverted because the
        predictor computes `bearing = phase + offset - waveform_correction`.
        """
        period_us = sync.period_s * 1_000_000.0
        phase_rel = ((entry["effective_us"] - epoch_us) / period_us * 360.0) if period_us > 0 else 0.0
        obs = entry["obs"]
        return (obs.bearing_deg - phase_rel) % 360.0

    def _select_phase_anchor_aircraft(
        self,
        iid: int,
        scored: list[dict],
        existing: LiveSyncState,
        epoch_us: float,
        now_ts: float,
    ) -> dict:
        """Rank and select the aircraft used for anchor-relative phase anchoring.

        This is deliberately separate from period fitting.  Candidates are
        scored on their own short-window coherence: enough recent observations,
        low circular spread of implied offsets, fresh positions, fit eligibility,
        burst quality, and residual-quality memory.  The current anchor gets
        hysteresis so the selected branch does not flap between similar aircraft.
        """
        by_icao: dict[str, list[dict]] = defaultdict(list)
        for entry in scored:
            obs = entry["obs"]
            if not getattr(obs, "sync_update_eligible", True):
                continue
            if obs.icao:
                by_icao[obs.icao].append(entry)

        quality_memory = self._live_icao_sync_quality.get(iid) or {}
        candidates: list[dict] = []
        for icao, rows in by_icao.items():
            count = len(rows)
            offsets = [self._implied_phase_offset_deg(row, existing, epoch_us) for row in rows]
            weights = [max(row.get("anchor_weight", 0.0), 0.05) for row in rows]
            offset_mean = _circular_weighted_mean_deg(offsets, weights)
            spread = _circular_mad_deg(offsets, offset_mean)
            fit_count = sum(1 for row in rows if row.get("fit_eligible") and row.get("weight", 0.0) > 0.0)
            fit_fraction = fit_count / count if count else 0.0
            pos_ages = sorted(row["obs"].pos_age_s for row in rows if row["obs"].pos_age_s is not None)
            median_pos_age = _median_float(pos_ages) if pos_ages else None
            last_age_s = now_ts - max(row["obs_ts"] for row in rows)
            signals = [row["obs"].signal_dbfs for row in rows if row["obs"].signal_dbfs is not None]
            mean_signal = sum(signals) / len(signals) if signals else None
            mean_weight = sum(weights) / len(weights) if weights else 0.0
            q_entry = quality_memory.get(icao)
            q_mad = q_entry.residual_mad_deg if q_entry is not None else None
            q_bias = abs(q_entry.residual_median_deg) if q_entry is not None else None

            reject_reasons = []
            warning_reasons = []
            if count < 3:
                reject_reasons.append("insufficient_observations")
            if spread is None or spread > 60.0:
                reject_reasons.append("phase_spread_too_large")
            elif spread > 18.0:
                warning_reasons.append("phase_spread_high")
            if median_pos_age is not None and median_pos_age > 15.0:
                reject_reasons.append("stale_positions")
            elif median_pos_age is not None and median_pos_age > 6.0:
                warning_reasons.append("position_age_high")
            if last_age_s > 30.0:
                reject_reasons.append("stale_anchor_observations")
            elif last_age_s > 12.0:
                warning_reasons.append("anchor_observations_aging")
            quality_warning = _icao_quality_anchor_warning(q_entry)
            if quality_warning is not None:
                warning_reasons.append(quality_warning)

            count_score = min(count / 8.0, 1.0)
            spread_score = 0.0 if spread is None else max(0.0, min(1.0, 1.0 - spread / 30.0))
            age_score = 0.5 if median_pos_age is None else max(0.0, min(1.0, 1.0 - median_pos_age / 15.0))
            signal_score = 0.6 if mean_signal is None else max(0.0, min(1.0, (mean_signal + 50.0) / 35.0))
            quality_score = _icao_quality_memory_score(q_entry)
            score = 100.0 * (
                0.28 * count_score
                + 0.30 * spread_score
                + 0.18 * fit_fraction
                + 0.12 * age_score
                + 0.07 * signal_score
                + 0.05 * quality_score
            )
            if reject_reasons:
                score *= 0.25
            elif warning_reasons:
                score *= 0.75

            candidates.append({
                "icao": icao,
                "score": score,
                "status": "rejected" if reject_reasons else "candidate",
                "reject_reasons": reject_reasons,
                "warning_reasons": warning_reasons,
                "obs_count": count,
                "fit_eligible_count": fit_count,
                "fit_eligible_fraction": fit_fraction,
                "offset_mean_deg": offset_mean,
                "spread_deg": spread,
                "median_pos_age_s": median_pos_age,
                "last_age_s": last_age_s,
                "mean_signal_dbfs": mean_signal,
                "mean_weight": mean_weight,
                "quality_residual_mad_deg": q_mad,
                "quality_residual_bias_deg": q_bias,
                "score_breakdown": {
                    "count": count_score,
                    "spread": spread_score,
                    "fit_fraction": fit_fraction,
                    "position_age": age_score,
                    "signal": signal_score,
                    "quality_memory": quality_score,
                },
            })

        candidates.sort(key=lambda row: row["score"], reverse=True)
        eligible = [row for row in candidates if row["status"] != "rejected"]
        selected = eligible[0] if eligible else None
        replacement_reason = "no_eligible_anchor" if selected is None else None

        current = existing.phase_anchor_icao
        current_candidate = next((row for row in eligible if row["icao"] == current), None) if current else None
        if selected is not None and current_candidate is not None and selected["icao"] != current:
            materially_better = selected["score"] >= current_candidate["score"] + 18.0 and selected["score"] >= current_candidate["score"] * 1.35
            current_poor = (
                (current_candidate.get("spread_deg") is not None and current_candidate["spread_deg"] > 12.0)
                or current_candidate.get("last_age_s", 0.0) > 8.0
                or current_candidate.get("fit_eligible_fraction", 0.0) < 0.6
            )
            if not materially_better and not current_poor:
                selected = current_candidate
                replacement_reason = "kept_current_anchor_hysteresis"
            else:
                replacement_reason = "better_candidate" if materially_better else "current_anchor_degraded"
        elif selected is not None and current and selected["icao"] != current:
            replacement_reason = "current_anchor_not_eligible"
        elif selected is not None and not current:
            replacement_reason = "initial_anchor"

        if selected is not None:
            for row in candidates:
                if row["icao"] == selected["icao"]:
                    row["status"] = "selected"
                    break

        return {
            "selected": selected,
            "candidates": candidates,
            "replacement_reason": replacement_reason,
        }

    def _solve_phase_anchor_from_icao(
        self,
        anchor_icao: str,
        scored: list[dict],
        existing: LiveSyncState,
        epoch_us: float,
    ) -> dict | None:
        """Solve anchor-relative phase offset from one selected aircraft."""
        rows = [
            row for row in scored
            if row["icao"] == anchor_icao
            and row.get("anchor_weight", 0.0) > 0.0
            and getattr(row["obs"], "sync_update_eligible", True)
            and row["obs"].pos_age_s <= 15.0
            and row.get("fit_reject_reason") != "near_wrap_residual"
        ]
        if len(rows) < 3:
            rows = [
                row for row in scored
                if row["icao"] == anchor_icao
                and row.get("anchor_weight", 0.0) > 0.0
                and getattr(row["obs"], "sync_update_eligible", True)
                and row.get("fit_reject_reason") != "near_wrap_residual"
            ]
        if len(rows) < 3:
            return None

        offsets = [self._implied_phase_offset_deg(row, existing, epoch_us) for row in rows]
        weights = [max(row.get("anchor_weight", 0.0), 0.05) for row in rows]
        raw = _circular_weighted_mean_deg(offsets, weights)
        spread = _circular_mad_deg(offsets, raw)
        if raw is None:
            return None

        existing_at_epoch = (
            ((epoch_us - existing.phase_epoch_us) / (existing.period_s * 1_000_000.0) * 360.0)
            + existing.phase_offset_deg
        ) % 360.0 if existing.period_s > 0 else existing.phase_offset_deg
        delta = _circular_delta_deg(raw, existing_at_epoch) or 0.0
        # Anchor updates may correct a wrong absolute branch, but still cap each
        # step so one outlier burst cannot jerk the live sweep.
        alpha = 0.35 if existing.phase_anchor_icao == anchor_icao else 0.65
        if spread is not None and spread <= 4.0 and existing.phase_anchor_icao != anchor_icao:
            alpha = 0.8
        max_step = 120.0 if existing.phase_anchor_icao != anchor_icao and spread is not None and spread <= 5.0 and len(rows) >= 4 else 45.0
        limited_delta = max(-max_step, min(max_step, delta * alpha))
        smoothed = (existing_at_epoch + limited_delta) % 360.0
        return {
            "offset_raw_deg": raw,
            "offset_smoothed_deg": smoothed,
            "spread_deg": spread,
            "obs_count": len(rows),
            "delta_from_existing_deg": delta,
        }

    def _validate_phase_anchor_against_population(
        self,
        anchor_icao: str,
        anchor_offset_deg: float,
        scored: list[dict],
        existing: LiveSyncState,
        epoch_us: float,
    ) -> dict:
        """Use non-anchor aircraft to validate and gently nudge the anchor."""
        by_icao: dict[str, list[dict]] = defaultdict(list)
        for row in scored:
            if row["icao"] == anchor_icao:
                continue
            if row.get("anchor_weight", 0.0) <= 0.0:
                continue
            if not getattr(row["obs"], "sync_update_eligible", True):
                continue
            if row.get("fit_reject_reason") == "near_wrap_residual":
                continue
            by_icao[row["icao"]].append(row)

        contributors = []
        rejected = []
        for icao, rows in by_icao.items():
            if len(rows) < 2:
                rejected.append({"icao": icao, "reason": "insufficient_observations", "error_deg": None})
                continue
            offsets = [self._implied_phase_offset_deg(row, existing, epoch_us) for row in rows]
            weights = [max(row.get("anchor_weight", 0.0), 0.05) for row in rows]
            offset = _circular_weighted_mean_deg(offsets, weights)
            spread = _circular_mad_deg(offsets, offset)
            error = _circular_delta_deg(offset, anchor_offset_deg) if offset is not None else None
            if offset is None or error is None:
                rejected.append({"icao": icao, "reason": "offset_unavailable", "error_deg": None})
            elif spread is not None and spread > 20.0:
                rejected.append({"icao": icao, "reason": "phase_spread_too_large", "error_deg": error})
            elif abs(error) > 45.0:
                rejected.append({"icao": icao, "reason": "branch_disagreement", "error_deg": error})
            elif abs(error) > 25.0:
                rejected.append({"icao": icao, "reason": "validation_gate", "error_deg": error})
            else:
                contributors.append({
                    "icao": icao,
                    "error_deg": error,
                    "offset_deg": offset,
                    "spread_deg": spread,
                    "obs_count": len(rows),
                    "weight": sum(weights),
                })

        errors = [row["error_deg"] for row in contributors]
        median_error = _median_float(sorted(errors)) if errors else None
        nudge = 0.0
        if contributors:
            weighted_error = sum(row["error_deg"] * row["weight"] for row in contributors) / sum(row["weight"] for row in contributors)
            # Validation aircraft may refine the selected branch but cannot pick
            # a different branch; cap the nudge tightly.
            nudge = max(-3.0, min(3.0, weighted_error * 0.15))

        strong_rejects = [row for row in rejected if row.get("error_deg") is not None and abs(row["error_deg"]) > 45.0]
        if contributors:
            status = "confirmed"
        elif strong_rejects:
            status = "population_disagrees"
        else:
            status = "anchor_only"

        _MAX_VALIDATION_CONTRIBUTOR_ICAOS = 20
        contributor_icaos = sorted(
            {row["icao"] for row in contributors}
        )[:_MAX_VALIDATION_CONTRIBUTOR_ICAOS]
        return {
            "contributors": contributors,
            "rejected": rejected,
            "contributor_count": len(contributors),
            "contributor_icaos": contributor_icaos,
            "reject_count": len(rejected),
            "median_error_deg": median_error,
            "nudge_deg": nudge,
            "status": status,
        }

    def _resolve_phase_anchor_state(
        self,
        iid: int,
        scored: list[dict],
        existing: LiveSyncState,
        epoch_us: float,
        now_ts: float,
        mixed_fallback_offset: float,
    ) -> dict:
        """Resolve anchor-relative phase anchor selection, solve, and validation.

        This keeps the anchor-relative branch as one coherent unit separate from
        the broader multi-aircraft period-fit state machine.
        """
        anchor_selection = self._select_phase_anchor_aircraft(
            iid=iid,
            scored=scored,
            existing=existing,
            epoch_us=epoch_us,
            now_ts=now_ts,
        )
        selected_anchor = anchor_selection.get("selected")
        anchor_solution = None
        validation = {
            "contributors": [],
            "rejected": [],
            "contributor_count": 0,
            "reject_count": 0,
            "median_error_deg": None,
            "nudge_deg": 0.0,
            "status": "unavailable",
        }
        phase_anchor_status = "fallback_mixed"
        phase_anchor_icao = existing.phase_anchor_icao
        phase_anchor_score = 0.0
        phase_anchor_obs_count = 0
        phase_anchor_raw = None
        phase_anchor_smoothed = None
        phase_anchor_spread = None
        phase_anchor_since_ts = existing.phase_anchor_since_ts
        phase_anchor_replacement_reason = anchor_selection.get("replacement_reason")
        new_offset = mixed_fallback_offset
        population_validation_state: str | None = None
        population_validation_reason: str | None = None

        if selected_anchor is not None:
            phase_anchor_icao = selected_anchor["icao"]
            anchor_solution = self._solve_phase_anchor_from_icao(
                phase_anchor_icao,
                scored,
                existing,
                epoch_us,
            )
            if anchor_solution is not None:
                phase_anchor_score = selected_anchor["score"]
                phase_anchor_obs_count = anchor_solution["obs_count"]
                phase_anchor_raw = anchor_solution["offset_raw_deg"]
                phase_anchor_smoothed = anchor_solution["offset_smoothed_deg"]
                phase_anchor_spread = anchor_solution["spread_deg"]
                if existing.phase_anchor_icao != phase_anchor_icao or existing.phase_anchor_since_ts is None:
                    phase_anchor_since_ts = now_ts
                validation = self._validate_phase_anchor_against_population(
                    phase_anchor_icao,
                    phase_anchor_raw,
                    scored,
                    existing,
                    epoch_us,
                )
                import config as _cfg
                monitor_enabled = bool(getattr(_cfg, "RADAR_SYNC_POPULATION_MONITOR_ENABLED", True))

                if not monitor_enabled:
                    new_offset = (phase_anchor_smoothed + validation["nudge_deg"]) % 360.0
                    phase_anchor_status = "selected" if validation["status"] != "anchor_only" else "anchor_only"
                    population_validation_state = "disabled"
                    population_validation_reason = "monitor_disabled"
                else:
                    hold_key = (iid, phase_anchor_icao)
                    hold_expiry = self._population_demotion_hold.get(hold_key, 0.0)
                    in_hold = now_ts < hold_expiry

                    strong_disagree = (
                        validation["status"] == "population_disagrees"
                        and validation["reject_count"] >= 2
                        and validation["contributor_count"] == 0
                    )

                    if strong_disagree or in_hold:
                        if strong_disagree:
                            self._population_demotion_hold[hold_key] = now_ts + 10.0
                        phase_anchor_status = "population_demoted"
                        phase_anchor_replacement_reason = "population_demoted"
                        new_offset = mixed_fallback_offset
                        population_validation_state = "fail"
                        population_validation_reason = (
                            "population_demoted_hold_active"
                            if (in_hold and not strong_disagree)
                            else "population_demoted"
                        )
                    else:
                        new_offset = (phase_anchor_smoothed + validation["nudge_deg"]) % 360.0
                        phase_anchor_status = "selected" if validation["status"] != "anchor_only" else "anchor_only"
                        if validation["status"] in {"confirmed", "anchor_only"}:
                            population_validation_state = "pass"
                            population_validation_reason = validation["status"]
                        else:
                            population_validation_state = "insufficient_data"
                            population_validation_reason = validation["status"]

                    # Lazy cleanup: evict holds that expired more than 60 s ago.
                    self._population_demotion_hold = {
                        k: v for k, v in self._population_demotion_hold.items()
                        if v > now_ts - 60.0
                    }
            else:
                phase_anchor_status = "fallback_mixed_anchor_solve_failed"
                phase_anchor_replacement_reason = "anchor_solve_failed"

        return {
            "anchor_selection": anchor_selection,
            "selected_anchor": selected_anchor,
            "anchor_solution": anchor_solution,
            "validation": validation,
            "offset_deg": new_offset,
            "phase_anchor_icao": phase_anchor_icao,
            "phase_anchor_score": phase_anchor_score,
            "phase_anchor_obs_count": phase_anchor_obs_count,
            "phase_anchor_spread_deg": phase_anchor_spread,
            "phase_anchor_status": phase_anchor_status,
            "phase_anchor_since_ts": phase_anchor_since_ts,
            "phase_anchor_replacement_reason": phase_anchor_replacement_reason,
            "phase_anchor_no_candidate_reason": anchor_selection.get("no_candidate_reason"),
            "population_validation_state": population_validation_state,
            "population_validation_reason": population_validation_reason,
        }

    def _update_simple_live_sync_state(
        self,
        iid: int,
        period_s: float,
        sync_quality: float | None = None,
    ) -> None:
        """Thin wrapper around the extracted Python simple live sync updater."""
        return update_simple_live_sync_state(self, iid=iid, period_s=period_s, sync_quality=sync_quality)

    def _finalize_pending_burst(
        self,
        iid: int,
        icao: str,
    ) -> dict | None:
        pending_bursts = self._live_bursts.get(iid)
        if pending_bursts is None:
            return None

        replies = pending_bursts.pop(icao, [])
        if not replies:
            return None

        refinement = refine_burst_center(replies)
        timestamp_candidates = _compute_burst_timestamp_candidates(replies)
        burst_centroid_us = refinement["beam_center_us"]
        burst_signal = max((s for _, s in replies if s is not None), default=None)

        centroid_hist = self._live_burst_centroids[iid].setdefault(icao, [])
        centroid_hist.append(burst_centroid_us)
        if len(centroid_hist) > 30:
            centroid_hist.pop(0)

        fired = {
            "icao": icao,
            "burst_centroid_us": burst_centroid_us,
            "burst_signal": burst_signal,
            "n_replies": len(replies),
            "burst_center_method": refinement.get("beam_center_method", "centroid"),
            "burst_center_simple_us": refinement.get("beam_center_simple_us"),
            "burst_center_weighted_us": refinement.get("beam_center_weighted_us"),
            "burst_center_delta_us": refinement.get("beam_center_delta_us"),
            **timestamp_candidates,
        }
        if self._diagnostics_enabled:
            fired["replies"] = [
                {"arrival_us": arrival_us, "signal_dbfs": signal_dbfs}
                for arrival_us, signal_dbfs in replies
            ]
        return fired

    def _finalize_expired_pending_bursts(
        self,
        iid: int,
        current_arrival_us: float,
    ) -> list[dict]:
        pending_bursts = self._live_bursts.get(iid)
        last_arrival = self._live_last_arrival.get(iid)
        if pending_bursts is None or last_arrival is None:
            return []

        expired_icaos = [
            icao
            for icao, last_us in list(last_arrival.items())
            if current_arrival_us - last_us > BURST_GAP_US
        ]
        fired_bursts: list[dict] = []
        for expired_icao in expired_icaos:
            fired = self._finalize_pending_burst(iid, expired_icao)
            last_arrival.pop(expired_icao, None)
            if fired is not None:
                fired_bursts.append(fired)

        fired_bursts.sort(key=lambda burst: burst["burst_centroid_us"])
        return fired_bursts

    def _record_dwell_profile(
        self,
        iid: int,
        icao: str,
        beam_center_us: float,
        replies: list[dict] | None,
    ) -> None:
        """Retain completed per-reply dwell data only when diagnostics are enabled."""
        if not self._diagnostics_enabled or not replies:
            return
        self._dwell_profiles.setdefault(
            iid,
            deque(maxlen=self._DWELL_PROFILE_MAX),
        ).append({
            "icao": icao,
            "beam_center_us": beam_center_us,
            "replies": list(replies),
        })

    def _burst_matches_dominant_period_family(
        self,
        iid: int,
        icao: str,
        period_s: float,
    ) -> bool:
        model = self._models.get(iid)
        if model is not None and model.rotation_model is not None:
            rotation_model = model.rotation_model
            if icao in rotation_model.folded:
                return True
            if icao in rotation_model.residual or icao in rotation_model.secondary_folded:
                return False

        centroids = self._live_burst_centroids.get(iid, {}).get(icao, [])
        if len(centroids) < MIN_BURSTS:
            return False

        sorted_centroids = sorted(centroids)
        intervals_s = [
            (sorted_centroids[i + 1] - sorted_centroids[i]) / 1_000_000.0
            for i in range(len(sorted_centroids) - 1)
        ]
        valid = [iv for iv in intervals_s if 0.5 < iv < 30.0]
        if len(valid) < 2:
            return False

        median_period = statistics.median(valid)
        return abs(median_period - period_s) / period_s <= PERIOD_MATCH_TOLERANCE

    def _should_suppress_frame_start(self, iid: int, start_us: float, period_s: float) -> bool:
        last_start = self._live_last_frame_start_us.get(iid)
        if last_start is None:
            return False
        min_spacing_us = period_s * 1_000_000.0 * _MIN_FRAME_START_SEPARATION_FRACTION
        return (start_us - last_start) < min_spacing_us

    def _burst_matches_reference_phase_family(
        self,
        iid: int,
        ref_icao: str,
        ref_arrival_us: float,
        icao: str,
        burst_centroid_us: float,
        period_s: float,
    ) -> bool:
        if icao == ref_icao or period_s <= 0:
            return True

        ref_centroids = self._live_burst_centroids.get(iid, {}).get(ref_icao, [])
        icao_centroids = self._live_burst_centroids.get(iid, {}).get(icao, [])
        if not ref_centroids or not icao_centroids:
            return True

        period_us = period_s * 1_000_000.0
        tolerance_us = max(CO_SWEEP_WINDOW_US, period_us * _PHASE_FAMILY_TOLERANCE_FRACTION)

        historical_offsets_us: list[float] = []
        prior_refs = [centroid for centroid in ref_centroids if centroid < ref_arrival_us]
        prior_obs = [centroid for centroid in icao_centroids if centroid < burst_centroid_us]
        if not prior_refs or not prior_obs:
            return True

        for obs_centroid in prior_obs:
            nearest_ref = min(prior_refs, key=lambda ref_centroid: abs(obs_centroid - ref_centroid))
            offset_us = (obs_centroid - nearest_ref) % period_us
            historical_offsets_us.append(offset_us)

        if len(historical_offsets_us) < _PHASE_FAMILY_HISTORY_MIN:
            return True

        historical_offsets_us.sort()
        expected_offset_us = statistics.median(historical_offsets_us)
        observed_offset_us = (burst_centroid_us - ref_arrival_us) % period_us
        circular_delta_us = min(
            abs(observed_offset_us - expected_offset_us),
            period_us - abs(observed_offset_us - expected_offset_us),
        )
        return circular_delta_us <= tolerance_us

    @staticmethod
    def _eligible_for_pair_generation(model: RadarIID, icao: str) -> bool:
        rotation_model = getattr(model, "rotation_model", None)
        if rotation_model is None:
            return True
        if icao in getattr(rotation_model, "residual", {}):
            return False
        if icao in getattr(rotation_model, "secondary_folded", {}):
            return False
        folded = getattr(rotation_model, "folded", {})
        if folded:
            return icao in folded
        return True

    def _on_df11_frame_builder(self, iid: int, icao: str, arrival_us: float, signal_dbfs: float | None) -> None:
        """Process a single DF11 reply for live frame building.

        Incremental burst detection per aircraft:
          - Replies within BURST_GAP_US are accumulated into a pending burst.
          - A gap > BURST_GAP_US finalises the previous burst → centroid computed.

        When a reference aircraft burst fires → close current frame, start new one.
        When another aircraft burst fires → add to current frame with phase.

        Reference aircraft is selected automatically once enough live burst data
        has accumulated (≥4 bursts per aircraft, ≥2 aircraft with data).
        """
        model = self._models.get(iid)
        # Compute authoritative period; may be None during bootstrap.  Burst
        # accumulation and BurstRecord emission proceed regardless — only frame
        # timing logic is gated on having a valid period.
        period_s: float | None = None
        if model is not None and model.period_s is not None:
            period_s = self._get_authoritative_frame_period_s(iid, model.period_s)
        period_us = period_s * 1_000_000.0 if period_s is not None else None

        # Ensure per-IID state exists
        if iid not in self._live_bursts:
            self._live_bursts[iid] = {}
            self._live_burst_diagnostic_replies[iid] = {}
            self._live_last_arrival[iid] = {}
            self._live_burst_centroids[iid] = {}
            self._live_frames[iid] = None
            self._live_completed_frames[iid] = deque(maxlen=self._LIVE_FRAMES_MAX)
            self._live_frame_counters[iid] = 0
            self._burst_records.setdefault(iid, deque())
        if iid not in self._live_burst_diagnostic_replies:
            self._live_burst_diagnostic_replies[iid] = {}
        if iid not in self._live_aligned_burst_obs:
            self._live_aligned_burst_obs[iid] = deque(maxlen=self._MULTI_SYNC_OBS_MAX)

        pending_bursts = self._live_bursts[iid]
        last_arrival = self._live_last_arrival[iid]

        fired_bursts = self._finalize_expired_pending_bursts(iid, arrival_us)

        # Add this reply to the pending burst
        pending_bursts.setdefault(icao, []).append((arrival_us, signal_dbfs))
        last_arrival[icao] = arrival_us

        if not fired_bursts:
            return  # Still accumulating

        # --- One or more bursts have fired ---
        for fired_burst in fired_bursts:
            fired_icao = fired_burst["icao"]
            burst_centroid_us = fired_burst["burst_centroid_us"]
            burst_signal = fired_burst["burst_signal"]
            n_replies = fired_burst.get("n_replies", 1)

            # Emit compact BurstRecord for rotation analysis and sync fitting.
            # Core fields only; enrichment (position, family flags) can be layered
            # on separately if needed by other consumers.
            self._append_burst_record(
                iid,
                BurstRecord(
                    iid=iid,
                    icao=fired_icao,
                    centroid_us=burst_centroid_us,
                    n_replies=n_replies,
                    signal_dbfs=burst_signal,
                ),
            )
            self._record_dwell_profile(
                iid=iid,
                icao=fired_icao,
                beam_center_us=burst_centroid_us,
                replies=fired_burst.get("replies"),
            )

            # All remaining logic requires a usable period; skip during bootstrap
            # so that burst records and centroid history still accumulate.
            if period_us is None:
                continue

            current_frame = self._live_frames.get(iid)
            if current_frame is not None and burst_centroid_us >= current_frame.ref_arrival_us + period_us:
                self._finalize_live_frame(iid, period_s)
                current_frame = None

            # Freeze the reference for an open frame. Only choose/re-evaluate the
            # reference when no frame is currently in progress.
            if current_frame is not None:
                ref_icao = current_frame.ref_icao
            else:
                override = model.reference_aircraft_override
                prev_ref_icao = model.reference_aircraft.ref_icao if model.reference_aircraft else None
                if override is not None:
                    ref_icao = override
                    if prev_ref_icao != override:
                        from .models import ReferenceAircraftInfo
                        model.reference_aircraft = ReferenceAircraftInfo(
                            ref_icao=override,
                            ref_score=None,
                            ref_since_sweep=0,
                            hysteresis_margin=0.0,
                        )
                else:
                    ref_icao = self._select_reference_from_live_bursts(
                        iid, period_s, now_us=burst_centroid_us
                    )
                    if ref_icao is None:
                        continue  # Not enough data yet

            # Look up position from the ADS-B tracker
            lat = lon = None
            interpolated = False
            position_age_seconds = 0.0
            position_extrapolated = False
            position_source_age_s = None
            position_source_time_offset_s = None
            position_projection_horizon_s = None
            pos: dict | None = None
            try:
                wall_ts = self._estimate_wall_time_from_arrival_us(burst_centroid_us, arrival_us)
                if wall_ts is not None:
                    pos = self._adsb_tracker.get_position_at(fired_icao, wall_ts)
                    if pos:
                        lat = pos.get("lat")
                        lon = pos.get("lon")
                        interpolated = pos.get("interpolated", False)
                        position_age_seconds = pos.get("position_age_seconds", 0.0)
                        position_extrapolated = bool(pos.get("extrapolated", False))
                        position_source_age_s = pos.get("source_age_seconds")
                        position_source_time_offset_s = pos.get("source_time_offset_seconds")
                        position_projection_horizon_s = pos.get("projection_horizon_seconds")
            except Exception:
                pass

            from .models import SweepFrameObservation, LiveFrameState

            # Record one burst-centre Stage3LiveDetection per fired burst (Python fallback path).
            # Done before frame qualification checks so all radar-illuminated ICAOs are captured.
            self._record_live_burst_detection(iid, fired_icao, burst_centroid_us, burst_signal, pos)

            # Record burst-centre sync observations for both visualisation coverage
            # and (when dominant) sync maintenance updates.
            matches_dominant_for_sync = self._burst_matches_dominant_period_family(iid, fired_icao, period_s)
            if lat is not None and lon is not None:
                _radar_pos_fb = _get_authoritative_radar_position(model)
                if _radar_pos_fb["lat"] is not None and _radar_pos_fb["lon"] is not None:
                    self._record_burst_sync_timeline_obs(
                        iid=iid,
                        icao=fired_icao,
                        burst_centroid_us=burst_centroid_us,
                        radar_lat=_radar_pos_fb["lat"],
                        radar_lon=_radar_pos_fb["lon"],
                        aircraft_lat=lat,
                        aircraft_lon=lon,
                        n_replies=fired_burst.get("n_replies", 1),
                        signal_dbfs=burst_signal,
                        pos_age_s=position_age_seconds,
                        sync_update_eligible=matches_dominant_for_sync,
                        burst_center_method=fired_burst.get("burst_center_method", "centroid"),
                        burst_center_simple_us=fired_burst.get("burst_center_simple_us"),
                        burst_center_weighted_us=fired_burst.get("burst_center_weighted_us"),
                        burst_center_delta_us=fired_burst.get("burst_center_delta_us"),
                        burst_ts_first_reply_beast_us=fired_burst.get("burst_ts_first_reply_beast_us"),
                        burst_ts_strongest_reply_beast_us=fired_burst.get("burst_ts_strongest_reply_beast_us"),
                        burst_ts_simple_centroid_beast_us=fired_burst.get("burst_ts_simple_centroid_beast_us"),
                        burst_ts_weighted_centroid_beast_us=fired_burst.get("burst_ts_weighted_centroid_beast_us"),
                        burst_ts_mid_strong_window_beast_us=fired_burst.get("burst_ts_mid_strong_window_beast_us"),
                        burst_ts_last_reply_beast_us=fired_burst.get("burst_ts_last_reply_beast_us"),
                        burst_span_us=fired_burst.get("burst_span_us"),
                        peak_amplitude=fired_burst.get("peak_amplitude"),
                        position_interpolated=interpolated,
                        position_extrapolated=position_extrapolated,
                        position_source_age_s=position_source_age_s,
                        position_projection_horizon_s=position_projection_horizon_s,
                        truth_position_ts_beast_us=(
                            burst_centroid_us - position_source_time_offset_s * 1_000_000.0
                            if position_source_time_offset_s is not None else None
                        ),
                    )
                    if matches_dominant_for_sync:
                        self._record_aligned_burst_sync_obs(
                            iid=iid,
                            icao=fired_icao,
                            burst_centroid_us=burst_centroid_us,
                            radar_lat=_radar_pos_fb["lat"],
                            radar_lon=_radar_pos_fb["lon"],
                            aircraft_lat=lat,
                            aircraft_lon=lon,
                            n_replies=fired_burst.get("n_replies", 1),
                            signal_dbfs=burst_signal,
                            pos_age_s=position_age_seconds,
                            period_s=period_s,
                        )

            if fired_icao == ref_icao:
                # Reference burst inside an already-open frame is treated as a duplicate
                # hit/sidelobe unless the frame has already expired, which was handled above.
                if current_frame is not None:
                    continue

                if not matches_dominant_for_sync:
                    continue

                if self._should_suppress_frame_start(iid, burst_centroid_us, period_s):
                    continue

                if lat is None or lon is None:
                    self._live_frames[iid] = None
                    continue

                self._live_frames[iid] = LiveFrameState(
                    ref_icao=ref_icao,
                    ref_lat=lat,
                    ref_lon=lon,
                    ref_arrival_us=burst_centroid_us,
                    seen_icaos={ref_icao},
                    ref_pos_age_s=position_age_seconds,
                )
                self._live_last_frame_start_us[iid] = burst_centroid_us
            else:
                current_frame = self._live_frames.get(iid)
                if current_frame is None:
                    continue
                if burst_centroid_us < current_frame.ref_arrival_us:
                    continue
                if burst_centroid_us >= current_frame.ref_arrival_us + period_us:
                    continue
                if lat is None or lon is None:
                    continue
                if not matches_dominant_for_sync:
                    continue
                if not self._burst_matches_reference_phase_family(
                    iid,
                    current_frame.ref_icao,
                    current_frame.ref_arrival_us,
                    fired_icao,
                    burst_centroid_us,
                    period_s,
                ):
                    continue

                if fired_icao in current_frame.seen_icaos:
                    continue

                current_frame.observations.append(SweepFrameObservation(
                    icao=fired_icao,
                    lat=lat,
                    lon=lon,
                    arrival_us=burst_centroid_us,
                    signal_dbfs=burst_signal,
                    interpolated=interpolated,
                    n_replies=n_replies,
                    position_age_seconds=position_age_seconds,
                ))
                current_frame.seen_icaos.add(fired_icao)
                current_frame.n_aircraft_seen += 1

    def _select_reference_from_live_bursts(self, iid: int, period_s: float, now_us: float = 0.0) -> str | None:
        """Select (or re-evaluate) reference aircraft from completed burst centroid history.

        Picks the aircraft whose inter-burst timing best matches the aggregate rotation
        period. Called on every burst so the reference updates when a better candidate
        appears or the current one leaves coverage.

        Recency filter: only aircraft whose most-recent centroid is within 5 periods
        are eligible — this ensures a departed aircraft is dropped promptly.

        Hysteresis: a challenger must score ≥25% better than the current reference
        to trigger a switch, preventing rapid churn when two candidates are close.

        Returns the selected ICAO or None if not enough data yet.
        """
        import statistics
        from .models import ReferenceAircraftInfo

        MIN_BURSTS_FOR_REF = 4
        RECENCY_PERIODS = 5  # candidate must have burst within this many periods
        HYSTERESIS = 0.25    # challenger must be this fraction better to displace current ref

        burst_centroids = self._live_burst_centroids.get(iid, {})
        recency_threshold_us = period_s * RECENCY_PERIODS * 1_000_000.0

        candidates = {}
        for icao, centroids in burst_centroids.items():
            if len(centroids) < MIN_BURSTS_FOR_REF:
                continue
            # Recency check: last centroid must be recent enough
            last_centroid = max(centroids)
            if now_us > 0 and (now_us - last_centroid) > recency_threshold_us:
                continue

            sorted_centroids = sorted(centroids)
            intervals_s = [
                (sorted_centroids[i + 1] - sorted_centroids[i]) / 1_000_000
                for i in range(len(sorted_centroids) - 1)
            ]
            valid = [iv for iv in intervals_s if 0.5 < iv < 30.0]
            if len(valid) < 2:
                continue

            median_period = statistics.median(valid)
            std_dev = statistics.stdev(valid) if len(valid) > 1 else 0.0

            period_dev = abs(median_period - period_s) / period_s
            period_tightness = std_dev / period_s
            count_factor = 1.0 / max(len(centroids), 1)

            candidates[icao] = period_dev + period_tightness + count_factor

        if not candidates:
            return None

        best_icao = min(candidates, key=candidates.get)
        best_score = candidates[best_icao]

        # Hysteresis: only displace the current reference if the challenger is
        # significantly better (avoids churn when two candidates are close).
        model = self._models[iid]
        current = model.reference_aircraft
        if current is not None and current.ref_icao is not None:
            current_icao = current.ref_icao
            current_score = candidates.get(current_icao)
            if current_score is not None:
                # Current ref is still active — require challenger to beat it by HYSTERESIS
                if best_score > current_score * (1.0 - HYSTERESIS):
                    best_icao = current_icao
                    best_score = current_score

        # Build challenger list for diagnostics
        challengers = []
        for icao, score in sorted(candidates.items(), key=lambda x: x[1])[:5]:
            ratio = score / best_score if best_score > 0 else float("inf")
            challengers.append({
                "icao": icao, "score": round(score, 6), "ratio_to_best": round(ratio, 3),
                "status": "current" if icao == best_icao else "better_switch" if ratio < 0.75 else "close_skip",
            })

        info = ReferenceAircraftInfo(
            ref_icao=best_icao,
            ref_score=best_score,
            ref_since_sweep=0,
            hysteresis_margin=HYSTERESIS,
            challengers=challengers,
        )
        model.reference_aircraft = info
        return best_icao

    # ------------------------------------------------------------------
    # Rotation models
    # ------------------------------------------------------------------

    def _get_authoritative_frame_period_s(
        self, iid: int, fallback_period_s: float | None
    ) -> float | None:
        """Return the refined sync period for frame building when available.

        Uses LiveSyncState.period_s when the sync is usable, not in holdover,
        and the period is positive.  Falls back to the coarse rotation-model
        period (fallback_period_s) during bootstrap or degraded sync conditions.
        """
        sync = self._live_sync_states.get(iid)
        if (
            sync is not None
            and sync.usable
            and not sync.holdover
        ):
            if sync.period_s and sync.period_s > 0:
                return sync.period_s
        return fallback_period_s

    def get_authoritative_display_period_s(self, iid: int) -> float | None:
        """Return the period currently in use for display in the IID selector.

        Mirrors _get_authoritative_frame_period_s: prefers LiveSyncState.period_s
        when sync is usable and not in holdover, falls back to the coarse model
        period.  Used by the /api/radar/iids endpoint so the UI shows the same
        period the frame builder is actually using rather than the stale coarse value.
        """
        model = self._models.get(iid)
        fallback = model.period_s if model is not None else None
        return self._get_authoritative_frame_period_s(iid, fallback)

    def get_authoritative_display_period_std_s(self, iid: int) -> float | None:
        """Return the period sigma for display in the IID selector.

        When refined sync is authoritative (usable, not in holdover), converts
        sync_jitter_deg to period-domain sigma: jitter_deg / 360 * period_s.
        Falls back to the coarse rotation-model period_std_s otherwise.
        """
        sync = self._live_sync_states.get(iid)
        if (
            sync is not None
            and sync.usable
            and not sync.holdover
        ):
            if sync.period_s and sync.period_s > 0:
                return sync.sync_jitter_deg / 360.0 * sync.period_s if sync.sync_jitter_deg else None
        model = self._models.get(iid)
        return model.period_std_s if model is not None else None

    def get_authoritative_display_rpm(self, iid: int) -> float | None:
        """Return the RPM for display in the IID selector.

        Derived from the authoritative period so it always matches period_s.
        """
        period_s = self.get_authoritative_display_period_s(iid)
        if period_s and period_s > 0:
            return round(60.0 / period_s, 3)
        model = self._models.get(iid)
        return model.rpm if model is not None else None

    def update_rotation_models(
        self,
        max_iids_per_call: int | None = None,
        max_runtime_ms: float | None = None,
    ) -> None:
        """Analyse accumulated IID events and update per-IID rotation models.

        Called periodically (every 30s) from a background task.
        Also prunes events older than IID_EVENT_MAX_AGE_S.
        """
        t0 = time.perf_counter()
        snapshot_s = 0.0
        tracker_refresh_s = 0.0
        history_fetch_s = 0.0
        cache_build_s = 0.0
        sweep_build_s = 0.0
        analyse_swap_s = 0.0
        event_count = 0
        deferred_count = 0
        budget_s = (
            max_runtime_ms / 1000.0
            if max_runtime_ms is not None and max_runtime_ms > 0
            else None
        )
        self._update_active.set()
        try:
            now_us: int
            now_ts = time.time()
            with self._lock:
                t_snapshot = time.perf_counter()
                # Estimate "now" in µs: prefer latest burst centroid, fall back to
                # _iid_latest_arrival_us (avoids scanning the full _iid_events deque).
                _latest_burst_us = max(
                    (br_deque[-1].centroid_us for br_deque in self._burst_records.values() if br_deque),
                    default=None,
                )
                _latest_event_us = (
                    max(self._iid_latest_arrival_us.values())
                    if self._iid_latest_arrival_us else None
                )
                if _latest_burst_us is None and _latest_event_us is None:
                    return
                now_us = int(max(filter(None, [_latest_burst_us, _latest_event_us])))
                cutoff_us = now_us - int(IID_EVENT_MAX_AGE_S * 1_000_000)

                # Prune old events from the left
                while self._iid_events and self._iid_events[0][0] < cutoff_us:
                    self._iid_events.popleft()
                df11_residual_cutoff_us = now_us - int(DF11_RESIDUAL_EVENT_MAX_AGE_S * 1_000_000)
                while self._df11_residual_events and self._df11_residual_events[0][0] < df11_residual_cutoff_us:
                    self._df11_residual_events.popleft()
                for iid, events in list(self._df11_residual_events_by_iid.items()):
                    while events and events[0][0] < df11_residual_cutoff_us:
                        events.popleft()
                    if not events:
                        del self._df11_residual_events_by_iid[iid]
                # Burst-evidence buffer: time-prune to the same display retention so
                # the chart can render the configured display window even if the
                # underlying count cap would otherwise hold only ~30s of bursts.
                self._prune_go_evidence_events_locked(now_us / 1_000_000.0)

                # Prune burst records beyond BURST_RECORD_MAX_AGE_S
                burst_cutoff_us = now_us - int(BURST_RECORD_MAX_AGE_S * 1_000_000)
                for br_deque in self._burst_records.values():
                    while br_deque and br_deque[0].centroid_us < burst_cutoff_us:
                        br_deque.popleft()
                for dwell_deque in self._dwell_profiles.values():
                    while dwell_deque and dwell_deque[0].get("beam_center_us", 0.0) < burst_cutoff_us:
                        dwell_deque.popleft()

                dirty_iids = set(self._dirty_iids)
                self._dirty_iids.clear()
                snapshot_s = time.perf_counter() - t_snapshot

            if not dirty_iids:
                record_rotation_update_timing({
                    "ts_s": time.time(),
                    "total_ms": round((time.perf_counter() - t0) * 1000, 2),
                    "snapshot_ms": round(snapshot_s * 1000, 2),
                    "tracker_refresh_ms": round(tracker_refresh_s * 1000, 2),
                    "history_fetch_ms": 0.0,
                    "cache_build_ms": 0.0,
                    "sweep_build_ms": 0.0,
                    "analyse_swap_ms": 0.0,
                    "iid_count": 0,
                    "event_count": event_count,
                    "deferred_iid_count": 0,
                })
                return

            with self._lock:
                deferred_iids = set()
                due_iids = set()
                for iid in dirty_iids:
                    model = self._models.get(iid)
                    if (
                        model is not None
                        and model.status in ("SINGLE_RADAR", "LIKELY_SINGLE")
                        and model.last_updated
                        and (now_ts - model.last_updated) < STABLE_REANALYZE_INTERVAL_S
                    ):
                        deferred_iids.add(iid)
                    else:
                        due_iids.add(iid)
                if deferred_iids:
                    self._dirty_iids.update(deferred_iids)
                if not due_iids:
                    record_rotation_update_timing({
                        "ts_s": time.time(),
                        "total_ms": round((time.perf_counter() - t0) * 1000, 2),
                        "snapshot_ms": round(snapshot_s * 1000, 2),
                        "tracker_refresh_ms": round(tracker_refresh_s * 1000, 2),
                        "history_fetch_ms": 0.0,
                        "cache_build_ms": 0.0,
                        "sweep_build_ms": 0.0,
                        "analyse_swap_ms": 0.0,
                        "iid_count": 0,
                        "event_count": 0,
                        "deferred_iid_count": len(deferred_iids),
                    })
                    return
                analysis_cutoff_us = now_us - int(ROTATION_ANALYSIS_MAX_AGE_S * 1_000_000)
                # Lightweight observability count — no need to filter the full deque.
                event_count = len(self._iid_events)
                # Build burst record snapshot for rotation analysis
                by_iid_bursts: dict[int, list] = {}
                for iid in due_iids:
                    br_deque = self._burst_records.get(iid)
                    if br_deque:
                        relevant = [r for r in br_deque if r.centroid_us >= analysis_cutoff_us]
                        if relevant:
                            by_iid_bursts[iid] = relevant

                # Bootstrap fallback: IIDs not yet producing burst records (e.g.
                # after purge/reset) still have raw events in _iid_events.  Scan
                # the deque once to extract them, breaking the circular dependency:
                #   burst records → frame builder → model → burst records
                bootstrap_iids = due_iids - by_iid_bursts.keys()
                by_iid_events: dict[int, list] = {}
                if bootstrap_iids and self._iid_events:
                    for ev in self._iid_events:
                        ev_iid = ev[1]
                        if ev_iid in bootstrap_iids and ev[0] >= analysis_cutoff_us:
                            by_iid_events.setdefault(ev_iid, []).append(ev)

            if not by_iid_bursts and not by_iid_events:
                return

            if max_iids_per_call is not None and max_iids_per_call > 0 and len(by_iid_bursts) > max_iids_per_call:
                ranked_iids = sorted(by_iid_bursts, key=lambda iid: len(by_iid_bursts[iid]), reverse=True)
                deferred_iids = set(ranked_iids[max_iids_per_call:])
                by_iid_bursts = {iid: by_iid_bursts[iid] for iid in ranked_iids[:max_iids_per_call]}
                with self._lock:
                    self._dirty_iids.update(deferred_iids)

            if not by_iid_bursts and not by_iid_events:
                record_rotation_update_timing({
                    "ts_s": time.time(),
                    "total_ms": round((time.perf_counter() - t0) * 1000, 2),
                    "snapshot_ms": round(snapshot_s * 1000, 2),
                    "tracker_refresh_ms": round(tracker_refresh_s * 1000, 2),
                    "history_fetch_ms": 0.0,
                    "cache_build_ms": 0.0,
                    "sweep_build_ms": 0.0,
                    "analyse_swap_ms": 0.0,
                    "iid_count": 0,
                    "event_count": event_count,
                    "deferred_iid_count": 0,
                })
                return

            def _iid_priority(iid: int) -> tuple[float, int]:
                model = self._models.get(iid)
                return ((model.last_updated if model is not None else 0.0) or 0.0, iid)

            ordered_iids = sorted(by_iid_bursts.keys() | by_iid_events.keys(), key=_iid_priority)

            # Refresh the live-frame-builder tracker with current aircraft positions.
            # The live path (_on_df11_frame_builder) uses this for real-time burst
            # lookups; get_positions_snapshot() is cheap (one brief lock, 5 scalar
            # fields per aircraft).  At most 30s stale, but velocity projection in
            # get_position_at() handles the delta.
            if self._aircraft_state is not None:
                try:
                    t_tracker = time.perf_counter()
                    for pos in self._aircraft_state.get_positions_snapshot():
                        self._adsb_tracker.update(
                            pos["icao"],
                            pos["lat"],
                            pos["lon"],
                            pos.get("gs"),
                            pos.get("track"),
                            ts=pos.get("last_pos_ts") or time.time(),
                        )
                    tracker_refresh_s = time.perf_counter() - t_tracker
                except Exception:
                    pass

            # Periodically prune per-ICAO state to prevent accumulation with ICAO churn.
            self._prune_live_icao_state()

            analysed_models: dict[int, RotationModel] = {}
            t_sweeps = time.perf_counter()
            history_fetch_s = 0.0
            cache_build_s = 0.0
            unprocessed_iids: set[int] = set()
            min_delta = self._ROTATION_ANALYSIS_MIN_DELTA
            for index, iid in enumerate(ordered_iids):
                analysis_cap = self._rotation_analysis_dynamic_cap(iid, now_us=float(now_us))
                if iid in by_iid_bursts:
                    burst_list = by_iid_bursts[iid]
                    prev_count, _prev_ts = self._rotation_analysis_meta.get(iid, (0, 0.0))
                    existing_model = self._models.get(iid)
                    # Skip reanalysis when the IID has an established model and the
                    # burst delta since the last run is below threshold.
                    if (
                        existing_model is not None
                        and existing_model.rotation_model is not None
                        and prev_count > 0
                        and (len(burst_list) - prev_count) < min_delta
                    ):
                        continue
                    if analysis_cap > 0 and len(burst_list) > analysis_cap:
                        dropped = len(burst_list) - analysis_cap
                        self._rotation_analysis_cap_hits_by_iid[iid] = (
                            self._rotation_analysis_cap_hits_by_iid.get(iid, 0) + dropped
                        )
                        burst_list_for_analysis = burst_list[-analysis_cap:]
                    else:
                        burst_list_for_analysis = burst_list
                    analysed_models[iid] = _analyse_burst_records(burst_list_for_analysis)
                    self._rotation_analysis_meta[iid] = (len(burst_list), time.time())
                else:
                    # Bootstrap path: no burst records yet (e.g. after purge/reset).
                    # Analyse raw _iid_events so the first model can be seeded and
                    # the frame builder can start producing burst records.
                    iid_events = by_iid_events[iid]
                    if analysis_cap > 0 and len(iid_events) > analysis_cap:
                        dropped = len(iid_events) - analysis_cap
                        self._rotation_analysis_cap_hits_by_iid[iid] = (
                            self._rotation_analysis_cap_hits_by_iid.get(iid, 0) + dropped
                        )
                        iid_events = iid_events[-analysis_cap:]
                    analysed_models[iid] = _analyse_iid_events(iid_events)
                    # Do not update _rotation_analysis_meta: event count is volatile
                    # and the delta-skip guard must not suppress bootstrap cycles.
                if budget_s is not None and (time.perf_counter() - t_sweeps) >= budget_s:
                    unprocessed_iids.update(ordered_iids[index + 1:])
                    break
            sweep_build_s = time.perf_counter() - t_sweeps
            deferred_count = len(unprocessed_iids)
            if unprocessed_iids:
                with self._lock:
                    self._dirty_iids.update(unprocessed_iids)

            # Fast pointer/state swap inside the lock only.
            t_analyse = time.perf_counter()
            with self._lock:
                for iid, model in analysed_models.items():
                    if iid not in self._models:
                        self._models[iid] = RadarIID(iid=iid)

                    radar_iid = self._models[iid]
                    radar_iid.rotation_model = model
                    _reinforce_radar_characteristics(radar_iid, model)
                    radar_iid.last_updated = model.last_updated or time.time()
                    config_sink = self.radar_core_config_sink
                    if config_sink is not None and radar_iid.period_s is not None and radar_iid.period_s > 0:
                        try:
                            config_sink(f"IID_BASE_PERIOD_S:{iid}", float(radar_iid.period_s))
                        except Exception:
                            log.debug("RadarState: failed to publish DF base period to radar-core", exc_info=True)
            analyse_swap_s = time.perf_counter() - t_analyse
            record_rotation_update_timing({
                "ts_s": time.time(),
                "total_ms": round((time.perf_counter() - t0) * 1000, 2),
                "snapshot_ms": round(snapshot_s * 1000, 2),
                "tracker_refresh_ms": round(tracker_refresh_s * 1000, 2),
                "history_fetch_ms": round(history_fetch_s * 1000, 2),
                "cache_build_ms": round(cache_build_s * 1000, 2),
                "sweep_build_ms": round(sweep_build_s * 1000, 2),
                "analyse_swap_ms": round(analyse_swap_s * 1000, 2),
                "iid_count": len(analysed_models),
                "event_count": event_count,
                "deferred_iid_count": deferred_count,
            })

            log.debug("RadarState: updated %d IID rotation models", len(analysed_models))
        finally:
            self._update_active.clear()

    def is_update_active(self) -> bool:
        return self._update_active.is_set()

    def _build_sweeps_from_burst_records(
        self, burst_records: list[BurstRecord],
    ) -> list[dict]:
        """Build sweep summary dicts from BurstRecord objects.

        Equivalent to _build_sweep_data but consumes already-computed burst
        centroids rather than raw events. Skips position lookup — callers that
        need positions must resolve them separately.
        Returns sweep dicts compatible with update_calibration_pairs / get_sweep_history.
        """
        if not burst_records:
            return []
        sorted_records = sorted(burst_records, key=lambda r: r.centroid_us)

        # Group into sweeps by CO_SWEEP_WINDOW_US gap between burst centroids
        sweep_groups: list[list[BurstRecord]] = []
        current_group: list[BurstRecord] = [sorted_records[0]]
        sweep_anchor = sorted_records[0].centroid_us

        for rec in sorted_records[1:]:
            if rec.centroid_us - sweep_anchor < CO_SWEEP_WINDOW_US:
                current_group.append(rec)
            else:
                sweep_groups.append(current_group)
                current_group = [rec]
                sweep_anchor = rec.centroid_us
        sweep_groups.append(current_group)

        result = []
        for group in sweep_groups:
            centroid = int(sum(r.centroid_us for r in group) / len(group))
            aircraft_in_sweep = [
                {
                    "icao": r.icao,
                    "arrivals_us": [r.centroid_us],
                    "beam_center_us": r.centroid_us,
                    "signal_dbfs": r.signal_dbfs,
                }
                for r in group
            ]
            result.append({
                "centroid_us": centroid,
                "n_aircraft": len(group),
                "aircraft": aircraft_in_sweep,
            })
        return result

    def _build_sweep_data(
        self, events: list, position_cache: dict[tuple[str, int], dict | None],
    ) -> list[dict]:
        """Build sweep history data outside the lock. Pure computation, no locking.

        Takes raw events and pre-captured positions, returns a list of sweep dicts.
        """
        # Group by ICAO for this IID
        icao_samples: dict[str, list[tuple[int, float | None]]] = defaultdict(list)
        for arrival_us, _iid, icao, signal_dbfs in events:
            if icao:
                icao_samples[icao].append((arrival_us, signal_dbfs))

        # Collect all bursts with their ICAO tag
        all_bursts: list[tuple[int, str, dict]] = []
        for icao, samples in icao_samples.items():
            for burst in detect_bursts_with_signals(samples):
                all_bursts.append((burst.get("beam_center_us", burst["centroid_us"]), icao, burst))

        if not all_bursts:
            return []

        # Group into sweeps by CO_SWEEP_WINDOW_US around centroid clusters
        all_bursts.sort(key=lambda x: x[0])
        sweeps: list[list[tuple[int, str, dict]]] = []
        current_sweep: list[tuple[int, str, dict]] = [all_bursts[0]]
        sweep_centroid = all_bursts[0][0]

        for burst in all_bursts[1:]:
            if burst[0] - sweep_centroid < CO_SWEEP_WINDOW_US:
                current_sweep.append(burst)
            else:
                sweeps.append(current_sweep)
                current_sweep = [burst]
                sweep_centroid = burst[0]
        sweeps.append(current_sweep)

        result = []
        for sweep_bursts in sweeps:
            centroid = sum(b[0] for b in sweep_bursts) // len(sweep_bursts)
            aircraft_in_sweep = []
            for b in sweep_bursts:
                icao = b[1]
                beam_center_us = b[2].get("beam_center_us", b[2]["centroid_us"])

                pos = position_cache.get((icao, beam_center_us))

                entry = {
                    "icao": icao,
                    "arrivals_us": b[2]["arrivals_us"],
                    "replies": b[2]["replies"],
                    "signal_dbfs": b[2].get("signal_dbfs"),
                    "centroid_us": b[2]["centroid_us"],
                    "beam_center_us": beam_center_us,
                    "beam_center_method": b[2].get("beam_center_method", "centroid"),
                }

                if pos is not None and pos.get("lat") is not None and pos.get("lon") is not None:
                    entry["lat"] = pos["lat"]
                    entry["lon"] = pos["lon"]
                    entry["interpolated"] = pos.get("interpolated", False)
                    entry["position_source"] = pos.get("source", "unknown")
                    entry["groundspeed_kts"] = pos.get("groundspeed_kts")
                    entry["track_deg"] = pos.get("track_deg")

                aircraft_in_sweep.append(entry)

            result.append({
                "centroid_us": centroid,
                "n_aircraft": len(sweep_bursts),
                "aircraft": aircraft_in_sweep,
            })

        return result

    def get_rotation_model(self, iid: int) -> RadarIID | None:
        with self._lock:
            return self._models.get(iid)

    def reset_iid(self, iid: int) -> bool:
        """Clear learned in-memory state for one IID so it can be relearned."""
        with self._lock:
            had_any = False
            if iid in self._dirty_iids:
                self._dirty_iids.discard(iid)
                had_any = True
            if iid in self._models:
                fm_epoch = self._models[iid].fm_config_epoch
                if fm_epoch is not None:
                    self._retired_go_fm_epochs_by_iid.setdefault(iid, set()).add(
                        int(fm_epoch)
                    )
                del self._models[iid]
                had_any = True
            if iid in self._sweep_history:
                del self._sweep_history[iid]
                had_any = True
            for live_dict in (self._live_bursts, self._live_last_arrival,
                               self._live_burst_diagnostic_replies,
                               self._live_burst_centroids, self._live_frames,
                               self._live_last_frame_start_us,
                               self._live_completed_frames,
                               self._live_frame_counters,
                               self._live_aligned_burst_obs,
                               self._live_burst_timeline_obs,
                               self._live_burst_residual_events,
                               self._live_df11_recorded_residual_events,
                               self._live_sync_states,
                               self._last_simple_sync_update_ts,
                               self._live_icao_sync_quality,
                               self._live_period_update_history,
                               self._live_slope_history,
                               self._live_period_history,
                               self._go_sync_diagnostic_history_revision,
                               self._df11_residual_events,
                               self._live_sync_snapshot_cache,
                               self._live_sync_snapshot_seq,
                                self._live_sweep_frame_summary_cache,
                                self._live_sweep_frame_summary_signature,
                                self._live_sweep_frame_summary_revision,
                                self._live_sweep_frame_summary_last_cache_hit,
                                self._chart_burst_residual_seq,
                                self._chart_df11_residual_seq,
                                self._chart_history_last_cache_hit,
                                self._rotation_analysis_meta,
                               self._burst_record_dynamic_cap_by_iid,
                               self._burst_record_cap_hits_by_iid,
                               self._burst_record_last_active_aircraft_by_iid,
                               self._rotation_analysis_dynamic_cap_by_iid,
                               self._rotation_analysis_cap_hits_by_iid,
                               self._rotation_analysis_last_active_aircraft_by_iid,
                               self._burst_records,
                               self._dwell_profiles):
                if iid in live_dict:
                    del live_dict[iid]
                    had_any = True
            with self._fm_mailbox_lock:
                if iid in self._fm_mailbox:
                    del self._fm_mailbox[iid]
                    had_any = True
                if not self._fm_mailbox:
                    self._fm_mailbox_event.clear()
            if iid in self._native_burst_processors:
                del self._native_burst_processors[iid]
                had_any = True
            if iid in self._go_fm_states:
                del self._go_fm_states[iid]
                had_any = True
            if iid in self._go_fm_pipeline_stats:
                del self._go_fm_pipeline_stats[iid]
                had_any = True
            if iid in self._go_frame_positions:
                del self._go_frame_positions[iid]
                self._go_frame_positions_revision[iid] = self._go_frame_positions_revision.get(iid, 0) + 1
                had_any = True
            if iid in self._go_sweep_frames_by_iid:
                del self._go_sweep_frames_by_iid[iid]
                self._go_sweep_frames_revision[iid] = self._go_sweep_frames_revision.get(iid, 0) + 1
                had_any = True
            if iid in self._go_sync_states_by_iid:
                del self._go_sync_states_by_iid[iid]
                had_any = True
            if iid in self._go_operational_contract_by_iid:
                del self._go_operational_contract_by_iid[iid]
                had_any = True
            if iid in self._go_operational_contract_error_by_iid:
                del self._go_operational_contract_error_by_iid[iid]
                had_any = True
            if iid in self._go_multi_sync_admission_by_iid:
                del self._go_multi_sync_admission_by_iid[iid]
                had_any = True
            if iid in self._go_sync_diagnostic_history_revision:
                del self._go_sync_diagnostic_history_revision[iid]
                had_any = True
            if iid in self._compact_sync_debug_by_iid:
                del self._compact_sync_debug_by_iid[iid]
                had_any = True
            if iid in self._go_iid_state_revision:
                del self._go_iid_state_revision[iid]
                had_any = True
            if iid in self._go_reference_aircraft_by_iid:
                del self._go_reference_aircraft_by_iid[iid]
                had_any = True
            if iid in self._radar_core_frames_injected_by_iid:
                del self._radar_core_frames_injected_by_iid[iid]
                had_any = True
            if iid in self._python_frames_finalized_by_iid:
                self._python_frames_finalized_total = max(
                    0,
                    self._python_frames_finalized_total - self._python_frames_finalized_by_iid[iid],
                )
                del self._python_frames_finalized_by_iid[iid]
                had_any = True
            if self._iid_events:
                filtered_events = deque(
                    (ev for ev in self._iid_events if ev[1] != iid),
                    maxlen=_IID_EVENTS_MAX,
                )
                had_any = had_any or len(filtered_events) != len(self._iid_events)
                self._iid_events = filtered_events
            if self._df11_residual_events:
                filtered_residual_events = deque(
                    (ev for ev in self._df11_residual_events if ev[1] != iid),
                    maxlen=_IID_EVENTS_MAX,
                )
                had_any = had_any or len(filtered_residual_events) != len(self._df11_residual_events)
                self._df11_residual_events = filtered_residual_events
            if iid in self._df11_residual_events_by_iid:
                del self._df11_residual_events_by_iid[iid]
                had_any = True
            if self._live_detection_buffer:
                filtered_detections = deque(
                    (det for det in self._live_detection_buffer if det.iid != iid),
                    maxlen=self._LIVE_DETECTION_BUFFER_MAX,
                )
                had_any = had_any or len(filtered_detections) != len(self._live_detection_buffer)
                self._live_detection_buffer = filtered_detections
            if self._go_track_observations:
                filtered_go_detections = deque(
                    (det for det in self._go_track_observations if int(det.get("iid", -1)) != iid),
                    maxlen=self._GO_TRACK_OBSERVATIONS_MAX,
                )
                had_any = had_any or len(filtered_go_detections) != len(self._go_track_observations)
                self._go_track_observations = filtered_go_detections
            if self._go_evidence_events:
                filtered_go_evidence = deque(
                    (det for det in self._go_evidence_events if int(det.get("iid", -1)) != iid),
                    maxlen=self._GO_EVIDENCE_EVENTS_MAX,
                )
                had_any = had_any or len(filtered_go_evidence) != len(self._go_evidence_events)
                self._go_evidence_events = filtered_go_evidence
            if iid in self._iid_latest_arrival_us:
                del self._iid_latest_arrival_us[iid]
                had_any = True
            if self._pending_pairs:
                filtered_pairs = [pair for pair in self._pending_pairs if pair.iid != iid]
                had_any = had_any or len(filtered_pairs) != len(self._pending_pairs)
                self._pending_pairs = filtered_pairs
            if self._seen_pair_keys:
                filtered_keys = {key for key in self._seen_pair_keys if key[0] != iid}
                had_any = had_any or len(filtered_keys) != len(self._seen_pair_keys)
                self._seen_pair_keys = filtered_keys
            to_remove = [key for key in self._chart_history_cache if key[0] == iid]
            if to_remove:
                for key in to_remove:
                    del self._chart_history_cache[key]
                had_any = True
            if iid in self._live_sync_snapshot_cache:
                del self._live_sync_snapshot_cache[iid]
                had_any = True
            did_reset = had_any
        if did_reset and self.radar_core_reset_sink is not None:
            self.radar_core_reset_sink(iid)
        return did_reset

    def reset_all(self) -> dict:
        """Clear all in-memory radar learning so every IID is relearned from scratch."""
        with self._lock:
            reset_iids = sorted(
                set(self._models)
                | set(self._go_fm_states)
                | set(self._go_iid_state_revision)
            )
            for iid, model in self._models.items():
                if model.fm_config_epoch is not None:
                    self._retired_go_fm_epochs_by_iid.setdefault(iid, set()).add(
                        int(model.fm_config_epoch)
                    )
            cleared = {
                "models": len(self._models),
                "sweeps": len(self._sweep_history),
                "events": len(self._iid_events),
                "burst_records": sum(len(v) for v in self._burst_records.values()),
                "pending_pairs": len(self._pending_pairs),
                "seen_pair_keys": len(self._seen_pair_keys),
                "sync_states": len(self._live_sync_states),
                "icao_sync_quality": len(self._live_icao_sync_quality),
                "simple_sync_throttle": len(self._last_simple_sync_update_ts),
                "period_update_history": len(self._live_period_update_history),
            }
            self._models.clear()
            self._sweep_history.clear()
            self._iid_events.clear()
            self._df11_residual_events.clear()
            self._df11_residual_events_by_iid.clear()
            self._burst_records.clear()
            self._dirty_iids.clear()
            self._iid_latest_arrival_us.clear()
            self._pending_pairs.clear()
            self._seen_pair_keys.clear()
            self._live_bursts.clear()
            self._live_burst_diagnostic_replies.clear()
            self._live_last_arrival.clear()
            self._live_burst_centroids.clear()
            self._live_frames.clear()
            self._live_last_frame_start_us.clear()
            self._live_completed_frames.clear()
            self._live_frame_counters.clear()
            self._live_aligned_burst_obs.clear()
            self._live_burst_timeline_obs.clear()
            self._live_burst_residual_events.clear()
            self._live_df11_recorded_residual_events.clear()
            self._live_sync_states.clear()
            self._sync_event_history_by_iid.clear()
            self._sync_event_last_signature_by_iid.clear()
            self._shadow_freeze_monitor_history_by_iid.clear()
            self._shadow_freeze_monitor_last_by_iid.clear()
            self._shadow_freeze_monitor_revision_by_iid.clear()
            self._last_simple_sync_update_ts.clear()
            self._live_icao_sync_quality.clear()
            self._live_period_update_history.clear()
            self._live_slope_history.clear()
            self._live_period_history.clear()
            self._live_period_clean_update_streak.clear()
            self._live_sync_snapshot_cache.clear()
            self._live_sync_snapshot_seq.clear()
            self._live_sync_snapshot_last_cache_hit.clear()
            self._chart_burst_residual_seq.clear()
            self._chart_df11_residual_seq.clear()
            self._chart_history_cache.clear()
            self._chart_history_last_cache_hit.clear()
            self._live_sweep_frame_summary_cache.clear()
            self._live_sweep_frame_summary_signature.clear()
            self._live_sweep_frame_summary_revision.clear()
            self._live_sweep_frame_summary_last_cache_hit.clear()
            self._rotation_analysis_meta.clear()
            self._burst_record_dynamic_cap_by_iid.clear()
            self._burst_record_cap_hits_by_iid.clear()
            self._burst_record_last_active_aircraft_by_iid.clear()
            self._rotation_analysis_dynamic_cap_by_iid.clear()
            self._rotation_analysis_cap_hits_by_iid.clear()
            self._rotation_analysis_last_active_aircraft_by_iid.clear()
            self._live_detection_buffer.clear()
            self._native_burst_processors.clear()
            self._dwell_profiles.clear()
            self._go_fm_states.clear()
            self._go_fm_pipeline_stats.clear()
            self._go_frame_positions.clear()
            self._go_frame_positions_revision.clear()
            self._go_sweep_frames_by_iid.clear()
            self._go_sweep_frames_revision.clear()
            self._go_sync_states_by_iid.clear()
            self._go_operational_contract_by_iid.clear()
            self._go_operational_contract_error_by_iid.clear()
            self._go_multi_sync_admission_by_iid.clear()
            self._go_sync_diagnostic_history_revision.clear()
            self._compact_sync_debug_by_iid.clear()
            self._go_iid_state_revision.clear()
            self._go_reference_aircraft_by_iid.clear()
            self._go_track_observations.clear()
            self._go_evidence_events.clear()
            self._radar_core_frames_injected_by_iid.clear()
            self._python_frames_finalized_total = 0
            self._python_frames_finalized_by_iid.clear()
            with self._fm_mailbox_lock:
                self._fm_mailbox.clear()
                self._fm_mailbox_event.clear()
        if self.radar_core_reset_sink is not None:
            for iid in reset_iids:
                self.radar_core_reset_sink(iid)
        return cleared

    def get_all_rotation_models(self) -> dict[int, RadarIID]:
        with self._lock:
            return dict(self._models)

    def get_localisation_control(self, iid: int) -> RadarIID | None:
        with self._lock:
            return self._models.get(iid)

    def localisation_enabled(self, iid: int) -> bool:
        with self._lock:
            model = self._models.get(iid)
            if model is None:
                return True
            return model.resolution_mode == "auto"

    def set_manual_position(
        self,
        iid: int,
        lat: float,
        lon: float,
        note: str | None = None,
    ) -> RadarIID:
        with self._lock:
            model = self._models.get(iid)
            if model is None:
                model = RadarIID(iid=iid)
                self._models[iid] = model
            model.manual_lat = lat
            model.manual_lon = lon
            model.manual_note = note
            model.manual_updated_ts = time.time()
            return model

    def lock_manual_position(self, iid: int) -> tuple[bool, RadarIID | None, str | None]:
        with self._lock:
            model = self._models.get(iid)
            if model is None:
                model = RadarIID(iid=iid)
                self._models[iid] = model
            if model.manual_lat is None or model.manual_lon is None:
                return False, model, "manual position not set"
            model.resolution_mode = "locked_position"
            return True, model, None

    def unlock_position(self, iid: int) -> tuple[bool, RadarIID | None]:
        with self._lock:
            model = self._models.get(iid)
            if model is None:
                return False, None
            model.resolution_mode = "auto"
            return True, model

    def mark_unresolvable(self, iid: int, reason: str | None = None) -> RadarIID:
        with self._lock:
            model = self._models.get(iid)
            if model is None:
                model = RadarIID(iid=iid)
                self._models[iid] = model
            model.resolution_mode = "locked_unresolvable"
            model.unresolvable_reason = reason
            model.unresolvable_updated_ts = time.time()
            return model

    def clear_unresolvable(self, iid: int) -> tuple[bool, RadarIID | None]:
        with self._lock:
            model = self._models.get(iid)
            if model is None:
                return False, None
            model.resolution_mode = "auto"
            model.unresolvable_reason = None
            model.unresolvable_updated_ts = None
            return True, model

    def _nearest_pos_from_histories(
        self,
        pos_histories: dict[str, list[tuple]],
        latest_arrival_us: float | None,
        icao: str,
        burst_beast_us: int,
    ) -> dict | None:
        samples = pos_histories.get(icao)
        if not samples:
            return None

        beast_samples = [(s[0], s) for s in samples if s[0] > 0]
        if beast_samples:
            _beast_ts_us, s = min(beast_samples, key=lambda x: abs(x[0] - burst_beast_us))
            dt_s = (burst_beast_us - s[0]) / 1_000_000.0
            lat, lon, gs, trk = s[2], s[3], s[4], s[5]
            if gs is not None and trk is not None and gs > 0 and abs(dt_s) < 10.0:
                import math
                v_ms = gs * 0.514444
                dlat = (v_ms * dt_s * math.cos(math.radians(trk))) / 111_320
                dlon = (v_ms * dt_s * math.sin(math.radians(trk))) / (
                    111_320 * max(math.cos(math.radians(lat)), 1e-6)
                )
                return {
                    "lat": lat + dlat,
                    "lon": lon + dlon,
                    "interpolated": abs(dt_s) > 0.1,
                    "groundspeed_kts": gs,
                    "track_deg": trk,
                    "source": "beast_ts_match",
                }
            return {
                "lat": lat,
                "lon": lon,
                "interpolated": False,
                "groundspeed_kts": gs,
                "track_deg": trk,
                "source": "beast_ts_match",
            }

        wall_ts = self._estimate_wall_time_from_arrival_us(burst_beast_us, latest_arrival_us)
        if wall_ts is None:
            return None
        ts_samples = sorted(samples, key=lambda s: abs(s[1] - wall_ts))
        if not ts_samples:
            return None
        s = ts_samples[0]
        return {
            "lat": s[2],
            "lon": s[3],
            "interpolated": False,
            "groundspeed_kts": s[4],
            "track_deg": s[5],
            "source": "wall_ts_match",
        }

    def _compute_sweep_history_for_iid(self, iid: int) -> list[dict]:
        with self._lock:
            br_deque = self._burst_records.get(iid)
            if not br_deque:
                return []
            records_snapshot = list(br_deque)
            latest_arrival_us = br_deque[-1].centroid_us

        if not records_snapshot:
            return []

        active_icaos = {r.icao for r in records_snapshot if r.icao}
        pos_histories: dict[str, list[tuple]] = {}
        if self._aircraft_state is not None and active_icaos:
            try:
                pos_histories = self._aircraft_state.get_position_histories_bulk(active_icaos, window_s=300.0)
            except Exception:
                pos_histories = {}

        sweeps = self._build_sweeps_from_burst_records(records_snapshot)
        # Enrich with positions from history
        for sweep in sweeps:
            for ac_entry in sweep.get("aircraft", []):
                icao = ac_entry.get("icao")
                beam_center_us = ac_entry.get("beam_center_us")
                if icao and beam_center_us is not None:
                    pos = self._nearest_pos_from_histories(
                        pos_histories, latest_arrival_us, icao, int(beam_center_us)
                    )
                    if pos and pos.get("lat") is not None:
                        ac_entry["lat"] = pos["lat"]
                        ac_entry["lon"] = pos["lon"]
                        ac_entry["interpolated"] = pos.get("interpolated", False)

        with self._lock:
            if iid not in self._sweep_history:
                self._sweep_history[iid] = deque(maxlen=self._SWEEP_HISTORY_MAX)
            self._sweep_history[iid].clear()
            self._sweep_history[iid].extend(sweeps)
        return sweeps

    def get_sweep_history(self, iid: int, n: int = 30) -> list[dict]:
        with self._lock:
            history = self._sweep_history.get(iid)
            items = list(history) if history else []
        if not items:
            items = self._compute_sweep_history_for_iid(iid)
            if not items:
                return []
        with self._lock:
            items = list(self._sweep_history.get(iid, [])) or items
            return items[-n:]

    # ------------------------------------------------------------------
    # IID activity summary (for /api/radar/iids)
    # ------------------------------------------------------------------

    def get_iid_activity(self, window_s: float = 600.0) -> dict[int, dict]:
        """Return per-IID activity within the last window_s seconds of Beast time.

        Primary source: _burst_records (preferred; populated once a model exists).
        Bootstrap fallback: _iid_events (used for IIDs not yet in _burst_records,
        e.g. after purge/reset, so the IID selector shows activity during bootstrap).
        """
        t_wait_start = time.perf_counter()
        self._lock.acquire()
        wait_s = time.perf_counter() - t_wait_start
        t_hold_start = time.perf_counter()
        try:
            latest_burst_us = max(
                (br_deque[-1].centroid_us for br_deque in self._burst_records.values() if br_deque),
                default=None,
            )
            latest_event_us = self._iid_events[-1][0] if self._iid_events else None
            if latest_burst_us is None and latest_event_us is None:
                return {}
            now_us = max(x for x in [latest_burst_us, latest_event_us] if x is not None)
            cutoff_us = now_us - int(window_s * 1_000_000)
            burst_snapshot = {iid: list(deq) for iid, deq in self._burst_records.items()}
            iids_with_bursts = set(burst_snapshot.keys())
            # Only snapshot raw events for IIDs not already covered by burst records.
            raw_events_snapshot = (
                [ev for ev in self._iid_events if ev[1] not in iids_with_bursts]
                if self._iid_events else []
            )
        finally:
            hold_s = time.perf_counter() - t_hold_start
            self._lock.release()
            self._record_lock_timing("get_iid_activity", wait_s, hold_s)

        activity: dict[int, dict] = {}
        for iid, records in burst_snapshot.items():
            for rec in records:
                if rec.centroid_us < cutoff_us:
                    continue
                entry = activity.get(iid)
                if entry is None:
                    activity[iid] = {
                        "count": rec.n_replies,
                        "last_us": rec.centroid_us,
                        "latest_icao": rec.icao,
                    }
                else:
                    entry["count"] += rec.n_replies
                    if rec.centroid_us >= entry["last_us"]:
                        entry["last_us"] = rec.centroid_us
                        if rec.icao:
                            entry["latest_icao"] = rec.icao

        # Bootstrap fallback: derive activity from raw events for IIDs that do not
        # yet have burst records (e.g. immediately after purge/reset).
        for arrival_us, iid, icao, _sig in raw_events_snapshot:
            if arrival_us < cutoff_us:
                continue
            entry = activity.get(iid)
            if entry is None:
                activity[iid] = {"count": 1, "last_us": arrival_us, "latest_icao": icao}
            else:
                entry["count"] += 1
                if arrival_us >= entry["last_us"]:
                    entry["last_us"] = arrival_us
                    if icao:
                        entry["latest_icao"] = icao

        return activity

    def get_latest_arrival_us(self) -> float | None:
        """Return the latest Beast-relative arrival timestamp seen by the radar state."""
        with self._lock:
            latest = max(
                (br_deque[-1].centroid_us for br_deque in self._burst_records.values() if br_deque),
                default=None,
            )
            if latest is not None:
                return latest
            # Fallback to raw events while _burst_records is warming up
            return self._iid_events[-1][0] if self._iid_events else None

    def get_iid_latest_arrival_us(self, iid: int) -> float | None:
        """Return the latest Beast-relative arrival timestamp seen for one IID."""
        with self._lock:
            return self._iid_latest_arrival_us.get(iid)

    def get_data_path_diagnostics(self, iid: int) -> dict:
        """Compact liveness diagnostics for frame/sync/alignment UI data paths."""
        now_ts = time.time()
        with self._lock:
            go_frames = list(self._go_sweep_frames_by_iid.get(iid, ()))
            go_evidence = [entry for entry in self._go_evidence_events if int(entry.get("iid", -1)) == iid]
            burst_timeline = list(self._live_burst_timeline_obs.get(iid, ()))
            aligned_obs = list(self._live_aligned_burst_obs.get(iid, ()))
            recorded_burst = list(self._live_burst_residual_events.get(iid, ()))
            recorded_df11 = list(self._live_df11_recorded_residual_events.get(iid, ()))
            latest_arrival_us = self._iid_latest_arrival_us.get(iid)

        frame_counts = self.get_live_frame_counts(iid)
        recomputed_source_count = len(go_evidence) if go_evidence else len(burst_timeline or aligned_obs)
        df_alignment_source = self.get_iid_timeline(iid, window_s=300.0) or {}
        df_alignment_source_count = sum(len(arrivals or []) for arrivals in df_alignment_source.values())
        fm_position_count = len(self.get_go_frame_positions(iid) or [])

        last_frame_arrival_us = None
        if go_frames:
            last_frame_arrival_us = float(go_frames[-1].ref_arrival_us or 0.0)
        elif latest_arrival_us is not None:
            last_frame_arrival_us = float(latest_arrival_us)

        last_burst_event_ts = None
        if go_evidence:
            last_burst_event_ts = float(go_evidence[-1].get("wall_ts") or 0.0) or None
        elif burst_timeline:
            last_burst_event_ts = float(getattr(burst_timeline[-1], "ts", 0.0) or 0.0) or None

        return {
            "iid": iid,
            "live_frame_count": int(frame_counts.get("n_frames", 0)),
            "go_sweep_frame_count": len(go_frames),
            "go_evidence_event_count": len(go_evidence),
            "burst_sync_recorded_event_count": len(recorded_burst) + len(recorded_df11),
            "burst_sync_recomputed_source_count": int(recomputed_source_count),
            "df_alignment_source_count": int(df_alignment_source_count),
            "fm_position_accumulation_count": int(fm_position_count),
            "last_frame_ingest_age_s": (
                max(0.0, (float(latest_arrival_us) - last_frame_arrival_us) / 1_000_000.0)
                if latest_arrival_us is not None and last_frame_arrival_us is not None else None
            ),
            "last_burst_sync_event_age_s": (
                max(0.0, now_ts - float(last_burst_event_ts))
                if last_burst_event_ts is not None else None
            ),
            "last_df_alignment_update_age_s": 0.0 if df_alignment_source_count > 0 else None,
        }

    def get_iid_timeline(self, iid: int, window_s: float = 30.0) -> dict:
        """Return per-ICAO burst centroid timestamps for a single IID."""
        with self._lock:
            br_deque = self._burst_records.get(iid)
            go_evidence = [entry for entry in self._go_evidence_events if int(entry.get("iid", -1)) == iid]
            if br_deque:
                now_us = br_deque[-1].centroid_us
                cutoff_us = now_us - int(window_s * 1_000_000)
                records_snapshot = list(br_deque)
            else:
                records_snapshot = []
                if not go_evidence:
                    return {}
                now_us = max(float(entry.get("arrival_us") or 0.0) for entry in go_evidence)
                cutoff_us = now_us - int(window_s * 1_000_000)

        icao_arrivals: dict[str, list[float]] = defaultdict(list)
        for rec in records_snapshot:
            if rec.centroid_us >= cutoff_us and rec.icao:
                icao_arrivals[rec.icao].append(rec.centroid_us)
        if not icao_arrivals and go_evidence:
            for entry in go_evidence:
                arrival_us = float(entry.get("arrival_us") or 0.0)
                icao = entry.get("icao")
                if arrival_us >= cutoff_us and icao:
                    icao_arrivals[str(icao)].append(arrival_us)
        return dict(icao_arrivals)

    def _build_df11_residual_observations(
        self,
        sync: "LiveSyncState",
        iid_events: list[tuple[float, int, str, "float | None"]],
        latest_arrival_us: "float | None",
    ) -> list[dict]:
        return _build_df11_residual_observations_helper(
            self,
            sync,
            iid_events,
            latest_arrival_us,
            _DF11_RESIDUAL_ON_TIME_THRESHOLD_DEG,
        )

    @staticmethod
    def _apply_selected_anchor_relative_offsets(
        rows: list[dict],
        anchor_icao: str | None,
    ) -> float | None:
        return _apply_selected_anchor_relative_offsets_helper(_circular_delta_deg, rows, anchor_icao)

    def _go_burst_sync_timeline_snapshot(
        self,
        iid: int,
        window_s: float,
    ) -> list[AlignedBurstSyncObs]:
        return _go_burst_sync_timeline_snapshot_helper(self, iid, window_s)

    def _go_sweep_frame_sync_timeline_snapshot(
        self,
        iid: int,
        window_s: float,
    ) -> list[AlignedBurstSyncObs]:
        return _go_sweep_frame_sync_timeline_snapshot_helper(self, iid, window_s)

    def _prune_go_evidence_events_locked(self, now_ts: float) -> int:
        return _prune_go_evidence_events_locked_helper(self, now_ts, DF11_RESIDUAL_EVENT_MAX_AGE_S)

    def _build_display_retention_diagnostic(
        self,
        sync: "LiveSyncState | None",
        observations: list[dict],
        df11_residual_observations: list[dict],
        window_s: float,
    ) -> dict:
        return _build_display_retention_diagnostic_helper(self, sync, observations, df11_residual_observations, window_s)

    def _build_compact_burst_sync_timeline_entries(
        self,
        sync: LiveSyncState,
        obs_snapshot: list[AlignedBurstSyncObs],
        window_s: float,
    ) -> list[dict]:
        return _build_compact_burst_sync_timeline_entries_helper(self, sync, obs_snapshot, window_s)

    @staticmethod
    def _build_compact_residual_observations_from_entries(entries: list[dict], source: str) -> list[dict]:
        return _build_compact_residual_observations_from_entries_helper(entries, source, _DF11_RESIDUAL_ON_TIME_THRESHOLD_DEG)

    def _build_compact_sync_debug_payload(
        self,
        iid: int,
        sync: LiveSyncState,
        burst_timeline: dict,
        limit: int,
    ) -> dict:
        return _build_compact_sync_debug_payload_helper(self, iid, sync, burst_timeline, limit)

    def _build_sync_mode_diagnostics(
        self,
        iid: int,
        sync: LiveSyncState | None,
        alignment_status: dict | None,
    ) -> dict:
        return _build_sync_mode_diagnostics_helper(self, iid, sync, alignment_status)

    def _annotate_population_monitor_payload(
        self,
        monitor: dict,
        *,
        sync: LiveSyncState | None,
        source: str,
        generated_ts: float,
    ) -> dict:
        payload = dict(monitor or {})
        current_anchor_icao = getattr(sync, "phase_anchor_icao", None) if sync is not None else None
        windowed_anchor_icao = payload.get("anchor_icao")
        anchor_since_ts = getattr(sync, "phase_anchor_since_ts", None) if sync is not None else None
        population_anchor_age_s = None
        if anchor_since_ts is not None:
            try:
                population_anchor_age_s = max(0.0, float(generated_ts) - float(anchor_since_ts))
            except (TypeError, ValueError):
                population_anchor_age_s = None
        current_sync_last_update_ts = getattr(sync, "last_sync_update_ts", None) if sync is not None else None
        population_summary_lag_s = None
        if current_sync_last_update_ts is not None:
            try:
                population_summary_lag_s = max(0.0, float(generated_ts) - float(current_sync_last_update_ts))
            except (TypeError, ValueError):
                population_summary_lag_s = None
        payload.update({
            "population_summary_source": source,
            "population_anchor_source": "windowed_population_summary",
            "population_anchor_age_s": population_anchor_age_s,
            "population_summary_generated_ts": generated_ts,
            "population_summary_lag_s": population_summary_lag_s,
            "current_sync_last_update_ts": current_sync_last_update_ts,
            "current_anchor_icao": current_anchor_icao,
            "windowed_anchor_icao": windowed_anchor_icao,
            "population_used_for_authority": False,
        })
        return payload

    def get_burst_sync_timeline(self, iid: int, window_s: float = 60.0) -> dict:
        """Return burst-centre sync observations with residuals for verification plotting.

        Each entry represents one burst-centre observation compared against the
        current sync model. Timeline payloads intentionally include both
        sync-update-eligible and non-eligible observations so visual diagnostics
        are not restricted to the narrow sync-driving subset.

        Returns a dict with:
          - "observations": list of dicts (one per burst, sorted oldest-first)
          - "sync_state": current LiveSyncState fields (or None)
          - "window_s": window actually used
        """
        with self._lock:
            sync = self._live_sync_states.get(iid)
            model = self._models.get(iid)
            timeline_obs_buf = self._live_burst_timeline_obs.get(iid)
            residual_events_buf = self._live_burst_residual_events.get(iid)
            df11_recorded_events_buf = self._live_df11_recorded_residual_events.get(iid)
            aligned_obs_buf = self._live_aligned_burst_obs.get(iid)
            go_evidence = [entry for entry in self._go_evidence_events if int(entry.get("iid", -1)) == iid]
            go_sync = dict(self._go_sync_states_by_iid.get(iid) or {})
            go_frame_revision = self._go_sweep_frames_revision.get(iid, 0)
            has_go_evidence = bool(go_evidence)
            timeline_obs_snapshot = [] if has_go_evidence else (list(timeline_obs_buf) if timeline_obs_buf else [])
            residual_events_snapshot = list(residual_events_buf) if residual_events_buf else []
            df11_recorded_events_snapshot = list(df11_recorded_events_buf) if df11_recorded_events_buf else []
            aligned_obs_snapshot = list(aligned_obs_buf) if aligned_obs_buf else []
            obs_buf = timeline_obs_buf
            if obs_buf is None:
                obs_buf = aligned_obs_buf
            obs_snapshot = [] if has_go_evidence else (list(obs_buf) if obs_buf else [])
            icao_quality = dict(self._live_icao_sync_quality.get(iid) or {})
            update_history = list(self._live_period_update_history.get(iid) or [])
            slope_history = list(self._live_slope_history.get(iid) or [])
            period_history = list(self._live_period_history.get(iid) or [])
            latest_arrival_us_for_iid = self._iid_latest_arrival_us.get(iid)
            go_admission = dict(self._go_multi_sync_admission_by_iid.get(iid) or {})
            _df11_cutoff_us = (latest_arrival_us_for_iid or 0.0) - window_s * 1_000_000.0
            _iid_events_copy = [
                _ev for _ev in self._df11_residual_events
                if _ev[0] >= _df11_cutoff_us and _ev[1] == iid
            ]

        if has_go_evidence:
            timeline_obs_snapshot = self._go_burst_sync_timeline_snapshot(iid, window_s=window_s)
            obs_snapshot = timeline_obs_snapshot or aligned_obs_snapshot
        elif sync is not None and getattr(sync, "source", None) == "go_frame_sync" and not obs_snapshot:
            timeline_obs_snapshot = self._go_sweep_frame_sync_timeline_snapshot(iid, window_s=window_s)
            if timeline_obs_snapshot:
                obs_snapshot = timeline_obs_snapshot

        retention_diagnostics = self._build_live_sync_retention_diagnostics(
            iid,
            aligned_snapshot=aligned_obs_snapshot,
            timeline_snapshot=timeline_obs_snapshot,
        )
        radar_pos = _get_authoritative_radar_position(model) if model is not None else {"lat": None, "lon": None, "source": "none"}
        alignment_status = None
        if (sync is not None and getattr(sync, "source", None) == "go_frame_sync") or has_go_evidence or go_admission:
            mode = "bootstrap_go_sync" if getattr(sync, "source", None) == "go_frame_sync" else "refined_go_sync"
            reason = None
            detail = None
            if timeline_obs_snapshot:
                if has_go_evidence:
                    reason = "go_evidence_projected"
                    detail = "Using Go-retained burst evidence for compact alignment rows."
                else:
                    reason = "go_sweep_frames_projected"
                    detail = "Using retained Go sweep frames for compact alignment rows after raw burst evidence aged out."
            elif not has_go_evidence and go_frame_revision <= 0:
                reason = "no_go_evidence_retained"
                detail = "No retained Go burst evidence or sweep-frame history is available for this IID yet."
            elif sync is None:
                reason = "sync_state_unavailable"
                detail = "Go evidence is present, but no live sync state is available yet."
            elif getattr(sync, "source", None) == "go_frame_sync":
                reason = "awaiting_refined_multi_sync"
                detail = "Bootstrap Go frame sync is active; refined multi-aircraft sync has not been admitted yet."
            else:
                reason = "go_alignment_unavailable"
                detail = "Go sync state is present, but compact alignment rows could not be rebuilt from retained evidence or sweep frames."
            alignment_status = {
                "mode": mode,
                "reason": reason,
                "detail": detail,
                "go_evidence_count": len(go_evidence),
                "projected_observation_count": len(timeline_obs_snapshot),
                "go_sweep_frame_revision": go_frame_revision,
                "sync_source": getattr(sync, "source", None) if sync is not None else None,
                "radar_position_source": radar_pos.get("source"),
                "multi_sync_admission": go_admission or None,
            }
        sync_mode_diagnostics = self._build_sync_mode_diagnostics(iid, sync, alignment_status)

        iid_events_for_df11 = _iid_events_copy  # already filtered under lock above
        residual_events = [
            event for event in residual_events_snapshot
            if float(event.get("beam_center_us") or 0.0) >= _df11_cutoff_us
        ]
        recorded_df11_residual_observations = [
            event for event in df11_recorded_events_snapshot
            if float(event.get("arrival_beast_us") or 0.0) >= _df11_cutoff_us
        ]
        recorded_event_diagnostics = self._build_recorded_event_diagnostics(
            iid=iid,
            recorded_burst_events=residual_events_snapshot,
            recorded_df11_events=df11_recorded_events_snapshot,
            latest_arrival_us=latest_arrival_us_for_iid,
            window_s=window_s,
        )
        self._annotate_stage8_family_roles(iid, residual_events)
        self._annotate_stage8_family_roles(iid, recorded_df11_residual_observations)
        projection_basis_options = [
            {
                "id": "recorded_event_basis",
                "label": "recorded event basis",
                "mode": "recorded",
                "available": bool(residual_events or recorded_df11_residual_observations),
                "projection_label": "Recorded immutable event history",
                "authority_label": "Recorded event authority/source",
                "immutable": True,
            }
        ]

        evidence_with_position = sum(
            1 for ev in go_evidence
            if ev.get("truth_lat") is not None and ev.get("truth_lon") is not None
        )
        radar_pos_available = (
            radar_pos.get("lat") is not None and radar_pos.get("lon") is not None
        )

        if not obs_snapshot or sync is None:
            burst_sync_diagnostic = {
                "last_multisync_ts": float(sync.last_sync_update_ts) if sync else None,
                "last_multisync_iid": iid if sync else None,
                "anchor_candidate_count": len(getattr(sync, "phase_anchor_candidates", []) or []) if sync else 0,
                "evidence_total": len(go_evidence),
                "evidence_with_position": evidence_with_position,
                "observations_emitted": 0,
                "radar_position_available": radar_pos_available,
                "radar_position_source": radar_pos.get("source", "none"),
                "no_obs_reason": (
                    "sync_state_unavailable" if sync is None
                    else "no_go_evidence" if not go_evidence
                    else "no_evidence_with_position" if evidence_with_position == 0
                    else "unknown"
                ),
            }
            return {
                "observations": residual_events,
                "recorded_observations": residual_events,
                "recomputed_observations": [],
                "recorded_df11_residual_observations": recorded_df11_residual_observations,
                "recomputed_df11_residual_observations": [],
                "residual_chart_default_mode": "recorded",
                "projection_basis_options": projection_basis_options,
                "sync_state": self.get_live_sync_state_payload(
                    iid,
                    sync=sync,
                    go_sync=go_sync,
                    py_shadow=self._py_shadow_sync_states.get(iid),
                    authority_transitions=self._period_authority_transitions.get(iid),
                ) if sync else None,
                "window_s": window_s,
                "per_icao_quality": [],
                "period_update_history": update_history,
                "slope_history": slope_history,
                "period_history": period_history,
                "sync_horizons": self._sync_horizons_payload(sync, display_window_s=window_s),
                "phase_anchor_candidates": getattr(sync, "phase_anchor_candidates", []) if sync else [],
                # No sync state → no authoritative residuals possible.
                "df11_residual_observations": [],
                "chart_overlay_consistent": False,
                "retention_diagnostics": retention_diagnostics,
                "display_retention_diagnostic": self._build_display_retention_diagnostic(
                    sync, [], [], window_s
                ),
                "alignment_status": alignment_status,
                "sync_mode_diagnostics": sync_mode_diagnostics,
                "burst_sync_diagnostic": burst_sync_diagnostic,
                "recorded_event_diagnostics": recorded_event_diagnostics,
                "recorded_event_time_notice": "Chart points use event-time authority snapshots; current authority is shown separately.",
                "population_residual_monitor": self._annotate_population_monitor_payload(
                    compute_population_residual_summary([], sync, iid).to_api_dict(),
                    sync=sync,
                    source="burst_sync_timeline",
                    generated_ts=time.time(),
                ),
            }

        if not _sync_source_has_rich_python_diagnostics(sync):
            entries = self._build_compact_burst_sync_timeline_entries(
                sync=sync,
                obs_snapshot=obs_snapshot,
                window_s=window_s,
            )
            motion_applied_entries = [e for e in entries if e.get("motion_comp_applied")]
            motion_improvements = [
                e.get("motion_comp_improvement_deg")
                for e in motion_applied_entries
                if e.get("motion_comp_improvement_deg") is not None
            ]

            if self._aircraft_state is not None:
                try:
                    for _pos in self._aircraft_state.get_positions_snapshot():
                        self._adsb_tracker.update(
                            _pos["icao"],
                            _pos["lat"],
                            _pos["lon"],
                            _pos.get("gs"),
                            _pos.get("track"),
                            ts=_pos.get("last_pos_ts") or time.time(),
                        )
                except Exception:
                    pass

            df11_residual_observations = self._build_df11_residual_observations(
                sync=sync,
                iid_events=iid_events_for_df11,
                latest_arrival_us=latest_arrival_us_for_iid,
            )
            if not df11_residual_observations and entries:
                residual_source = "go_evidence_compact" if has_go_evidence else "go_sweep_frame_compact"
                df11_residual_observations = self._build_compact_residual_observations_from_entries(
                    entries,
                    source=residual_source,
                )
            sync_state_payload = self.get_live_sync_state_payload(
                iid,
                sync=sync,
                go_sync=go_sync,
                py_shadow=self._py_shadow_sync_states.get(iid),
                authority_transitions=self._period_authority_transitions.get(iid),
            )
            current_reference_icao = ((sync_mode_diagnostics.get("compact") or {}).get("reference_icao")
                                      if isinstance(sync_mode_diagnostics, dict) else None)
            _annotate_compact_recomputed_dual_basis_rows(
                entries,
                residual_events,
                sync_state_payload,
                current_reference_icao=current_reference_icao,
            )
            recomputed_observations_by_basis = {
                "runtime_effective": entries,
            }
            recomputed_df11_by_basis = {
                "runtime_effective": df11_residual_observations,
            }
            projection_basis_options.extend([
                {
                    "id": "runtime_effective",
                    "label": "runtime effective projection",
                    "mode": "recomputed",
                    "available": bool(entries or df11_residual_observations),
                    "projection_label": "Recomputed current projection",
                    "authority_label": sync_state_payload.get("operational_source_path"),
                    "immutable": False,
                }
            ])
            base_period_s = sync_state_payload.get("base_period_s")
            if _is_finite_number(base_period_s) and float(base_period_s) > 0.0:
                bootstrap_sync = _clone_sync_for_projection(
                    sync,
                    period_s=float(base_period_s),
                    period_base_s=float(base_period_s),
                    source=sync.source,
                    usable=True,
                )
                bootstrap_entries = self._build_compact_burst_sync_timeline_entries(
                    sync=bootstrap_sync,
                    obs_snapshot=obs_snapshot,
                    window_s=window_s,
                )
                bootstrap_df11 = self._build_df11_residual_observations(
                    sync=bootstrap_sync,
                    iid_events=iid_events_for_df11,
                    latest_arrival_us=latest_arrival_us_for_iid,
                )
                recomputed_observations_by_basis["compact_bootstrap"] = bootstrap_entries
                recomputed_df11_by_basis["compact_bootstrap"] = bootstrap_df11
                projection_basis_options.append({
                    "id": "compact_bootstrap",
                    "label": "compact bootstrap projection",
                    "mode": "recomputed",
                    "available": bool(bootstrap_entries or bootstrap_df11),
                    "projection_label": "Recomputed current projection",
                    "authority_label": "python_bootstrap",
                    "immutable": False,
                })
            go_effective_period_s = go_sync.get("effective_period_s") or go_sync.get("period_s")
            go_base_period_s = go_sync.get("base_period_s") or go_effective_period_s
            if (
                _is_finite_number(go_effective_period_s)
                and _is_finite_number(go_base_period_s)
                and _is_finite_number(go_sync.get("phase_epoch_us"))
                and _is_finite_number(go_sync.get("phase_offset_deg"))
            ):
                go_projection_sync = _clone_sync_for_projection(
                    sync,
                    period_s=float(go_effective_period_s),
                    period_base_s=float(go_base_period_s),
                    phase_epoch_us=float(go_sync["phase_epoch_us"]),
                    phase_offset_deg=float(go_sync["phase_offset_deg"]),
                    source="go_frame_sync",
                    usable=True,
                )
                go_projection_entries = self._build_compact_burst_sync_timeline_entries(
                    sync=go_projection_sync,
                    obs_snapshot=obs_snapshot,
                    window_s=window_s,
                )
                go_projection_df11 = self._build_df11_residual_observations(
                    sync=go_projection_sync,
                    iid_events=iid_events_for_df11,
                    latest_arrival_us=latest_arrival_us_for_iid,
                )
                recomputed_observations_by_basis["go_runtime_diagnostic"] = go_projection_entries
                recomputed_df11_by_basis["go_runtime_diagnostic"] = go_projection_df11
                projection_basis_options.append({
                    "id": "go_runtime_diagnostic",
                    "label": "Go runtime diagnostic projection",
                    "mode": "recomputed",
                    "available": bool(go_projection_entries or go_projection_df11),
                    "projection_label": "Recomputed current projection",
                    "authority_label": "go_diagnostic_shadow",
                    "immutable": False,
                })
            sync_state_payload.update(_build_df11_shadow_verification_payload_helper(
                base_rows=recomputed_df11_by_basis.get("compact_bootstrap"),
                refined_rows=recomputed_df11_by_basis.get("go_runtime_diagnostic"),
                window_s=window_s,
                on_time_threshold_deg=_DF11_RESIDUAL_ON_TIME_THRESHOLD_DEG,
            ))

            burst_sync_diagnostic = {
                "last_multisync_ts": float(sync.last_sync_update_ts),
                "last_multisync_iid": iid,
                "anchor_candidate_count": len(getattr(sync, "phase_anchor_candidates", []) or []),
                "evidence_total": len(go_evidence),
                "evidence_with_position": evidence_with_position,
                "observations_emitted": len(entries),
                "radar_position_available": radar_pos_available,
                "radar_position_source": radar_pos.get("source", "none"),
                "no_obs_reason": None,
            }
            population_monitor = self._annotate_population_monitor_payload(
                compute_population_residual_summary(entries, sync, iid).to_api_dict(),
                sync=sync,
                source="burst_sync_timeline",
                generated_ts=time.time(),
            )
            sync_state_payload.update(
                _build_discontinuity_population_diagnostics(sync_state_payload, population_monitor)
            )
            return {
                "observations": residual_events if residual_events else entries,
                "recorded_observations": residual_events,
                "recomputed_observations": entries,
                "recorded_df11_residual_observations": recorded_df11_residual_observations,
                "recomputed_df11_residual_observations": df11_residual_observations,
                "recomputed_observations_by_basis": recomputed_observations_by_basis,
                "recomputed_df11_residual_observations_by_basis": recomputed_df11_by_basis,
                "residual_chart_default_mode": "recorded",
                "projection_basis_options": projection_basis_options,
                "sync_state": sync_state_payload,
                "window_s": window_s,
                "per_icao_quality": [],
                "period_update_history": update_history,
                "slope_history": slope_history,
                "period_history": period_history,
                "sync_horizons": self._sync_horizons_payload(sync, display_window_s=window_s),
                "phase_anchor_candidates": getattr(sync, "phase_anchor_candidates", []),
                "burst_sync_diagnostic": burst_sync_diagnostic,
                "recorded_event_diagnostics": recorded_event_diagnostics,
                "recorded_event_time_notice": "Chart points use event-time authority snapshots; current authority is shown separately.",
                "motion_comp_summary": {
                    "phase_enabled": bool(getattr(sync, "motion_comp_phase_enabled", False)),
                    "fit_enabled": bool(getattr(sync, "motion_comp_fit_enabled", False)),
                    "applied_count": len(motion_applied_entries),
                    "blocked_count": sum(1 for e in entries if e.get("motion_comp_enabled") and not e.get("motion_comp_applied")),
                    "mean_motion_comp_dt_us": (
                        sum(e.get("motion_comp_dt_us") or 0.0 for e in motion_applied_entries) / len(motion_applied_entries)
                        if motion_applied_entries else 0.0
                    ),
                    "mean_residual_improvement_deg": (
                        sum(motion_improvements) / len(motion_improvements)
                        if motion_improvements else None
                    ),
                },
                "df11_residual_observations": df11_residual_observations,
                "chart_overlay_consistent": True,
                "retention_diagnostics": retention_diagnostics,
                "display_retention_diagnostic": self._build_display_retention_diagnostic(
                    sync, entries, df11_residual_observations, window_s
                ),
                "diagnostics_mode": "compact_go_sync",
                "alignment_status": alignment_status,
                "sync_mode_diagnostics": sync_mode_diagnostics,
                "population_residual_monitor": population_monitor,
            }

        now_ts = time.time()
        cutoff_ts = now_ts - window_s
        candidate_by_icao = {
            row.get("icao"): row
            for row in getattr(sync, "phase_anchor_candidates", []) or []
            if row.get("icao")
        }

        entries = []
        for obs in obs_snapshot:
            if obs.ts < cutoff_ts:
                continue
            if getattr(obs, "bearing_deg", None) is None:
                continue
            # Authoritative predictor: same path used by fitting and the live localiser.
            uncorrected_prediction = predict_sync_observation(
                sync,
                obs.burst_centroid_us,
                range_nm=getattr(obs, "range_nm", None),
                apply_propagation=False,
                apply_motion=False,
            )
            raw_prediction = predict_sync_observation(
                sync,
                obs.burst_centroid_us,
                range_nm=getattr(obs, "range_nm", None),
                apply_motion=False,
            )
            without_motion_prediction = predict_sync_observation(
                sync,
                obs.burst_centroid_us,
                range_nm=getattr(obs, "range_nm", None),
                apply_motion=False,
            )
            corrected_prediction = predict_sync_observation(
                sync,
                obs.burst_centroid_us,
                range_nm=getattr(obs, "range_nm", None),
                bearing_rate_deg_s=getattr(obs, "bearing_rate_deg_s", None),
                motion_comp_dt_us=getattr(obs, "motion_comp_dt_us", None),
                motion_comp_block_reason=getattr(obs, "motion_comp_block_reason", None),
            )
            residual_raw = (
                obs.bearing_deg - uncorrected_prediction.predicted_bearing_deg + 540.0
            ) % 360.0 - 180.0
            residual_after_prop = (
                obs.bearing_deg - raw_prediction.predicted_bearing_deg + 540.0
            ) % 360.0 - 180.0
            residual_corr = (
                obs.bearing_deg - corrected_prediction.predicted_bearing_deg + 540.0
            ) % 360.0 - 180.0
            residual_without_motion = (
                obs.bearing_deg - without_motion_prediction.predicted_bearing_deg + 540.0
            ) % 360.0 - 180.0
            implied_phase_offset = (
                obs.bearing_deg
                - corrected_prediction.phase_in_rot_deg
            ) % 360.0
            anchor_relative_error = _circular_delta_deg(
                implied_phase_offset,
                getattr(sync, "phase_offset_deg", None),
            )
            candidate = candidate_by_icao.get(obs.icao) or {}
            candidate_reasons = candidate.get("reject_reasons") or []
            abs_r = abs(residual_corr)
            classification = self._classify_sync_residual(abs_r)
            weight = self._score_sync_burst_observation(obs)
            q_entry = icao_quality.get(obs.icao)
            fit_reject_reason = None
            if not getattr(obs, "sync_update_eligible", True):
                fit_reject_reason = "not_sync_update_eligible"
            elif abs_r >= 150.0:
                fit_reject_reason = "near_wrap_residual"
            elif abs_r > 35.0:
                fit_reject_reason = "residual_gate"
            elif obs.pos_age_s > 8.0:
                fit_reject_reason = "stale_position"
            elif _icao_quality_reject_reason(q_entry) is not None:
                fit_reject_reason = _icao_quality_reject_reason(q_entry)
            elif classification == "rejected" or weight <= 0:
                fit_reject_reason = "zero_weight"
            fit_eligible = fit_reject_reason is None
            entries.append({
                "beam_center_us": obs.burst_centroid_us,
                "wall_ts": obs.ts,
                "icao": obs.icao,
                "bearing_deg": obs.bearing_deg,
                "predicted_deg": corrected_prediction.predicted_bearing_deg,
                "predicted_raw_deg": raw_prediction.predicted_bearing_raw_deg,
                "predicted_after_prop_deg": raw_prediction.predicted_bearing_deg,
                "pred_without_motion_deg": without_motion_prediction.predicted_bearing_deg,
                "pred_with_motion_deg": corrected_prediction.predicted_bearing_deg,
                "predicted_corrected_deg": corrected_prediction.predicted_bearing_deg,
                "residual_deg": residual_corr,
                # Separate raw vs corrected residual so the UI can show the
                # effect of the waveform correction directly.
                "residual_raw_deg": residual_raw,
                "residual_after_prop_deg": residual_after_prop,
                "residual_without_motion_deg": residual_without_motion,
                "residual_with_motion_deg": residual_corr,
                "residual_after_waveform_deg": residual_corr,
                "residual_corrected_deg": residual_corr,
                "motion_comp_improvement_deg": abs(residual_without_motion) - abs(residual_corr),
                "residual_for_period_fit_deg": residual_corr if fit_eligible else None,
                "implied_phase_offset_deg": implied_phase_offset,
                "anchor_relative_phase_error_deg": anchor_relative_error,
                "phase_anchor_contributor": obs.icao == getattr(sync, "phase_anchor_icao", None),
                "phase_anchor_reject_reason": ",".join(candidate_reasons) if candidate_reasons else None,
                "phase_in_rot_deg": corrected_prediction.phase_in_rot_deg,
                "raw_arrival_us": getattr(obs, "raw_arrival_us", obs.burst_centroid_us),
                "prop_corrected_beast_us": corrected_prediction.prop_corrected_beast_us,
                "effective_arrival_us": corrected_prediction.effective_arrival_us,
                "motion_corrected_beast_us": corrected_prediction.motion_corrected_beast_us,
                "prop_delay_us": corrected_prediction.propagation_correction_us,
                "bearing_rate_deg_s": corrected_prediction.bearing_rate_deg_s,
                "motion_comp_dt_us": corrected_prediction.motion_comp_dt_us,
                "motion_comp_enabled": corrected_prediction.motion_comp_enabled,
                "motion_comp_applied": corrected_prediction.motion_comp_applied,
                "motion_comp_block_reason": corrected_prediction.motion_comp_block_reason,
                "prediction_path": corrected_prediction.predictor_version,
                "weight": weight,
                "classification": classification,
                "fit_eligible": fit_eligible,
                "fit_reject_reason": fit_reject_reason,
                "n_replies": obs.n_replies,
                "signal_dbfs": obs.signal_dbfs,
                "pos_age_s": obs.pos_age_s,
                "range_nm": obs.range_nm,
                "sync_update_eligible": bool(getattr(obs, "sync_update_eligible", True)),
                "burst_center_method": getattr(obs, "burst_center_method", "centroid"),
                "burst_center_simple_us": getattr(obs, "burst_center_simple_us", None),
                "burst_center_weighted_us": getattr(obs, "burst_center_weighted_us", None),
                "burst_center_delta_us": getattr(obs, "burst_center_delta_us", None),
            })

        # Sort chronologically by burst centre timestamp
        entries.sort(key=lambda e: e["beam_center_us"])
        anchor_offset = self._apply_selected_anchor_relative_offsets(
            entries,
            getattr(sync, "phase_anchor_icao", None),
        )
        if anchor_offset is not None:
            for entry in entries:
                entry["anchor_relative_reference_offset_deg"] = anchor_offset
                entry["anchor_relative_reference_icao"] = getattr(sync, "phase_anchor_icao", None)
        motion_applied_entries = [e for e in entries if e.get("motion_comp_applied")]
        motion_improvements = [
            e.get("motion_comp_improvement_deg")
            for e in motion_applied_entries
            if e.get("motion_comp_improvement_deg") is not None
        ]

        # Serialise per-ICAO quality memory.
        quality_payload = [
            {
                "icao": icao,
                "residual_median_deg": entry.residual_median_deg,
                "residual_mad_deg": entry.residual_mad_deg,
                "n": entry.n_recent,
                "last_ts": entry.last_ts,
            }
            for icao, entry in icao_quality.items()
        ]
        quality_payload.sort(key=lambda x: -x["n"])

        # Refresh the position tracker with current aircraft positions before
        # computing DF11 residuals.  _adsb_tracker is normally refreshed only
        # inside update_rotation_models() (every ~30s), so without this step
        # get_position_at() would return None for all events and produce no dots.
        if self._aircraft_state is not None:
            try:
                for _pos in self._aircraft_state.get_positions_snapshot():
                    self._adsb_tracker.update(
                        _pos["icao"],
                        _pos["lat"],
                        _pos["lon"],
                        _pos.get("gs"),
                        _pos.get("track"),
                        ts=_pos.get("last_pos_ts") or time.time(),
                    )
            except Exception:
                pass

        # Build backend DF11 residual observations using the same authoritative
        # predictor (predict_sync_observation) and the same sync snapshot used
        # for burst observations above.  Both chart layers are therefore
        # timing-consistent: identical timestamp basis, predictor path,
        # propagation correction, waveform correction, and residual wrapping.
        df11_residual_observations = self._build_df11_residual_observations(
            sync=sync,
            iid_events=iid_events_for_df11,
            latest_arrival_us=latest_arrival_us_for_iid,
        )
        sync_state_payload = self.get_live_sync_state_payload(
            iid,
            sync=sync,
            go_sync=go_sync,
            py_shadow=self._py_shadow_sync_states.get(iid),
            authority_transitions=self._period_authority_transitions.get(iid),
        )
        current_reference_icao = ((sync_mode_diagnostics.get("compact") or {}).get("reference_icao")
                                  if isinstance(sync_mode_diagnostics, dict) else None)
        _annotate_compact_recomputed_dual_basis_rows(
            entries,
            residual_events,
            sync_state_payload,
            current_reference_icao=current_reference_icao,
        )
        recomputed_observations_by_basis = {
            "runtime_effective": entries,
        }
        recomputed_df11_by_basis = {
            "runtime_effective": df11_residual_observations,
        }
        projection_basis_options.extend([
            {
                "id": "runtime_effective",
                "label": "runtime effective projection",
                "mode": "recomputed",
                "available": bool(entries or df11_residual_observations),
                "projection_label": "Recomputed current projection",
                "authority_label": sync_state_payload.get("operational_source_path"),
                "immutable": False,
            }
        ])
        base_period_s = sync_state_payload.get("base_period_s")
        if _is_finite_number(base_period_s) and float(base_period_s) > 0.0:
            bootstrap_sync = _clone_sync_for_projection(
                sync,
                period_s=float(base_period_s),
                period_base_s=float(base_period_s),
                source=sync.source,
                usable=True,
            )
            bootstrap_entries = self._build_compact_burst_sync_timeline_entries(
                sync=bootstrap_sync,
                obs_snapshot=obs_snapshot,
                window_s=window_s,
            )
            bootstrap_df11 = self._build_df11_residual_observations(
                sync=bootstrap_sync,
                iid_events=iid_events_for_df11,
                latest_arrival_us=latest_arrival_us_for_iid,
            )
            recomputed_observations_by_basis["compact_bootstrap"] = bootstrap_entries
            recomputed_df11_by_basis["compact_bootstrap"] = bootstrap_df11
            projection_basis_options.append({
                "id": "compact_bootstrap",
                "label": "compact bootstrap projection",
                "mode": "recomputed",
                "available": bool(bootstrap_entries or bootstrap_df11),
                "projection_label": "Recomputed current projection",
                "authority_label": "python_bootstrap",
                "immutable": False,
            })
        go_effective_period_s = go_sync.get("effective_period_s") or go_sync.get("period_s")
        go_base_period_s = go_sync.get("base_period_s") or go_effective_period_s
        if (
            _is_finite_number(go_effective_period_s)
            and _is_finite_number(go_base_period_s)
            and _is_finite_number(go_sync.get("phase_epoch_us"))
            and _is_finite_number(go_sync.get("phase_offset_deg"))
        ):
            go_projection_sync = _clone_sync_for_projection(
                sync,
                period_s=float(go_effective_period_s),
                period_base_s=float(go_base_period_s),
                phase_epoch_us=float(go_sync["phase_epoch_us"]),
                phase_offset_deg=float(go_sync["phase_offset_deg"]),
                source="go_frame_sync",
                usable=True,
            )
            go_projection_entries = self._build_compact_burst_sync_timeline_entries(
                sync=go_projection_sync,
                obs_snapshot=obs_snapshot,
                window_s=window_s,
            )
            go_projection_df11 = self._build_df11_residual_observations(
                sync=go_projection_sync,
                iid_events=iid_events_for_df11,
                latest_arrival_us=latest_arrival_us_for_iid,
            )
            recomputed_observations_by_basis["go_runtime_diagnostic"] = go_projection_entries
            recomputed_df11_by_basis["go_runtime_diagnostic"] = go_projection_df11
            projection_basis_options.append({
                "id": "go_runtime_diagnostic",
                "label": "Go runtime diagnostic projection",
                "mode": "recomputed",
                "available": bool(go_projection_entries or go_projection_df11),
                "projection_label": "Recomputed current projection",
                "authority_label": "go_diagnostic_shadow",
                "immutable": False,
            })
        sync_state_payload.update(_build_df11_shadow_verification_payload_helper(
            base_rows=recomputed_df11_by_basis.get("compact_bootstrap"),
            refined_rows=recomputed_df11_by_basis.get("go_runtime_diagnostic"),
            window_s=window_s,
            on_time_threshold_deg=_DF11_RESIDUAL_ON_TIME_THRESHOLD_DEG,
        ))

        return {
            "observations": residual_events,
            "recorded_observations": residual_events,
            "recomputed_observations": entries,
            "recorded_df11_residual_observations": recorded_df11_residual_observations,
            "recomputed_df11_residual_observations": df11_residual_observations,
            "recomputed_observations_by_basis": recomputed_observations_by_basis,
            "recomputed_df11_residual_observations_by_basis": recomputed_df11_by_basis,
            "residual_chart_default_mode": "recorded",
            "projection_basis_options": projection_basis_options,
            "sync_state": sync_state_payload,
            "window_s": window_s,
            "per_icao_quality": quality_payload,
            "period_update_history": update_history,
            "slope_history": slope_history,
            "period_history": period_history,
            "sync_horizons": self._sync_horizons_payload(sync, display_window_s=window_s),
            "phase_anchor_candidates": getattr(sync, "phase_anchor_candidates", []),
            "motion_comp_summary": {
                "phase_enabled": bool(getattr(sync, "motion_comp_phase_enabled", False)),
                "fit_enabled": bool(getattr(sync, "motion_comp_fit_enabled", False)),
                "applied_count": len(motion_applied_entries),
                "blocked_count": sum(1 for e in entries if e.get("motion_comp_enabled") and not e.get("motion_comp_applied")),
                "mean_motion_comp_dt_us": (
                    sum(e.get("motion_comp_dt_us") or 0.0 for e in motion_applied_entries) / len(motion_applied_entries)
                    if motion_applied_entries else 0.0
                ),
                "mean_residual_improvement_deg": (
                    sum(motion_improvements) / len(motion_improvements)
                    if motion_improvements else None
                ),
            },
            # Both burst_observations and df11_residual_observations were derived from
            # the same sync snapshot and the same predict_sync_observation() call.
            # They are directly comparable on the residual chart.
            "df11_residual_observations": df11_residual_observations,
            "chart_overlay_consistent": True,
            "recorded_event_diagnostics": recorded_event_diagnostics,
            "recorded_event_time_notice": "Chart points use event-time authority snapshots; current authority is shown separately.",
            "retention_diagnostics": retention_diagnostics,
            "display_retention_diagnostic": self._build_display_retention_diagnostic(
                sync, entries, df11_residual_observations, window_s
            ),
            "alignment_status": alignment_status,
            "sync_mode_diagnostics": sync_mode_diagnostics,
            "population_residual_monitor": self._annotate_population_monitor_payload(
                compute_population_residual_summary(entries, sync, iid).to_api_dict(),
                sync=sync,
                source="burst_sync_timeline",
                generated_ts=time.time(),
            ),
        }

    def get_live_sync_snapshot(self, iid: int, window_s: float = 90.0, debug_limit: int = 120) -> dict:
        """Return the compact sync snapshot — authority, period, phase, anchor.

        Heavy residual/timeline point arrays are excluded.  The snapshot
        includes chart stream sequence IDs so the frontend can fetch new
        chart points incrementally from the separate chart-history endpoint.
        """
        t_wait_start = time.perf_counter()
        self._lock.acquire()
        wait_s = time.perf_counter() - t_wait_start
        t_hold_start = time.perf_counter()
        try:
            sync = self._live_sync_states.get(iid)
            model = self._models.get(iid)
            go_sync = dict(self._go_sync_states_by_iid.get(iid) or {})
            burst_recorded_buf = self._live_burst_residual_events.get(iid)
            df11_recorded_buf = self._live_df11_recorded_residual_events.get(iid)
            burst_recorded_len = len(burst_recorded_buf) if burst_recorded_buf else 0
            df11_recorded_len = len(df11_recorded_buf) if df11_recorded_buf else 0
            burst_residual_seq = self._chart_burst_residual_seq.get(iid, 0)
            df11_residual_seq = self._chart_df11_residual_seq.get(iid, 0)
            sig = self._live_sync_snapshot_sig_tuple(iid, window_s, debug_limit, sync, model)
            cached = self._live_sync_snapshot_cache.get(iid)
            if cached is not None and cached[0] == sig:
                self._live_sync_snapshot_last_cache_hit[iid] = True
                return self._materialise_live_sync_snapshot(
                    cached[1],
                    burst_recorded_len=burst_recorded_len,
                    df11_recorded_len=df11_recorded_len,
                    burst_residual_seq=burst_residual_seq,
                    df11_residual_seq=df11_residual_seq,
                )
            self._live_sync_snapshot_last_cache_hit[iid] = False
            update_history = list(self._live_period_update_history.get(iid) or [])
            slope_history = list(self._live_slope_history.get(iid) or [])
            period_history = list(self._live_period_history.get(iid) or [])
            shadow_freeze_last = dict(self._shadow_freeze_monitor_last_by_iid.get(iid) or {})
            py_shadow = self._py_shadow_sync_states.get(iid)
            authority_transitions = self._period_authority_transitions.get(iid)
            sync_horizons = self._sync_horizons_payload(sync, display_window_s=window_s)
            latest_arrival_us_for_iid = self._iid_latest_arrival_us.get(iid)
            df11_cutoff_us = (latest_arrival_us_for_iid or 0.0) - window_s * 1_000_000.0
            iid_events_for_df11 = [
                event
                for event in self._df11_residual_events_by_iid.get(iid, ())
                if event[0] >= df11_cutoff_us
            ]
        finally:
            hold_s = time.perf_counter() - t_hold_start
            self._lock.release()
            self._record_lock_timing("get_live_sync_snapshot", wait_s, hold_s)

        sequence = self._live_sync_snapshot_seq.get(iid, 0) + 1
        self._live_sync_snapshot_seq[iid] = sequence
        slope_target_movement = self._compute_slope_target_movement_metrics(
            update_history,
            now_ts=time.time(),
        )
        shadow_freeze_monitor = dict(shadow_freeze_last or {})
        if go_sync is not None:
            go_sync.update(slope_target_movement)
            go_sync.update(shadow_freeze_monitor)

        sync_state = self.get_live_sync_state_payload(
            iid,
            sync=sync,
            go_sync=go_sync,
            py_shadow=py_shadow,
            authority_transitions=authority_transitions,
        ) if sync else None
        if sync_state is None and go_sync:
            try:
                import config as _cfg  # local import avoids test harness import failures
                go_operational_enabled = bool(getattr(_cfg, "RADAR_SYNC_GO_REFINER_OPERATIONAL", False))
            except Exception:
                go_operational_enabled = False
            if go_operational_enabled:
                compat_go_readiness = _derive_go_readiness_compat_fields(go_sync)
                if compat_go_readiness:
                    go_sync = {
                        **go_sync,
                        **{
                            key: value
                            for key, value in compat_go_readiness.items()
                            if not go_sync.get(key)
                        },
                    }
                handoff_reason = str(go_sync.get("handoff_reason") or "").strip()
                blocking_gate = str(go_sync.get("blocking_gate") or "").strip()
                go_readiness_reason = str(go_sync.get("go_readiness_reason") or "").strip()
                go_readiness_blocking_gate = str(go_sync.get("go_readiness_blocking_gate") or "").strip()
                phase_blocking_gate = str(go_sync.get("phase_blocking_gate") or "").strip()
                if phase_blocking_gate and not phase_blocking_gate.startswith("phase_readiness."):
                    phase_blocking_gate = f"phase_readiness.{phase_blocking_gate}"
                go_sync_unusable_reason = str(go_sync.get("go_sync_unusable_reason") or "").strip()
                diag_unusable_reason = str(go_sync.get("go_diagnostic_go_sync_unusable_reason") or "").strip()
                holdover = bool(go_sync.get("holdover", False))
                holdover_reason = str(go_sync.get("holdover_reason") or "").strip()
                refinement_status = str(
                    go_sync.get("go_diagnostic_refinement_status")
                    or go_sync.get("period_refinement_status")
                    or ""
                ).strip()
                phase_evidence_fresh = go_sync.get("phase_evidence_fresh")
                if phase_evidence_fresh is None:
                    age_s = go_sync.get("last_sync_driving_fit_observation_age_s")
                    if _is_finite_number(age_s):
                        phase_evidence_fresh = float(age_s) <= _PHASE_FRESH_MAX_AGE_S

                handoff_reason_to_gate = {
                    "go_holdover": "go_readiness.go_not_holdover",
                    "go_sync_unusable": "go_readiness.go_sync_state_usable",
                    "strict_gate_failed": "go_readiness.go_sync_state_usable",
                    "slope_not_converged": "go_readiness.go_slope_converged",
                    "go_ready_pending_hysteresis": "go_readiness_hysteresis",
                    "go_refinement_history_insufficient": "go_readiness.go_refinement_history_sufficient",
                    "insufficient_contributing_icaos": "python_base.enough_icaos",
                }
                go_blocking_gate = None
                if go_readiness_blocking_gate.startswith("go_readiness."):
                    go_blocking_gate = go_readiness_blocking_gate
                elif blocking_gate.startswith(("python_base.", "go_readiness.")):
                    go_blocking_gate = blocking_gate
                elif blocking_gate.startswith("phase_readiness."):
                    # Never treat phase blockers as Go operational blockers.
                    pass
                elif blocking_gate:
                    for prefix in ("go_readiness.", "python_base."):
                        candidate = f"{prefix}{blocking_gate}"
                        if candidate.startswith(("go_readiness.", "python_base.")):
                            go_blocking_gate = candidate
                            break
                if not go_blocking_gate:
                    go_blocking_gate = handoff_reason_to_gate.get(handoff_reason)
                if not handoff_reason and go_readiness_reason:
                    handoff_reason = go_readiness_reason
                if not go_blocking_gate:
                    if holdover or diag_unusable_reason == "holdover":
                        go_blocking_gate = "go_readiness.go_not_holdover"
                        if not handoff_reason:
                            handoff_reason = holdover_reason or "go_holdover"
                    elif go_sync_unusable_reason or diag_unusable_reason:
                        go_blocking_gate = "go_readiness.go_sync_state_usable"
                        if not handoff_reason:
                            handoff_reason = go_sync_unusable_reason or diag_unusable_reason
                    elif refinement_status == "insufficient_history":
                        go_blocking_gate = "go_readiness.go_refinement_history_sufficient"
                        if not handoff_reason:
                            handoff_reason = "go_refinement_history_insufficient"
                if not go_blocking_gate:
                    pending_decision = str(go_sync.get("go_operational_hysteresis_decision") or "").strip() == "pending"
                    pending_threshold = int(go_sync.get("go_operational_promotion_threshold") or 0)
                    pending_streak = int(go_sync.get("go_operational_ready_streak") or 0)
                    ready_like = (
                        pending_decision
                        and pending_threshold > 0
                        and pending_streak < pending_threshold
                        and
                        refinement_status == "stable"
                        and bool(go_sync.get("go_diagnostic_go_sync_usable_quality_ok", go_sync.get("go_sync_usable_quality_ok")))
                        and bool(go_sync.get("go_diagnostic_go_sync_usable_holdover_ok", go_sync.get("go_sync_usable_holdover_ok")))
                        and bool(go_sync.get("go_diagnostic_go_sync_usable_period_agrees", go_sync.get("go_sync_usable_period_agrees")))
                        and bool(go_sync.get("go_diagnostic_go_sync_usable_strict_gate_pass", go_sync.get("go_sync_usable_strict_gate_pass")))
                    )
                    if ready_like:
                        go_blocking_gate = "go_readiness_hysteresis"
                        handoff_reason = handoff_reason or "go_ready_pending_hysteresis"
                if not go_blocking_gate:
                    decision_key = str(go_sync.get("go_operational_hysteresis_decision") or "").strip().lower()
                    threshold = int(go_sync.get("go_operational_promotion_threshold") or 0)
                    streak = int(go_sync.get("go_operational_ready_streak") or 0)
                    ready_like_not_started = (
                        decision_key in {"", "none", "null"}
                        and threshold == 0
                        and streak == 0
                        and refinement_status == "stable"
                        and bool(go_sync.get("go_diagnostic_go_sync_usable_quality_ok", go_sync.get("go_sync_usable_quality_ok")))
                        and bool(go_sync.get("go_diagnostic_go_sync_usable_holdover_ok", go_sync.get("go_sync_usable_holdover_ok")))
                        and bool(go_sync.get("go_diagnostic_go_sync_usable_period_agrees", go_sync.get("go_sync_usable_period_agrees")))
                        and bool(go_sync.get("go_diagnostic_go_sync_usable_strict_gate_pass", go_sync.get("go_sync_usable_strict_gate_pass")))
                        and not go_sync_unusable_reason
                        and not diag_unusable_reason
                        and not holdover
                    )
                    if ready_like_not_started:
                        go_blocking_gate = "go_readiness_hysteresis"
                        handoff_reason = handoff_reason or "go_ready_hysteresis_not_started"
                if not go_blocking_gate:
                    quality_ok = go_sync.get("go_diagnostic_go_sync_usable_quality_ok", go_sync.get("go_sync_usable_quality_ok"))
                    period_ok = go_sync.get("go_diagnostic_go_sync_usable_period_agrees", go_sync.get("go_sync_usable_period_agrees"))
                    strict_ok = go_sync.get("go_diagnostic_go_sync_usable_strict_gate_pass", go_sync.get("go_sync_usable_strict_gate_pass"))
                    if quality_ok is False or period_ok is False or strict_ok is False:
                        go_blocking_gate = "go_readiness.go_sync_state_usable"
                        if not handoff_reason:
                            if quality_ok is False:
                                handoff_reason = "quality_below_threshold"
                            elif period_ok is False:
                                handoff_reason = "period_disagreement"
                            else:
                                handoff_reason = "strict_gate_failed"
                if not go_blocking_gate and phase_evidence_fresh is False:
                    go_blocking_gate = "go_readiness.go_evidence_fresh"
                    if not handoff_reason:
                        handoff_reason = "stale_go_evidence"
                if not go_blocking_gate:
                    go_blocking_gate = "go_readiness.unclassified_state"
                    handoff_reason = handoff_reason or "go_state_unclassified"

                sync_state = {
                    "iid": iid,
                    "source": str(go_sync.get("source") or "go_frame_sync"),
                    "usable": False,
                    "period_authority": str(go_sync.get("period_authority") or "unavailable"),
                    "sync_authority": str(go_sync.get("sync_authority") or "unavailable"),
                    "phase_authority": str(go_sync.get("phase_authority") or "unavailable"),
                    "handoff_state": str(go_sync.get("handoff_state") or "GO_REFINING"),
                    "handoff_reason": handoff_reason,
                    "blocking_gate": go_blocking_gate,
                    "holdover": holdover,
                    "holdover_reason": holdover_reason or None,
                    "go_sync_unusable_reason": go_sync_unusable_reason,
                    "go_diagnostic_go_sync_unusable_reason": diag_unusable_reason,
                    "go_diagnostic_refinement_status": go_sync.get("refinement_status_display") or refinement_status,
                    "phase_evidence_fresh": phase_evidence_fresh,
                    "go_operational_enabled": True,
                    "go_operational_active": False,
                    "go_operational_ready_streak": go_sync.get("go_operational_ready_streak"),
                    "go_operational_promotion_threshold": go_sync.get("go_operational_promotion_threshold"),
                    "go_operational_ready_streak_age_s": go_sync.get("go_operational_ready_streak_age_s"),
                    "go_operational_last_ready_ts": go_sync.get("go_operational_last_ready_ts"),
                    "go_operational_last_not_ready_ts": go_sync.get("go_operational_last_not_ready_ts"),
                    "go_operational_streak_reset_reason": go_sync.get("go_operational_streak_reset_reason"),
                    "go_operational_streak_reset_gate": go_sync.get("go_operational_streak_reset_gate"),
                    "go_operational_streak_reset_handoff_reason": go_sync.get("go_operational_streak_reset_handoff_reason"),
                    "go_operational_soft_failure_active": go_sync.get("go_operational_soft_failure_active"),
                    "go_operational_soft_failure_until_ts": go_sync.get("go_operational_soft_failure_until_ts"),
                    "go_operational_soft_failure_remaining_s": go_sync.get("go_operational_soft_failure_remaining_s"),
                    "go_operational_soft_failure_reason": go_sync.get("go_operational_soft_failure_reason"),
                    "go_operational_hysteresis_decision": go_sync.get("go_operational_hysteresis_decision"),
                    "go_operational_hysteresis_reason": go_sync.get("go_operational_hysteresis_reason"),
                    "go_operational_hysteresis_blocking": go_sync.get("go_operational_hysteresis_blocking"),
                    "go_operational_hysteresis_required_consecutive": go_sync.get("go_operational_hysteresis_required_consecutive"),
                    "go_operational_hysteresis_current_consecutive": go_sync.get("go_operational_hysteresis_current_consecutive"),
                    "go_operational_hysteresis_gate_ready": go_sync.get("go_operational_hysteresis_gate_ready"),
                    "go_operational_hysteresis_gate_reason": go_sync.get("go_operational_hysteresis_gate_reason"),
                    "go_operational_blocking_gate": go_blocking_gate,
                    "go_operational_blocking_reason": handoff_reason,
                    "go_readiness_state": go_sync.get("go_readiness_state") or "unavailable",
                    "go_readiness_reason": go_sync.get("go_readiness_reason") or "go_readiness_fields_absent",
                    "go_readiness_blocking_gate": go_sync.get("go_readiness_blocking_gate"),
                    "go_readiness_source_version": go_sync.get("go_readiness_source_version"),
                    "candidate_internal_gate_pass": go_sync.get("candidate_internal_gate_pass"),
                    "candidate_internal_gate_first_failed": go_sync.get("candidate_internal_gate_first_failed"),
                    "candidate_lock_eligible": go_sync.get("candidate_lock_eligible"),
                    "candidate_observing_reason": go_sync.get("candidate_observing_reason"),
                    "candidate_verify_entry_reason": go_sync.get("candidate_verify_entry_reason"),
                    "candidate_observing_age_s": go_sync.get("candidate_observing_age_s"),
                    "candidate_verify_age_s": go_sync.get("candidate_verify_age_s"),
                    "candidate_reset_rebase_invalidated": go_sync.get("candidate_reset_rebase_invalidated"),
                    "candidate_strict_gate_pass": go_sync.get("candidate_strict_gate_pass"),
                    "candidate_refinement_gate_pass": go_sync.get("candidate_refinement_gate_pass"),
                    "candidate_df11_gate_pass": go_sync.get("candidate_df11_gate_pass"),
                    "period_refinement_status": go_sync.get("refinement_status_display") or go_sync.get("period_refinement_status"),
                    "refinement_status_raw": go_sync.get("refinement_status_raw"),
                    "refinement_status_display": go_sync.get("refinement_status_display"),
                    "refinement_fit_status": go_sync.get("refinement_fit_status"),
                    "refinement_lock_eligible": go_sync.get("refinement_lock_eligible"),
                    "refinement_lock_block_reason": go_sync.get("refinement_lock_block_reason"),
                    "refinement_gate_pass": go_sync.get("refinement_gate_pass"),
                    "refinement_gate_first_failed": go_sync.get("refinement_gate_first_failed"),
                    "refinement_reset_rebase_active": go_sync.get("refinement_reset_rebase_active"),
                    "refinement_out_of_bounds_active": go_sync.get("refinement_out_of_bounds_active"),
                    "refinement_slope_gate_pass": go_sync.get("refinement_slope_gate_pass"),
                    "refinement_candidate_stability_pass": go_sync.get("refinement_candidate_stability_pass"),
                    "go_df11_verification_state": go_sync.get("go_df11_verification_state") or "unavailable",
                    "go_df11_verification_reason": go_sync.get("go_df11_verification_reason") or "not_go_owned_yet",
                    "go_df11_verification_confidence": go_sync.get("go_df11_verification_confidence") or "low",
                    "go_df11_verification_sample_count": go_sync.get("go_df11_verification_sample_count"),
                    "go_df11_verification_window_s": go_sync.get("go_df11_verification_window_s"),
                    "go_df11_verification_base_alignment_score": go_sync.get("go_df11_verification_base_alignment_score"),
                    "go_df11_verification_candidate_alignment_score": go_sync.get("go_df11_verification_candidate_alignment_score"),
                    "go_df11_verification_score_delta": go_sync.get("go_df11_verification_score_delta"),
                    "go_df11_alignment_delta": go_sync.get("go_df11_alignment_delta"),
                    "go_df11_base_on_time_count": go_sync.get("go_df11_base_on_time_count"),
                    "go_df11_candidate_on_time_count": go_sync.get("go_df11_candidate_on_time_count"),
                    "go_df11_base_residual_spread_deg": go_sync.get("go_df11_base_residual_spread_deg"),
                    "go_df11_candidate_residual_spread_deg": go_sync.get("go_df11_candidate_residual_spread_deg"),
                    "go_df11_verification_candidate_better_than_base": go_sync.get("go_df11_verification_candidate_better_than_base"),
                    "phase_authority_blocking_gate": phase_blocking_gate or None,
                    "phase_authority_blocking_reason": str(go_sync.get("phase_blocking_reason") or "") or None,
                    "go_diagnostic_go_sync_usable_quality_ok": go_sync.get("go_diagnostic_go_sync_usable_quality_ok", go_sync.get("go_sync_usable_quality_ok")),
                    "go_diagnostic_go_sync_usable_holdover_ok": go_sync.get("go_diagnostic_go_sync_usable_holdover_ok", go_sync.get("go_sync_usable_holdover_ok")),
                    "go_diagnostic_go_sync_usable_period_agrees": go_sync.get("go_diagnostic_go_sync_usable_period_agrees", go_sync.get("go_sync_usable_period_agrees")),
                    "go_diagnostic_go_sync_usable_strict_gate_pass": go_sync.get("go_diagnostic_go_sync_usable_strict_gate_pass", go_sync.get("go_sync_usable_strict_gate_pass")),
                    "go_diagnostic_go_sync_unusable_reason": diag_unusable_reason or None,
                    "go_diagnostic_sync_quality": go_sync.get("go_diagnostic_sync_quality"),
                    "go_diagnostic_status_at_quality_eval": go_sync.get("status_at_quality_eval"),
                    "go_diagnostic_exported_rotation_status": go_sync.get("exported_rotation_status"),
                    "go_diagnostic_has_base_period_at_quality_eval": go_sync.get("has_base_period_at_quality_eval"),
                    "go_diagnostic_quality_formula_path": go_sync.get("quality_formula_path"),
                    "go_diagnostic_quality_status_mismatch": go_sync.get("quality_status_mismatch"),
                    "go_diagnostic_quality_expected_from_exported_status": go_sync.get("quality_expected_from_exported_status"),
                    "go_diagnostic_quality_eval_seq": go_sync.get("quality_eval_seq"),
                    "go_diagnostic_quality_eval_age_s": go_sync.get("quality_eval_age_s"),
                    "go_diagnostic_quality_demoted_df_period_disagree": go_sync.get("quality_demoted_df_period_disagree"),
                    "go_diagnostic_quality_demoted_df_period_disagree_reason": go_sync.get("quality_demoted_df_period_disagree_reason"),
                    "go_diagnostic_quality_original_status": go_sync.get("quality_original_status"),
                    "go_diagnostic_quality_effective_status": go_sync.get("quality_effective_status"),
                    "go_diagnostic_quality_original_value": go_sync.get("quality_original_value"),
                    "go_diagnostic_quality_effective_value": go_sync.get("quality_effective_value"),
                    "go_diagnostic_fit_observation_count": go_sync.get("fit_observation_count"),
                    "go_diagnostic_fit_icao_count": go_sync.get("fit_icao_count"),
                    "go_diagnostic_fit_span_s": go_sync.get("fit_span_s"),
                    "go_diagnostic_last_update_epoch_residual_deg": go_sync.get("last_update_epoch_residual_deg"),
                    "go_diagnostic_last_update_epoch_outcome": go_sync.get("last_update_epoch_outcome"),
                    "go_diagnostic_last_update_epoch_ref_icao": go_sync.get("last_update_epoch_ref_icao"),
                    "go_diagnostic_last_update_epoch_ref_pos_age_s": go_sync.get("last_update_epoch_ref_pos_age_s"),
                    "go_diagnostic_last_update_epoch_n_aircraft": go_sync.get("last_update_epoch_n_aircraft"),
                    "go_diagnostic_sync_epoch_age_s": go_sync.get("sync_epoch_age_s"),
                    "go_diagnostic_consecutive_hard_residual_rejects": go_sync.get("consecutive_hard_residual_rejects"),
                    "go_diagnostic_last_update_epoch_raw_candidate_aircraft_count": go_sync.get("last_update_epoch_raw_candidate_aircraft_count"),
                    "go_diagnostic_last_update_epoch_positioned_aircraft_count": go_sync.get("last_update_epoch_positioned_aircraft_count"),
                    "go_diagnostic_last_update_epoch_dominant_aircraft_count": go_sync.get("last_update_epoch_dominant_aircraft_count"),
                    "go_diagnostic_last_update_epoch_frame_observation_count": go_sync.get("last_update_epoch_frame_observation_count"),
                    "go_diagnostic_last_update_epoch_input_reference_icao": go_sync.get("last_update_epoch_input_reference_icao"),
                    "go_diagnostic_last_update_epoch_input_reference_burst_us": go_sync.get("last_update_epoch_input_reference_burst_us"),
                    "go_diagnostic_last_update_epoch_input_reference_pos_age_s": go_sync.get("last_update_epoch_input_reference_pos_age_s"),
                    "go_diagnostic_last_update_epoch_excluded_missing_position": go_sync.get("last_update_epoch_excluded_missing_position"),
                    "go_diagnostic_last_update_epoch_excluded_stale_position": go_sync.get("last_update_epoch_excluded_stale_position"),
                    "go_diagnostic_last_update_epoch_excluded_not_dominant": go_sync.get("last_update_epoch_excluded_not_dominant"),
                    "go_diagnostic_last_update_epoch_excluded_outside_window": go_sync.get("last_update_epoch_excluded_outside_window"),
                    "last_update_epoch_raw_candidate_aircraft_count": go_sync.get("last_update_epoch_raw_candidate_aircraft_count"),
                    "last_update_epoch_positioned_aircraft_count": go_sync.get("last_update_epoch_positioned_aircraft_count"),
                    "last_update_epoch_dominant_aircraft_count": go_sync.get("last_update_epoch_dominant_aircraft_count"),
                    "last_update_epoch_frame_observation_count": go_sync.get("last_update_epoch_frame_observation_count"),
                    "last_update_epoch_input_reference_icao": go_sync.get("last_update_epoch_input_reference_icao"),
                    "last_update_epoch_input_reference_burst_us": go_sync.get("last_update_epoch_input_reference_burst_us"),
                    "last_update_epoch_input_reference_pos_age_s": go_sync.get("last_update_epoch_input_reference_pos_age_s"),
                    "last_update_epoch_excluded_missing_position": go_sync.get("last_update_epoch_excluded_missing_position"),
                    "last_update_epoch_excluded_stale_position": go_sync.get("last_update_epoch_excluded_stale_position"),
                    "last_update_epoch_excluded_not_dominant": go_sync.get("last_update_epoch_excluded_not_dominant"),
                    "last_update_epoch_excluded_outside_window": go_sync.get("last_update_epoch_excluded_outside_window"),
                    "go_diagnostic_phase_offset_discontinuity_reference_changed": go_sync.get("phase_offset_discontinuity_reference_changed"),
                    "go_diagnostic_hard_bound_limit_s": go_sync.get("hard_bound_limit_s"),
                    "go_diagnostic_hard_bound_limit_ppm": go_sync.get("hard_bound_limit_ppm"),
                    "suspicious_icao_last_reason": go_sync.get("suspicious_icao_last_reason"),
                    "phase_anchor_icao": go_sync.get("phase_anchor_icao"),
                    "phase_anchor_candidates": go_sync.get("phase_anchor_candidates") or [],
                    # Temporary runtime marker: proves this synthesized fallback
                    # branch is executing in the live backend process.
                    "stage10_serializer_fallback_path": "sync_state_none_go_sync",
                    "stage10_serializer_fallback_version": "a1b2c3d4",
                    "stage10_serializer_fallback_applied": True,
                }
                sync_state.update(_build_go_promotion_failure_diagnostic_aliases(sync_state, go_sync=go_sync))
                sync_state.update(_derive_stage10_readiness_fields(sync_state))
                _annotate_sync_ownership_and_comparison(sync_state)
        if sync_state:
            sync_state.update(slope_target_movement)
            sync_state.update(shadow_freeze_monitor)
            base_rows = None
            refined_rows = None
            if sync is not None:
                base_period_s = sync_state.get("base_period_s")
                if _is_finite_number(base_period_s) and float(base_period_s) > 0.0:
                    base_sync = _clone_sync_for_projection(
                        sync,
                        period_s=float(base_period_s),
                        period_base_s=float(base_period_s),
                        source=getattr(sync, "source", None),
                        usable=True,
                    )
                    base_rows = self._build_df11_residual_observations(
                        sync=base_sync,
                        iid_events=iid_events_for_df11,
                        latest_arrival_us=latest_arrival_us_for_iid,
                    )

                go_effective_period_s = go_sync.get("effective_period_s") or go_sync.get("period_s")
                go_base_period_s = go_sync.get("base_period_s") or go_effective_period_s
                if (
                    _is_finite_number(go_effective_period_s)
                    and _is_finite_number(go_base_period_s)
                    and _is_finite_number(go_sync.get("phase_epoch_us"))
                    and _is_finite_number(go_sync.get("phase_offset_deg"))
                ):
                    refined_sync = _clone_sync_for_projection(
                        sync,
                        period_s=float(go_effective_period_s),
                        period_base_s=float(go_base_period_s),
                        phase_epoch_us=float(go_sync["phase_epoch_us"]),
                        phase_offset_deg=float(go_sync["phase_offset_deg"]),
                        source="go_frame_sync",
                        usable=True,
                    )
                    refined_rows = self._build_df11_residual_observations(
                        sync=refined_sync,
                        iid_events=iid_events_for_df11,
                        latest_arrival_us=latest_arrival_us_for_iid,
                    )
            sync_state.update(_build_df11_shadow_verification_payload_helper(
                base_rows=base_rows,
                refined_rows=refined_rows,
                window_s=window_s,
                on_time_threshold_deg=_DF11_RESIDUAL_ON_TIME_THRESHOLD_DEG,
            ))
            _annotate_sync_ownership_and_comparison(sync_state)

        snapshot_core = {
            "type": "radar_sync",
            "iid": iid,
            "sequence": sequence,
            "server_ts": time.time(),
            "window_s": window_s,
            "sync_state": sync_state,
            "period_update_history": update_history,
            "slope_history": slope_history,
            "period_history": period_history,
            **slope_target_movement,
            **shadow_freeze_monitor,
            "sync_horizons": sync_horizons,
            "period_authority_transitions": authority_transitions,
        }
        t_wait_start = time.perf_counter()
        self._lock.acquire()
        wait_s = time.perf_counter() - t_wait_start
        t_hold_start = time.perf_counter()
        try:
            self._live_sync_snapshot_cache[iid] = (sig, snapshot_core)
        finally:
            hold_s = time.perf_counter() - t_hold_start
            self._lock.release()
            self._record_lock_timing("get_live_sync_snapshot_cache_store", wait_s, hold_s)
        return self._materialise_live_sync_snapshot(
            snapshot_core,
            burst_recorded_len=burst_recorded_len,
            df11_recorded_len=df11_recorded_len,
            burst_residual_seq=burst_residual_seq,
            df11_residual_seq=df11_residual_seq,
        )

    @staticmethod
    def _materialise_live_sync_snapshot(
        snapshot_core: dict,
        *,
        burst_recorded_len: int,
        df11_recorded_len: int,
        burst_residual_seq: int,
        df11_residual_seq: int,
    ) -> dict:
        """Attach mutable chart transport metadata to a cached state core."""
        return {
            **snapshot_core,
            "chart_streams": {
                "burst_residual_seq": burst_residual_seq,
                "df11_residual_seq": df11_residual_seq,
            },
            "buffer_sizes": {
                "burst_recorded": burst_recorded_len,
                "df11_recorded": df11_recorded_len,
            },
            "transport": {"source": "compact_sync_snapshot", "cached": False},
        }

    def _live_sync_snapshot_sig_tuple(
        self,
        iid: int,
        window_s: float,
        debug_limit: int,
        sync,
        model,
    ) -> tuple:
        operational_contract = self._go_operational_contract_by_iid.get(iid)
        operational_contract_sig = (
            tuple(
                sorted(
                    (key, value)
                    for key, value in operational_contract.items()
                    if key not in {"revision", "updated_at"}
                )
            )
            if isinstance(operational_contract, dict)
            else None
        )
        return (
            float(window_s),
            int(debug_limit),
            getattr(sync, "last_sync_update_ts", None) if sync is not None else None,
            getattr(sync, "period_s", None) if sync is not None else None,
            getattr(sync, "period_correction_ppm", None) if sync is not None else None,
            getattr(model, "last_updated", None) if model is not None else None,
            getattr(model, "period_s", None) if model is not None else None,
            getattr(model, "status", None) if model is not None else None,
            getattr(sync, "holdover", False) if sync is not None else None,
            getattr(sync, "handoff_state", None) if sync is not None else None,
            getattr(sync, "phase_anchor_icao", None) if sync is not None else None,
            getattr(sync, "phase_anchor_status", None) if sync is not None else None,
            getattr(sync, "population_validation_state", None) if sync is not None else None,
            getattr(sync, "fit_total_observations", 0) if sync is not None else 0,
            getattr(sync, "period_refinement_status", None) if sync is not None else None,
            self._shadow_freeze_monitor_revision_by_iid.get(iid, 0),
            operational_contract_sig,
            self._go_operational_contract_error_by_iid.get(iid),
        )

    def get_live_sync_snapshot_last_cache_hit(self, iid: int) -> bool:
        with self._lock:
            return bool(self._live_sync_snapshot_last_cache_hit.get(iid, False))

    def get_chart_history(
        self,
        iid: int,
        *,
        window_s: float = 90.0,
        max_burst_points: int = 2000,
        max_df11_points: int = 1000,
        mode: str = "recorded",
        basis: str = "runtime_effective",
        since_burst_seq: int = 0,
        since_df11_seq: int = 0,
        incremental: bool = False,
    ) -> dict:
        """Return bounded, cached chart history for one IID.

        The heavy burst-timeline computation is decoupled from the compact
        sync snapshot.  A TTL cache prevents repeated frontend refreshes from
        rebuilding the same dataset.  When stored history exceeds the per‑class
        budget, points are deterministically decimated before serialisation.
        """
        import config as _cfg

        cache_ttl_s = getattr(_cfg, "CHART_HISTORY_CACHE_TTL_S", 2.0) or 2.0
        now = time.monotonic()
        cursor_reset_reason = None
        with self._lock:
            bootstrap_burst_seq = int(self._chart_burst_residual_seq.get(iid, 0) or 0)
            bootstrap_df11_seq = int(self._chart_df11_residual_seq.get(iid, 0) or 0)

        if incremental and mode == "recorded":
            def _cursor_gap_reason(requested: int, latest: int, first_retained: int, stream: str) -> str | None:
                if requested > latest:
                    return f"{stream}_cursor_ahead"
                if requested == latest:
                    return None
                if requested < first_retained - 1:
                    return f"{stream}_cursor_gap"
                return None

            with self._lock:
                burst_event_buf = self._live_burst_residual_events.get(iid)
                df11_event_buf = self._live_df11_recorded_residual_events.get(iid)
                latest_arrival_us = self._iid_latest_arrival_us.get(iid)
                latest_burst_seq = int(self._chart_burst_residual_seq.get(iid, 0) or 0)
                latest_df11_seq = int(self._chart_df11_residual_seq.get(iid, 0) or 0)
                first_burst_seq = (
                    int(burst_event_buf[0].get("event_seq", 0) or 0)
                    if burst_event_buf else latest_burst_seq + 1
                )
                first_df11_seq = (
                    int(df11_event_buf[0].get("event_seq", 0) or 0)
                    if df11_event_buf else latest_df11_seq + 1
                )
                cursor_reset_reason = (
                    _cursor_gap_reason(since_burst_seq, latest_burst_seq, first_burst_seq, "burst")
                    or _cursor_gap_reason(since_df11_seq, latest_df11_seq, first_df11_seq, "df11")
                )
                if cursor_reset_reason is None:
                    burst_delta = []
                    for event in reversed(burst_event_buf or ()):
                        if int(event.get("event_seq", 0) or 0) <= since_burst_seq:
                            break
                        burst_delta.append(event)
                    burst_delta.reverse()
                    df11_delta = []
                    for event in reversed(df11_event_buf or ()):
                        if int(event.get("event_seq", 0) or 0) <= since_df11_seq:
                            break
                        df11_delta.append(event)
                    df11_delta.reverse()

            if cursor_reset_reason is None:
                stream_revision = (latest_burst_seq, latest_df11_seq)
                cache_key = (
                    iid,
                    window_s,
                    max_burst_points,
                    max_df11_points,
                    mode,
                    basis,
                    True,
                    int(since_burst_seq),
                    int(since_df11_seq),
                    stream_revision,
                )
                cached = self._chart_history_cache.get(cache_key)
                if cached is not None:
                    cache_ts, cache_payload = cached
                    if now - cache_ts < cache_ttl_s:
                        self._chart_history_last_cache_hit[iid] = True
                        return cache_payload
                self._chart_history_last_cache_hit[iid] = False

                cutoff_us = (
                    float(latest_arrival_us) - float(window_s) * 1_000_000.0
                    if _is_finite_number(latest_arrival_us)
                    else None
                )
                burst_delta = [
                    event
                    for event in burst_delta
                    if (
                        cutoff_us is None
                        or float(event.get("beam_center_us") or 0.0) >= cutoff_us
                    )
                ]
                df11_delta = [
                    event
                    for event in df11_delta
                    if (
                        cutoff_us is None
                        or float(event.get("arrival_beast_us") or 0.0) >= cutoff_us
                    )
                ]
                burst_delta = self._decimate_observations(
                    burst_delta,
                    max_burst_points,
                    class_key="classification",
                    time_key="beam_center_us",
                )
                df11_delta = self._decimate_observations(
                    df11_delta,
                    max_df11_points,
                    class_key="timing_class",
                    time_key="arrival_beast_us",
                )
                payload = {
                    "type": "radar_chart_history",
                    "iid": iid,
                    "sequence": max(latest_burst_seq, latest_df11_seq),
                    "server_ts": time.time(),
                    "window_s": window_s,
                    "recorded_observations": burst_delta,
                    "recorded_df11_residual_observations": df11_delta,
                    "chart_cursors": {
                        "burst_seq": latest_burst_seq,
                        "df11_seq": latest_df11_seq,
                        "delta": True,
                        "reset_required": False,
                        "reset_reason": None,
                    },
                    "transport": {"source": "chart_history_delta", "cached": False},
                }
                self._chart_history_cache[cache_key] = (now, payload)
                return payload

        cache_key = (
            iid,
            window_s,
            max_burst_points,
            max_df11_points,
            mode,
            basis,
            bool(incremental),
            int(since_burst_seq),
            int(since_df11_seq),
            (
                bootstrap_burst_seq,
                bootstrap_df11_seq,
            ) if incremental else None,
        )
        cached = self._chart_history_cache.get(cache_key)
        if cached is not None:
            cache_ts, cache_payload = cached
            if now - cache_ts < cache_ttl_s:
                self._chart_history_last_cache_hit[iid] = True
                return cache_payload
        self._chart_history_last_cache_hit[iid] = False

        burst_timeline = self.get_burst_sync_timeline(iid, window_s=window_s)

        recorded_burst = burst_timeline.get("recorded_observations") or []
        recorded_df11 = burst_timeline.get("recorded_df11_residual_observations") or []
        returned_burst_seq = max(
            [bootstrap_burst_seq, *[int(event.get("event_seq", 0) or 0) for event in recorded_burst]]
        )
        returned_df11_seq = max(
            [bootstrap_df11_seq, *[int(event.get("event_seq", 0) or 0) for event in recorded_df11]]
        )

        recomputed_burst: list[dict] = []
        recomputed_df11: list[dict] = []
        recomputed_by_basis: dict = {}
        recomputed_df11_by_basis: dict = {}

        if mode in ("recomputed", "all"):
            recomputed_burst = burst_timeline.get("recomputed_observations") or []
            recomputed_df11 = burst_timeline.get("recomputed_df11_residual_observations") or []
            recomputed_by_basis = burst_timeline.get("recomputed_observations_by_basis") or {}
            recomputed_df11_by_basis = burst_timeline.get("recomputed_df11_residual_observations_by_basis") or {}

        recorded_burst = self._decimate_observations(
            recorded_burst, max_burst_points,
            class_key="classification",
            time_key="beam_center_us",
        )
        recorded_df11 = self._decimate_observations(
            recorded_df11, max_df11_points,
            class_key="timing_class",
            time_key="arrival_beast_us",
        )
        recomputed_burst = self._decimate_observations(
            recomputed_burst, max_burst_points,
            class_key="classification",
            time_key="beam_center_us",
        )
        recomputed_df11 = self._decimate_observations(
            recomputed_df11, max_df11_points,
            class_key="timing_class",
            time_key="arrival_beast_us",
        )

        for _basis_key, _entries in recomputed_by_basis.items():
            recomputed_by_basis[_basis_key] = self._decimate_observations(
                _entries, max_burst_points,
                class_key="classification",
                time_key="beam_center_us",
            )
        for _basis_key, _entries in recomputed_df11_by_basis.items():
            recomputed_df11_by_basis[_basis_key] = self._decimate_observations(
                _entries, max_df11_points,
                class_key="timing_class",
                time_key="arrival_beast_us",
            )

        payload = {
            "type": "radar_chart_history",
            "iid": iid,
            "sequence": burst_timeline.get("sequence"),
            "server_ts": time.time(),
            "window_s": window_s,
            "sync_state": burst_timeline.get("sync_state"),
            "chart_overlay_consistent": burst_timeline.get("chart_overlay_consistent", False),
            "residual_chart_default_mode": burst_timeline.get("residual_chart_default_mode", "recorded"),
            "projection_basis_options": burst_timeline.get("projection_basis_options", []),
            "recorded_observations": recorded_burst,
            "recorded_df11_residual_observations": recorded_df11,
            "recomputed_observations": recomputed_burst,
            "recomputed_df11_residual_observations": recomputed_df11,
            "recomputed_observations_by_basis": recomputed_by_basis,
            "recomputed_df11_residual_observations_by_basis": recomputed_df11_by_basis,
            "population_residual_monitor": burst_timeline.get("population_residual_monitor"),
            "recorded_event_diagnostics": burst_timeline.get("recorded_event_diagnostics"),
            "motion_comp_summary": burst_timeline.get("motion_comp_summary"),
            "alignment_status": burst_timeline.get("alignment_status"),
            "sync_mode_diagnostics": burst_timeline.get("sync_mode_diagnostics"),
            "display_retention_diagnostic": burst_timeline.get("display_retention_diagnostic"),
            "retention_diagnostics": burst_timeline.get("retention_diagnostics"),
            "burst_sync_diagnostic": burst_timeline.get("burst_sync_diagnostic"),
            "sync_horizons": burst_timeline.get("sync_horizons"),
            "phase_anchor_candidates": burst_timeline.get("phase_anchor_candidates", []),
            "recorded_event_time_notice": burst_timeline.get("recorded_event_time_notice"),
            "chart_cursors": {
                "burst_seq": returned_burst_seq,
                "df11_seq": returned_df11_seq,
                "delta": False,
                "reset_required": cursor_reset_reason is not None,
                "reset_reason": cursor_reset_reason,
            },
            "transport": {"source": "chart_history", "cached": False},
        }

        self._chart_history_cache[cache_key] = (now, payload)
        return payload

    def get_chart_history_last_cache_hit(self, iid: int) -> bool:
        with self._lock:
            return bool(self._chart_history_last_cache_hit.get(iid, False))

    def get_sync_debug_payload(self, iid: int, window_s: float = 60.0, limit: int = 80) -> dict:
        """Return per-observation sync consistency diagnostics for one IID.

        Operational sync math in this payload is Beast-relative.  The
        authoritative prediction uses the burst-centre Beast timestamp and lets
        predict_sync_observation() derive `effective_beast_us` after propagation
        correction when enabled.  Wall-clock conversion is computed only as an
        explicit diagnostic comparison and is never fed back into sync state.
        """
        with self._lock:
            sync = self._live_sync_states.get(iid)
            timeline_obs_buf = self._live_burst_timeline_obs.get(iid)
            aligned_obs_buf = self._live_aligned_burst_obs.get(iid)
            has_go_evidence = any(int(entry.get("iid", -1)) == iid for entry in self._go_evidence_events)
            timeline_obs_snapshot = [] if has_go_evidence else (list(timeline_obs_buf) if timeline_obs_buf else [])
            aligned_obs_snapshot = list(aligned_obs_buf) if aligned_obs_buf else []
            obs_buf = timeline_obs_buf
            if obs_buf is None:
                obs_buf = aligned_obs_buf
            obs_snapshot = [] if has_go_evidence else (list(obs_buf) if obs_buf else [])
            icao_quality = dict(self._live_icao_sync_quality.get(iid) or {})
            latest_arrival_beast_us = self._iid_latest_arrival_us.get(iid)

        if has_go_evidence:
            timeline_obs_snapshot = self._go_burst_sync_timeline_snapshot(iid, window_s=window_s)
            obs_snapshot = timeline_obs_snapshot or aligned_obs_snapshot

        retention_diagnostics = self._build_live_sync_retention_diagnostics(
            iid,
            aligned_snapshot=aligned_obs_snapshot,
            timeline_snapshot=timeline_obs_snapshot,
        )

        if sync is None:
            burst_timeline = self.get_burst_sync_timeline(iid, window_s=window_s)
            return {
                "iid": iid,
                "available": False,
                "reason": "sync_state_unavailable",
                "observations": [],
                "summary": {
                    "iid": iid,
                    "wall_clock_used_operationally": False,
                    "retention_diagnostics": retention_diagnostics,
                    "alignment_status": burst_timeline.get("alignment_status"),
                },
                "retention_diagnostics": retention_diagnostics,
                "alignment_status": burst_timeline.get("alignment_status"),
            }

        if not _sync_source_has_rich_python_diagnostics(sync):
            burst_timeline = self.get_burst_sync_timeline(iid, window_s=window_s)
            payload = self._build_compact_sync_debug_payload(
                iid=iid,
                sync=sync,
                burst_timeline=burst_timeline,
                limit=limit,
            )
            return payload

        now_ts = time.time()
        cutoff_ts = now_ts - window_s
        recent_obs = [obs for obs in obs_snapshot if obs.ts >= cutoff_ts]
        recent_obs.sort(key=lambda obs: obs.burst_centroid_us)
        if limit > 0:
            recent_obs = recent_obs[-limit:]
        candidate_by_icao = {
            row.get("icao"): row
            for row in getattr(sync, "phase_anchor_candidates", []) or []
            if row.get("icao")
        }

        def _predict_from_beast_input(input_beast_us: float | None) -> SyncPrediction | None:
            if input_beast_us is None:
                return None
            return predict_sync_observation(
                sync,
                input_beast_us,
                range_nm=None,
                apply_propagation=False,
            )

        def _mean_abs(values: list[float | None]) -> float | None:
            clean = [abs(v) for v in values if v is not None]
            return (sum(clean) / len(clean)) if clean else None

        def _max_abs(values: list[float | None]) -> float | None:
            clean = [abs(v) for v in values if v is not None]
            return max(clean) if clean else None

        def _median_abs(values: list[float | None]) -> float | None:
            clean = sorted(abs(v) for v in values if v is not None)
            if not clean:
                return None
            mid = len(clean) // 2
            if len(clean) % 2:
                return clean[mid]
            return (clean[mid - 1] + clean[mid]) / 2.0

        observations: list[dict] = []
        localiser_deltas: list[float | None] = []
        position_deltas: list[float | None] = []
        burstsync_deltas: list[float | None] = []
        raw_effective_deltas: list[float | None] = []
        wall_effective_deltas: list[float | None] = []
        roundtrip_errors: list[float | None] = []
        residuals_without_motion: list[float | None] = []
        residuals_with_motion: list[float | None] = []
        fit_residuals_without_motion: list[float | None] = []
        fit_residuals_with_motion: list[float | None] = []
        high_rate_residuals_without_motion: list[float | None] = []
        high_rate_residuals_with_motion: list[float | None] = []
        motion_improvements: list[float | None] = []

        localiser_predictor = None
        try:
            from .aircraft_localiser import predict_localiser_live_path_bearing
            localiser_predictor = predict_localiser_live_path_bearing
        except Exception:
            localiser_predictor = None

        for obs in recent_obs:
            raw_arrival_beast_us = float(getattr(obs, "raw_arrival_us", obs.burst_centroid_us) or obs.burst_centroid_us)
            burst_center_beast_us = float(obs.burst_centroid_us)
            range_nm = getattr(obs, "range_nm", None)
            authoritative = predict_sync_observation(
                sync,
                burst_center_beast_us,
                range_nm=range_nm,
                bearing_rate_deg_s=getattr(obs, "bearing_rate_deg_s", None),
                motion_comp_dt_us=getattr(obs, "motion_comp_dt_us", None),
                motion_comp_block_reason=getattr(obs, "motion_comp_block_reason", None),
            )
            without_motion_prediction = predict_sync_observation(
                sync,
                burst_center_beast_us,
                range_nm=range_nm,
                apply_motion=False,
            )
            effective_beast_us = authoritative.effective_arrival_us

            pred_using_raw = _predict_from_beast_input(raw_arrival_beast_us)
            pred_using_burst_center = _predict_from_beast_input(burst_center_beast_us)
            pred_using_effective = _predict_from_beast_input(effective_beast_us)

            wall_clock_beast_us = None
            if latest_arrival_beast_us is not None:
                wall_clock_beast_us = latest_arrival_beast_us - max(0.0, now_ts - obs.ts) * 1_000_000.0
            pred_using_wall = _predict_from_beast_input(wall_clock_beast_us)
            wall_roundtrip_error_us = (
                wall_clock_beast_us - burst_center_beast_us
                if wall_clock_beast_us is not None else None
            )

            if localiser_predictor is not None:
                pred_localiser_live_deg = localiser_predictor(
                    sync,
                    burst_center_beast_us,
                    range_nm=range_nm,
                    bearing_rate_deg_s=getattr(obs, "bearing_rate_deg_s", None),
                    motion_comp_dt_us=getattr(obs, "motion_comp_dt_us", None),
                    motion_comp_block_reason=getattr(obs, "motion_comp_block_reason", None),
                )
            else:
                pred_localiser_live_deg = authoritative.predicted_bearing_deg

            # Backend-side mirrors of the frontend position-verification and
            # burst-sync paths.  Keeping these here makes path comparison depend
            # on one backend implementation, not a frontend reimplementation.
            pred_position_verification_deg = predict_sync_observation(
                sync,
                burst_center_beast_us,
                range_nm=range_nm,
                bearing_rate_deg_s=getattr(obs, "bearing_rate_deg_s", None),
                motion_comp_dt_us=getattr(obs, "motion_comp_dt_us", None),
                motion_comp_block_reason=getattr(obs, "motion_comp_block_reason", None),
            ).predicted_bearing_deg
            pred_burst_sync_deg = authoritative.predicted_bearing_deg

            pred_authoritative_deg = authoritative.predicted_bearing_deg
            resid_authoritative_deg = _circular_delta_deg(obs.bearing_deg, pred_authoritative_deg)
            candidate_timestamps = {
                "first_reply": getattr(obs, "burst_ts_first_reply_beast_us", None),
                "strongest_reply": getattr(obs, "burst_ts_strongest_reply_beast_us", None),
                "simple_centroid": getattr(obs, "burst_ts_simple_centroid_beast_us", None),
                "weighted_centroid": getattr(obs, "burst_ts_weighted_centroid_beast_us", None),
                "mid_strong_window": getattr(obs, "burst_ts_mid_strong_window_beast_us", None),
                "last_reply": getattr(obs, "burst_ts_last_reply_beast_us", None),
            }
            candidate_residuals: dict[str, float | None] = {}
            candidate_predictions: dict[str, float | None] = {}
            candidate_phases: dict[str, float | None] = {}
            for method_name, ts_beast_us in candidate_timestamps.items():
                if ts_beast_us is None:
                    candidate_residuals[method_name] = None
                    candidate_predictions[method_name] = None
                    candidate_phases[method_name] = None
                    continue
                candidate_prediction = predict_sync_observation(
                    sync,
                    float(ts_beast_us),
                    range_nm=range_nm,
                    bearing_rate_deg_s=getattr(obs, "bearing_rate_deg_s", None),
                    motion_comp_dt_us=getattr(obs, "motion_comp_dt_us", None),
                    motion_comp_block_reason=getattr(obs, "motion_comp_block_reason", None),
                )
                candidate_predictions[method_name] = candidate_prediction.predicted_bearing_deg
                candidate_phases[method_name] = candidate_prediction.phase_in_rot_deg
                candidate_residuals[method_name] = _circular_delta_deg(
                    obs.bearing_deg,
                    candidate_prediction.predicted_bearing_deg,
                )
            resid_without_motion_deg = _circular_delta_deg(
                obs.bearing_deg, without_motion_prediction.predicted_bearing_deg,
            )
            resid_localiser_deg = _circular_delta_deg(obs.bearing_deg, pred_localiser_live_deg)
            resid_position_deg = _circular_delta_deg(obs.bearing_deg, pred_position_verification_deg)
            resid_burstsync_deg = _circular_delta_deg(obs.bearing_deg, pred_burst_sync_deg)

            delta_localiser = _circular_delta_deg(pred_localiser_live_deg, pred_authoritative_deg)
            delta_position = _circular_delta_deg(pred_position_verification_deg, pred_authoritative_deg)
            delta_burstsync = _circular_delta_deg(pred_burst_sync_deg, pred_authoritative_deg)
            delta_raw_effective = _circular_delta_deg(
                pred_using_raw.predicted_bearing_deg if pred_using_raw else None,
                pred_using_effective.predicted_bearing_deg if pred_using_effective else None,
            )
            delta_wall_effective = _circular_delta_deg(
                pred_using_wall.predicted_bearing_deg if pred_using_wall else None,
                pred_using_effective.predicted_bearing_deg if pred_using_effective else None,
            )

            abs_r = abs(resid_authoritative_deg or 0.0)
            classification = self._classify_sync_residual(abs_r)
            weight = self._score_sync_burst_observation(obs)
            q_entry = icao_quality.get(obs.icao)
            fit_reject_reason = None
            if not getattr(obs, "sync_update_eligible", True):
                fit_reject_reason = "not_sync_update_eligible"
            elif abs_r >= 150.0:
                fit_reject_reason = "near_wrap_residual"
            elif abs_r > 35.0:
                fit_reject_reason = "residual_gate"
            elif obs.pos_age_s > 8.0:
                fit_reject_reason = "stale_position"
            elif _icao_quality_reject_reason(q_entry) is not None:
                fit_reject_reason = _icao_quality_reject_reason(q_entry)
            elif classification == "rejected" or weight <= 0:
                fit_reject_reason = "zero_weight"

            period_us = sync.period_s * 1_000_000.0
            phase_from_period_only_deg = (
                ((effective_beast_us / period_us) * 360.0) % 360.0
                if period_us > 0 else None
            )
            phase_after_epoch_deg = authoritative.phase_in_rot_deg
            implied_phase_offset = (
                obs.bearing_deg
                - authoritative.phase_in_rot_deg
            ) % 360.0
            anchor_relative_error = _circular_delta_deg(
                implied_phase_offset,
                getattr(sync, "phase_offset_deg", None),
            )
            candidate = candidate_by_icao.get(obs.icao) or {}
            candidate_reasons = candidate.get("reject_reasons") or []

            observations.append({
                "iid": iid,
                "icao": obs.icao,
                "raw_arrival_beast_us": raw_arrival_beast_us,
                "burst_center_beast_us": burst_center_beast_us,
                "effective_beast_us": effective_beast_us,
                "prop_corrected_beast_us": authoritative.prop_corrected_beast_us,
                "motion_corrected_beast_us": authoritative.motion_corrected_beast_us,
                "prop_delay_us": authoritative.propagation_correction_us,
                "bearing_rate_deg_s": authoritative.bearing_rate_deg_s,
                "motion_comp_dt_us": authoritative.motion_comp_dt_us,
                "motion_comp_enabled": authoritative.motion_comp_enabled,
                "motion_comp_applied": authoritative.motion_comp_applied,
                "motion_comp_block_reason": authoritative.motion_comp_block_reason,
                "wall_ts": obs.ts,
                "range_nm": range_nm,
                "true_bearing_deg": obs.bearing_deg,
                "pred_authoritative_deg": pred_authoritative_deg,
                "pred_without_motion_deg": without_motion_prediction.predicted_bearing_deg,
                "pred_with_motion_deg": pred_authoritative_deg,
                "phase_authoritative_deg": authoritative.phase_in_rot_deg,
                "pred_localiser_live_deg": pred_localiser_live_deg,
                "pred_position_verification_deg": pred_position_verification_deg,
                "pred_burst_sync_deg": pred_burst_sync_deg,
                "pred_using_raw_beast_deg": pred_using_raw.predicted_bearing_deg if pred_using_raw else None,
                "pred_using_burst_center_deg": pred_using_burst_center.predicted_bearing_deg if pred_using_burst_center else None,
                "pred_using_effective_beast_deg": pred_using_effective.predicted_bearing_deg if pred_using_effective else None,
                "pred_using_wall_clock_deg": pred_using_wall.predicted_bearing_deg if pred_using_wall else None,
                "resid_authoritative_deg": resid_authoritative_deg,
                "resid_without_motion_deg": resid_without_motion_deg,
                "resid_with_motion_deg": resid_authoritative_deg,
                "resid_first_reply_deg": candidate_residuals.get("first_reply"),
                "resid_strongest_reply_deg": candidate_residuals.get("strongest_reply"),
                "resid_simple_centroid_deg": candidate_residuals.get("simple_centroid"),
                "resid_weighted_centroid_deg": candidate_residuals.get("weighted_centroid"),
                "resid_mid_strong_window_deg": candidate_residuals.get("mid_strong_window"),
                "resid_last_reply_deg": candidate_residuals.get("last_reply"),
                "resid_improvement_first_reply_deg": (
                    abs(resid_authoritative_deg) - abs(candidate_residuals["first_reply"])
                    if resid_authoritative_deg is not None and candidate_residuals.get("first_reply") is not None else None
                ),
                "resid_improvement_strongest_reply_deg": (
                    abs(resid_authoritative_deg) - abs(candidate_residuals["strongest_reply"])
                    if resid_authoritative_deg is not None and candidate_residuals.get("strongest_reply") is not None else None
                ),
                "resid_improvement_simple_centroid_deg": (
                    abs(resid_authoritative_deg) - abs(candidate_residuals["simple_centroid"])
                    if resid_authoritative_deg is not None and candidate_residuals.get("simple_centroid") is not None else None
                ),
                "resid_improvement_weighted_centroid_deg": (
                    abs(resid_authoritative_deg) - abs(candidate_residuals["weighted_centroid"])
                    if resid_authoritative_deg is not None and candidate_residuals.get("weighted_centroid") is not None else None
                ),
                "resid_improvement_mid_strong_window_deg": (
                    abs(resid_authoritative_deg) - abs(candidate_residuals["mid_strong_window"])
                    if resid_authoritative_deg is not None and candidate_residuals.get("mid_strong_window") is not None else None
                ),
                "resid_improvement_last_reply_deg": (
                    abs(resid_authoritative_deg) - abs(candidate_residuals["last_reply"])
                    if resid_authoritative_deg is not None and candidate_residuals.get("last_reply") is not None else None
                ),
                "pred_first_reply_deg": candidate_predictions.get("first_reply"),
                "pred_strongest_reply_deg": candidate_predictions.get("strongest_reply"),
                "pred_simple_centroid_deg": candidate_predictions.get("simple_centroid"),
                "pred_weighted_centroid_deg": candidate_predictions.get("weighted_centroid"),
                "pred_mid_strong_window_deg": candidate_predictions.get("mid_strong_window"),
                "pred_last_reply_deg": candidate_predictions.get("last_reply"),
                "phase_first_reply_deg": candidate_phases.get("first_reply"),
                "phase_strongest_reply_deg": candidate_phases.get("strongest_reply"),
                "phase_simple_centroid_deg": candidate_phases.get("simple_centroid"),
                "phase_weighted_centroid_deg": candidate_phases.get("weighted_centroid"),
                "phase_mid_strong_window_deg": candidate_phases.get("mid_strong_window"),
                "phase_last_reply_deg": candidate_phases.get("last_reply"),
                "motion_comp_improvement_deg": (
                    abs(resid_without_motion_deg) - abs(resid_authoritative_deg)
                    if resid_without_motion_deg is not None and resid_authoritative_deg is not None else None
                ),
                "resid_localiser_deg": resid_localiser_deg,
                "resid_position_verification_deg": resid_position_deg,
                "resid_burst_sync_deg": resid_burstsync_deg,
                "delta_localiser_vs_authoritative_deg": delta_localiser,
                "delta_position_vs_authoritative_deg": delta_position,
                "delta_burstsync_vs_authoritative_deg": delta_burstsync,
                "delta_raw_vs_effective_deg": delta_raw_effective,
                "delta_wall_vs_effective_deg": delta_wall_effective,
                "fit_eligible": fit_reject_reason is None,
                "fit_reject_reason": fit_reject_reason,
                "sync_update_eligible": bool(getattr(obs, "sync_update_eligible", True)),
                "phase_from_period_only_deg": phase_from_period_only_deg,
                "phase_after_epoch_deg": phase_after_epoch_deg,
                "implied_phase_offset_deg": implied_phase_offset,
                "anchor_relative_phase_error_deg": anchor_relative_error,
                "phase_anchor_contributor": obs.icao == getattr(sync, "phase_anchor_icao", None),
                "phase_anchor_reject_reason": ",".join(candidate_reasons) if candidate_reasons else None,
                "wall_to_beast_roundtrip_error_us": wall_roundtrip_error_us,
                "classification": classification,
                "weight": weight,
                "n_replies": obs.n_replies,
                "burst_reply_count": obs.n_replies,
                "pos_age_s": obs.pos_age_s,
                "position_age_ms": obs.pos_age_s * 1000.0 if obs.pos_age_s is not None else None,
                "position_interpolated": bool(getattr(obs, "position_interpolated", False)),
                "position_extrapolated": bool(getattr(obs, "position_extrapolated", False)),
                "position_source_age_ms": (
                    getattr(obs, "position_source_age_s") * 1000.0
                    if getattr(obs, "position_source_age_s", None) is not None else None
                ),
                "position_projection_horizon_ms": (
                    getattr(obs, "position_projection_horizon_s") * 1000.0
                    if getattr(obs, "position_projection_horizon_s", None) is not None else None
                ),
                "truth_position_ts_beast_us": getattr(obs, "truth_position_ts_beast_us", None),
                "signal_dbfs": obs.signal_dbfs,
                "signal_strength": obs.signal_dbfs,
                "peak_amplitude": getattr(obs, "peak_amplitude", None),
                "burst_width_us": getattr(obs, "burst_span_us", None),
                "burst_duration_us": getattr(obs, "burst_span_us", None),
                "burst_span_us": getattr(obs, "burst_span_us", None),
                "burst_center_method": getattr(obs, "burst_center_method", "centroid"),
                "burst_center_simple_us": getattr(obs, "burst_center_simple_us", None),
                "burst_center_weighted_us": getattr(obs, "burst_center_weighted_us", None),
                "burst_center_delta_us": getattr(obs, "burst_center_delta_us", None),
                "burst_ts_first_reply_beast_us": candidate_timestamps.get("first_reply"),
                "burst_ts_strongest_reply_beast_us": candidate_timestamps.get("strongest_reply"),
                "burst_ts_simple_centroid_beast_us": candidate_timestamps.get("simple_centroid"),
                "burst_ts_weighted_centroid_beast_us": candidate_timestamps.get("weighted_centroid"),
                "burst_ts_mid_strong_window_beast_us": candidate_timestamps.get("mid_strong_window"),
                "burst_ts_last_reply_beast_us": candidate_timestamps.get("last_reply"),
            })

            localiser_deltas.append(delta_localiser)
            position_deltas.append(delta_position)
            burstsync_deltas.append(delta_burstsync)
            raw_effective_deltas.append(delta_raw_effective)
            wall_effective_deltas.append(delta_wall_effective)
            roundtrip_errors.append(wall_roundtrip_error_us)
            residuals_without_motion.append(resid_without_motion_deg)
            residuals_with_motion.append(resid_authoritative_deg)
            improvement = (
                abs(resid_without_motion_deg) - abs(resid_authoritative_deg)
                if resid_without_motion_deg is not None and resid_authoritative_deg is not None else None
            )
            motion_improvements.append(improvement)
            if fit_reject_reason is None:
                fit_residuals_without_motion.append(resid_without_motion_deg)
                fit_residuals_with_motion.append(resid_authoritative_deg)
            br = getattr(obs, "bearing_rate_deg_s", None)
            if br is not None and abs(br) >= 0.2:
                high_rate_residuals_without_motion.append(resid_without_motion_deg)
                high_rate_residuals_with_motion.append(resid_authoritative_deg)

        anchor_offset = self._apply_selected_anchor_relative_offsets(
            observations,
            getattr(sync, "phase_anchor_icao", None),
        )
        if anchor_offset is not None:
            for row in observations:
                row["anchor_relative_reference_offset_deg"] = anchor_offset
                row["anchor_relative_reference_icao"] = getattr(sync, "phase_anchor_icao", None)

        # Diagnostic-only detrending: remove the current period-refinement
        # residual slope from the plotted residuals without changing solver
        # state, phase anchors, waveform learning, or period updates.
        fit_origin_candidates = [
            float(row["effective_beast_us"])
            for row in observations
            if row.get("fit_eligible") and row.get("effective_beast_us") is not None
        ]
        all_effective_candidates = [
            float(row["effective_beast_us"])
            for row in observations
            if row.get("effective_beast_us") is not None
        ]
        fit_time_origin_beast_us = (
            min(fit_origin_candidates)
            if fit_origin_candidates else (min(all_effective_candidates) if all_effective_candidates else None)
        )
        fit_slope_deg_per_s = getattr(sync, "residual_slope_deg_per_s", 0.0) or 0.0
        local_fit_rows = [
            row for row in observations
            if row.get("fit_eligible")
            and row.get("effective_beast_us") is not None
            and row.get("resid_authoritative_deg") is not None
            and (row.get("weight") or 0.0) > 0.0
        ]
        if fit_time_origin_beast_us is not None and len(local_fit_rows) >= 2:
            xs = [(float(row["effective_beast_us"]) - float(fit_time_origin_beast_us)) / 1_000_000.0 for row in local_fit_rows]
            ys = [float(row["resid_authoritative_deg"]) for row in local_fit_rows]
            ws = [float(row.get("weight") or 0.0) for row in local_fit_rows]
            _a_debug_fit, fit_slope_deg_per_s = _fit_weighted_slope(xs, ys, ws)
        period_us = sync.period_s * 1_000_000.0 if sync.period_s and sync.period_s > 0 else None
        for row in observations:
            effective_us = row.get("effective_beast_us")
            residual_raw_deg = row.get("resid_authoritative_deg")
            row["residual_raw_deg"] = residual_raw_deg
            row["residual_deg"] = residual_raw_deg
            row["fit_slope_deg_per_s"] = fit_slope_deg_per_s
            row["fit_time_origin_beast_us"] = fit_time_origin_beast_us
            row["phase_deg"] = row.get("phase_authoritative_deg")
            if effective_us is None or fit_time_origin_beast_us is None:
                row["time_offset_s"] = None
                row["detrend_component_deg"] = None
                row["residual_detrended_deg"] = residual_raw_deg
            else:
                time_offset_s = (float(effective_us) - float(fit_time_origin_beast_us)) / 1_000_000.0
                detrend_component_deg = fit_slope_deg_per_s * time_offset_s
                row["time_offset_s"] = time_offset_s
                row["detrend_component_deg"] = detrend_component_deg
                row["residual_detrended_deg"] = _circular_delta_deg(residual_raw_deg, detrend_component_deg)
            if period_us and effective_us is not None:
                cycle_index = int(_math.floor((float(effective_us) - sync.phase_epoch_us) / period_us))
                row["cycle_index"] = cycle_index
                row["cycle_start_beast_us"] = sync.phase_epoch_us + cycle_index * period_us
            else:
                row["cycle_index"] = None
                row["cycle_start_beast_us"] = None

        raw_residual_stats = _residual_stats([row.get("residual_raw_deg") for row in observations])
        detrended_residual_stats = _residual_stats([row.get("residual_detrended_deg") for row in observations])
        effective_span_s = (
            (max(all_effective_candidates) - min(all_effective_candidates)) / 1_000_000.0
            if len(all_effective_candidates) >= 2 else 0.0
        )

        def _method_unavailable_reasons(rows: list[dict]) -> dict[str, str | None]:
            reasons: dict[str, str | None] = {}
            for method_name, ts_field, resid_field in _BURST_TIMESTAMP_METHODS:
                has_ts = any(row.get(ts_field) is not None for row in rows)
                has_resid = any(row.get(resid_field) is not None for row in rows)
                if has_resid:
                    reasons[method_name] = None
                elif has_ts:
                    reasons[method_name] = "candidate timestamp present but residual unavailable"
                elif method_name in {"strongest_reply", "weighted_centroid", "mid_strong_window"}:
                    reasons[method_name] = "per-reply signal data unavailable in this window"
                else:
                    reasons[method_name] = "reply-level timestamps unavailable in this window"
            return reasons

        def _method_summary(rows: list[dict], reasons: dict[str, str | None] | None = None) -> list[dict]:
            out = []
            for method_name, _ts_field, resid_field in _BURST_TIMESTAMP_METHODS:
                paired_rows = [
                    row for row in rows
                    if row.get("resid_authoritative_deg") is not None and row.get(resid_field) is not None
                ]
                stats = _residual_stats([row.get(resid_field) for row in paired_rows])
                paired_operational_stats = _residual_stats([
                    row.get("resid_authoritative_deg") for row in paired_rows
                ])
                unavailable_reason = (reasons or {}).get(method_name)
                out.append({
                    "method": method_name,
                    "residual_field": resid_field,
                    "available": stats["count"] > 0,
                    "unavailable_reason": unavailable_reason if stats["count"] <= 0 else None,
                    "paired_operational_median_abs_residual_deg": paired_operational_stats["median_abs_residual_deg"],
                    **stats,
                })
            return out

        def _bin_rows(rows: list[dict], field: str, bins: list[tuple[str, float | None, float | None]]) -> list[dict]:
            out = []
            for label, lo, hi in bins:
                selected = []
                for row in rows:
                    value = row.get(field)
                    if value is None:
                        continue
                    value_f = float(value)
                    if lo is not None and value_f < lo:
                        continue
                    if hi is not None and value_f >= hi:
                        continue
                    selected.append(row)
                out.append({
                    "bin": label,
                    "field": field,
                    **_residual_stats([row.get("resid_authoritative_deg") for row in selected]),
                    "methods": _method_summary(selected, _method_unavailable_reasons(selected)),
                })
            return out

        def _corr_abs(rows: list[dict], x_field: str, y_field: str = "resid_authoritative_deg") -> float | None:
            pairs = []
            for row in rows:
                x = row.get(x_field)
                y = row.get(y_field)
                if x is None or y is None:
                    continue
                x_f = float(x)
                y_f = abs(float(y))
                if _math.isfinite(x_f) and _math.isfinite(y_f):
                    pairs.append((x_f, y_f))
            if len(pairs) < 3:
                return None
            xs = [p[0] for p in pairs]
            ys = [p[1] for p in pairs]
            mx = sum(xs) / len(xs)
            my = sum(ys) / len(ys)
            den_x = sum((x - mx) ** 2 for x in xs)
            den_y = sum((y - my) ** 2 for y in ys)
            if den_x <= 0 or den_y <= 0:
                return None
            return sum((x - mx) * (y - my) for x, y in pairs) / _math.sqrt(den_x * den_y)

        method_unavailable_reasons = _method_unavailable_reasons(observations)
        method_overall = _method_summary(observations, method_unavailable_reasons)
        fit_rows = [row for row in observations if row.get("fit_eligible")]
        high_quality_rows = [
            row for row in observations
            if row.get("fit_eligible")
            and (row.get("n_replies") or 0) >= 4
            and (row.get("pos_age_s") or 0.0) <= 1.0
            and (row.get("signal_dbfs") is None or row.get("signal_dbfs") >= -25.0)
        ]
        method_fit = _method_summary(fit_rows, _method_unavailable_reasons(fit_rows))
        method_high_quality = _method_summary(high_quality_rows, _method_unavailable_reasons(high_quality_rows))
        current_median_abs = _residual_stats([row.get("resid_authoritative_deg") for row in observations])["median_abs_residual_deg"]
        best_method = min(
            [entry for entry in method_overall if entry["median_abs_residual_deg"] is not None],
            key=lambda entry: entry["median_abs_residual_deg"],
            default=None,
        )
        best_method_name = best_method["method"] if best_method is not None else None
        best_method_median = best_method["median_abs_residual_deg"] if best_method is not None else None
        best_paired_operational_median = (
            best_method.get("paired_operational_median_abs_residual_deg") if best_method is not None else None
        )
        best_improvement = (
            best_paired_operational_median - best_method_median
            if best_paired_operational_median is not None and best_method_median is not None else None
        )

        operational_methods = defaultdict(int)
        for row in observations:
            operational_methods[row.get("burst_center_method") or "unknown"] += 1
        operational_method = max(operational_methods.items(), key=lambda item: item[1])[0] if operational_methods else "unknown"

        signal_bins = _bin_rows(observations, "signal_dbfs", [
            ("strong", -25.0, None),
            ("medium", -40.0, -25.0),
            ("weak", None, -40.0),
        ])
        burst_width_bins = _bin_rows(observations, "burst_span_us", [
            ("short", None, 20_000.0),
            ("medium", 20_000.0, 80_000.0),
            ("long", 80_000.0, None),
        ])
        reply_count_bins = _bin_rows(observations, "n_replies", [
            ("low", None, 3.0),
            ("medium", 3.0, 6.0),
            ("high", 6.0, None),
        ])
        position_age_bins = _bin_rows(observations, "position_age_ms", [
            ("fresh", None, 250.0),
            ("recent", 250.0, 1000.0),
            ("stale", 1000.0, None),
        ])
        bearing_rate_bins = _bin_rows(observations, "bearing_rate_deg_s", [
            ("left_fast", None, -0.2),
            ("near_stationary", -0.2, 0.2),
            ("right_fast", 0.2, None),
        ])
        range_bins = _bin_rows(observations, "range_nm", [
            ("near", None, 25.0),
            ("mid", 25.0, 75.0),
            ("far", 75.0, None),
        ])

        per_icao = []
        by_icao: dict[str, list[dict]] = defaultdict(list)
        for row in observations:
            if row.get("icao"):
                by_icao[row["icao"]].append(row)
        for icao, rows in by_icao.items():
            current_stats = _residual_stats([row.get("resid_authoritative_deg") for row in rows])
            method_stats = _method_summary(rows, _method_unavailable_reasons(rows))
            best = min(
                [entry for entry in method_stats if entry["median_abs_residual_deg"] is not None],
                key=lambda entry: entry["median_abs_residual_deg"],
                default=None,
            )
            current_med = current_stats["median_abs_residual_deg"]
            best_med = best["median_abs_residual_deg"] if best is not None else None
            per_icao.append({
                "icao": icao,
                "count": len(rows),
                "mean_residual_deg": current_stats["mean_residual_deg"],
                "median_residual_deg": current_stats["median_residual_deg"],
                "absolute_residual_spread_deg": current_stats["robust_spread_mad_deg"],
                "median_abs_residual_deg": current_med,
                "mean_range_nm": sum((row.get("range_nm") or 0.0) for row in rows) / len(rows),
                "mean_bearing_rate_deg_s": (
                    sum((row.get("bearing_rate_deg_s") or 0.0) for row in rows) / len(rows)
                ),
                "mean_position_age_ms": (
                    sum((row.get("position_age_ms") or 0.0) for row in rows) / len(rows)
                ),
                "best_burst_timestamp_method": best["method"] if best is not None else None,
                "best_method_median_abs_residual_deg": best_med,
                "best_vs_operational_improvement_deg": (
                    current_med - best_med if current_med is not None and best_med is not None else None
                ),
            })
        per_icao.sort(key=lambda row: (row["count"], row.get("median_abs_residual_deg") or 0.0), reverse=True)

        def _worst_bin_label(bin_rows: list[dict]) -> str | None:
            eligible = [row for row in bin_rows if row.get("count", 0) > 0 and row.get("median_abs_residual_deg") is not None]
            if not eligible:
                return None
            return max(eligible, key=lambda row: row["median_abs_residual_deg"])["bin"]

        pos_age_corr = _corr_abs(observations, "position_age_ms")
        bearing_rate_corr = _corr_abs(observations, "bearing_rate_deg_s")
        range_corr = _corr_abs(observations, "range_nm")
        aircraft_medians = [row["median_residual_deg"] for row in per_icao if row.get("median_residual_deg") is not None]
        aircraft_offset_spread = _residual_stats(aircraft_medians)["robust_spread_mad_deg"]
        likely_contributors = []
        if best_improvement is not None and best_improvement > 3.0:
            likely_contributors.append({
                "type": "timestamp_definition",
                "score": best_improvement,
                "detail": f"{best_method_name} improves median |residual| by {best_improvement:.2f} deg",
            })
        if pos_age_corr is not None and abs(pos_age_corr) >= 0.35:
            likely_contributors.append({
                "type": "truth_position_timing",
                "score": abs(pos_age_corr),
                "detail": f"|residual| correlation with position age is {pos_age_corr:.2f}",
            })
        if bearing_rate_corr is not None and abs(bearing_rate_corr) >= 0.35:
            likely_contributors.append({
                "type": "motion_compensation",
                "score": abs(bearing_rate_corr),
                "detail": f"|residual| correlation with bearing rate is {bearing_rate_corr:.2f}",
            })
        weak_bin = next((row for row in signal_bins if row["bin"] == "weak"), None)
        strong_bin = next((row for row in signal_bins if row["bin"] == "strong"), None)
        if weak_bin and strong_bin and weak_bin.get("median_abs_residual_deg") is not None and strong_bin.get("median_abs_residual_deg") is not None:
            weak_gap = weak_bin["median_abs_residual_deg"] - strong_bin["median_abs_residual_deg"]
            if weak_gap > 3.0:
                likely_contributors.append({
                    "type": "burst_shape_signal",
                    "score": weak_gap,
                    "detail": f"weak bursts are {weak_gap:.2f} deg worse than strong bursts",
                })
        if aircraft_offset_spread is not None and aircraft_offset_spread > 3.0:
            likely_contributors.append({
                "type": "aircraft_specific_bias",
                "score": aircraft_offset_spread,
                "detail": f"per-aircraft median residual MAD is {aircraft_offset_spread:.2f} deg",
            })
        if not likely_contributors and observations:
            likely_contributors.append({
                "type": "deeper_model_mismatch",
                "score": current_median_abs or 0.0,
                "detail": "no timestamp, quality, position-age, motion, or ICAO split dominates",
            })
        likely_contributors.sort(key=lambda item: item["score"], reverse=True)

        observation_model_diagnostics = {
            "operational_burst_timestamp_method": operational_method,
            "operational_residual_field": "resid_authoritative_deg",
            "detrended_residual_field": "residual_detrended_deg",
            "best_diagnostic_burst_timestamp_method": best_method_name,
            "best_diagnostic_method_median_abs_residual_deg": best_method_median,
            "best_vs_operational_median_abs_improvement_deg": best_improvement,
            "method_summary_overall": method_overall,
            "method_summary_fit_driving": method_fit,
            "method_summary_high_quality": method_high_quality,
            "available_burst_timestamp_methods": [
                entry["method"] for entry in method_overall if entry.get("available")
            ],
            "unavailable_burst_timestamp_methods": [
                entry["method"] for entry in method_overall if not entry.get("available")
            ],
            "method_unavailable_reasons": {
                method: reason
                for method, reason in method_unavailable_reasons.items()
                if reason is not None
            },
            "bins": {
                "signal_strength": signal_bins,
                "burst_width": burst_width_bins,
                "reply_count": reply_count_bins,
                "position_age": position_age_bins,
                "bearing_rate": bearing_rate_bins,
                "range": range_bins,
            },
            "correlations": {
                "abs_residual_vs_position_age": pos_age_corr,
                "abs_residual_vs_bearing_rate": bearing_rate_corr,
                "abs_residual_vs_range": range_corr,
            },
            "per_icao": per_icao,
            "spread_strongest_by": {
                "signal_class": _worst_bin_label(signal_bins),
                "burst_width": _worst_bin_label(burst_width_bins),
                "reply_count": _worst_bin_label(reply_count_bins),
                "position_age": _worst_bin_label(position_age_bins),
                "bearing_rate": _worst_bin_label(bearing_rate_bins),
                "aircraft_identity_mad_deg": aircraft_offset_spread,
            },
            "likely_contributors": likely_contributors,
        }

        tolerance_deg = 0.05
        summary = {
            "iid": iid,
            "available": True,
            "window_s": window_s,
            "observation_count": len(observations),
            "wall_clock_used_operationally": False,
            "operational_time_basis": "effective_beast_us",
            "operational_burst_timestamp_method": operational_method,
            "best_diagnostic_burst_timestamp_method": best_method_name,
            "best_diagnostic_method_median_abs_residual_deg": best_method_median,
            "best_vs_operational_median_abs_improvement_deg": best_improvement,
            "current_period_s": sync.period_s,
            "base_period_s": getattr(sync, "period_base_s", None),
            "current_slope_deg_per_s": getattr(sync, "residual_slope_deg_per_s", None),
            "fit_slope_deg_per_s": fit_slope_deg_per_s,
            "fit_time_origin_beast_us": fit_time_origin_beast_us,
            "detrending_basis": "diagnostic_only_weighted_fit_residual_vs_effective_beast_time_s",
            "raw_median_abs_residual_deg": raw_residual_stats["median_abs_residual_deg"],
            "detrended_median_abs_residual_deg": detrended_residual_stats["median_abs_residual_deg"],
            "raw_mad_deg": raw_residual_stats["robust_spread_mad_deg"],
            "detrended_mad_deg": detrended_residual_stats["robust_spread_mad_deg"],
            "phase_epoch_us": sync.phase_epoch_us,
            "phase_offset_deg": sync.phase_offset_deg,
            "phase_anchor_icao": getattr(sync, "phase_anchor_icao", None),
            "phase_anchor_score": getattr(sync, "phase_anchor_score", None),
            "phase_anchor_status": getattr(sync, "phase_anchor_status", None),
            "phase_anchor_spread_deg": getattr(sync, "phase_anchor_spread_deg", None),
            "phase_anchor_obs_count": getattr(sync, "phase_anchor_obs_count", None),
            "phase_anchor_since_ts": getattr(sync, "phase_anchor_since_ts", None),
            "phase_anchor_replacement_reason": getattr(sync, "phase_anchor_replacement_reason", None),
            "phase_anchor_candidate_count": getattr(sync, "phase_anchor_candidate_count", None),
            "phase_anchor_no_candidate_reason": getattr(sync, "phase_anchor_no_candidate_reason", None),
            "phase_validation_contributors": getattr(sync, "phase_validation_contributors", None),
            "phase_validation_reject_count": getattr(sync, "phase_validation_reject_count", None),
            "phase_validation_median_error_deg": getattr(sync, "phase_validation_median_error_deg", None),
            "phase_validation_status": getattr(sync, "phase_validation_status", None),
            "phase_anchor_candidates": getattr(sync, "phase_anchor_candidates", []),
            "fit_total_observations": getattr(sync, "fit_total_observations", None),
            "fit_eligible_observations": getattr(sync, "fit_eligible_observations", None),
            "prop_delay_enabled": getattr(sync, "prop_delay_enabled", None),
            "motion_comp_phase_enabled": getattr(sync, "motion_comp_phase_enabled", None),
            "motion_comp_fit_enabled": getattr(sync, "motion_comp_fit_enabled", None),
            "motion_comp_applied_count": sum(1 for obs in observations if obs.get("motion_comp_applied")),
            "motion_comp_blocked_count": sum(1 for obs in observations if obs.get("motion_comp_enabled") and not obs.get("motion_comp_applied")),
            "motion_comp_mean_dt_us": (
                sum(obs.get("motion_comp_dt_us") or 0.0 for obs in observations if obs.get("motion_comp_applied"))
                / max(1, sum(1 for obs in observations if obs.get("motion_comp_applied")))
            ),
            "mean_abs_residual_without_motion_deg": _mean_abs(residuals_without_motion),
            "mean_abs_residual_with_motion_deg": _mean_abs(residuals_with_motion),
            "median_abs_residual_without_motion_deg": _median_abs(residuals_without_motion),
            "median_abs_residual_with_motion_deg": _median_abs(residuals_with_motion),
            "fit_mean_abs_residual_without_motion_deg": _mean_abs(fit_residuals_without_motion),
            "fit_mean_abs_residual_with_motion_deg": _mean_abs(fit_residuals_with_motion),
            "fit_median_abs_residual_without_motion_deg": _median_abs(fit_residuals_without_motion),
            "fit_median_abs_residual_with_motion_deg": _median_abs(fit_residuals_with_motion),
            "high_rate_mean_abs_residual_without_motion_deg": _mean_abs(high_rate_residuals_without_motion),
            "high_rate_mean_abs_residual_with_motion_deg": _mean_abs(high_rate_residuals_with_motion),
            "high_rate_median_abs_residual_without_motion_deg": _median_abs(high_rate_residuals_without_motion),
            "high_rate_median_abs_residual_with_motion_deg": _median_abs(high_rate_residuals_with_motion),
            "mean_motion_comp_improvement_deg": (
                sum(v for v in motion_improvements if v is not None) / len([v for v in motion_improvements if v is not None])
                if any(v is not None for v in motion_improvements) else None
            ),
            "predictor_consistency_tolerance_deg": tolerance_deg,
            "predictors_consistent_localiser": (_max_abs(localiser_deltas) or 0.0) <= tolerance_deg,
            "predictors_consistent_position_verification": (_max_abs(position_deltas) or 0.0) <= tolerance_deg,
            "predictors_consistent_burst_sync": (_max_abs(burstsync_deltas) or 0.0) <= tolerance_deg,
            "mean_delta_localiser_vs_authoritative_deg": _mean_abs(localiser_deltas),
            "max_delta_localiser_vs_authoritative_deg": _max_abs(localiser_deltas),
            "mean_delta_position_vs_authoritative_deg": _mean_abs(position_deltas),
            "max_delta_position_vs_authoritative_deg": _max_abs(position_deltas),
            "mean_delta_burstsync_vs_authoritative_deg": _mean_abs(burstsync_deltas),
            "max_delta_burstsync_vs_authoritative_deg": _max_abs(burstsync_deltas),
            "mean_wall_roundtrip_error_us": _mean_abs(roundtrip_errors),
            "max_wall_roundtrip_error_us": _max_abs(roundtrip_errors),
            "mean_raw_vs_effective_prediction_delta_deg": _mean_abs(raw_effective_deltas),
            "max_raw_vs_effective_prediction_delta_deg": _max_abs(raw_effective_deltas),
            "mean_wall_vs_effective_prediction_delta_deg": _mean_abs(wall_effective_deltas),
            "max_wall_vs_effective_prediction_delta_deg": _max_abs(wall_effective_deltas),
            "observation_model_diagnosis": {
                "operational_burst_timestamp_method": operational_method,
                "best_diagnostic_burst_timestamp_method": best_method_name,
                "best_diagnostic_method_median_abs_residual_deg": best_method_median,
                "best_vs_operational_median_abs_improvement_deg": best_improvement,
                "available_burst_timestamp_methods": observation_model_diagnostics["available_burst_timestamp_methods"],
                "unavailable_burst_timestamp_methods": observation_model_diagnostics["unavailable_burst_timestamp_methods"],
                "method_unavailable_reasons": observation_model_diagnostics["method_unavailable_reasons"],
                "spread_strongest_by": observation_model_diagnostics["spread_strongest_by"],
                "likely_contributors": likely_contributors,
            },
            "retention_diagnostics": retention_diagnostics,
        }

        return {
            "iid": iid,
            "available": True,
            "sync_state": self.get_live_sync_state_payload(iid, sync=sync),
            "summary": summary,
            "observations": observations,
            "observation_model_diagnostics": observation_model_diagnostics,
            "retention_diagnostics": retention_diagnostics,
        }

    def get_dwell_profile(self, iid: int, icao: str, sweep_idx: int | None = None) -> list[dict]:
        """Return per-reply RSSI+timestamp within the most recent (or specified) burst."""
        with self._lock:
            history = self._sweep_history.get(iid)
            sweeps = list(history) if history else []
            dwell_entries = list(self._dwell_profiles.get(iid, []))

        if not sweeps:
            sweeps = self._compute_sweep_history_for_iid(iid)
            if not sweeps:
                return []

        if not sweeps:
            return []

        if sweep_idx is not None:
            if sweep_idx < 0 or sweep_idx >= len(sweeps):
                return []
            sweep = sweeps[sweep_idx]
        else:
            # Find most recent sweep containing this ICAO
            sweep = None
            for s in reversed(sweeps):
                if any(a["icao"] == icao for a in s["aircraft"]):
                    sweep = s
                    break
            if sweep is None:
                return []

        # Find the burst for this ICAO in the sweep
        for aircraft_entry in sweep["aircraft"]:
            if aircraft_entry["icao"] == icao:
                replies = aircraft_entry.get("replies")
                if replies:
                    return list(replies)
                beam_center_us = aircraft_entry.get("beam_center_us")
                if beam_center_us is None:
                    return []
                matches = [
                    entry for entry in dwell_entries
                    if entry.get("icao") == icao
                    and abs(float(entry.get("beam_center_us", 0.0)) - float(beam_center_us)) <= 1.0
                ]
                if not matches:
                    return []
                return list(matches[-1].get("replies", []))
        return []

    def get_aircraft_burst_position(self, icao: str, ts_us: int) -> dict | None:
        """Return aircraft position/geometry for one burst timestamp, if available."""
        pos = self._get_aircraft_position(icao, ts_us, self.get_latest_arrival_us())
        if pos is None:
            return None

        import config as _config
        from .localiser import _haversine_m, _bearing_deg

        receiver_lat = getattr(_config, "RECEIVER_LAT", None)
        receiver_lon = getattr(_config, "RECEIVER_LON", None)
        if receiver_lat is not None and receiver_lon is not None:
            pos["range_nm"] = round(_haversine_m(receiver_lat, receiver_lon, pos["lat"], pos["lon"]) / 1852.0, 2)
            pos["bearing_deg"] = round(_bearing_deg(receiver_lat, receiver_lon, pos["lat"], pos["lon"]), 2)
        else:
            pos["range_nm"] = None
            pos["bearing_deg"] = None
        return pos

    def _estimate_wall_time_from_arrival_us(self, arrival_us: float, latest_arrival_us: float | None) -> float | None:
        """Approximate wall time for a Beast-relative arrival timestamp."""
        if latest_arrival_us is None:
            return None
        age_s = max(0.0, (latest_arrival_us - arrival_us) / 1_000_000.0)
        return time.time() - age_s

    def _lookup_track_position(self, icao: str, target_wall_ts: float) -> dict | None:
        """Return a historical/interpolated aircraft position near target_wall_ts."""
        if self._track_store is None:
            return None

        tracks = self._track_store.get_tracks({icao})
        points = tracks.get(icao) or []
        if not points:
            return None

        points = sorted(
            [point for point in points if point.get("lat") is not None and point.get("lon") is not None],
            key=lambda point: point["ts"],
        )
        if not points:
            return None

        before = None
        after = None
        for point in points:
            if point["ts"] <= target_wall_ts:
                before = point
            if point["ts"] >= target_wall_ts:
                after = point
                break

        if before is not None and after is not None and before is not after:
            dt_s = after["ts"] - before["ts"]
            if 0 < dt_s <= POS_AGE_INTERP_S:
                frac = (target_wall_ts - before["ts"]) / dt_s
                lat = before["lat"] + ((after["lat"] - before["lat"]) * frac)
                lon = before["lon"] + ((after["lon"] - before["lon"]) * frac)
                return {
                    "lat": lat,
                    "lon": lon,
                    "alt_reliable": True,
                    "interpolated": True,
                }

        nearest = before or after
        if nearest is None:
            return None
        if abs(nearest["ts"] - target_wall_ts) > POS_AGE_INTERP_S:
            return None
        return {
            "lat": nearest["lat"],
            "lon": nearest["lon"],
            "alt_reliable": True,
            "interpolated": False,
        }

    def _project_position_from_sample(self, sample: dict, dt_s: float) -> dict | None:
        """Project a sample forward/backward by a short interval using its motion vector."""
        if abs(dt_s) > POS_VECTOR_EXTRAP_S:
            return None

        groundspeed_kts = sample.get("groundspeed_kts")
        track_deg = sample.get("track_deg")
        if groundspeed_kts is not None and track_deg is not None:
            speed_ms = float(groundspeed_kts) * 0.514444
            heading_deg = float(track_deg)
        else:
            airspeed_kts = sample.get("airspeed_kts")
            heading_deg = sample.get("heading_deg")
            if airspeed_kts is None or heading_deg is None:
                return None
            speed_ms = float(airspeed_kts) * 0.514444
            heading_deg = float(heading_deg)

        import math

        lat = float(sample["lat"])
        lon = float(sample["lon"])
        dlat = (speed_ms * dt_s * math.cos(math.radians(heading_deg))) / 111_320
        dlon = (speed_ms * dt_s * math.sin(math.radians(heading_deg))) / (
            111_320 * max(math.cos(math.radians(lat)), 1e-6)
        )
        return {
            "lat": lat + dlat,
            "lon": lon + dlon,
            "alt_reliable": True,
            "interpolated": True,
        }

    def _lookup_adsb_position(self, icao: str, target_wall_ts: float) -> dict | None:
        """Return an ADS-B-timestamped aircraft position near target_wall_ts.

        ADS-B positions are transmitted frequently (~every 0.5s), so there should
        always be a sample very close to any DF11 timestamp. We use linear
        interpolation between the two nearest ADS-B samples, with a generous
        window to handle occasional gaps.
        """
        if self._aircraft_state is None:
            return None

        try:
            points = self._aircraft_state.get_aircraft_position_history(icao, window_s=IID_EVENT_MAX_AGE_S)
        except Exception:
            return None
        if not points:
            return None

        points = sorted(
            [point for point in points if point.get("lat") is not None and point.get("lon") is not None],
            key=lambda point: point["ts"],
        )
        if not points:
            return None

        # Find the two ADS-B samples bracketing the target time
        before = None
        after = None
        for point in points:
            if point["ts"] <= target_wall_ts:
                before = point
            if point["ts"] >= target_wall_ts:
                after = point
                break

        # Interpolate between bracketing samples
        if before is not None and after is not None and before is not after:
            dt_s = after["ts"] - before["ts"]
            # ADS-B is transmitted frequently; even 60s gaps are acceptable
            # for linear interpolation (aircraft move ~6km in 60s at 200kts)
            if 0 < dt_s <= 60.0:
                frac = (target_wall_ts - before["ts"]) / dt_s
                lat = before["lat"] + ((after["lat"] - before["lat"]) * frac)
                lon = before["lon"] + ((after["lon"] - before["lon"]) * frac)
                return {
                    "lat": lat,
                    "lon": lon,
                    "alt_reliable": True,
                    "interpolated": True,
                    "source": "adsb_interpolated",
                    "groundspeed_kts": before.get("groundspeed_kts"),
                    "track_deg": before.get("track_deg"),
                }

        # Fallback: use nearest sample if within 2 seconds
        nearest = None
        nearest_dt = None
        nearest_signed_dt = None
        for candidate in (before, after):
            if candidate is None:
                continue
            signed_dt_s = target_wall_ts - candidate["ts"]
            dt_s = abs(signed_dt_s)
            if nearest_dt is None or dt_s < nearest_dt:
                nearest = candidate
                nearest_dt = dt_s
                nearest_signed_dt = signed_dt_s

        if nearest is None or nearest_dt is None or nearest_signed_dt is None:
            return None
        if nearest_dt <= 2.0:
            return {
                "lat": nearest["lat"],
                "lon": nearest["lon"],
                "alt_reliable": True,
                "interpolated": False,
                "source": "adsb_nearest",
                "groundspeed_kts": nearest.get("groundspeed_kts"),
                "track_deg": nearest.get("track_deg"),
            }

        # Try velocity-based projection for larger gaps
        projected = self._project_position_from_sample(nearest, nearest_signed_dt)
        if projected is not None:
            projected["source"] = "adsb_projected"
            return projected

        return None
        return None

    # ------------------------------------------------------------------
    # Co-sweep calibration pairs (Stage 2)
    # ------------------------------------------------------------------

    def _get_aircraft_position(self, icao: str, ts_us: float, latest_arrival_us: float | None = None) -> dict | None:
        """Pull aircraft position at ts_us from aircraft_state, interpolating if needed.

        Returns dict with lat, lon, pos_reliable, alt_reliable or None.
        """
        target_wall_ts = self._estimate_wall_time_from_arrival_us(ts_us, latest_arrival_us)
        if target_wall_ts is not None:
            historical_adsb = self._lookup_adsb_position(icao, target_wall_ts)
            if historical_adsb is not None:
                return historical_adsb
            historical = self._lookup_track_position(icao, target_wall_ts)
            if historical is not None:
                return historical
        if self._aircraft_state is None:
            return None
        try:
            ac = self._aircraft_state.get_aircraft_live(icao)
            if ac is None:
                return None
            if not ac.get("pos_confident"):
                return None
            lat = ac.get("lat")
            lon = ac.get("lon")
            if lat is None or lon is None:
                return None

            # Compute position age in seconds (ts_us is Beast µs relative, ac age is wall time)
            # We use wall-clock age from get_aircraft_live's last_pos_age
            pos_age_s = ac.get("last_pos_age")
            if pos_age_s is None:
                return None

            if pos_age_s > POS_AGE_INTERP_S:
                return None  # too stale

            if pos_age_s > POS_AGE_FRESH_S:
                # Interpolate using heading and airspeed
                heading = ac.get("heading_deg")
                airspeed = ac.get("airspeed_kts")
                if heading is not None and airspeed is not None and airspeed > 0:
                    import math
                    # Convert airspeed to m/s
                    v_ms = airspeed * 0.514444
                    dt_s = pos_age_s
                    # Dead-reckoning: lat/lon adjustment
                    dlat = (v_ms * dt_s * math.cos(math.radians(heading))) / 111_320
                    dlon = (v_ms * dt_s * math.sin(math.radians(heading))) / (
                        111_320 * math.cos(math.radians(lat))
                    )
                    lat += dlat
                    lon += dlon
                    return {
                        "lat": lat, "lon": lon,
                        "alt_reliable": ac.get("altitude") is not None,
                        "interpolated": True,
                    }
                return None  # stale with no velocity — can't interpolate

            return {
                "lat": lat, "lon": lon,
                "alt_reliable": ac.get("altitude") is not None,
                "interpolated": False,
            }
        except Exception:
            return None

    def update_calibration_pairs(self) -> list[CalibrationPair]:
        """Find co-sweep aircraft pairs and compute TDOA for each.

        Returns newly identified CalibrationPair objects (also appended to
        self._pending_pairs).
        """
        import config as _config
        receiver_lat = getattr(_config, "RECEIVER_LAT", None)
        receiver_lon = getattr(_config, "RECEIVER_LON", None)
        if receiver_lat is None or receiver_lon is None:
            return []

        with self._lock:
            models_snapshot = dict(self._models)
            latest_arrival_us = self._iid_events[-1][0] if self._iid_events else None
            if latest_arrival_us is None:
                # Fall back to most recent burst record centroid
                for br_deque in self._burst_records.values():
                    if br_deque:
                        latest_arrival_us = max(latest_arrival_us or 0, br_deque[-1].centroid_us)
            seen_pair_keys = set(self._seen_pair_keys)
            if latest_arrival_us is None:
                return []
            eligible_iids = {
                iid
                for iid, model in models_snapshot.items()
                if not model.multi_radar_flag and model.status in ("SINGLE_RADAR", "LIKELY_SINGLE")
            }
            if not eligible_iids:
                return []
            cutoff_us = latest_arrival_us - int(PAIR_GENERATION_WINDOW_S * 1_000_000)
            sweep_snapshot: dict[int, list[dict]] = {}
            for iid in eligible_iids:
                history = self._sweep_history.get(iid)
                if history:
                    sweep_snapshot[iid] = [
                        sweep for sweep in history
                        if sweep.get("centroid_us") is not None and sweep["centroid_us"] >= cutoff_us
                    ]
            # Snapshot recent burst records per eligible IID for fallback sweep rebuild
            recent_bursts_by_iid: dict[int, list] = {}
            for iid in eligible_iids:
                br_deque = self._burst_records.get(iid)
                if br_deque:
                    relevant = [r for r in br_deque if r.centroid_us >= cutoff_us]
                    if relevant:
                        recent_bursts_by_iid[iid] = relevant

        for iid, burst_list in recent_bursts_by_iid.items():
            rebuilt_sweeps = self._build_sweeps_from_burst_records(burst_list)
            if rebuilt_sweeps and not sweep_snapshot.get(iid):
                sweep_snapshot[iid] = rebuilt_sweeps

        new_pairs: list[CalibrationPair] = []
        position_cache: dict[tuple[str, float], dict | None] = {}

        for iid, model in models_snapshot.items():
            if model.multi_radar_flag:
                continue
            if model.status not in ("SINGLE_RADAR", "LIKELY_SINGLE"):
                continue

            sweeps = sweep_snapshot.get(iid, [])
            for sweep in sweeps:
                aircraft = sweep.get("aircraft", [])
                if len(aircraft) < 2:
                    continue

                centroid_us = sweep["centroid_us"]

                # Get positions for all aircraft in this sweep
                positioned: list[tuple[str, dict, float]] = []
                for ac_entry in aircraft:
                    icao = ac_entry["icao"]
                    if not self._eligible_for_pair_generation(model, icao):
                        continue
                    ac_arrivals = ac_entry.get("arrivals_us", [centroid_us])
                    raw_centroid = (sum(ac_arrivals) / len(ac_arrivals)) if ac_arrivals else centroid_us
                    ac_beam_center = ac_entry.get("beam_center_us", raw_centroid)
                    cache_key = (icao, ac_beam_center)
                    if cache_key not in position_cache:
                        position_cache[cache_key] = self._get_aircraft_position(
                            icao,
                            ac_beam_center,
                            latest_arrival_us=latest_arrival_us,
                        )
                    pos = position_cache[cache_key]
                    if pos is not None:
                        positioned.append((icao, pos, ac_beam_center))

                if len(positioned) < 2:
                    continue

                # Form all pairs within CO_SWEEP_WINDOW_US
                for i in range(len(positioned)):
                    for j in range(i + 1, len(positioned)):
                        icao_a, pos_a, centroid_a = positioned[i]
                        icao_b, pos_b, centroid_b = positioned[j]

                        if abs(centroid_a - centroid_b) > CO_SWEEP_WINDOW_US:
                            continue

                        # TDOA: difference in arrival times in µs
                        tdoa_us = float(centroid_a - centroid_b)
                        if abs(tdoa_us) > MAX_PAIR_TDOA_US:
                            continue

                        if icao_b < icao_a:
                            icao_a, icao_b = icao_b, icao_a
                            pos_a, pos_b = pos_b, pos_a
                            centroid_a, centroid_b = centroid_b, centroid_a
                            tdoa_us = -tdoa_us

                        sweep_wall_ts = self._estimate_wall_time_from_arrival_us(centroid_us, latest_arrival_us) or time.time()
                        pair_key = (
                            iid,
                            round(sweep_wall_ts, 1),
                            icao_a,
                            icao_b,
                            round(pos_a["lat"], 5),
                            round(pos_a["lon"], 5),
                            round(pos_b["lat"], 5),
                            round(pos_b["lon"], 5),
                            round(tdoa_us, 3),
                        )
                        if pair_key in seen_pair_keys:
                            continue
                        seen_pair_keys.add(pair_key)

                        pair = CalibrationPair(
                            iid=iid,
                            ts=sweep_wall_ts,
                            icao_a=icao_a,
                            icao_b=icao_b,
                            lat_a=pos_a["lat"],
                            lon_a=pos_a["lon"],
                            lat_b=pos_b["lat"],
                            lon_b=pos_b["lon"],
                            tdoa_us=tdoa_us,
                            receiver_lat=receiver_lat,
                            receiver_lon=receiver_lon,
                        )
                        new_pairs.append(pair)

        with self._lock:
            self._pending_pairs.extend(new_pairs)
            self._seen_pair_keys = seen_pair_keys

        return new_pairs

    def pop_pending_pairs(self) -> list[CalibrationPair]:
        """Return and clear the pending calibration pairs buffer."""
        with self._lock:
            pairs = list(self._pending_pairs)
            self._pending_pairs.clear()
        return pairs

    def requeue_pending_pairs(self, pairs: list[CalibrationPair]) -> None:
        """Put unsaved calibration pairs back into the pending buffer."""
        if not pairs:
            return
        with self._lock:
            self._pending_pairs = list(pairs) + self._pending_pairs

    # ------------------------------------------------------------------
    # Startup load from DB
    # ------------------------------------------------------------------

    def load_from_db(self, db_models: list[dict]) -> None:
        """Populate models from persisted DB rows on startup."""
        with self._lock:
            for row in db_models:
                iid = row["iid"]
                fm_provenance = {}
                raw_fm_provenance = row.get("fm_provenance")
                if isinstance(raw_fm_provenance, str):
                    try:
                        decoded = json.loads(raw_fm_provenance)
                        if isinstance(decoded, dict):
                            fm_provenance = decoded
                    except (TypeError, ValueError):
                        pass
                elif isinstance(raw_fm_provenance, dict):
                    fm_provenance = dict(raw_fm_provenance)
                fm_valid = bool(row.get("fm_valid", 0))
                fm_quality = row.get("fm_quality")
                if row.get("fm_lat") is not None and not fm_valid and not fm_quality:
                    fm_quality = "legacy_unverified"
                    fm_provenance = {"migration": "legacy_metadata_missing"}
                ci_provenance = {}
                raw_ci_provenance = row.get("ci_provenance")
                if isinstance(raw_ci_provenance, str):
                    try:
                        decoded = json.loads(raw_ci_provenance)
                        if isinstance(decoded, dict):
                            ci_provenance = decoded
                    except (TypeError, ValueError):
                        pass
                elif isinstance(raw_ci_provenance, dict):
                    ci_provenance = dict(raw_ci_provenance)
                ci_valid = bool(row.get("ci_valid", 0))
                ci_quality = row.get("ci_quality")
                if row.get("ci_lat") is not None and not ci_valid and not ci_quality:
                    ci_quality = "legacy_unverified"
                    ci_provenance = {"migration": "legacy_metadata_missing"}
                model = RadarIID(
                    iid=iid,
                    resolution_mode=row.get("resolution_mode", "auto"),
                    status=row.get("status", "UNKNOWN"),
                    period_s=row.get("period_s"),
                    secondary_period_s=row.get("secondary_period_s"),
                    period_std_s=row.get("period_std_s"),
                    rpm=row.get("rpm"),
                    last_updated=row.get("last_updated", 0.0),
                    multi_radar_flag=bool(row.get("multi_radar_flag", 0)),
                    primary_support_count=row.get("primary_support_count", 0),
                    secondary_support_count=row.get("secondary_support_count", 0),
                    fm_lat=row.get("fm_lat"),
                    fm_lon=row.get("fm_lon"),
                    fm_cep_m=row.get("fm_cep_m"),
                    fm_source=row.get("fm_source"),
                    fm_updated_ts=row.get("fm_updated_ts"),
                    fm_valid=fm_valid,
                    fm_quality=fm_quality,
                    fm_provenance=fm_provenance,
                    fm_config_epoch=row.get("fm_config_epoch"),
                    fm_retired_config_epoch=row.get("fm_retired_config_epoch"),
                    fm_solve_epoch=int(row.get("fm_solve_epoch", 0) or 0),
                    position_config_epoch=POSITION_CONFIG_EPOCH,
                    ci_lat=row.get("ci_lat"),
                    ci_lon=row.get("ci_lon"),
                    ci_cep_m=row.get("ci_cep_m"),
                    ci_source=row.get("ci_source"),
                    ci_n_pairs=row.get("ci_n_pairs", 0),
                    ci_last_updated=row.get("ci_last_updated"),
                    ci_valid=ci_valid,
                    ci_quality=ci_quality,
                    ci_provenance=ci_provenance,
                    ci_config_epoch=row.get("ci_config_epoch"),
                    ci_retired_config_epoch=row.get("ci_retired_config_epoch"),
                    ci_solve_epoch=int(row.get("ci_solve_epoch", 0) or 0),
                    manual_lat=row.get("manual_lat"),
                    manual_lon=row.get("manual_lon"),
                    manual_note=row.get("manual_note"),
                    manual_updated_ts=row.get("manual_updated_ts"),
                    unresolvable_reason=row.get("unresolvable_reason"),
                    unresolvable_updated_ts=row.get("unresolvable_updated_ts"),
                )
                self._models[iid] = model
        log.info("RadarState: loaded %d IID models from DB", len(db_models))

    def update_forward_model_location(
        self,
        iid: int,
        lat: float,
        lon: float,
        cep_m: float,
        n_observations: int,
        window_s: float,
        source: str = "airport_prior",
        coincident_validation: dict | None = None,
    ) -> None:
        """Update the stored forward-model radar position for an IID."""
        with self._lock:
            if iid not in self._models:
                self._models[iid] = RadarIID(iid=iid)
            model = self._models[iid]
            model.fm_lat = lat
            model.fm_lon = lon
            model.fm_cep_m = cep_m
            model.fm_source = source
            model.fm_n_observations = n_observations
            model.fm_window_s = window_s
            model.fm_coincident_validation = coincident_validation
            updated_ts = time.time()
            model.last_updated = updated_ts
            model.fm_updated_ts = updated_ts
            model.fm_valid = True
            model.fm_quality = "accepted"
            model.fm_provenance = {
                "engine": "python",
                "solver_source": source,
                "n_observations": n_observations,
                "input_window_s": window_s,
            }
            model.fm_config_epoch = model.position_config_epoch
            model.fm_solve_epoch += 1
            model.fm_convergence_history.append({
                "ts": updated_ts,
                "lat": lat,
                "lon": lon,
                "cep_m": cep_m,
                "n_observations": n_observations,
                "source": source,
                "coincident_validation": coincident_validation,
            })
            # Keep last 50 convergence entries
            if len(model.fm_convergence_history) > 50:
                model.fm_convergence_history = model.fm_convergence_history[-50:]
        self._bootstrap_live_sync_from_recent_frame_if_possible(iid)

    def record_forward_model_attempt(self, iid: int, result: dict | None, elapsed_ms: float) -> None:
        """Record the latest FM run outcome for operator diagnostics."""
        with self._lock:
            if iid not in self._models:
                self._models[iid] = RadarIID(iid=iid)
            model = self._models[iid]
            payload = result or {"error": "unknown failure", "stage": "unknown"}
            success = "error" not in payload
            detail_keys = (
                "n_frames",
                "n_good",
                "n_good_frames",
                "n_marginal",
                "n_pairs",
                "n_observations",
                "n_unique_aircraft",
                "intersection_direction",
                "intersection_rms_km",
                "cluster_member_count",
                "dominance_ratio",
                "high_quality_frames",
                "azimuth_spread_deg",
                "final_residual_sigma_deg",
                "seed_residual_sigma_deg",
            )
            detail = {
                key: payload.get(key)
                for key in detail_keys
                if payload.get(key) is not None
            }
            model.fm_last_run = {
                "ts": time.time(),
                "success": success,
                "stored": payload.get("stored") if success else False,
                "elapsed_ms": round(elapsed_ms, 2),
                "stage": payload.get("stage") or ("complete" if success else "unknown"),
                "reason": payload.get("error") or (
                    "Not stored because it regressed against the current FM uncertainty"
                    if success and payload.get("stored") is False
                    else None
                ),
                "lat": payload.get("lat"),
                "lon": payload.get("lon"),
                "cep_m": payload.get("cep_m"),
                "source": payload.get("source"),
                "detail": detail,
            }

    # ------------------------------------------------------------------
    # Stage 3: live sync state accessors
    # ------------------------------------------------------------------

    def get_live_sync_state(self, iid: int) -> LiveSyncState | None:
        """Return the current live sync state for one IID, or None."""
        return self._live_sync_states.get(iid)

    def get_live_sync_state_payload(
        self,
        iid: int,
        sync: LiveSyncState | None = None,
        go_sync: dict | None = None,
        py_shadow: dict | None = None,
        authority_transitions: list[dict] | None = None,
        go_refiner_operational_enabled: bool | None = None,
        *,
        suppress_consistency_logging: bool = False,
    ) -> dict:
        subject = sync if sync is not None else self._live_sync_states.get(iid)
        if subject is None:
            return {}
        go_subject = go_sync if go_sync is not None else self.get_go_live_sync_state(iid)
        manual_eval = self.evaluate_geographic_phase_calibration(iid, subject, go_subject)
        return _live_sync_state_to_dict(
            subject,
            go_sync=go_subject,
            py_shadow=py_shadow,
            authority_transitions=authority_transitions,
            go_refiner_operational_enabled=go_refiner_operational_enabled,
            manual_geographic_eval=manual_eval,
            suppress_consistency_logging=suppress_consistency_logging,
        )

    def get_all_live_sync_states(self) -> dict[int, LiveSyncState]:
        """Return a snapshot of all current live sync states."""
        return dict(self._live_sync_states)

    _STAGE3_SYNC_SOURCES = frozenset({"multi_aircraft_burst"})

    @staticmethod
    def _is_stage3_sync_authoritative(sync: LiveSyncState | None) -> bool:
        """Return True if a sync state is eligible for Stage 3 localiser intake.

        Stage 3 historically accepted only Python `multi_aircraft_burst` source.
        To align intake with promoted authority semantics, also allow Go frame
        sync once it is operationally promoted.
        """
        if sync is None:
            return False
        source = str(getattr(sync, "source", "") or "")
        if source in RadarState._STAGE3_SYNC_SOURCES:
            return True
        if source != "go_frame_sync":
            return False
        if bool(getattr(sync, "go_operational_active", False)):
            return True
        period_authority = str(getattr(sync, "period_authority", "") or "")
        sync_authority = str(getattr(sync, "sync_authority", "") or "")
        return period_authority == "go_refined" or sync_authority == "go_runtime"

    def get_stage3_live_sync_state(self, iid: int) -> LiveSyncState | None:
        """Return the Stage 3-authoritative sync state for one IID.

        Stage 3 aircraft localisation consumes promoted authoritative sync
        states.  Python `multi_aircraft_burst` remains valid, and promoted Go
        runtime sync is included once operational authority is active.
        """
        sync = self._live_sync_states.get(iid)
        if not self._is_stage3_sync_authoritative(sync):
            return None
        return sync

    def get_all_stage3_live_sync_states(self) -> dict[int, LiveSyncState]:
        """Return a snapshot of Stage 3-authoritative sync states only."""
        return {
            iid: sync
            for iid, sync in self._live_sync_states.items()
            if self._is_stage3_sync_authoritative(sync)
        }

    def get_go_live_sync_state(self, iid: int) -> dict | None:
        """Return the compact mirrored Go sync state for one IID, or None."""
        state = self._go_sync_states_by_iid.get(iid)
        operational = self._go_operational_contract_by_iid.get(iid)
        contract_error = self._go_operational_contract_error_by_iid.get(iid)
        if state is None and operational is None and contract_error is None:
            return None
        result = dict(state or {})
        if operational is not None:
            result["operational_contract"] = dict(operational)
        if contract_error is not None:
            result["operational_contract_error"] = contract_error
        return result

    def get_all_go_live_sync_states(self) -> dict[int, dict]:
        """Return a snapshot of compact mirrored Go sync state for all IIDs."""
        iids = (
            set(self._go_sync_states_by_iid)
            | set(self._go_operational_contract_by_iid)
            | set(self._go_operational_contract_error_by_iid)
        )
        return {
            iid: self.get_go_live_sync_state(iid) or {}
            for iid in iids
        }

    def get_py_shadow_sync_state(self, iid: int) -> dict | None:
        """Return Python shadow refinement data for one IID, or None."""
        return self._py_shadow_sync_states.get(iid)

    def get_period_authority_transitions(self, iid: int) -> list[dict] | None:
        """Return period authority transition records for one IID, or None."""
        return self._period_authority_transitions.get(iid)

    def is_go_operational(self, iid: int) -> bool:
        """Return True if Go is the current operational period authority for this IID."""
        return bool(self._go_operational_by_iid.get(iid, False))

    def update_live_sync_state(self, iid: int, **kwargs) -> None:
        """Merge updated fields into an existing LiveSyncState (e.g. jitter from calibration)."""
        existing = self._live_sync_states.get(iid)
        if existing is None:
            return
        for key, value in kwargs.items():
            if hasattr(existing, key):
                object.__setattr__(existing, key, value)

    # ------------------------------------------------------------------
    # Stage 3: live detection buffer accessors
    # ------------------------------------------------------------------

    def get_stage3_detection_snapshot(
        self,
        max_age_s: float = 30.0,
        *,
        now_ts: float | None = None,
    ) -> Stage3DetectionSnapshot:
        """Build one immutable latest-detection index for a localisation cycle."""
        created_ts = time.time() if now_ts is None else float(now_ts)
        cutoff = created_ts - max_age_s
        with self._lock:
            use_go = bool(self._go_track_observations)
            source_snapshot = list(
                self._go_track_observations if use_go else self._live_detection_buffer
            )

        latest_by_target: dict[tuple[str, int], Stage3LiveDetection] = {}
        for entry in source_snapshot:
            entry_wall_ts = (
                float(entry["wall_ts"])
                if use_go
                else entry.wall_ts
            )
            if entry_wall_ts < cutoff:
                continue
            detection = (
                self._stage3_detection_from_go_observation(entry)
                if use_go
                else entry
            )
            if detection.icao is None:
                continue
            key = (detection.icao, detection.iid)
            previous = latest_by_target.get(key)
            if previous is None or detection.wall_ts > previous.wall_ts:
                latest_by_target[key] = detection

        return Stage3DetectionSnapshot(
            created_ts=created_ts,
            latest_by_target=MappingProxyType(latest_by_target),
            active_icaos=tuple(sorted({key[0] for key in latest_by_target})),
        )

    def get_recent_live_detections_for_iid(
        self,
        iid: int,
        max_age_s: float = 30.0,
    ) -> list[Stage3LiveDetection]:
        """Return recent live detections for one IID, newest first."""
        cutoff = time.time() - max_age_s
        go_snapshot = self._go_track_observation_snapshot()
        if go_snapshot:
            return [
                self._stage3_detection_from_go_observation(entry)
                for entry in reversed(go_snapshot)
                if int(entry["iid"]) == iid and float(entry["wall_ts"]) >= cutoff
            ]
        with self._lock:
            snapshot = list(self._live_detection_buffer)
        return [d for d in reversed(snapshot) if d.iid == iid and d.wall_ts >= cutoff]

    def get_recent_live_detections_for_icao(
        self,
        icao: str,
        max_age_s: float = 30.0,
    ) -> list[Stage3LiveDetection]:
        """Return recent live detections for one ICAO across all IIDs, newest first."""
        cutoff = time.time() - max_age_s
        go_snapshot = self._go_track_observation_snapshot()
        if go_snapshot:
            return [
                self._stage3_detection_from_go_observation(entry)
                for entry in reversed(go_snapshot)
                if entry.get("icao") == icao and float(entry["wall_ts"]) >= cutoff
            ]
        with self._lock:
            snapshot = list(self._live_detection_buffer)
        return [d for d in reversed(snapshot) if d.icao == icao and d.wall_ts >= cutoff]

    def get_recent_live_detections(
        self,
        iid_subset: set[int] | None = None,
        max_age_s: float = 30.0,
    ) -> list[Stage3LiveDetection]:
        """Return recent live detections, optionally filtered to a set of IIDs."""
        cutoff = time.time() - max_age_s
        go_snapshot = self._go_track_observation_snapshot()
        if go_snapshot:
            return [
                self._stage3_detection_from_go_observation(entry)
                for entry in reversed(go_snapshot)
                if float(entry["wall_ts"]) >= cutoff and (iid_subset is None or int(entry["iid"]) in iid_subset)
            ]
        with self._lock:
            snapshot = list(self._live_detection_buffer)
        return [
            d for d in reversed(snapshot)
            if d.wall_ts >= cutoff and (iid_subset is None or d.iid in iid_subset)
        ]

    def record_live_radar_detection(
        self,
        iid: int,
        icao: str | None,
        arrival_us: float,
        df: int,
        signal_dbfs: float | None,
        truth_lat: float | None = None,
        truth_lon: float | None = None,
        position_age_seconds: float | None = None,
        association_confidence: float = 1.0,
    ) -> None:
        """Explicitly record a Stage 3-usable live detection (called from external code)."""
        det = Stage3LiveDetection(
            iid=iid,
            icao=icao,
            arrival_us=arrival_us,
            wall_ts=time.time(),
            df=df,
            signal_dbfs=signal_dbfs,
            receiver_lat=self._receiver_lat,
            receiver_lon=self._receiver_lon,
            truth_lat=truth_lat,
            truth_lon=truth_lon,
            position_age_seconds=position_age_seconds,
            association_confidence=association_confidence,
        )
        with self._lock:
            self._live_detection_buffer.append(det)

    def update_coincident_location(
        self,
        iid: int,
        lat: float,
        lon: float,
        cep_m: float,
        n_pairs: int,
        source: str = "coincident_intersection",
    ) -> None:
        """Update the stored coincident-illumination position for an IID."""
        with self._lock:
            if iid not in self._models:
                self._models[iid] = RadarIID(iid=iid)
            model = self._models[iid]
            model.ci_lat = lat
            model.ci_lon = lon
            model.ci_cep_m = cep_m
            model.ci_source = source
            model.ci_n_pairs = n_pairs
            model.ci_last_updated = time.time()
            model.ci_valid = True
            model.ci_quality = "accepted"
            model.ci_provenance = {
                "solver_source": source,
                "n_pairs": n_pairs,
                "seed_source": "forward_model",
                "seed_config_epoch": model.fm_config_epoch,
                "seed_solve_epoch": model.fm_solve_epoch,
            }
            model.ci_config_epoch = model.position_config_epoch
            model.ci_solve_epoch += 1
        self._bootstrap_live_sync_from_recent_frame_if_possible(iid)

    # ------------------------------------------------------------------
    # SweepFrame building and reference aircraft selection
    # ------------------------------------------------------------------

    def build_sweep_frames(self, iid: int) -> list:
        """Return live accumulated SweepFrames for an IID.

        Frames are built in real time by _on_df11_frame_builder as each DF11
        arrives. This method returns them (including in-progress frame).
        """
        return self.get_sweep_frames(iid)

    def get_sweep_frames(self, iid: int) -> list:
        """Return live accumulated SweepFrames for an IID, including in-progress frame."""
        go_frames = list(self._go_sweep_frames_by_iid.get(iid, ()))
        if go_frames:
            return go_frames
        frames = list(self._live_completed_frames.get(iid, []))
        # Include the in-progress frame if any
        in_progress = self._live_frames.get(iid)
        if in_progress is not None:
            from .models import SweepFrame
            n_obs = len(in_progress.observations)
            n_aircraft = n_obs + 1
            quality = "good" if n_aircraft >= 4 else ("marginal" if n_aircraft >= 3 else "insufficient")
            if n_aircraft >= 3:
                # Use the next counter value (not yet incremented) so this synthetic
                # frame never collides with any completed frame.
                in_progress_index = self._live_frame_counters.get(iid, 0)
                frames.append(SweepFrame(
                    frame_index=in_progress_index,
                    sweep_start_us=in_progress.ref_arrival_us,
                    ref_icao=in_progress.ref_icao,
                    ref_lat=in_progress.ref_lat,
                    ref_lon=in_progress.ref_lon,
                    ref_arrival_us=in_progress.ref_arrival_us,
                    observations=list(in_progress.observations),
                    quality=quality,
                    period_s=None,
                ))
        return frames

    @staticmethod
    def _frame_observation_payload(obs, period_s: float | None, ref_arrival_us: float) -> dict:
        dt_us = obs.arrival_us - ref_arrival_us
        dt_s = dt_us / 1_000_000.0
        if period_s and period_s > 0:
            observed_phase = ((dt_s / period_s) * 360.0) % 360.0
        else:
            observed_phase = None
        return {
            "icao": obs.icao,
            "lat": round(obs.lat, 6),
            "lon": round(obs.lon, 6),
            "arrival_us": obs.arrival_us,
            "observed_phase_deg": round(observed_phase, 2) if observed_phase is not None else None,
            "interpolated": obs.interpolated,
        }

    def _build_live_sweep_frame_summary_payload_locked(self, iid: int, model: RadarIID | None) -> dict:
        go_frames = list(self._go_sweep_frames_by_iid.get(iid, ()))
        completed = go_frames if go_frames else list(self._live_completed_frames.get(iid, []))
        in_progress = None if go_frames else self._live_frames.get(iid)
        latest_arrival_us = self._iid_latest_arrival_us.get(iid)
        if latest_arrival_us is None:
            latest_arrival_us = self._iid_events[-1][0] if self._iid_events else None
        out_frames: list[dict] = []

        for frame in completed:
            out_frames.append({
                "frame_index": frame.frame_index,
                "sweep_start_us": frame.sweep_start_us,
                "ref_icao": frame.ref_icao,
                "ref_lat": round(frame.ref_lat, 6),
                "ref_lon": round(frame.ref_lon, 6),
                "ref_arrival_us": frame.ref_arrival_us,
                "period_s": frame.period_s,
                "quality": frame.quality,
                "n_aircraft": 1 + len(frame.observations),
                "observations": [
                    self._frame_observation_payload(obs, frame.period_s, frame.ref_arrival_us)
                    for obs in frame.observations
                ],
            })

        if in_progress is not None:
            n_aircraft = 1 + len(in_progress.observations)
            if n_aircraft >= 3:
                quality = "good" if n_aircraft >= 4 else "marginal"
                in_progress_index = self._live_frame_counters.get(iid, 0)
                out_frames.append({
                    "frame_index": in_progress_index,
                    "sweep_start_us": in_progress.ref_arrival_us,
                    "ref_icao": in_progress.ref_icao,
                    "ref_lat": round(in_progress.ref_lat, 6),
                    "ref_lon": round(in_progress.ref_lon, 6),
                    "ref_arrival_us": in_progress.ref_arrival_us,
                    "period_s": None,
                    "quality": quality,
                    "n_aircraft": n_aircraft,
                    "observations": [
                        self._frame_observation_payload(obs, None, in_progress.ref_arrival_us)
                        for obs in in_progress.observations
                    ],
                })

        return {
            "iid": iid,
            "n_frames": len(out_frames),
            "frames": out_frames,
            "latest_arrival_us": latest_arrival_us,
            "last_updated": model.last_updated if model is not None else None,
        }

    def get_sweep_frame_summary_payload(self, iid: int) -> dict:
        """Return cached lightweight SweepFrame JSON for live UI transport."""
        with self._lock:
            model = self._models.get(iid)
            go_frames = list(self._go_sweep_frames_by_iid.get(iid, ()))
            if go_frames:
                signature = (
                    "go",
                    self._go_sweep_frames_revision.get(iid, 0),
                    self._iid_latest_arrival_us.get(iid),
                    model.last_updated if model is not None else None,
                )
            else:
                completed = self._live_completed_frames.get(iid)
                in_progress = self._live_frames.get(iid)
                frame_counter = self._live_frame_counters.get(iid, 0)
                completed_len = len(completed) if completed is not None else 0
                first_completed = completed[0].frame_index if completed_len > 0 else None
                last_completed = completed[-1].frame_index if completed_len > 0 else None
                in_progress_signature = None
                if in_progress is not None:
                    in_progress_signature = (
                        in_progress.ref_icao,
                        round(float(in_progress.ref_arrival_us), 3),
                        len(in_progress.observations),
                        tuple(
                            (
                                obs.icao,
                                round(float(obs.arrival_us), 3),
                                round(float(obs.lat), 6),
                                round(float(obs.lon), 6),
                                bool(obs.interpolated),
                            )
                            for obs in in_progress.observations
                        ),
                    )
                signature = (
                    "python",
                    frame_counter,
                    completed_len,
                    first_completed,
                    last_completed,
                    in_progress_signature,
                    self._iid_latest_arrival_us.get(iid),
                    model.last_updated if model is not None else None,
                )
            cached = self._live_sweep_frame_summary_cache.get(iid)
            if cached is not None and self._live_sweep_frame_summary_signature.get(iid) == signature:
                self._live_sweep_frame_summary_last_cache_hit[iid] = True
                return cached

            revision = self._live_sweep_frame_summary_revision.get(iid, 0) + 1
            payload = self._build_live_sweep_frame_summary_payload_locked(iid, model)
            payload["transport"] = {
                "cached": False,
                "source": "live_sweep_frame_summary_cache",
                "revision": revision,
            }
            self._live_sweep_frame_summary_cache[iid] = payload
            self._live_sweep_frame_summary_signature[iid] = signature
            self._live_sweep_frame_summary_revision[iid] = revision
            self._live_sweep_frame_summary_last_cache_hit[iid] = False
            return payload

    def get_sweep_frame_summary_revision(self, iid: int) -> int:
        with self._lock:
            return int(self._live_sweep_frame_summary_revision.get(iid, 0))

    def get_sweep_frame_summary_last_cache_hit(self, iid: int) -> bool:
        with self._lock:
            return bool(self._live_sweep_frame_summary_last_cache_hit.get(iid, False))

    def get_reference_aircraft(self, iid: int) -> dict:
        """Return current reference aircraft selection state."""
        go_ref = self._go_reference_aircraft_by_iid.get(iid)
        if go_ref is not None:
            return dict(go_ref)
        model = self._models.get(iid)
        if model is None:
            return {"status": "NO_MODEL"}

        ref = model.reference_aircraft
        if ref is None or ref.ref_icao is None:
            return {
                "status": "NOT_SELECTED",
                "reason": "No reference aircraft selected yet",
            }

        return {
            "status": "SELECTED",
            "ref_icao": ref.ref_icao,
            "ref_score": ref.ref_score,
            "ref_since_sweep": ref.ref_since_sweep,
            "hysteresis_margin": ref.hysteresis_margin,
            "challengers": ref.challengers,
        }

    def set_reference_aircraft_override(self, iid: int, icao: Optional[str]) -> bool:
        """Set or clear the manual reference aircraft override.

        When set, the next FM run will use this ICAO as the reference instead of
        auto-selecting based on score. The override is cleared after each FM run.
        """
        model = self._models.get(iid)
        if model is None:
            return False
        model.reference_aircraft_override = icao
        return True

    def get_pipeline_health(self, iid: int, sweep_frames: list | None = None) -> dict:
        """Return 5-stage pipeline health for an IID."""
        model = self._models.get(iid)
        if model is None:
            return {
                "stages": {
                    "period": {"status": "not_started", "detail": "No model for this IID"},
                    "reference": {"status": "not_started", "detail": ""},
                    "frames": {"status": "not_started", "detail": ""},
                    "scoring": {"status": "not_started", "detail": ""},
                    "optimisation": {"status": "not_started", "detail": ""},
                }
            }

        # Stage 1: Period
        if model.period_s is not None:
            n_icaos = model.rotation_model.n_qualifying if model.rotation_model else 0
            period_status = "working"
            period_detail = f"{model.period_s:.3f}s from {n_icaos} aircraft"
        else:
            period_status = "accumulating"
            period_detail = "Period not yet established"

        # Stage 2: Reference
        ref = model.reference_aircraft
        if ref and ref.ref_icao:
            ref_status = "working"
            ref_detail = f"{ref.ref_icao} stable since sweep #{ref.ref_since_sweep}"
        elif model.period_s is not None:
            ref_status = "accumulating"
            ref_detail = "Waiting for enough bursts per aircraft"
        else:
            ref_status = "not_started"
            ref_detail = "No period established yet"

        # Stage 3: Frames
        if sweep_frames is None:
            sweep_frames = self.get_sweep_frames(iid)
        n_frames = len(sweep_frames)
        n_good = sum(1 for f in sweep_frames if f.quality == "good")
        if n_frames > 0:
            frames_status = "working"
            frames_detail = f"{n_frames} frames ({n_good} good)"
        elif model.period_s is not None:
            frames_status = "accumulating"
            frames_detail = "Building sweep frames from burst data"
        else:
            frames_status = "not_started"
            frames_detail = "No period established"

        # Stage 4: Scoring
        if model.airport_hypothesis:
            top = model.airport_hypothesis[0] if model.airport_hypothesis else None
            scoring_status = "working"
            scoring_detail = f"Best: {top.get('airport_icao', '?')} score={top.get('score', 0):.1f}" if top else "Scored"
        elif n_frames > 0:
            scoring_status = "accumulating"
            scoring_detail = "Airport hypothesis not yet run"
        else:
            scoring_status = "not_started"
            scoring_detail = "No frames to score"

        # Stage 5: Optimisation
        if model.fm_lat is not None and model.fm_lon is not None:
            opt_status = "working"
            opt_detail = f"({model.fm_lat:.4f}, {model.fm_lon:.4f}) CEP {model.fm_cep_m:.0f}m" if model.fm_cep_m else "Position estimated"
        elif scoring_status == "working":
            opt_status = "accumulating"
            opt_detail = "Optimisation not yet run"
        else:
            opt_status = "not_started"
            opt_detail = ""

        return {
            "stages": {
                "period": {"status": period_status, "detail": period_detail},
                "reference": {"status": ref_status, "detail": ref_detail},
                "frames": {"status": frames_status, "detail": frames_detail},
                "scoring": {"status": scoring_status, "detail": scoring_detail},
                "optimisation": {"status": opt_status, "detail": opt_detail},
            }
        }

    def get_live_frame_counts(self, iid: int) -> dict[str, int]:
        """Return cheap live SweepFrame counts without materialising frame payloads."""
        with self._lock:
            completed = list(self._live_completed_frames.get(iid, []))
            in_progress = self._live_frames.get(iid)

        n_frames = len(completed)
        n_good = sum(1 for frame in completed if getattr(frame, "quality", None) == "good")
        n_marginal = sum(1 for frame in completed if getattr(frame, "quality", None) == "marginal")

        if in_progress is not None:
            n_aircraft = 1 + len(getattr(in_progress, "observations", []))
            if n_aircraft >= 3:
                n_frames += 1
                if n_aircraft >= 4:
                    n_good += 1
                else:
                    n_marginal += 1

        return {
            "n_frames": n_frames,
            "n_good": n_good,
            "n_marginal": n_marginal,
            "n_usable": n_good + n_marginal,
        }

    @staticmethod
    def _summarise_burst_records_by_icao(records: list[BurstRecord]) -> dict:
        counts: dict[str, int] = {}
        for rec in records:
            counts[rec.icao] = counts.get(rec.icao, 0) + 1
        per_icao = sorted(counts.values())
        if not per_icao:
            return {
                "icaos": 0,
                "min": 0,
                "median": 0.0,
                "max": 0,
                "reference_eligible": 0,
            }
        return {
            "icaos": len(per_icao),
            "min": per_icao[0],
            "median": statistics.median(per_icao),
            "max": per_icao[-1],
            "reference_eligible": sum(1 for c in per_icao if c >= MIN_BURSTS),
        }

    @staticmethod
    def _retained_span_s(records: list[BurstRecord]) -> float:
        if len(records) < 2:
            return 0.0
        return max(0.0, (records[-1].centroid_us - records[0].centroid_us) / 1_000_000.0)

    def get_live_pipeline_debug(self, iid: int) -> dict:
        """Compact per-IID live pipeline diagnostics for frame/sync debugging."""
        with self._lock:
            model = self._models.get(iid)
            sync = self._live_sync_states.get(iid)
            open_frame = self._live_frames.get(iid)
            timeline_obs = list(self._live_burst_timeline_obs.get(iid, []))
            aligned_obs = list(self._live_aligned_burst_obs.get(iid, []))
            completed = list(self._live_completed_frames.get(iid, []))
            burst_records = list(self._burst_records.get(iid, []))
            last_arrival = dict(self._live_last_arrival.get(iid, {}))
            go_injected = self._radar_core_frames_injected_by_iid.get(iid, 0)
            python_finalized = self._python_frames_finalized_by_iid.get(iid, 0)
            latest_arrival_us = self._iid_latest_arrival_us.get(iid)
            burst_dynamic_cap = self._burst_record_dynamic_cap_by_iid.get(iid, _BURST_RECORDS_MIN_PER_IID)
            burst_cap_hits = self._burst_record_cap_hits_by_iid.get(iid, 0)
            burst_last_active = self._burst_record_last_active_aircraft_by_iid.get(iid, 0)
            analysis_dynamic_cap = self._rotation_analysis_dynamic_cap_by_iid.get(iid, _ROTATION_ANALYSIS_MIN_EVENTS_PER_IID)
            analysis_cap_hits = self._rotation_analysis_cap_hits_by_iid.get(iid, 0)
            analysis_last_active = self._rotation_analysis_last_active_aircraft_by_iid.get(iid, 0)

        has_period = bool(model is not None and model.period_s is not None)
        reference_icao = None
        if model is not None and model.reference_aircraft is not None:
            reference_icao = model.reference_aircraft.ref_icao
        if reference_icao is None and model is not None and model.reference_aircraft_override is not None:
            reference_icao = model.reference_aircraft_override
        has_reference_icao = bool(reference_icao)

        open_frame_n_aircraft = 0
        open_frame_ref_icao = None
        if open_frame is not None:
            open_frame_ref_icao = open_frame.ref_icao
            open_frame_n_aircraft = 1 + len(getattr(open_frame, "observations", []))

        timeline_count = len(timeline_obs)
        aligned_count = len(aligned_obs)
        completed_count = len(completed)
        sync_state_present = sync is not None
        sync_state_usable = bool(sync is not None and sync.usable)
        snapshot_observations_count = 0
        if sync_state_present:
            snapshot_observations_count = timeline_count if timeline_count > 0 else aligned_count

        if not sync_state_present:
            snapshot_empty_reason = "sync_state_absent"
        elif (timeline_count + aligned_count) <= 0:
            snapshot_empty_reason = "no_timeline_or_aligned_observations"
        else:
            snapshot_empty_reason = None

        now_us = float(latest_arrival_us) if latest_arrival_us is not None else 0.0
        if now_us > 0:
            cutoff_us = now_us - (_ACTIVE_AIRCRAFT_LOOKBACK_S * 1_000_000.0)
            active_aircraft_est = sum(1 for ts in last_arrival.values() if ts >= cutoff_us)
        else:
            active_aircraft_est = len(last_arrival)
        if active_aircraft_est <= 0:
            active_aircraft_est = len({rec.icao for rec in burst_records})
        active_aircraft_est = max(active_aircraft_est, 0)

        burst_summary = self._summarise_burst_records_by_icao(burst_records)
        dominant_family_count = 0
        if model is not None and getattr(model, "rotation_model", None) is not None:
            dominant_family_count = len(getattr(model.rotation_model, "folded", {}) or {})
        reference_selection_sparse = bool(
            has_period
            and not has_reference_icao
            and burst_summary.get("reference_eligible", 0) <= 0
        )
        frame_bootstrap_sparse = bool(
            has_period
            and completed_count <= 0
            and burst_summary.get("median", 0.0) < MIN_BURSTS
        )

        return {
            "iid": iid,
            "rotation_status": model.status if model is not None else None,
            "period_s": model.period_s if model is not None else None,
            "has_period": has_period,
            "reference_icao": reference_icao,
            "has_reference_icao": has_reference_icao,
            "sync_state_present": sync_state_present,
            "sync_state_usable": sync_state_usable,
            "sync_state_source": sync.source if sync is not None else None,
            "sync_quality": sync.sync_quality if sync is not None else None,
            "open_frame": open_frame is not None,
            "open_frame_ref_icao": open_frame_ref_icao,
            "open_frame_n_aircraft": open_frame_n_aircraft,
            "timeline_observation_count": timeline_count,
            "aligned_observation_count": aligned_count,
            "completed_frame_count": completed_count,
            "go_frames_injected_count": go_injected,
            "go_frames_enabled": self._radar_core_frames_enabled,
            "go_frames_injected_total": self._radar_core_frames_injected,
            "go_frame_inject_errors_total": self._radar_core_frame_inject_errors,
            "frame_path_mode": (
                "go_authoritative"
                if self._radar_core_frames_enabled else
                "python_builder_authoritative"
            ),
            "python_builder_active": not self._radar_core_frames_enabled,
            "python_builder_status": (
                "suppressed_by_go_frames"
                if self._radar_core_frames_enabled else
                "active"
            ),
            "python_builder_frames_finalized_legacy_count": python_finalized,
            "python_builder_frames_finalized_legacy_total": self._python_frames_finalized_total,
            "latest_arrival_us": latest_arrival_us,
            "sync_snapshot_observations_count": snapshot_observations_count,
            "sync_snapshot_empty_reason": snapshot_empty_reason,
            "retained_state": {
                "active_aircraft_estimate": active_aircraft_est,
                "burst_records_total": len(burst_records),
                "burst_records_retained_span_s": self._retained_span_s(burst_records),
                "burst_records_dynamic_cap": burst_dynamic_cap,
                "burst_records_cap_hit": len(burst_records) >= burst_dynamic_cap,
                "burst_records_cap_hits_total": burst_cap_hits,
                "burst_records_last_active_aircraft": burst_last_active,
                "burst_records_per_icao": burst_summary,
                "rotation_analysis_dynamic_cap": analysis_dynamic_cap,
                "rotation_analysis_cap_hits_total": analysis_cap_hits,
                "rotation_analysis_last_active_aircraft": analysis_last_active,
                "reference_eligible_aircraft_count": burst_summary.get("reference_eligible", 0),
                "dominant_family_aircraft_count": dominant_family_count,
                "reference_selection_sparse_history": reference_selection_sparse,
                "frame_bootstrap_sparse_history": frame_bootstrap_sparse,
                "aligned_observation_count": aligned_count,
                "timeline_observation_count": timeline_count,
                "aligned_retained_span_s": self._summarise_live_sync_observation_buffer(
                    aligned_obs, self._MULTI_SYNC_OBS_MAX
                )["retained_duration_s"],
                "timeline_retained_span_s": self._summarise_live_sync_observation_buffer(
                    timeline_obs, self._BURST_SYNC_TIMELINE_OBS_MAX
                )["retained_duration_s"],
            },
        }

    def reset_forward_model(self, iid: int) -> bool:
        """Clear forward-model state for one IID (position, hypothesis, convergence).

        Must acquire the lock to race with update_forward_model_location().
        """
        with self._lock:
            model = self._models.get(iid)
            if model is None:
                return False
            model.fm_lat = None
            model.fm_lon = None
            model.fm_cep_m = None
            model.fm_source = None
            model.fm_n_observations = 0
            model.fm_window_s = 0.0
            model.fm_valid = False
            model.fm_quality = "reset"
            model.fm_updated_ts = None
            model.fm_provenance = {"reason": "operator_reset"}
            if model.fm_config_epoch is not None:
                model.fm_retired_config_epoch = int(model.fm_config_epoch)
                self._retired_go_fm_epochs_by_iid.setdefault(iid, set()).add(
                    int(model.fm_config_epoch)
                )
            model.position_config_epoch = max(
                int(model.position_config_epoch) + 1,
                time.time_ns(),
            )
            model.ci_lat = None
            model.ci_lon = None
            model.ci_cep_m = None
            model.ci_source = None
            model.ci_n_pairs = 0
            model.ci_last_updated = None
            model.ci_valid = False
            model.ci_quality = "reset"
            model.ci_provenance = {"reason": "operator_reset"}
            if model.ci_config_epoch is not None:
                model.ci_retired_config_epoch = int(model.ci_config_epoch)
            model.ci_config_epoch = None
            model.ci_solve_epoch = 0
            model.airport_hypothesis = []
            model.fm_convergence_history = []
            model.fm_last_run = None
            model.fm_coincident_validation = None
            self._go_fm_states.pop(iid, None)
            self._go_fm_pipeline_stats.pop(iid, None)
            if iid in self._go_frame_positions:
                del self._go_frame_positions[iid]
                self._go_frame_positions_revision[iid] = self._go_frame_positions_revision.get(iid, 0) + 1
        if self.radar_core_reset_sink is not None:
            self.radar_core_reset_sink(iid)
        return True
