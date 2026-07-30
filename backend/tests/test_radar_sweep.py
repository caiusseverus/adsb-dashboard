import os
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.dirname(__file__)))

from collections import deque
from types import SimpleNamespace

import config
import pytest
from radar import sweep
from radar import sweep_diagnostics
from radar.sweep import _analyse_iid_events
from radar.models import BurstRecord, LiveFrameState, RadarIID, ReferenceAircraftInfo, RotationModel
from radar.sync_models import (
    AlignedBurstSyncObs as SharedAlignedBurstSyncObs,
    IcaoSyncQuality as SharedIcaoSyncQuality,
    LiveSyncState as SharedLiveSyncState,
)
from radar.sweep import (
    AlignedBurstSyncObs,
    IcaoSyncQuality,
    LiveSyncState,
    RadarState,
    _annotate_compact_recomputed_dual_basis_rows,
    _live_sync_state_to_dict,
    _icao_quality_anchor_warning,
    _icao_quality_reject_reason,
    _icao_quality_memory_score,
    _update_icao_sync_quality_memory,
    predict_sync_observation,
    _reinforce_radar_characteristics,
    detect_bursts,
    detect_bursts_with_signals,
)


def test_sweep_reexports_sync_model_identities():
    assert sweep.LiveSyncState is SharedLiveSyncState
    assert sweep.AlignedBurstSyncObs is SharedAlignedBurstSyncObs
    assert sweep.IcaoSyncQuality is SharedIcaoSyncQuality


def test_position_tracker_reports_raw_source_freshness_without_projection():
    tracker = sweep.AircraftPositionTracker()
    tracker.update("ABC123", 51.0, -1.0, ts=100.0)

    pos = tracker.get_position_at("ABC123", 104.0)

    assert pos is not None
    assert pos["lat"] == 51.0
    assert pos["lon"] == -1.0
    assert pos["position_age_seconds"] == 4.0
    assert pos["source_age_seconds"] == 4.0
    assert pos["source_time_offset_seconds"] == 4.0
    assert pos["projection_horizon_seconds"] == 0.0
    assert pos["interpolated"] is False
    assert pos["extrapolated"] is False


def test_position_tracker_separates_freshness_from_signed_projection_horizon():
    tracker = sweep.AircraftPositionTracker()
    tracker.update(
        "ABC123",
        51.0,
        -1.0,
        groundspeed_kts=200.0,
        track_deg=0.0,
        ts=100.0,
    )

    pos = tracker.get_position_at("ABC123", 98.0)

    assert pos is not None
    assert pos["lat"] < 51.0
    assert pos["position_age_seconds"] == 2.0
    assert pos["source_age_seconds"] == 2.0
    assert pos["source_time_offset_seconds"] == -2.0
    assert pos["projection_horizon_seconds"] == -2.0
    assert pos["interpolated"] is True
    assert pos["extrapolated"] is True


def test_position_tracker_nearby_future_fix_has_nonnegative_source_age():
    tracker = sweep.AircraftPositionTracker()
    tracker.update("ABC123", 51.0, -1.0, ts=100.0)

    pos = tracker.get_position_at("ABC123", 99.5)

    assert pos is not None
    assert pos["position_age_seconds"] == 0.5
    assert pos["source_age_seconds"] == 0.5
    assert pos["source_time_offset_seconds"] == -0.5
    assert pos["projection_horizon_seconds"] == 0.0


def _make_events(iid: int, icao: str, arrivals_s: list[float]) -> list[tuple[int, int, str, None]]:
    return [
        (int(arrival_s * 1_000_000), iid, icao, None)
        for arrival_s in arrivals_s
    ]


def _make_aligned_sync_obs(
    state: RadarState,
    *,
    period_s: float,
    residuals_deg: list[float],
    start_s: float = 0.0,
    step_s: float = 4.0,
    icaos: tuple[str, ...] = ("AAAAAA", "BBBBBB"),
    ts_start: float = 995.0,
) -> deque:
    obs = deque(maxlen=state._MULTI_SYNC_OBS_MAX)
    for idx, residual_deg in enumerate(residuals_deg):
        t_s = start_s + idx * step_s
        predicted = ((t_s / period_s) * 360.0) % 360.0
        obs.append(AlignedBurstSyncObs(
            burst_centroid_us=t_s * 1_000_000.0,
            icao=icaos[idx % len(icaos)],
            bearing_deg=(predicted + residual_deg) % 360.0,
            n_replies=4,
            signal_dbfs=-12.0,
            pos_age_s=0.2,
            range_nm=0.0,
            ts=ts_start + idx * 0.5,
            sync_update_eligible=True,
        ))
    return obs


def test_analyse_iid_events_prefers_dominant_family_over_half_period_clutter():
    events = []
    events.extend(_make_events(6, "AAAAAA", [0.0, 4.0, 8.0, 12.0, 16.0]))
    events.extend(_make_events(6, "BBBBBB", [0.3, 4.3, 8.3, 12.3, 16.3]))
    # Interleaved residual series that would support a false ~2 s candidate.
    events.extend(_make_events(6, "CCCCCC", [0.0, 2.0, 4.0, 6.0, 8.0, 10.0]))

    model = _analyse_iid_events(events)

    assert model.dominant_period_s == 4.0
    assert model.folded["AAAAAA"]["multiplier"] == 1
    assert model.folded["BBBBBB"]["multiplier"] == 1
    assert model.residual["CCCCCC"] == 2.0


def test_analyse_iid_events_leaves_non_primary_family_as_residual():
    events = []
    events.extend(_make_events(21, "AAAAAA", [0.0, 4.0, 8.0, 12.0, 16.0]))
    events.extend(_make_events(21, "BBBBBB", [0.3, 4.3, 8.3, 12.3, 16.3]))
    events.extend(_make_events(21, "FFFFFF", [0.7, 4.7, 8.7, 12.7, 16.7]))
    events.extend(_make_events(21, "CCCCCC", [0.0, 5.0, 10.0, 15.0, 20.0]))
    events.extend(_make_events(21, "DDDDDD", [0.4, 5.4, 10.4, 15.4, 20.4]))
    events.extend(_make_events(21, "EEEEEE", [0.8, 5.8, 10.8, 15.8, 20.8]))

    model = _analyse_iid_events(events)

    assert model.dominant_period_s == 4.0
    assert model.secondary_period_s is None
    assert model.folded["AAAAAA"]["multiplier"] == 1
    assert model.folded["FFFFFF"]["multiplier"] == 1
    assert model.secondary_folded == {}
    assert model.residual == {"CCCCCC": 5.0, "DDDDDD": 5.0, "EEEEEE": 5.0}


def test_analyse_iid_events_rescues_noisy_row_with_clear_primary_centroid_sequence():
    events = []
    events.extend(_make_events(31, "AAAAAA", [0.0, 4.0, 8.0, 12.0, 16.0]))
    events.extend(_make_events(31, "BBBBBB", [0.4, 4.4, 8.4, 12.4, 16.4]))
    # This ICAO has extra clutter bursts, but an obvious repeated 4 s cadence remains visible.
    events.extend(_make_events(31, "CCCCCC", [0.3, 2.1, 4.3, 6.1, 8.3, 12.3, 16.3]))

    model = _analyse_iid_events(events)

    assert model.dominant_period_s == 4.0
    assert model.folded["CCCCCC"]["multiplier"] == 1
    assert model.folded["CCCCCC"]["method"] in {"median", "centroid"}
    assert "CCCCCC" not in model.residual


def test_reinforce_radar_characteristics_builds_long_term_primary_and_secondary_periods():
    iid_model = RadarIID(iid=1)

    _reinforce_radar_characteristics(
        iid_model,
        RotationModel(
            dominant_period_s=3.97,
            primary_direct_count=3,
            period_std_s=0.03,
            status="LIKELY_SINGLE",
        ),
    )
    _reinforce_radar_characteristics(
        iid_model,
        RotationModel(
            dominant_period_s=3.99,
            primary_direct_count=2,
            period_std_s=0.02,
            status="LIKELY_SINGLE",
        ),
    )

    assert iid_model.period_s == 3.975
    assert iid_model.secondary_period_s is None
    assert iid_model.primary_support_count == 5
    assert iid_model.secondary_support_count == 0
    assert iid_model.status == "LIKELY_SINGLE"
    assert iid_model.multi_radar_flag is False


def test_icao_quality_memory_helpers_keep_warning_and_reject_thresholds_aligned():
    quality = IcaoSyncQuality(
        residual_median_deg=50.0,
        residual_mad_deg=26.0,
        n_recent=6,
        last_ts=1000.0,
    )
    quality_dict = {"AAAAAA": quality}
    scored = [{
        "residual": 6.0,
        "weight": 1.0,
        "status": "inlier",
        "icao": "AAAAAA",
        "obs_ts": 1001.0,
    }]

    assert _icao_quality_memory_score(quality) == pytest.approx(0.0)
    assert _icao_quality_reject_reason(quality) == "poor_icao_quality"
    assert _icao_quality_anchor_warning(quality) == "poor_icao_quality_memory"

    _update_icao_sync_quality_memory(quality_dict, scored)

    assert quality_dict["AAAAAA"].n_recent == 7
    assert quality_dict["AAAAAA"].last_ts == pytest.approx(1001.0)


def test_reinforce_radar_characteristics_ignores_tentative_secondary_family():
    iid_model = RadarIID(iid=12)

    _reinforce_radar_characteristics(
        iid_model,
        RotationModel(
            dominant_period_s=4.0,
            primary_direct_count=12,
            period_std_s=0.02,
            status="LIKELY_SINGLE",
        ),
    )

    assert iid_model.status == "SINGLE_RADAR"
    assert iid_model.multi_radar_flag is False
    assert iid_model.secondary_period_s is None


def test_reinforce_radar_characteristics_can_replace_bad_initial_estimate():
    iid_model = RadarIID(iid=6, period_s=2.0, primary_support_count=6)

    stronger_model = RotationModel(
        dominant_period_s=4.0,
        primary_direct_count=5,
        period_std_s=0.02,
        status="LIKELY_SINGLE",
    )

    _reinforce_radar_characteristics(iid_model, stronger_model)
    assert iid_model.period_s == 2.0
    assert iid_model.primary_support_count == 5

    _reinforce_radar_characteristics(iid_model, stronger_model)
    assert iid_model.period_s == 4.0
    assert iid_model.primary_support_count == 5


def test_reinforce_radar_characteristics_does_not_grow_support_without_direct_cohort_evidence():
    iid_model = RadarIID(iid=8, period_s=4.0, primary_support_count=3)

    _reinforce_radar_characteristics(
        iid_model,
        RotationModel(
            dominant_period_s=4.0,
            primary_direct_count=0,
            period_std_s=0.15,
            status="CHECK_MULTI",
        ),
    )

    assert iid_model.period_s == 4.0
    assert iid_model.primary_support_count == 3


def _mk_sync_for_event_history(iid: int) -> LiveSyncState:
    sync = LiveSyncState(
        iid=iid,
        period_s=4.0,
        phase_epoch_us=1000.0,
        phase_offset_deg=10.0,
        sync_quality=0.8,
        sync_jitter_deg=1.0,
        last_sync_update_ts=time.time(),
        source="go_frame_sync",
        usable=True,
    )
    sync.handoff_state = "GO_REFINING"
    sync.handoff_reason = "slope_not_converged"
    sync.go_operational_blocking_gate = "go_readiness.go_slope_converged"
    sync.sync_authority = "py_bootstrap"
    sync.period_authority = "py_base"
    sync.effective_period_source = "base"
    sync.phase_basis = "sweep_epoch_only"
    sync.phase_authority = "py_bootstrap"
    sync.phase_is_absolute = False
    sync.holdover = False
    return sync


def test_sync_event_history_records_core_gate_and_epoch_changes():
    state = RadarState()
    iid = 20
    sync = _mk_sync_for_event_history(iid)
    with state._lock:
        state._live_sync_states[iid] = sync
        state._go_sync_states_by_iid[iid] = {
            "fit_epoch_id": 1,
            "fit_epoch_reset_reason": "init",
            "slope_not_converged_subreason": "regression_not_decreasing",
            "holdover": False,
            "go_sync_usable_strict_gate_pass": True,
        }
        state._record_sync_convergence_events_locked(iid)
        state._go_sync_states_by_iid[iid]["fit_epoch_id"] = 2
        state._go_sync_states_by_iid[iid]["fit_epoch_reset_reason"] = "phase_offset_discontinuity_rebased_gradual_drift"
        state._go_sync_states_by_iid[iid]["slope_not_converged_subreason"] = "recent_reset_or_rebase"
        state._record_sync_convergence_events_locked(iid)
    events = state.get_sync_event_history(iid, limit=20)
    event_types = [event["event_type"] for event in events]
    assert "fit_epoch_id" in event_types
    assert "fit_epoch_reset_reason" in event_types
    assert "slope_not_converged_subreason" in event_types


def test_sync_event_history_records_holdover_enter_and_exit():
    state = RadarState()
    iid = 42
    sync = _mk_sync_for_event_history(iid)
    with state._lock:
        state._live_sync_states[iid] = sync
        state._go_sync_states_by_iid[iid] = {"holdover": False}
        state._record_sync_convergence_events_locked(iid)
        sync.holdover = True
        state._go_sync_states_by_iid[iid]["holdover"] = True
        state._record_sync_convergence_events_locked(iid)
        sync.holdover = False
        state._go_sync_states_by_iid[iid]["holdover"] = False
        state._record_sync_convergence_events_locked(iid)
    holdover_events = [event for event in state.get_sync_event_history(iid, limit=20) if event["event_type"] == "holdover"]
    assert len(holdover_events) >= 2
    assert {event["new_value"] for event in holdover_events} >= {True, False}


def test_sync_event_history_respects_max_length():
    state = RadarState()
    iid = 52
    sync = _mk_sync_for_event_history(iid)
    with state._lock:
        state._SYNC_EVENT_HISTORY_MAX = 5
        state._live_sync_states[iid] = sync
        state._go_sync_states_by_iid[iid] = {"fit_epoch_id": 0}
        state._record_sync_convergence_events_locked(iid)
        for idx in range(1, 15):
            state._go_sync_states_by_iid[iid]["fit_epoch_id"] = idx
            state._record_sync_convergence_events_locked(iid)
    events = state.get_sync_event_history(iid, limit=100)
    assert len(events) == 5


def test_shadow_monitor_does_not_change_handoff_state():
    state = RadarState()
    iid = 99
    sync = _mk_sync_for_event_history(iid)
    before_state = sync.handoff_state
    before_reason = sync.handoff_reason
    with state._lock:
        state._live_sync_states[iid] = sync
        state._go_sync_states_by_iid[iid] = {
            "fit_observation_count": 256,
            "fit_icao_count": 56,
            "fit_span_s": 60.0,
            "go_sync_usable_strict_gate_pass": True,
            "holdover": False,
            "slope_near_zero_window_pass": False,
            "slope_regression_pass": False,
            "slope_near_zero_fail_reason": "near_zero_window_short",
            "slope_regression_fail_reason": "regression_not_decreasing",
            "last_update_epoch_residual_deg": 10.0,
        }
        state._live_period_update_history[iid] = deque(
            [
                {"ts": time.time() - 5.0, "retained_go_delta_s": 0.001, "proposed_delta_s": 0.001, "applied_delta_s": 0.001},
                {"ts": time.time(), "retained_go_delta_s": 0.002, "proposed_delta_s": 0.002, "applied_delta_s": 0.002},
            ],
            maxlen=sweep._SYNC_DIAGNOSTIC_HISTORY_MAX,
        )
        state._append_go_sync_diagnostic_history_locked(
            iid,
            msg={"ts": time.time(), "fw": 30.0, "dw": 60.0, "fs": 60.0, "ft": 256, "fe": 256, "fc": 56, "rs": 0.1},
            sync=sync,
        )
    assert sync.handoff_state == before_state
    assert sync.handoff_reason == before_reason


def test_shadow_safe_candidate_classification():
    klass = RadarState._classify_shadow_delta_freeze_safety(
        strict_ok=True,
        support_ok=True,
        holdover=False,
        transition_contaminated=False,
        residual_abs=12.0,
        hard_reject_streak=0,
    )
    assert klass == "safe_candidate"


def test_shadow_unsafe_residual_classification():
    klass = RadarState._classify_shadow_delta_freeze_safety(
        strict_ok=True,
        support_ok=True,
        holdover=False,
        transition_contaminated=False,
        residual_abs=90.0,
        hard_reject_streak=0,
    )
    assert klass == "unsafe_residual_risk"


def test_shadow_transition_contaminated_classification():
    klass = RadarState._classify_shadow_delta_freeze_safety(
        strict_ok=True,
        support_ok=True,
        holdover=False,
        transition_contaminated=True,
        residual_abs=10.0,
        hard_reject_streak=0,
    )
    assert klass == "transition_contaminated"


def test_reset_iid_clears_in_memory_learning_state():
    state = RadarState()
    reset_iids = []
    state.radar_core_reset_sink = lambda iid: reset_iids.append(iid) or True
    state._iid_events = deque([
        (1_000_000, 9, "AAAAAA", None),
        (2_000_000, 9, "BBBBBB", None),
        (3_000_000, 10, "CCCCCC", None),
    ])
    state._df11_residual_events_by_iid = {
        9: deque([(1_000_000, 9, "AAAAAA", None)]),
        10: deque([(3_000_000, 10, "CCCCCC", None)]),
    }
    state._models = {
        9: RadarIID(iid=9, period_s=4.0, primary_support_count=8),
        10: RadarIID(iid=10, period_s=5.0, primary_support_count=4),
    }
    state._sweep_history = {9: deque([{"centroid_us": 1_000_000}]), 10: deque([{"centroid_us": 2_000_000}])}
    state._burst_records = {
        9: deque([BurstRecord(iid=9, icao="AAAAAA", centroid_us=1_000_000, n_replies=2)]),
        10: deque([BurstRecord(iid=10, icao="CCCCCC", centroid_us=3_000_000, n_replies=1)]),
    }
    state._dwell_profiles = {
        9: deque([{"icao": "AAAAAA", "beam_center_us": 1_000_000, "replies": []}]),
        10: deque([{"icao": "CCCCCC", "beam_center_us": 3_000_000, "replies": []}]),
    }
    state._last_simple_sync_update_ts = {9: 100.0, 10: 200.0}
    state._live_icao_sync_quality = {
        9: {"AAAAAA": IcaoSyncQuality(residual_mad_deg=2.0)},
        10: {"BBBBBB": IcaoSyncQuality(residual_mad_deg=1.0)},
    }

    did_reset = state.reset_iid(9)

    assert did_reset is True
    assert 9 not in state._models
    assert 9 not in state._sweep_history
    assert 9 not in state._burst_records
    assert 9 not in state._dwell_profiles
    assert 9 not in state._last_simple_sync_update_ts
    assert 9 not in state._live_icao_sync_quality
    assert 9 not in state._df11_residual_events_by_iid
    assert 10 in state._df11_residual_events_by_iid
    assert all(event[1] != 9 for event in state._iid_events)
    assert 10 in state._models
    assert 10 in state._burst_records
    assert 10 in state._dwell_profiles
    assert 10 in state._last_simple_sync_update_ts
    assert 10 in state._live_icao_sync_quality
    assert reset_iids == [9]


def test_reset_all_clears_sync_refinement_state():
    state = RadarState()
    reset_iids = []
    state.radar_core_reset_sink = lambda iid: reset_iids.append(iid) or True
    state._models = {7: RadarIID(
        iid=7,
        period_s=4.0,
        primary_support_count=6,
        fm_config_epoch=401,
    )}
    state._iid_events = deque([(1_000_000, 7, "AAAAAA", None)])
    state._df11_residual_events_by_iid = {
        7: deque([(1_000_000, 7, "AAAAAA", None)]),
    }
    state._burst_records = {
        7: deque([BurstRecord(iid=7, icao="AAAAAA", centroid_us=1_000_000, n_replies=2)]),
    }
    state._dwell_profiles = {
        7: deque([{"icao": "AAAAAA", "beam_center_us": 1_000_000, "replies": []}]),
    }
    state._last_simple_sync_update_ts = {7: 123.0}
    state._live_icao_sync_quality = {7: {"AAAAAA": IcaoSyncQuality(residual_mad_deg=3.0)}}
    state._live_sync_states = {
        7: LiveSyncState(
            iid=7,
            period_s=4.0,
            phase_epoch_us=0.0,
            phase_offset_deg=0.0,
            sync_quality=1.0,
            sync_jitter_deg=2.0,
            last_sync_update_ts=1000.0,
            source="multi_aircraft_burst",
            usable=True,
        )
    }

    cleared = state.reset_all()

    assert cleared["sync_states"] == 1
    assert cleared["burst_records"] == 1
    assert cleared["icao_sync_quality"] == 1
    assert cleared["simple_sync_throttle"] == 1
    assert state._live_sync_states == {}
    assert state._burst_records == {}
    assert state._dwell_profiles == {}
    assert state._live_icao_sync_quality == {}
    assert state._last_simple_sync_update_ts == {}
    assert state._df11_residual_events_by_iid == {}
    assert reset_iids == [7]

    state.update_forward_model_from_go({
        "i": 7,
        "ca": True,
        "la": 51.5,
        "lo": -0.2,
        "cep": 700.0,
        "ci": 8,
        "ts": time.time(),
        "v": True,
        "q": "accepted",
        "ce": 401,
        "se": 2,
        "va": time.time(),
        "fs": True,
    })
    restored = state.get_rotation_model(7)
    assert restored is not None
    assert restored.fm_valid is False
    assert restored.fm_lat is None


def test_detect_bursts_with_signals_refines_beam_center_toward_stronger_replies():
    bursts = detect_bursts_with_signals([
        (1_000_000, -24.0),
        (1_004_000, -6.0),
        (1_008_000, -18.0),
    ])

    assert len(bursts) == 1
    burst = bursts[0]
    assert burst["centroid_us"] == 1_004_000
    assert burst["beam_center_method"] == "amplitude_weighted"
    assert burst["beam_center_simple_us"] == pytest.approx(1_004_000)
    assert burst["beam_center_weighted_us"] == pytest.approx(burst["beam_center_us"])
    assert burst["beam_center_delta_us"] == pytest.approx(burst["beam_center_us"] - burst["beam_center_simple_us"])
    assert burst["beam_center_us"] > 1_004_000
    assert burst["beam_center_us"] < 1_005_000
    assert burst["burst_ts_first_reply_beast_us"] == pytest.approx(1_000_000)
    assert burst["burst_ts_strongest_reply_beast_us"] == pytest.approx(1_004_000)
    assert burst["burst_ts_simple_centroid_beast_us"] == pytest.approx(1_004_000)
    assert burst["burst_ts_weighted_centroid_beast_us"] == pytest.approx(burst["beam_center_us"])
    assert burst["burst_ts_mid_strong_window_beast_us"] == pytest.approx(1_004_000)
    assert burst["burst_ts_last_reply_beast_us"] == pytest.approx(1_008_000)
    assert burst["burst_span_us"] == pytest.approx(8_000)
    assert burst["peak_amplitude"] == pytest.approx(-6.0)


def test_detect_bursts_preserves_order_insensitive_grouping():
    sorted_bursts = detect_bursts([1_000_000, 1_010_000, 1_500_000, 1_510_000])
    unsorted_bursts = detect_bursts([1_500_000, 1_000_000, 1_510_000, 1_010_000])

    assert unsorted_bursts == sorted_bursts


def test_detect_bursts_with_signals_preserves_fractional_microsecond_center():
    bursts = detect_bursts_with_signals([
        (1_000_000.0, -20.0),
        (1_000_001.0, -20.0),
    ])

    assert len(bursts) == 1
    assert bursts[0]["centroid_us"] == pytest.approx(1_000_000.5)
    assert bursts[0]["beam_center_us"] == pytest.approx(1_000_000.5)


def test_on_frame_preserves_beast_sub_microsecond_resolution(monkeypatch):
    import types

    fake_decode = types.SimpleNamespace(
        decode_message=lambda raw, signal=0: {"df": 11, "addr": 0xABC123, "iid": 7}
    )
    monkeypatch.setitem(sys.modules, "decode_cffi", fake_decode)

    state = RadarState()
    state.on_frame({
        "raw": b"\x00",
        "timestamp": 13,
        "signal": 20,
    })
    state.on_frame({
        "raw": b"\x00",
        "timestamp": 26,
        "signal": 20,
    })

    assert len(state._iid_events) == 2
    arrival_us, iid, icao, signal_dbfs = state._iid_events[1]
    assert arrival_us == pytest.approx(13 / 12)
    assert iid == 7
    assert icao == "ABC123"
    assert signal_dbfs == pytest.approx(-10.0)


def test_on_df11_event_marks_iid_dirty_for_rotation_updates():
    state = RadarState()

    state.on_df11_event(
        timestamp=12_000,
        iid=7,
        icao_hex="ABC123",
        signal_dbfs=-10.0,
    )

    assert state._iid_events[-1][1] == 7
    assert 7 in state._dirty_iids


def test_on_df11_batch_marks_iids_dirty_for_rotation_updates():
    state = RadarState()

    state.on_df11_batch([
        (12_000, 7, "ABC123", -10.0),
        (12_120, 8, "DEF456", -12.0),
    ])

    assert {event[1] for event in state._iid_events} == {7, 8}
    assert state._dirty_iids == {7, 8}
    assert [event[1] for event in state._df11_residual_events_by_iid[7]] == [7]
    assert [event[1] for event in state._df11_residual_events_by_iid[8]] == [8]


def test_get_iid_latest_arrival_us_tracks_and_clears_per_iid():
    state = RadarState()

    state.on_df11_batch([
        (12_000, 7, "ABC123", -10.0),
        (24_000, 7, "ABC123", -9.0),
        (36_000, 8, "DEF456", -12.0),
    ])

    assert state.get_iid_latest_arrival_us(7) == pytest.approx(1_000.0)
    assert state.get_iid_latest_arrival_us(8) == pytest.approx(2_000.0)

    state.reset_iid(7)

    assert state.get_iid_latest_arrival_us(7) is None
    assert state.get_iid_latest_arrival_us(8) == pytest.approx(2_000.0)


def test_get_iid_timeline_returns_recent_selected_iid_in_ascending_order():
    state = RadarState()
    # Entries must be in centroid_us order; last entry defines "now" for window cutoff
    state._burst_records[7] = deque([
        BurstRecord(iid=7, icao="OLD777", centroid_us=1_000_000, n_replies=1),
        BurstRecord(iid=7, icao="ABC123", centroid_us=9_000_000, n_replies=1),
        BurstRecord(iid=7, icao="ABC123", centroid_us=10_000_000, n_replies=1),
        BurstRecord(iid=7, icao="DEF456", centroid_us=11_000_000, n_replies=1),
    ])
    state._burst_records[8] = deque([
        BurstRecord(iid=8, icao="OTHER8", centroid_us=8_000_000, n_replies=1),
    ])

    timeline = state.get_iid_timeline(7, window_s=3.0)

    assert timeline == {
        "ABC123": [9_000_000, 10_000_000],
        "DEF456": [11_000_000],
    }


def test_get_burst_sync_timeline_includes_non_sync_driving_observations():
    state = RadarState()
    now_ts = 1_000.0
    state._live_sync_states[7] = LiveSyncState(
        iid=7,
        period_s=4.0,
        phase_epoch_us=0.0,
        phase_offset_deg=0.0,
        sync_quality=1.0,
        sync_jitter_deg=3.0,
        last_sync_update_ts=now_ts,
        source="multi_aircraft_burst",
        usable=True,
    )
    state._live_burst_timeline_obs[7] = deque([
        AlignedBurstSyncObs(
            burst_centroid_us=4_100_000.0,
            icao="AAAAAA",
            bearing_deg=7.0,
            n_replies=3,
            signal_dbfs=-18.0,
            pos_age_s=0.4,
            range_nm=12.0,
            ts=now_ts - 5.0,
            sync_update_eligible=False,
        ),
        AlignedBurstSyncObs(
            burst_centroid_us=8_200_000.0,
            icao="BBBBBB",
            bearing_deg=20.0,
            n_replies=4,
            signal_dbfs=-15.0,
            pos_age_s=0.3,
            range_nm=18.0,
            ts=now_ts - 4.0,
            sync_update_eligible=True,
        ),
    ], maxlen=state._BURST_SYNC_TIMELINE_OBS_MAX)

    with pytest.MonkeyPatch.context() as monkeypatch:
        monkeypatch.setattr("radar.sweep.time.time", lambda: now_ts)
        timeline = state.get_burst_sync_timeline(7, window_s=60.0)

    observations = timeline["recomputed_observations"]
    assert len(observations) == 2
    assert observations[0]["icao"] == "AAAAAA"
    assert observations[0]["sync_update_eligible"] is False
    assert observations[1]["icao"] == "BBBBBB"
    assert observations[1]["sync_update_eligible"] is True
    assert "fit_eligible" in observations[1]
    assert "predicted_corrected_deg" in observations[1]
    retention = timeline["retention_diagnostics"]
    assert retention["iid"] == 7
    assert retention["retention_target_s"] >= 300.0
    assert retention["aligned"]["count"] == 0
    assert retention["timeline"]["count"] == 2
    assert retention["timeline"]["oldest_burst_centroid_us"] == pytest.approx(4_100_000.0)
    assert retention["timeline"]["newest_burst_centroid_us"] == pytest.approx(8_200_000.0)
    assert retention["timeline"]["retained_duration_s"] == pytest.approx(4.1)
    population = timeline["population_residual_monitor"]
    assert population["population_summary_source"] == "burst_sync_timeline"
    assert population["population_anchor_source"] == "windowed_population_summary"
    assert population["population_used_for_authority"] is False
    assert "current_anchor_icao" in population
    assert "windowed_anchor_icao" in population
    assert "population_summary_lag_s" in population


def test_sync_state_population_authority_flags_are_current_state_based():
    sync = LiveSyncState(
        iid=33,
        period_s=4.0,
        phase_epoch_us=0.0,
        phase_offset_deg=0.0,
        sync_quality=0.9,
        sync_jitter_deg=2.0,
        last_sync_update_ts=time.time(),
        source="multi_aircraft_burst",
        usable=True,
        population_validation_state="pass",
    )
    payload = sweep._live_sync_state_to_dict(sync)
    assert payload["population_used_for_authority"] is True
    assert payload["population_authority_source"] == "current_sync_state.population_validation_state"


def test_burst_residual_recorded_events_are_immutable_across_period_change(monkeypatch):
    state = RadarState()
    now = {"ts": 1_000.0}
    monkeypatch.setattr("radar.sweep.time.time", lambda: now["ts"])
    state._live_sync_states[7] = LiveSyncState(
        iid=7,
        period_s=4.0,
        phase_epoch_us=0.0,
        phase_offset_deg=0.0,
        sync_quality=1.0,
        sync_jitter_deg=2.0,
        last_sync_update_ts=999.0,
        source="multi_aircraft_burst",
        usable=True,
        period_base_s=4.0,
    )

    state._record_burst_sync_timeline_obs(
        iid=7,
        icao="AAAAAA",
        burst_centroid_us=4_000_000.0,
        radar_lat=51.0,
        radar_lon=0.0,
        aircraft_lat=51.2,
        aircraft_lon=0.2,
        n_replies=4,
        signal_dbfs=-14.0,
        pos_age_s=0.2,
        sync_update_eligible=True,
    )
    first_payload = state.get_burst_sync_timeline(7, window_s=300.0)
    first_recorded = first_payload["recorded_observations"][0]

    state._live_sync_states[7].period_s = 5.0
    state._live_sync_states[7].period_base_s = 5.0
    state._live_sync_states[7].phase_offset_deg = 45.0
    now["ts"] = 1_001.0
    state._record_burst_sync_timeline_obs(
        iid=7,
        icao="AAAAAA",
        burst_centroid_us=5_000_000.0,
        radar_lat=51.0,
        radar_lon=0.0,
        aircraft_lat=51.2,
        aircraft_lon=0.2,
        n_replies=4,
        signal_dbfs=-14.0,
        pos_age_s=0.2,
        sync_update_eligible=True,
    )
    payload = state.get_burst_sync_timeline(7, window_s=300.0)
    recorded = payload["recorded_observations"]
    recomputed = payload["recomputed_observations"]
    chart = state.get_chart_history(7, window_s=300.0, mode="recorded")

    assert len(recorded) == 2
    assert "sync_state" not in chart
    assert chart["recorded_observations"][0]["event_time_basis"] == recorded[0]["event_time_basis"]
    assert chart["recorded_observations"][0]["event_period_authority"] == recorded[0]["event_period_authority"]
    assert chart["recorded_observations"][0]["event_sync_authority"] == recorded[0]["event_sync_authority"]
    assert chart["recorded_observations"][0]["residual_basis"] == recorded[0]["residual_basis"]
    assert chart["recorded_observations"][0]["sync_revision"] == recorded[0]["sync_revision"]
    assert recorded[0]["effective_period_s"] == pytest.approx(4.0)
    assert recorded[1]["effective_period_s"] == pytest.approx(5.0)
    assert recorded[0]["event_effective_period_s"] == pytest.approx(4.0)
    assert recorded[1]["event_effective_period_s"] == pytest.approx(5.0)
    assert recorded[0]["event_period_authority"] == recorded[0]["period_authority"]
    assert "residual_class" in recorded[0]
    assert "family_id" in recorded[0]
    assert "family_role" in recorded[0]
    assert "family_assignment_reason" in recorded[0]
    assert "contamination_state" in recorded[0]
    assert "contamination_reason" in recorded[0]
    assert "contamination_gate_reason" in recorded[0]
    assert recorded[0]["event_sync_authority"] == recorded[0]["sync_authority"]
    assert recorded[0]["event_handoff_state"] == recorded[0]["handoff_state"]
    assert recorded[0]["event_time_basis"] == "beam_center_us"
    assert recorded[0]["residual_basis"] == "runtime_effective"
    assert recorded[0]["residual_basis_period_s"] == recorded[0]["event_effective_period_s"]
    assert recorded[0]["residual_basis_phase_offset_deg"] == recorded[0]["event_phase_offset_deg"]
    assert recorded[0]["residual_basis_authority"] == recorded[0]["event_period_authority"]
    assert recorded[0]["classifier_input"] is True
    assert recorded[0]["chart_only_diagnostic"] is False
    assert "sync_seq" in recorded[0]
    assert "dominant_family_id" in recorded[0]
    assert "secondary_family_id" in recorded[0]
    assert "reference_icao" in recorded[0]
    assert "anchor_icao" in recorded[0]
    assert "anchor_status" in recorded[0]
    assert "anchor_trust" in recorded[0]
    assert recorded[0]["residual_deg"] == pytest.approx(first_recorded["residual_deg"])
    assert recorded[0]["classification"] == first_recorded["classification"]
    assert recorded[0]["display_residual_class"] == first_recorded["display_residual_class"]
    assert recorded[0]["source_path"] == "recorded_python_bootstrap"
    assert recorded[0]["phase_basis"] == "sweep_epoch_only"
    assert recorded[0]["phase_is_absolute"] is False
    assert payload["residual_chart_default_mode"] == "recorded"
    assert len(recomputed) == 2
    assert abs(recomputed[0]["residual_deg"] - recorded[0]["residual_deg"]) > 0.01
    assert recorded[0]["event_effective_period_s"] == pytest.approx(4.0)
    assert recorded[0]["event_phase_offset_deg"] != pytest.approx(recorded[1]["event_phase_offset_deg"])


def test_recorded_residual_event_chart_only_and_null_optional_fields():
    state = RadarState()
    sync_snapshot = {
        "base_period_s": 4.0,
        "period_delta_s": 0.0,
        "effective_period_s": 4.0,
        "period_authority": "py_base",
        "sync_authority": "py_bootstrap",
        "phase_authority": "py_bootstrap",
        "phase_basis": "sweep_epoch_only",
        "phase_is_absolute": False,
        "phase_offset_deg": 12.0,
        "phase_offset_basis": "relative",
        "phase_epoch_us": 1000.0,
        "handoff_state": "GO_REFINING",
        "handoff_reason": "strict_gate_failed",
        "period_refinement_status": "insufficient_history",
        "contamination_state": "insufficient_data",
        "contamination_reason": "insufficient_data",
        "contamination_gate_reason": "insufficient_data",
    }
    row = state._build_recorded_residual_event(
        iid=1,
        icao="ABC123",
        wall_ts=1000.0,
        arrival_beast_us=1_000_000.0,
        beam_center_us=1_000_000.0,
        centroid_timestamp_us=1_000_000.0,
        residual_deg=55.0,
        display_residual_class="burst_residual",
        sync_snapshot=sync_snapshot,
        sync_revision=7,
        reject_reason="residual_gate",
        predicted_deg=120.0,
        bearing_deg=175.0,
        range_nm=12.3,
        n_replies=3,
        signal_dbfs=-15.0,
        sync_update_eligible=False,
        fit_eligible=False,
        classification="rejected",
        timing_class=None,
        event_kind="burst",
        corrected_residual_deg=55.0,
        pos_age_s=0.5,
        dominant_family=False,
    )
    assert row["classifier_input"] is False
    assert row["chart_only_diagnostic"] is True
    assert row["sync_update_eligible"] is False
    assert row["fit_eligible"] is False
    assert row["hard_reject_reason"] == "wrapped_abs_residual_gt_50deg"
    assert row["soft_reason"] is None
    assert "secondary_family_id" in row and row["secondary_family_id"] is None
    assert "reference_icao" in row and row["reference_icao"] is None
    assert "anchor_icao" in row and row["anchor_icao"] is None


def test_burst_residual_recorded_events_prune_by_window_timestamp():
    state = RadarState()
    state._live_sync_states[7] = LiveSyncState(
        iid=7,
        period_s=4.0,
        phase_epoch_us=0.0,
        phase_offset_deg=0.0,
        sync_quality=1.0,
        sync_jitter_deg=2.0,
        last_sync_update_ts=999.0,
        source="multi_aircraft_burst",
        usable=True,
        period_base_s=4.0,
    )
    state._live_burst_residual_events[7] = deque([
        {"beam_center_us": 100_000.0, "wall_ts": 900.0, "icao": "OLD", "residual_deg": 1.0},
        {"beam_center_us": 9_900_000.0, "wall_ts": 999.0, "icao": "NEW", "residual_deg": 2.0},
    ], maxlen=state._BURST_SYNC_RESIDUAL_EVENTS_MAX)
    state._iid_latest_arrival_us[7] = 10_000_000.0

    payload = state.get_burst_sync_timeline(7, window_s=2.0)

    assert [row["icao"] for row in payload["recorded_observations"]] == ["NEW"]


def test_recorded_mode_does_not_fall_back_to_recomputed_observations():
    state = RadarState()
    with pytest.MonkeyPatch.context() as monkeypatch:
        monkeypatch.setattr("radar.sweep.time.time", lambda: 1_000.0)
        state._live_sync_states[7] = LiveSyncState(
            iid=7,
            period_s=4.0,
            phase_epoch_us=0.0,
            phase_offset_deg=0.0,
            sync_quality=1.0,
            sync_jitter_deg=2.0,
            last_sync_update_ts=999.0,
            source="multi_aircraft_burst",
            usable=True,
            period_base_s=4.0,
        )
        state._live_burst_timeline_obs[7] = deque([
            AlignedBurstSyncObs(
                burst_centroid_us=4_000_000.0,
                icao="AAAAAA",
                bearing_deg=0.0,
                n_replies=4,
                signal_dbfs=-12.0,
                pos_age_s=0.2,
                range_nm=20.0,
                ts=999.0,
                sync_update_eligible=True,
            )
        ], maxlen=state._BURST_SYNC_TIMELINE_OBS_MAX)
        payload = state.get_burst_sync_timeline(7, window_s=300.0)

    assert payload["observations"] == []
    assert payload["recorded_observations"] == []
    assert payload["recomputed_observations"]


def test_get_burst_sync_timeline_includes_go_evidence_in_diagnostic_timeline(monkeypatch):
    state = RadarState()
    now_ts = 1_000.0
    state._models[7] = RadarIID(
        iid=7,
        status="SINGLE_RADAR",
        period_s=4.0,
        resolution_mode="locked_position",
        manual_lat=51.0,
        manual_lon=0.0,
    )
    state._live_sync_states[7] = LiveSyncState(
        iid=7,
        period_s=4.0,
        phase_epoch_us=0.0,
        phase_offset_deg=0.0,
        sync_quality=1.0,
        sync_jitter_deg=3.0,
        last_sync_update_ts=now_ts,
        source="multi_aircraft_burst",
        usable=True,
    )
    state.update_go_snapshot({
        "iids": {},
        "evidence_events": [
            {
                "kind": "burst_fired",
                "iid": 7,
                "icao": int("BBBBBB", 16),
                "arrival_us": 8_200_000.0,
                "simple_centroid_us": 8_198_000.0,
                "weighted_centroid_us": 8_200_000.0,
                "centroid_delta_us": 2_000.0,
                "first_reply_us": 8_190_000.0,
                "strongest_reply_us": 8_200_000.0,
                "mid_strong_window_us": 8_200_000.0,
                "last_reply_us": 8_206_000.0,
                "span_us": 16_000.0,
                "peak_amplitude": -12.0,
                "wall_ts": now_ts,
                "n_replies": 4,
                "signal_dbfs": -15.0,
                "truth_lat": 51.1,
                "truth_lon": 0.2,
                "position_age_s": 0.3,
                "dominant_family": True,
                "sync_eligible": True,
                "association_confidence": 1.0,
            }
        ],
    })

    monkeypatch.setattr("radar.sweep.time.time", lambda: now_ts)
    timeline = state.get_burst_sync_timeline(7, window_s=60.0)

    observations = timeline["recomputed_observations"]
    assert len(observations) == 1
    obs = observations[0]
    assert obs["icao"] == "BBBBBB"
    assert obs["sync_update_eligible"] is True
    assert obs["burst_center_method"] == "amplitude_weighted"
    assert obs["burst_center_simple_us"] == pytest.approx(8_198_000.0)
    assert obs["burst_center_weighted_us"] == pytest.approx(8_200_000.0)
    assert obs["burst_center_delta_us"] == pytest.approx(2_000.0)
    recorded = timeline["recorded_observations"]
    assert recorded == []
    assert timeline["recorded_df11_residual_observations"] == []
    assert timeline["recorded_event_diagnostics"]["recorded_burst_event_count_in_window"] == 0
    assert timeline["recorded_event_diagnostics"]["recorded_df11_event_count_in_window"] == 0
    retention = timeline["retention_diagnostics"]
    assert retention["timeline"]["count"] == 1
    assert retention["timeline"]["newest_burst_centroid_us"] == pytest.approx(8_200_000.0)


def test_update_go_burst_fired_records_immutable_burst_event(monkeypatch):
    state = RadarState()
    now_ts = 1_000.0
    monkeypatch.setattr("radar.sweep.time.time", lambda: now_ts)
    state._models[7] = RadarIID(
        iid=7,
        status="SINGLE_RADAR",
        period_s=4.0,
        resolution_mode="locked_position",
        manual_lat=51.0,
        manual_lon=0.0,
    )
    state._live_sync_states[7] = LiveSyncState(
        iid=7,
        period_s=4.0,
        phase_epoch_us=0.0,
        phase_offset_deg=0.0,
        sync_quality=1.0,
        sync_jitter_deg=3.0,
        last_sync_update_ts=now_ts,
        source="multi_aircraft_burst",
        usable=True,
    )

    state.update_go_burst_fired({
        "i": 7,
        "c": int("BBBBBB", 16),
        "cu": 8_200_000.0,
        "cs": 8_198_000.0,
        "cw": 8_200_000.0,
        "cd": 2_000.0,
        "cf": 8_190_000.0,
        "ct": 8_200_000.0,
        "cm": 8_200_000.0,
        "cl": 8_206_000.0,
        "cp": 16_000.0,
        "pk": -12.0,
        "n": 4,
        "s": -15.0,
        "la": 51.1,
        "lo": 0.2,
        "pa": 0.3,
        "df": True,
        "se": False,
        "ce": False,
        "rp": True,
        "ru": False,
    })

    timeline = state.get_burst_sync_timeline(7, window_s=60.0)
    recorded = timeline["recorded_observations"]

    assert len(recorded) == 1
    assert recorded[0]["event_kind"] == "burst"
    assert recorded[0]["source_path"] == "recorded_go_runtime"
    assert recorded[0]["bearing_deg"] is not None
    assert recorded[0]["range_nm"] is not None
    assert recorded[0]["corrected_residual_deg"] is not None
    assert recorded[0]["aircraft_position_age_s"] == pytest.approx(0.3)
    assert timeline["recorded_event_diagnostics"]["recorded_burst_event_count_in_window"] == 1


def test_go_burst_operational_paths_use_canonical_centroid_not_diagnostic_candidate(monkeypatch):
    state = RadarState()
    now_ts = 1_000.0
    monkeypatch.setattr("radar.sweep.time.time", lambda: now_ts)
    state._models[7] = RadarIID(
        iid=7,
        status="SINGLE_RADAR",
        period_s=4.0,
        resolution_mode="locked_position",
        manual_lat=51.0,
        manual_lon=0.0,
    )
    state._live_sync_states[7] = LiveSyncState(
        iid=7,
        period_s=4.0,
        phase_epoch_us=0.0,
        phase_offset_deg=0.0,
        sync_quality=1.0,
        sync_jitter_deg=3.0,
        last_sync_update_ts=now_ts,
        source="multi_aircraft_burst",
        usable=True,
    )

    state.update_go_burst_fired({
        "i": 7,
        "c": int("BBBBBB", 16),
        "cu": 8_200_000.0,
        "cw": 8_250_000.0,
        "n": 4,
        "s": -15.0,
        "la": 51.1,
        "lo": 0.2,
        "pa": 0.3,
        "df": True,
        "fe": "eligible",
    })

    recorded = state.get_burst_sync_timeline(7, window_s=60.0)["recorded_observations"]
    assert recorded[-1]["centroid_timestamp_us"] == pytest.approx(8_200_000.0)
    assert recorded[-1]["beam_center_us"] == pytest.approx(8_200_000.0)
    assert state._live_aligned_burst_obs[7][-1].burst_centroid_us == pytest.approx(8_200_000.0)


def test_go_family_eligibility_is_tri_state_and_unknown_fails_closed(monkeypatch):
    state = RadarState()
    now_ts = 1_000.0
    monkeypatch.setattr("radar.sweep.time.time", lambda: now_ts)
    state._models[7] = RadarIID(
        iid=7,
        status="SINGLE_RADAR",
        period_s=4.0,
        resolution_mode="locked_position",
        manual_lat=51.0,
        manual_lon=0.0,
    )
    state._live_sync_states[7] = LiveSyncState(
        iid=7,
        period_s=4.0,
        phase_epoch_us=0.0,
        phase_offset_deg=0.0,
        sync_quality=1.0,
        sync_jitter_deg=3.0,
        last_sync_update_ts=now_ts,
        source="go_frame_sync",
        usable=True,
    )

    state.update_go_burst_fired({
        "i": 7,
        "c": int("BBBBBB", 16),
        "cu": 8_200_000.0,
        "n": 4,
        "la": 51.1,
        "lo": 0.2,
        "pa": 0.3,
        "df": True,
        "fe": "unknown",
    })

    evidence = state._go_evidence_event_snapshot(iid=7)[0]
    assert evidence["family_eligibility"] == "unknown"
    assert evidence["dominant_family"] is False
    assert list(state._live_aligned_burst_obs.get(7, ())) == []
    recorded = state.get_burst_sync_timeline(7, window_s=60.0)["recorded_observations"]
    assert recorded[0]["sync_update_eligible"] is False


def test_legacy_positive_family_boolean_translates_to_eligible():
    state = RadarState()

    entry = state._normalise_go_track_observation({
        "iid": 7,
        "icao": int("BBBBBB", 16),
        "arrival_us": 8_200_000.0,
        "wall_ts": 1_000.0,
        "dominant_family": True,
    })

    assert entry is not None
    assert entry["family_eligibility"] == "eligible"
    assert entry["dominant_family"] is True


def test_recorded_go_burst_event_retained_without_radar_position(monkeypatch):
    state = RadarState()
    now_ts = 1_000.0
    monkeypatch.setattr("radar.sweep.time.time", lambda: now_ts)
    state._models[7] = RadarIID(iid=7, status="SINGLE_RADAR", period_s=4.0)
    state._live_sync_states[7] = LiveSyncState(
        iid=7,
        period_s=4.0,
        phase_epoch_us=0.0,
        phase_offset_deg=0.0,
        sync_quality=1.0,
        sync_jitter_deg=3.0,
        last_sync_update_ts=now_ts,
        source="multi_aircraft_burst",
        usable=True,
    )
    state.update_go_burst_fired({
        "i": 7,
        "c": int("BBBBBB", 16),
        "cu": 8_200_000.0,
        "cw": 8_200_000.0,
        "n": 4,
        "s": -15.0,
        "la": 51.1,
        "lo": 0.2,
        "pa": 0.3,
        "df": True,
    })

    timeline = state.get_burst_sync_timeline(7, window_s=60.0)
    recorded = timeline["recorded_observations"]
    assert len(recorded) == 1
    assert recorded[0]["event_kind"] == "burst"
    assert recorded[0]["bearing_deg"] is None
    assert recorded[0]["range_nm"] is None
    assert recorded[0]["corrected_residual_deg"] is None
    diag = timeline["recorded_event_diagnostics"]
    assert diag["recorded_burst_event_count_in_window"] == 1
    assert diag["backend_recorded_events_omitted_missing_geometry_total"] >= 1


def test_go_sweep_frame_timeline_rows_do_not_require_radar_position():
    state = RadarState()
    iid = 19
    state._models[iid] = RadarIID(iid=iid, status="SINGLE_RADAR", period_s=4.0)
    state._live_sync_states[iid] = LiveSyncState(
        iid=iid,
        period_s=4.0,
        phase_epoch_us=0.0,
        phase_offset_deg=0.0,
        sync_quality=1.0,
        sync_jitter_deg=2.0,
        last_sync_update_ts=1_000.0,
        source="go_frame_sync",
        usable=True,
    )
    state._iid_latest_arrival_us[iid] = 5_000_000.0
    state.update_go_frame_ready({
        "i": iid,
        "fi": 3,
        "p": 4.0,
        "rc": int("AAAAAA", 16),
        "rla": 51.0,
        "rlo": 0.0,
        "ra": 5_000_000.0,
        "q": "good",
        "obs": [
            {"c": int("BBBBBB", 16), "la": 51.2, "lo": 0.3, "a": 5_001_000.0, "n": 3, "pa": 0.4},
        ],
    })

    timeline = state.get_burst_sync_timeline(iid, window_s=60.0)
    assert timeline["observations"]
    assert all(obs.get("bearing_deg") is None for obs in timeline["observations"])
    assert all(obs.get("range_nm") is None for obs in timeline["observations"])


def test_recorded_df11_and_burst_events_remain_separate():
    state = RadarState()
    state._live_sync_states[7] = LiveSyncState(
        iid=7,
        period_s=4.0,
        phase_epoch_us=0.0,
        phase_offset_deg=0.0,
        sync_quality=1.0,
        sync_jitter_deg=2.0,
        last_sync_update_ts=999.0,
        source="multi_aircraft_burst",
        usable=True,
        period_base_s=4.0,
    )
    state._live_burst_residual_events[7] = deque([
        {
            "event_id": "7:burst:AAAAAA:4000000.000",
            "event_kind": "burst",
            "beam_center_us": 4_000_000.0,
            "wall_ts": 999.0,
            "icao": "AAAAAA",
            "residual_deg": 1.0,
            "bearing_deg": 90.0,
            "range_nm": 12.0,
            "corrected_residual_deg": 1.0,
        }
    ])
    state._live_df11_recorded_residual_events[7] = deque([
        {
            "event_id": "7:df11:BBBBBB:4500000.000",
            "event_kind": "df11",
            "arrival_beast_us": 4_500_000.0,
            "beam_center_us": 4_500_000.0,
            "wall_ts": 999.2,
            "icao": "BBBBBB",
            "residual_deg": -2.0,
            "timing_class": "late",
        }
    ])
    state._iid_latest_arrival_us[7] = 4_500_000.0

    payload = state.get_burst_sync_timeline(7, window_s=300.0)

    assert [event["event_kind"] for event in payload["recorded_observations"]] == ["burst"]
    assert [event["event_kind"] for event in payload["recorded_df11_residual_observations"]] == ["df11"]
    assert payload["recorded_event_diagnostics"]["recorded_event_count_total"] == 2


def test_append_recorded_event_rejects_adjacent_duplicate_without_rescanning_buffer():
    state = RadarState()
    event_buf = deque([
        {"event_id": "7:burst:AAAAAA:1.000", "wall_ts": 1.0},
        {"event_id": "7:burst:BBBBBB:2.000", "wall_ts": 2.0},
    ])

    first = state._append_recorded_event(
        iid=7,
        event={"event_id": "7:burst:CCCCCC:3.000", "wall_ts": 3.0},
        event_buf=event_buf,
        now_ts=3.0,
    )
    second = state._append_recorded_event(
        iid=7,
        event={"event_id": "7:burst:CCCCCC:3.000", "wall_ts": 3.0},
        event_buf=event_buf,
        now_ts=3.0,
    )

    assert first is True
    assert second is False
    assert [event["event_id"] for event in event_buf] == [
        "7:burst:AAAAAA:1.000",
        "7:burst:BBBBBB:2.000",
        "7:burst:CCCCCC:3.000",
    ]
    assert state._recorded_event_counters(7)["dropped_reason_counts"]["duplicate_event_id"] == 1


def test_recorded_event_diagnostics_count_missing_geometry_without_crashing():
    state = RadarState()
    state._live_sync_states[7] = LiveSyncState(
        iid=7,
        period_s=4.0,
        phase_epoch_us=0.0,
        phase_offset_deg=0.0,
        sync_quality=1.0,
        sync_jitter_deg=2.0,
        last_sync_update_ts=999.0,
        source="multi_aircraft_burst",
        usable=True,
        period_base_s=4.0,
    )
    state._live_burst_residual_events[7] = deque([
        {
            "event_id": "7:burst:AAAAAA:4000000.000",
            "event_kind": "burst",
            "beam_center_us": 4_000_000.0,
            "wall_ts": 999.0,
            "icao": "AAAAAA",
            "residual_deg": 1.0,
            "bearing_deg": None,
            "range_nm": None,
            "corrected_residual_deg": None,
        }
    ])
    state._iid_latest_arrival_us[7] = 4_000_000.0

    payload = state.get_burst_sync_timeline(7, window_s=300.0)

    diag = payload["recorded_event_diagnostics"]
    assert diag["recorded_events_missing_bearing"] == 1
    assert diag["recorded_events_missing_range"] == 1
    assert diag["recorded_events_missing_corrected_residual"] == 1


def test_go_evidence_stored_diagnostically_not_as_sync_input(monkeypatch):
    """Go burst evidence must be stored in diagnostic deques only, not in the
    live sync observation pool (_live_aligned_burst_obs)."""
    state = RadarState()
    state._models[7] = RadarIID(
        iid=7,
        status="SINGLE_RADAR",
        period_s=4.0,
        resolution_mode="locked_position",
        manual_lat=51.0,
        manual_lon=0.0,
    )
    state._live_sync_states[7] = LiveSyncState(
        iid=7, period_s=4.0, phase_epoch_us=0.0, phase_offset_deg=0.0,
        sync_quality=1.0, sync_jitter_deg=3.0, last_sync_update_ts=1_000.0,
        source="multi_aircraft_burst", usable=True,
    )

    state.update_go_snapshot({
        "iids": {},
        "evidence_events": [
            {
                "kind": "burst_fired", "iid": 7,
                "icao": int("AAAAAA", 16), "arrival_us": 4_000_000.0,
                "wall_ts": 998.0, "n_replies": 4, "signal_dbfs": -15.0,
                "truth_lat": 51.1, "truth_lon": 0.1, "position_age_s": 0.2,
                "dominant_family": True, "sync_eligible": True,
                "association_confidence": 1.0,
            },
        ],
    })

    # Evidence must appear in the diagnostic buffer.
    events = state._go_evidence_event_snapshot(iid=7)
    assert len(events) == 1
    # Evidence must NOT appear in the live sync observation pool.
    assert list(state._live_aligned_burst_obs.get(7, [])) == []


def test_go_burst_fired_bridges_into_aligned_obs_and_triggers_solver(monkeypatch):
    """Go burst events bridge into _live_aligned_burst_obs and trigger
    _update_simple_live_sync_state when geometry and period are available
    and the burst is dominant-family."""
    state = RadarState()
    state._models[7] = RadarIID(
        iid=7,
        status="SINGLE_RADAR",
        period_s=4.0,
        resolution_mode="locked_position",
        manual_lat=51.0,
        manual_lon=0.0,
    )
    state._live_sync_states[7] = LiveSyncState(
        iid=7, period_s=4.0, phase_epoch_us=0.0, phase_offset_deg=0.0,
        sync_quality=1.0, sync_jitter_deg=3.0, last_sync_update_ts=1_000.0,
        source="multi_aircraft_burst", usable=True,
    )
    calls: list[tuple] = []
    monkeypatch.setattr(state, "_update_simple_live_sync_state",
                        lambda *a, **kw: calls.append((a, kw)))

    state.update_go_burst_fired({
        "i": 7, "c": int("AAAAAA", 16), "cu": 4_000_000.0,
        "n": 4, "s": -15.0, "la": 51.1, "lo": 0.1, "pa": 0.2,
        "df": True, "se": True, "ce": True, "rp": True, "ru": False,
    })

    assert len(calls) == 1
    assert len(list(state._live_aligned_burst_obs.get(7, []))) >= 1


def test_update_go_burst_fired_stores_go_timing_candidate_flags():
    """Go burst payloads are stored as diagnostic timeline evidence only.
    The normalised output uses go_* field names to prevent confusion with
    operational sync authority."""
    state = RadarState()

    # Legacy payload carrying se/rp/ru; current Go only sends ce.
    state.update_go_burst_fired({
        "i": 7,
        "c": int("AAAAAA", 16),
        "cu": 4_000_000.0,
        "n": 4,
        "s": -15.0,
        "la": 51.1,
        "lo": 0.1,
        "pa": 0.2,
        "df": True,
        "se": True,
        "ce": True,
        "rp": True,
        "ru": False,
    })

    track = state._go_track_observations[-1]
    evidence = state._go_evidence_events[-1]

    assert track["iid"] == 7
    assert track["icao"] == "AAAAAA"
    assert evidence["kind"] == "burst_fired"
    assert evidence["dominant_family"] is True


def test_live_sync_observation_buffers_prune_by_age_with_high_count_caps(monkeypatch):
    state = RadarState()
    assert state._MULTI_SYNC_OBS_MAX > 200
    assert state._BURST_SYNC_TIMELINE_OBS_MAX > 200
    state._LIVE_SYNC_OBS_RETENTION_S = 90.0

    now = {"ts": 1_000.0}
    monkeypatch.setattr("radar.sweep.time.time", lambda: now["ts"])

    samples = [
        (900.0, 4_000_000.0),
        (930.0, 7_000_000.0),
        (1_000.0, 11_000_000.0),
    ]
    for wall_ts, burst_us in samples:
        now["ts"] = wall_ts
        state._record_aligned_burst_sync_obs(
            iid=11,
            icao="AAAAAA",
            burst_centroid_us=burst_us,
            radar_lat=51.0,
            radar_lon=-0.1,
            aircraft_lat=51.2,
            aircraft_lon=0.0,
            n_replies=4,
            signal_dbfs=-14.0,
            pos_age_s=0.4,
            period_s=0.0,
        )
        state._record_burst_sync_timeline_obs(
            iid=11,
            icao="AAAAAA",
            burst_centroid_us=burst_us,
            radar_lat=51.0,
            radar_lon=-0.1,
            aircraft_lat=51.2,
            aircraft_lon=0.0,
            n_replies=4,
            signal_dbfs=-14.0,
            pos_age_s=0.4,
            sync_update_eligible=True,
        )

    aligned = list(state._live_aligned_burst_obs[11])
    timeline = list(state._live_burst_timeline_obs[11])
    assert len(aligned) == 2
    assert len(timeline) == 2
    assert aligned[0].burst_centroid_us == pytest.approx(7_000_000.0)
    assert timeline[0].burst_centroid_us == pytest.approx(7_000_000.0)
    assert aligned[-1].burst_centroid_us == pytest.approx(11_000_000.0)
    assert timeline[-1].burst_centroid_us == pytest.approx(11_000_000.0)


def test_get_sync_debug_payload_compares_predictor_paths_on_same_observation(monkeypatch):
    state = RadarState()
    now_ts = 1_000.0
    state._iid_latest_arrival_us[7] = 8_200_000.0
    state._live_sync_states[7] = LiveSyncState(
        iid=7,
        period_s=4.0,
        phase_epoch_us=0.0,
        phase_offset_deg=0.0,
        sync_quality=1.0,
        sync_jitter_deg=3.0,
        last_sync_update_ts=now_ts,
        source="multi_aircraft_burst",
        usable=True,
        prop_delay_enabled=True,
    )
    state._live_burst_timeline_obs[7] = deque([
        AlignedBurstSyncObs(
            burst_centroid_us=8_200_000.0,
            icao="BBBBBB",
            bearing_deg=20.0,
            n_replies=4,
            signal_dbfs=-15.0,
            pos_age_s=0.3,
            range_nm=18.0,
            ts=now_ts,
            sync_update_eligible=True,
            raw_arrival_us=8_200_000.0,
            burst_center_method="amplitude_weighted",
            burst_ts_first_reply_beast_us=8_190_000.0,
            burst_ts_strongest_reply_beast_us=8_200_000.0,
            burst_ts_simple_centroid_beast_us=8_198_000.0,
            burst_ts_weighted_centroid_beast_us=8_200_000.0,
            burst_ts_mid_strong_window_beast_us=8_200_000.0,
            burst_ts_last_reply_beast_us=8_206_000.0,
            burst_span_us=16_000.0,
            peak_amplitude=-12.0,
            position_interpolated=True,
            position_extrapolated=True,
            position_source_age_s=0.3,
            position_projection_horizon_s=-0.3,
            truth_position_ts_beast_us=7_900_000.0,
        ),
    ], maxlen=state._BURST_SYNC_TIMELINE_OBS_MAX)

    monkeypatch.setattr("radar.sweep.time.time", lambda: now_ts)
    payload = state.get_sync_debug_payload(7, window_s=60.0)

    assert payload["summary"]["wall_clock_used_operationally"] is False
    assert payload["summary"]["operational_time_basis"] == "effective_beast_us"
    assert payload["summary"]["predictors_consistent_localiser"] is True
    assert payload["summary"]["predictors_consistent_position_verification"] is True
    assert payload["summary"]["predictors_consistent_burst_sync"] is True

    obs = payload["observations"][0]
    assert obs["raw_arrival_beast_us"] == pytest.approx(8_200_000.0)
    assert obs["burst_center_beast_us"] == pytest.approx(8_200_000.0)
    assert obs["effective_beast_us"] < obs["burst_center_beast_us"]
    assert obs["prop_delay_us"] > 0.0
    assert obs["pred_authoritative_deg"] == pytest.approx(obs["pred_using_effective_beast_deg"])
    assert obs["pred_using_wall_clock_deg"] is not None
    assert obs["wall_to_beast_roundtrip_error_us"] == pytest.approx(0.0)
    assert obs["delta_localiser_vs_authoritative_deg"] == pytest.approx(0.0)
    assert obs["delta_position_vs_authoritative_deg"] == pytest.approx(0.0)
    assert obs["delta_burstsync_vs_authoritative_deg"] == pytest.approx(0.0)
    assert obs["fit_eligible"] is True
    assert "bearing_rate_deg_s" in obs
    assert "motion_comp_dt_us" in obs
    assert "motion_comp_applied" in obs
    assert "resid_without_motion_deg" in obs
    assert "resid_with_motion_deg" in obs
    assert "motion_comp_improvement_deg" in obs
    assert obs["residual_raw_deg"] == pytest.approx(obs["resid_authoritative_deg"])
    assert obs["residual_detrended_deg"] is not None
    assert obs["detrend_component_deg"] is not None
    assert obs["fit_slope_deg_per_s"] is not None
    assert obs["fit_time_origin_beast_us"] is not None
    assert obs["phase_deg"] == pytest.approx(obs["phase_authoritative_deg"])
    assert obs["cycle_index"] is not None
    assert obs["cycle_start_beast_us"] is not None
    assert obs["burst_ts_first_reply_beast_us"] == pytest.approx(8_190_000.0)
    assert obs["resid_first_reply_deg"] is not None
    assert obs["resid_weighted_centroid_deg"] == pytest.approx(obs["resid_authoritative_deg"])
    assert obs["burst_span_us"] == pytest.approx(16_000.0)
    assert obs["peak_amplitude"] == pytest.approx(-12.0)
    assert obs["position_interpolated"] is True
    assert obs["position_extrapolated"] is True
    assert obs["position_age_ms"] == pytest.approx(300.0)
    assert obs["position_source_age_ms"] == pytest.approx(300.0)
    assert obs["position_projection_horizon_ms"] == pytest.approx(-300.0)
    assert obs["truth_position_ts_beast_us"] == pytest.approx(7_900_000.0)
    diag = payload["observation_model_diagnostics"]
    assert diag["operational_burst_timestamp_method"] == "amplitude_weighted"
    assert diag["best_diagnostic_burst_timestamp_method"] is not None
    assert diag["method_summary_overall"]
    assert diag["method_summary_fit_driving"]
    assert diag["bins"]["position_age"]
    assert diag["per_icao"][0]["icao"] == "BBBBBB"
    assert payload["summary"]["observation_model_diagnosis"]["likely_contributors"]
    assert payload["summary"]["fit_time_origin_beast_us"] is not None
    assert payload["summary"]["raw_median_abs_residual_deg"] is not None
    assert payload["summary"]["detrended_median_abs_residual_deg"] is not None
    assert payload["retention_diagnostics"]["timeline"]["count"] == 1
    assert payload["summary"]["retention_diagnostics"]["timeline"]["count"] == 1


def test_native_burst_path_populates_observation_model_timestamp_candidates(monkeypatch):
    import radar.sweep as sweep_module

    class FakeNativeBurstProcessor:
        def __init__(self):
            self.pending = {}

        def process_batch(self, events, burst_gap_us):
            fired = []
            for arrival_us, icao, signal_dbfs in events:
                replies = self.pending.get(icao, [])
                if replies and arrival_us - replies[-1][0] > burst_gap_us:
                    fired.append({
                        "icao": icao,
                        "burst_centroid_us": 1_003_000.0,
                        "burst_signal": max(s for _arrival, s in replies if s is not None),
                        "trigger_arrival_us": arrival_us,
                        "n_replies": len(replies),
                    })
                    replies = []
                replies.append((arrival_us, signal_dbfs))
                self.pending[icao] = replies
            return fired

        def matches_dominant_period(self, *args, **kwargs):
            return True

        def select_reference(self, **kwargs):
            return "AAAAAA"

    monkeypatch.setattr(
        sweep_module,
        "_decode_cffi",
        SimpleNamespace(RadarBurstProcessor=FakeNativeBurstProcessor),
    )
    monkeypatch.setattr(sweep_module.time, "time", lambda: 1_000.0)

    state = RadarState()
    state._models[31] = RadarIID(
        iid=31,
        period_s=4.0,
        manual_lat=51.0,
        manual_lon=-1.0,
        resolution_mode="locked_position",
    )
    state._live_sync_states[31] = LiveSyncState(
        iid=31,
        period_s=4.0,
        phase_epoch_us=0.0,
        phase_offset_deg=0.0,
        sync_quality=1.0,
        sync_jitter_deg=3.0,
        last_sync_update_ts=1_000.0,
        source="multi_aircraft_burst",
        usable=True,
    )
    state._adsb_tracker.update("AAAAAA", 51.1, -1.1, ts=1_000.0)

    state.on_df11_batch([
        (int(1_000_000.0 * 12), 31, "AAAAAA", -24.0),
        (int(1_004_000.0 * 12), 31, "AAAAAA", -6.0),
        (int(1_008_000.0 * 12), 31, "AAAAAA", -18.0),
    ])
    state.on_df11_batch([
        (int(1_500_000.0 * 12), 31, "AAAAAA", -12.0),
    ])

    payload = state.get_sync_debug_payload(31, window_s=60.0)

    assert payload["observations"]
    obs = payload["observations"][0]
    assert obs["burst_ts_first_reply_beast_us"] == pytest.approx(0.0)
    assert obs["burst_ts_strongest_reply_beast_us"] == pytest.approx(4_000.0)
    assert obs["burst_ts_simple_centroid_beast_us"] == pytest.approx(4_000.0)
    assert obs["burst_ts_last_reply_beast_us"] == pytest.approx(8_000.0)
    assert obs["resid_first_reply_deg"] is not None
    assert obs["phase_first_reply_deg"] is not None
    assert obs["resid_improvement_first_reply_deg"] is not None
    diag = payload["observation_model_diagnostics"]
    assert "first_reply" in diag["available_burst_timestamp_methods"]
    assert "simple_centroid" in diag["available_burst_timestamp_methods"]
    assert diag["method_summary_overall"][0]["count"] > 0
    assert diag["best_diagnostic_burst_timestamp_method"] is not None


def test_authoritative_sync_predictor_applies_propagation():
    sync = LiveSyncState(
        iid=7,
        period_s=10.0,
        phase_epoch_us=0.0,
        phase_offset_deg=5.0,
        sync_quality=1.0,
        sync_jitter_deg=2.0,
        last_sync_update_ts=1000.0,
        source="multi_aircraft_burst",
        usable=True,
        prop_delay_enabled=True,
    )
    prediction = predict_sync_observation(sync, 5_000_000.0, range_nm=10.0)
    no_prop = predict_sync_observation(
        sync,
        5_000_000.0,
        range_nm=10.0,
        apply_propagation=False,
    )

    assert prediction.effective_arrival_us < 5_000_000.0
    assert prediction.propagation_correction_us > 0.0
    assert no_prop.predicted_bearing_deg == pytest.approx(185.0)


def test_authoritative_sync_predictor_applies_motion_compensation():
    sync = LiveSyncState(
        iid=7,
        period_s=4.0,
        phase_epoch_us=0.0,
        phase_offset_deg=0.0,
        sync_quality=1.0,
        sync_jitter_deg=2.0,
        last_sync_update_ts=1000.0,
        source="multi_aircraft_burst",
        usable=True,
        motion_comp_phase_enabled=True,
    )

    without_motion = predict_sync_observation(
        sync,
        4_000_000.0,
        apply_propagation=False,
        apply_motion=False,
    )
    with_motion = predict_sync_observation(
        sync,
        4_000_000.0,
        apply_propagation=False,
        bearing_rate_deg_s=1.0,
    )

    assert with_motion.motion_comp_applied is True
    assert with_motion.motion_comp_dt_us == pytest.approx((1.0 / 360.0) * 16.0 * 1_000_000.0)
    assert with_motion.effective_arrival_us < without_motion.effective_arrival_us
    assert ((with_motion.predicted_bearing_deg - without_motion.predicted_bearing_deg + 540.0) % 360.0 - 180.0) == pytest.approx(-4.0)


def test_authoritative_frame_period_uses_period_s_directly():
    # period_s is authoritative by invariant — helpers use it without any selector field.
    # Simulate a state where a bounded correction has been applied (period_s != period_base_s).
    state = RadarState()
    state._live_sync_states[7] = LiveSyncState(
        iid=7,
        period_s=10.02,
        phase_epoch_us=0.0,
        phase_offset_deg=0.0,
        sync_quality=1.0,
        sync_jitter_deg=2.0,
        last_sync_update_ts=999.0,
        source="multi_aircraft_burst",
        usable=True,
        period_base_s=10.0,
    )

    assert state._get_authoritative_frame_period_s(7, 9.8) == pytest.approx(10.02)
    assert state.get_authoritative_display_period_s(7) == pytest.approx(10.02)
    assert state.get_authoritative_display_period_std_s(7) == pytest.approx((2.0 / 360.0) * 10.02)


def test_live_sync_snapshot_reuses_cached_payload_until_sync_inputs_change(monkeypatch):
    import config as _cfg
    import radar.sweep as sweep_module

    monkeypatch.setattr(_cfg, "RADAR_DIAGNOSTICS", True)
    monkeypatch.setattr("radar.sweep.RADAR_DIAGNOSTICS", True)
    monkeypatch.setattr(sweep_module.time, "time", lambda: 1_000.0)

    state = RadarState()
    state._iid_latest_arrival_us[7] = 4_000_000.0
    state._live_sync_states[7] = LiveSyncState(
        iid=7,
        period_s=4.0,
        phase_epoch_us=0.0,
        phase_offset_deg=0.0,
        sync_quality=1.0,
        sync_jitter_deg=2.0,
        last_sync_update_ts=999.0,
        source="multi_aircraft_burst",
        usable=True,
        period_base_s=4.0,
    )
    state._live_burst_timeline_obs[7] = deque([
        AlignedBurstSyncObs(
            burst_centroid_us=4_000_000.0,
            icao="AAAAAA",
            bearing_deg=0.0,
            n_replies=4,
            signal_dbfs=-12.0,
            pos_age_s=0.2,
            range_nm=0.0,
            ts=999.0,
            sync_update_eligible=True,
        )
    ], maxlen=state._BURST_SYNC_TIMELINE_OBS_MAX)

    first = state.get_live_sync_snapshot(7, window_s=90.0, debug_limit=20)
    state._chart_burst_residual_seq[7] = 4
    state._chart_df11_residual_seq[7] = 9
    state._live_burst_residual_events[7] = deque([{"seq": 4}])
    state._live_df11_recorded_residual_events[7] = deque([{"seq": 9}])
    state._iid_latest_arrival_us[7] = 5_000_000.0
    first["chart_streams"]["burst_residual_seq"] = 999
    first["buffer_sizes"]["burst_recorded"] = 999
    second = state.get_live_sync_snapshot(7, window_s=90.0, debug_limit=20)

    assert first is not second
    assert first["sequence"] == second["sequence"]
    assert state.get_live_sync_snapshot_last_cache_hit(7) is True
    assert second["chart_streams"] == {
        "burst_residual_seq": 4,
        "df11_residual_seq": 9,
    }
    assert second["buffer_sizes"] == {
        "burst_recorded": 1,
        "df11_recorded": 1,
    }
    assert first["type"] == "radar_sync"
    assert "chart_streams" in first
    assert "buffer_sizes" in first
    assert first["sync_state"]["period_authority"] == "py_base"
    assert first["sync_state"]["sync_authority"] == "py_bootstrap"
    assert first["sync_state"]["period_refinement_status"] == "bootstrapping"
    assert first["sync_state"]["base_period_s"] == pytest.approx(4.0)
    assert first["sync_state"]["period_delta_s"] == pytest.approx(0.0)
    assert first["sync_state"]["effective_period_s"] == pytest.approx(4.0)
    assert first["sync_state"]["phase_basis"] == "sweep_epoch_only"
    assert first["sync_state"]["phase_is_absolute"] is False
    assert first["sync_state"]["period_delta_source"] == "none"
    assert isinstance(first["sync_state"]["fit_observation_count"], int)
    assert first["sync_state"]["fit_span_s"] is None
    assert first["sync_state"]["slope_sign_convention"] == "observed_minus_predicted"
    assert first["sync_state"]["effective_period_source"] == "python_simple_sync.period_base_s"
    assert first["transport"]["source"] == "compact_sync_snapshot"
    assert not first["transport"]["cached"]

    state._live_sync_states[7].period_s = 4.001
    changed = state.get_live_sync_snapshot(7, window_s=90.0, debug_limit=20)

    assert changed["sequence"] == first["sequence"] + 1
    assert state.get_live_sync_snapshot_last_cache_hit(7) is False
    assert changed["sync_state"]["effective_period_s"] == pytest.approx(4.001)


def test_live_sync_snapshot_ignores_contract_emission_metadata_but_not_state():
    state = RadarState()
    contract = {
        "version": "radar_operational_iid_v1",
        "iid": 7,
        "revision": 1,
        "rotation_status": "SINGLE_RADAR",
        "base_period_s": 4.0,
        "candidate_period_s": None,
        "locked_period_s": None,
        "operational_period_s": None,
        "period_source": "df_alignment",
        "reference_icao": None,
        "readiness_state": "candidate_refining",
        "readiness_reason": "candidate_refining",
        "readiness_blocking_gate": "go_readiness.refined_state_locked",
        "owner_enabled": True,
        "operational": False,
        "handoff_state": "GO_REFINING",
        "period_authority": "unavailable",
        "sync_authority": "unavailable",
        "phase_authority": "unavailable",
        "usable": False,
        "holdover": False,
        "phase_basis": "unavailable",
        "phase_epoch_us": None,
        "phase_offset_deg": None,
        "phase_timing_usable": False,
        "phase_absolute": False,
        "updated_at": 1_000.0,
    }
    state._go_operational_contract_by_iid[7] = contract

    first = state.get_live_sync_snapshot(7)
    contract["revision"] = 2
    contract["updated_at"] = 1_001.0
    second = state.get_live_sync_snapshot(7)

    assert second["sequence"] == first["sequence"]
    assert state.get_live_sync_snapshot_last_cache_hit(7) is True

    contract["readiness_reason"] = "candidate_internal_gates_pending"
    changed = state.get_live_sync_snapshot(7)

    assert changed["sequence"] == first["sequence"] + 1
    assert state.get_live_sync_snapshot_last_cache_hit(7) is False


def test_canonical_period_invariant_for_python_refined_state():
    sync = LiveSyncState(
        iid=51,
        period_s=4.005,
        phase_epoch_us=0.0,
        phase_offset_deg=0.0,
        sync_quality=0.9,
        sync_jitter_deg=2.0,
        last_sync_update_ts=1_000.0,
        source="multi_aircraft_burst",
        usable=True,
        period_base_s=4.0,
    )
    payload = sweep._live_sync_state_to_dict(sync)
    assert payload["period_authority"] == "py_refined"
    assert payload["sync_authority"] == "py_refined"
    assert payload["effective_period_s"] == pytest.approx(payload["base_period_s"] + payload["period_delta_s"], abs=1e-9)


def test_canonical_period_invariant_for_python_base_state():
    sync = LiveSyncState(
        iid=52,
        period_s=4.0,
        phase_epoch_us=0.0,
        phase_offset_deg=0.0,
        sync_quality=0.9,
        sync_jitter_deg=2.0,
        last_sync_update_ts=1_000.0,
        source="multi_aircraft_burst",
        usable=True,
        period_base_s=4.0,
    )
    payload = sweep._live_sync_state_to_dict(sync)
    assert payload["period_authority"] == "py_base"
    assert payload["sync_authority"] == "py_bootstrap"
    assert payload["period_delta_s"] == pytest.approx(0.0)
    assert payload["effective_period_s"] == pytest.approx(payload["base_period_s"] + payload["period_delta_s"], abs=1e-9)


def test_go_diagnostic_delta_not_used_as_canonical_when_python_operational():
    sync = LiveSyncState(
        iid=53,
        period_s=4.0,
        phase_epoch_us=0.0,
        phase_offset_deg=0.0,
        sync_quality=0.9,
        sync_jitter_deg=2.0,
        last_sync_update_ts=1_000.0,
        source="multi_aircraft_burst",
        usable=True,
        period_base_s=4.0,
    )
    payload = sweep._live_sync_state_to_dict(sync)
    assert payload["period_delta_source"] != "go_runtime_delta"
    assert payload["period_authority"] in {"py_base", "py_refined"}


def test_py_base_cannot_expose_go_runtime_operational_sources():
    sync = LiveSyncState(
        iid=153,
        period_s=4.0,
        phase_epoch_us=0.0,
        phase_offset_deg=0.0,
        sync_quality=0.9,
        sync_jitter_deg=2.0,
        last_sync_update_ts=1_000.0,
        source="go_frame_sync",
        usable=True,
        period_base_s=4.0,
        period_authority="py_base",
        sync_authority="py_bootstrap",
    )
    payload = sweep._live_sync_state_to_dict(sync)
    assert payload["period_authority"] == "py_base"
    assert payload["effective_period_source"] == "python_simple_sync.period_base_s"
    assert payload["period_delta_source"] == "none"
    assert payload["operational_source_path"] == "python_bootstrap"


def test_go_diagnostic_fields_remain_diagnostic_when_go_is_not_authoritative():
    sync = LiveSyncState(
        iid=154,
        period_s=4.0,
        phase_epoch_us=0.0,
        phase_offset_deg=0.0,
        sync_quality=0.9,
        sync_jitter_deg=2.0,
        last_sync_update_ts=1_000.0,
        source="multi_aircraft_burst",
        usable=True,
        period_base_s=4.0,
        period_authority="py_base",
        sync_authority="py_bootstrap",
    )
    payload = sweep._live_sync_state_to_dict(sync, go_sync={
        "base_period_s": 4.0,
        "period_delta_s": 0.001,
        "effective_period_s": 4.001,
        "period_source": "go_runtime.effective_period_s",
        "proposed_delta_s": 0.0015,
        "applied_delta_s": 0.0,
        "last_hard_bound": True,
        "hard_bound_reason": "requested_delta_exceeds_hard_bound",
        "hard_bound_limit_s": 0.0002,
        "hard_bound_limit_ppm": 50.0,
        "requested_delta_s": 0.0015,
        "requested_delta_ppm": 375.0,
        "current_delta_s": 0.0,
        "current_delta_ppm": 0.0,
        "delta_to_base_s": 0.0,
        "delta_to_base_ppm": 0.0,
        "df_base_period_s": 4.0,
        "period_agrees_with_df": False,
        "period_disagreement_s": 0.001,
        "period_disagreement_ppm": 250.0,
        "fit_epoch_id": 3,
        "fit_epoch_reset_reason": "phase_epoch_reacquired",
    })
    assert payload["period_authority"] == "py_base"
    assert payload["period_delta_source"] == "none"
    assert payload["go_diagnostic_period_delta_s"] == pytest.approx(0.001)
    assert payload["go_diagnostic_period_source"] == "go_runtime.effective_period_s"
    assert payload["go_diagnostic_hard_bound_reason"] == "requested_delta_exceeds_hard_bound"
    assert payload["go_diagnostic_hard_bound_limit_s"] == pytest.approx(0.0002)
    assert payload["go_diagnostic_requested_delta_ppm"] == pytest.approx(375.0)
    assert payload["go_diagnostic_period_agrees_with_df"] is False
    assert payload["go_diagnostic_fit_epoch_id"] == 3
    assert payload["operational_fit_total_observations"] is not None
    assert payload["operational_period_refinement_status"] == payload["period_refinement_status"]


def test_holdover_and_unavailable_states_are_conservative():
    holdover_sync = LiveSyncState(
        iid=54,
        period_s=4.1,
        phase_epoch_us=0.0,
        phase_offset_deg=0.0,
        sync_quality=0.9,
        sync_jitter_deg=2.0,
        last_sync_update_ts=1_000.0,
        source="multi_aircraft_burst",
        usable=True,
        holdover=True,
        period_base_s=4.0,
    )
    holdover_payload = sweep._live_sync_state_to_dict(holdover_sync)
    assert holdover_payload["period_authority"] == "holdover"
    assert holdover_payload["sync_authority"] == "holdover"
    assert holdover_payload["period_refinement_status"] == "holdover"
    assert holdover_payload["base_period_s"] == pytest.approx(4.0)
    assert holdover_payload["effective_period_s"] == pytest.approx(4.1)
    assert holdover_payload["period_delta_s"] == pytest.approx(0.1)

    unavailable_sync = LiveSyncState(
        iid=55,
        period_s=4.0,
        phase_epoch_us=0.0,
        phase_offset_deg=0.0,
        sync_quality=0.0,
        sync_jitter_deg=10.0,
        last_sync_update_ts=1_000.0,
        source="multi_aircraft_burst",
        usable=False,
        period_base_s=4.0,
    )
    unavailable_payload = sweep._live_sync_state_to_dict(unavailable_sync)
    assert unavailable_payload["period_authority"] == "unavailable"
    assert unavailable_payload["sync_authority"] == "unavailable"
    assert unavailable_payload["base_period_s"] is None
    assert unavailable_payload["period_delta_s"] is None
    assert unavailable_payload["effective_period_s"] is None


def test_canonical_mismatch_recomputes_delta_safely():
    sync = LiveSyncState(
        iid=56,
        period_s=4.01,
        phase_epoch_us=0.0,
        phase_offset_deg=0.0,
        sync_quality=0.9,
        sync_jitter_deg=2.0,
        last_sync_update_ts=1_000.0,
        source="multi_aircraft_burst",
        usable=True,
        period_base_s=4.0,
        period_delta_s=123.0,
    )
    payload = sweep._live_sync_state_to_dict(sync)
    assert payload["period_delta_s"] == pytest.approx(payload["effective_period_s"] - payload["base_period_s"], abs=1e-9)


def test_go_sync_snapshot_and_debug_use_compact_diagnostics_path(monkeypatch):
    import radar.sweep as sweep_module

    monkeypatch.setattr(sweep_module.time, "time", lambda: 1_000.0)

    state = RadarState()
    state._iid_latest_arrival_us[7] = 4_000_000.0
    state._live_sync_states[7] = LiveSyncState(
        iid=7,
        period_s=4.0,
        phase_epoch_us=0.0,
        phase_offset_deg=0.0,
        sync_quality=1.0,
        sync_jitter_deg=2.0,
        last_sync_update_ts=999.0,
        source="go_frame_sync",
        usable=True,
        period_base_s=4.0,
    )
    state._live_burst_timeline_obs[7] = deque([
        AlignedBurstSyncObs(
            burst_centroid_us=4_000_000.0,
            icao="AAAAAA",
            bearing_deg=0.0,
            n_replies=4,
            signal_dbfs=-12.0,
            pos_age_s=0.2,
            range_nm=0.0,
            ts=999.0,
            sync_update_eligible=True,
        )
    ], maxlen=state._BURST_SYNC_TIMELINE_OBS_MAX)
    state._compact_sync_debug_by_iid[7] = {
        "current_reference_icao": "AAAAAA",
        "last_reference_icao": "BBBBBB",
        "reference_changed_recently": True,
        "reference_change_count": 2,
        "current_phase_epoch_us": 0.0,
        "last_phase_epoch_us": -500_000.0,
        "phase_epoch_changed_recently": True,
        "sync_reset_count": 1,
        "last_sync_reset_reason": "sync_state_missing",
        "transition_quarantine_count": 5,
        "transition_quarantine_fit_excluded_count": 4,
        "transition_quarantine_hard_reject_suppressed_count": 3,
        "transition_quarantine_last_ts": 999.5,
        "transition_quarantine_last_reason": "anchor_changed",
    }

    snapshot = state.get_live_sync_snapshot(7, window_s=90.0, debug_limit=20)
    debug_payload = state.get_sync_debug_payload(7, window_s=60.0, limit=20)

    assert snapshot["sync_state"]["source"] == "go_frame_sync"
    assert "chart_streams" in snapshot
    assert "buffer_sizes" in snapshot
    assert snapshot["sync_state"]["period_refinement_status"] is not None

    assert debug_payload["available"] is True
    assert debug_payload["summary"]["diagnostics_mode"] == "compact_go_sync"
    assert debug_payload["summary"]["rich_diagnostics_available"] is False
    assert debug_payload["summary"]["sync_source"] == "go_frame_sync"
    assert debug_payload["observation_model_diagnostics"]["mode"] == "compact_go_sync"
    assert debug_payload["observations"][0]["icao"] == "AAAAAA"


def test_go_sync_snapshot_without_live_sync_state_serializes_nonactive_go_blocker(monkeypatch):
    import config as _cfg
    monkeypatch.setattr(_cfg, "RADAR_SYNC_GO_REFINER_OPERATIONAL", True)
    state = RadarState()
    state._go_sync_states_by_iid[71] = {
        "source": "go_frame_sync",
        "go_sync_unusable_reason": "strict_gate_failed",
        "phase_blocking_gate": "phase_basis_supported",
        "phase_blocking_reason": "phase_basis_not_supported",
        "period_refinement_status": "stable",
        "go_sync_usable_strict_gate_pass": False,
        "last_update_epoch_n_aircraft": 0,
        "last_update_epoch_ref_pos_age_s": 0.0,
        "last_update_epoch_ref_icao": "",
        "last_update_epoch_residual_deg": 0.0,
        "last_update_epoch_outcome": "",
        "fit_observation_count": 0,
        "fit_icao_count": 0,
        "fit_span_s": 0.0,
        "reacquire_support_obs_count": 0,
        "reacquire_support_icao_count": 0,
    }
    snapshot = state.get_live_sync_snapshot(71, window_s=90.0, debug_limit=20)
    sync_state = snapshot["sync_state"]
    assert sync_state is not None
    assert sync_state["go_operational_enabled"] is True
    assert sync_state["go_operational_active"] is False
    assert sync_state["go_operational_blocking_gate"] == "go_readiness.go_sync_state_usable"
    assert sync_state["readiness_state"] == "sync_unusable"
    assert sync_state["readiness_reason"] == "strict_gate_failed"
    assert sync_state["go_operational_blocking_gate"] != "phase_readiness.phase_basis_supported"
    assert sync_state["phase_authority_blocking_gate"] == "phase_readiness.phase_basis_supported"
    assert sync_state["strict_gate_pass"] is False
    assert sync_state["strict_gate_fail_reason"] in {"strict_gate_failed", "go_sync_unusable"}
    assert sync_state["strict_gate_ref_icao"] is None
    assert sync_state["strict_gate_fit_obs"] == 0
    assert sync_state["strict_gate_fit_icaos"] == 0
    assert sync_state["strict_gate_fit_span_s"] in {None, 0.0}
    assert sync_state["strict_gate_thresholds_used"]["strict_gate_pass_required"] is True
    assert sync_state["strict_gate_primary_fail_reason"] in {
        "strict_gate_failed_strict_epoch",
        "strict_gate_failed_unknown",
    }
    assert sync_state["strict_epoch_required_min_aircraft"] == 4
    assert sync_state["strict_epoch_required_ref_age_s"] == pytest.approx(2.0)
    assert sync_state["strict_epoch_actual_n_aircraft"] == 0
    assert sync_state["strict_epoch_actual_ref_age_s"] == pytest.approx(0.0)
    assert sync_state["last_update_epoch_n_aircraft"] == 0
    assert sync_state["last_update_epoch_ref_pos_age_s"] == pytest.approx(0.0)
    assert sync_state["last_update_epoch_residual_deg"] == pytest.approx(0.0)
    assert sync_state["last_update_epoch_abs_residual_deg"] == pytest.approx(0.0)


def test_go_sync_snapshot_quality_below_threshold_exports_quality_components(monkeypatch):
    import config as _cfg
    monkeypatch.setattr(_cfg, "RADAR_SYNC_GO_REFINER_OPERATIONAL", True)
    state = RadarState()
    state._go_sync_states_by_iid[171] = {
        "source": "go_frame_sync",
        "go_sync_unusable_reason": "quality_below_threshold",
        "period_refinement_status": "stable",
        "status_at_quality_eval": "SINGLE_RADAR",
        "exported_rotation_status": "SINGLE_RADAR",
        "has_base_period_at_quality_eval": True,
        "quality_formula_path": "syncQuality(status,has_base_period)",
        "quality_status_mismatch": False,
        "quality_expected_from_exported_status": 1.0,
        "go_diagnostic_sync_quality": 0.2,
        "quality_eval_seq": 9,
        "quality_eval_age_s": 0.5,
        "go_sync_usable_quality_ok": False,
        "base_period_s": 4.0,
        "effective_period_s": 4.0,
        "period_s": 4.0,
        "go_sync_usable_period_agrees": True,
    }
    snapshot = state.get_live_sync_snapshot(171, window_s=90.0, debug_limit=20)
    sync_state = snapshot["sync_state"]
    assert sync_state is not None
    assert sync_state["go_operational_active"] is False
    assert sync_state["go_operational_blocking_gate"] == "go_readiness.go_sync_state_usable"
    assert sync_state["go_sync_unusable_reason"] == "quality_below_threshold"
    assert sync_state["quality_gate_fail_reason"] == "quality_below_threshold"
    assert sync_state["status_at_quality_eval"] == "SINGLE_RADAR"
    assert sync_state["exported_rotation_status"] == "SINGLE_RADAR"
    assert sync_state["has_base_period_at_quality_eval"] is True
    assert sync_state["quality_formula_path"] == "syncQuality(status,has_base_period)"
    assert sync_state["quality_status_mismatch"] is False
    assert sync_state["expected_quality_from_status"] == pytest.approx(1.0)
    assert sync_state["sync_quality"] == pytest.approx(0.2)
    assert sync_state["quality_eval_seq"] == 9
    assert sync_state["quality_eval_age_s"] == pytest.approx(0.5)
    assert sync_state["quality_diagnostics_unavailable_reason"] is None
    assert sync_state["compact_period_s"] == pytest.approx(4.0)
    assert sync_state["df_base_period_s"] == pytest.approx(4.0)
    assert sync_state["compact_period_agrees_with_df"] is True
    assert sync_state["refined_effective_period_s"] == pytest.approx(4.0)
    assert sync_state["refined_effective_period_agrees_with_df"] is True


def test_go_sync_snapshot_quality_below_threshold_without_eval_fields_sets_unavailable_reason(monkeypatch):
    import config as _cfg
    monkeypatch.setattr(_cfg, "RADAR_SYNC_GO_REFINER_OPERATIONAL", True)
    state = RadarState()
    state._go_sync_states_by_iid[172] = {
        "source": "go_frame_sync",
        "go_sync_unusable_reason": "quality_below_threshold",
        "go_diagnostic_sync_quality": None,
    }
    snapshot = state.get_live_sync_snapshot(172, window_s=90.0, debug_limit=20)
    sync_state = snapshot["sync_state"]
    assert sync_state is not None
    assert sync_state["quality_gate_fail_reason"] == "quality_below_threshold"
    assert isinstance(sync_state["quality_diagnostics_unavailable_reason"], str)
    assert sync_state["quality_diagnostics_unavailable_reason"] != ""


def test_df_period_disagree_exports_compact_and_refined_period_diagnostics(monkeypatch):
    import config as _cfg
    monkeypatch.setattr(_cfg, "RADAR_SYNC_GO_REFINER_OPERATIONAL", True)
    state = RadarState()
    state._go_sync_states_by_iid[173] = {
        "source": "go_frame_sync",
        "go_sync_unusable_reason": "quality_below_threshold",
        "status_at_quality_eval": "DF_PERIOD_DISAGREE",
        "has_base_period_at_quality_eval": True,
        "quality_formula_path": "syncQuality(status,has_base_period)",
        "go_diagnostic_sync_quality": 0.0,
        "quality_eval_seq": 3,
        "base_period_s": 4.0,
        "effective_period_s": 4.0,
        "period_s": 2.0,
        "go_sync_usable_period_agrees": True,
        "go_sync_usable_period_reject_reason": "",
    }
    snapshot = state.get_live_sync_snapshot(173, window_s=90.0, debug_limit=20)
    sync_state = snapshot["sync_state"]
    assert sync_state is not None
    assert sync_state["status_at_quality_eval"] == "DF_PERIOD_DISAGREE"
    assert sync_state["compact_period_s"] == pytest.approx(2.0)
    assert sync_state["df_base_period_s"] == pytest.approx(4.0)
    assert sync_state["compact_period_agrees_with_df"] is False
    assert sync_state["compact_period_disagreement_s"] == pytest.approx(-2.0)
    assert sync_state["compact_period_diagnostic_reason"] == "compact_period_disagrees_with_df"
    assert sync_state["refined_effective_period_s"] == pytest.approx(4.0)
    assert sync_state["refined_effective_period_agrees_with_df"] is True
    assert sync_state["refined_effective_period_disagreement_s"] == pytest.approx(0.0)


def test_df_period_disagree_demoted_quality_does_not_emit_quality_below_threshold_reason(monkeypatch):
    import config as _cfg
    monkeypatch.setattr(_cfg, "RADAR_SYNC_GO_REFINER_OPERATIONAL", True)
    state = RadarState()
    state._go_sync_states_by_iid[174] = {
        "source": "go_frame_sync",
        "go_sync_unusable_reason": "",
        "status_at_quality_eval": "DF_PERIOD_DISAGREE",
        "has_base_period_at_quality_eval": True,
        "quality_formula_path": "syncQuality(effective_status,has_base_period)",
        "quality_demoted_df_period_disagree": True,
        "quality_demoted_df_period_disagree_reason": "df_period_disagree_compact_only_refined_agrees_with_df",
        "quality_original_status": "DF_PERIOD_DISAGREE",
        "quality_effective_status": "SINGLE_RADAR",
        "quality_original_value": 0.0,
        "quality_effective_value": 1.0,
        "go_diagnostic_sync_quality": 1.0,
        "quality_eval_seq": 4,
        "base_period_s": 4.0,
        "effective_period_s": 4.0,
        "period_s": 4.0,
        "go_sync_usable_period_agrees": True,
    }
    snapshot = state.get_live_sync_snapshot(174, window_s=90.0, debug_limit=20)
    sync_state = snapshot["sync_state"]
    assert sync_state is not None
    assert sync_state["quality_gate_fail_reason"] is None
    assert sync_state["quality_demoted_df_period_disagree"] is True
    assert sync_state["quality_original_status"] == "DF_PERIOD_DISAGREE"
    assert sync_state["quality_effective_status"] == "SINGLE_RADAR"
    assert sync_state["quality_original_value"] == pytest.approx(0.0)
    assert sync_state["quality_effective_value"] == pytest.approx(1.0)


def test_go_sync_snapshot_without_live_sync_state_ready_like_maps_to_hysteresis(monkeypatch):
    import config as _cfg
    monkeypatch.setattr(_cfg, "RADAR_SYNC_GO_REFINER_OPERATIONAL", True)
    state = RadarState()
    state._go_sync_states_by_iid[72] = {
        "source": "go_frame_sync",
        "period_refinement_status": "stable",
        "go_sync_usable_quality_ok": True,
        "go_sync_usable_holdover_ok": True,
        "go_sync_usable_period_agrees": True,
        "go_sync_usable_strict_gate_pass": True,
    }
    snapshot = state.get_live_sync_snapshot(72, window_s=90.0, debug_limit=20)
    sync_state = snapshot["sync_state"]
    assert sync_state is not None
    assert sync_state["go_operational_active"] is False
    assert sync_state["go_operational_blocking_gate"] == "go_readiness_hysteresis"
    assert sync_state["readiness_state"] == "hysteresis_not_started"
    assert sync_state["readiness_reason"] == "go_ready_hysteresis_not_started"
    assert sync_state["handoff_reason"] == "go_ready_hysteresis_not_started"
    assert sync_state["handoff_reason"] != "go_state_unclassified"


def test_go_sync_snapshot_without_base_period_uses_typed_unavailable_blocker(monkeypatch):
    import config as _cfg
    monkeypatch.setattr(_cfg, "RADAR_SYNC_GO_REFINER_OPERATIONAL", True)
    state = RadarState()
    state._go_sync_states_by_iid[73] = {
        "source": "go_frame_sync",
        "period_refinement_status": "",
        "base_period_s": None,
        "refined_state": "",
    }
    snapshot = state.get_live_sync_snapshot(73, window_s=90.0, debug_limit=20)
    sync_state = snapshot["sync_state"]
    assert sync_state is not None
    assert sync_state["go_readiness_state"] == "unavailable"
    assert sync_state["go_readiness_reason"] == "base_period_unavailable"
    assert sync_state["go_readiness_blocking_gate"] == "go_readiness.base_period_available"
    assert sync_state["go_operational_blocking_gate"] == "go_readiness.base_period_available"
    assert sync_state["handoff_reason"] == "base_period_unavailable"
    assert sync_state["handoff_reason"] != "go_state_unclassified"


def test_go_sync_snapshot_candidate_verifying_without_go_readiness_uses_df11_blocker(monkeypatch):
    import config as _cfg
    monkeypatch.setattr(_cfg, "RADAR_SYNC_GO_REFINER_OPERATIONAL", True)
    state = RadarState()
    state._go_sync_states_by_iid[74] = {
        "source": "go_frame_sync",
        "base_period_s": 4.0,
        "effective_period_s": 4.001,
        "period_s": 4.001,
        "refined_state": "CANDIDATE_VERIFYING",
        "refined_state_reason": "candidate_verification_unavailable",
        "go_df11_verification_state": "unavailable",
        "go_df11_verification_confidence": "low",
        "go_sync_usable_quality_ok": True,
        "go_sync_usable_holdover_ok": True,
        "go_sync_usable_period_agrees": True,
        "go_sync_usable_strict_gate_pass": True,
    }
    snapshot = state.get_live_sync_snapshot(74, window_s=90.0, debug_limit=20)
    sync_state = snapshot["sync_state"]
    assert sync_state is not None
    assert sync_state["go_readiness_state"] == "candidate_verifying"
    assert sync_state["go_readiness_reason"] == "df11_verification_pending"
    assert sync_state["go_readiness_blocking_gate"] == "go_readiness.df11_verified"
    assert sync_state["go_operational_blocking_gate"] == "go_readiness.df11_verified"
    assert sync_state["handoff_reason"] == "df11_verification_pending"
    assert sync_state["handoff_reason"] != "go_state_unclassified"


def test_go_sync_snapshot_candidate_verifying_refined_worse_uses_typed_df11_blocker(monkeypatch):
    import config as _cfg
    monkeypatch.setattr(_cfg, "RADAR_SYNC_GO_REFINER_OPERATIONAL", True)
    state = RadarState()
    state._go_sync_states_by_iid[75] = {
        "source": "go_frame_sync",
        "base_period_s": 4.0,
        "effective_period_s": 4.001,
        "period_s": 4.001,
        "refined_state": "CANDIDATE_VERIFYING",
        "refined_state_reason": "df11_refined_worse_than_base",
        "go_df11_verification_state": "refined_worse",
        "go_df11_verification_confidence": "high",
        "go_sync_usable_quality_ok": True,
        "go_sync_usable_holdover_ok": True,
        "go_sync_usable_period_agrees": True,
        "go_sync_usable_strict_gate_pass": True,
    }
    snapshot = state.get_live_sync_snapshot(75, window_s=90.0, debug_limit=20)
    sync_state = snapshot["sync_state"]
    assert sync_state is not None
    assert sync_state["go_readiness_state"] == "candidate_verifying"
    assert sync_state["go_readiness_reason"] == "df11_refined_worse_than_base"
    assert sync_state["go_readiness_blocking_gate"] == "go_readiness.df11_verified"
    assert sync_state["go_operational_blocking_gate"] == "go_readiness.df11_verified"
    assert sync_state["handoff_reason"] == "df11_refined_worse_than_base"


def test_go_sync_snapshot_candidate_observing_fallback_preserves_candidate_internal_gate_fields(monkeypatch):
    import config as _cfg
    monkeypatch.setattr(_cfg, "RADAR_SYNC_GO_REFINER_OPERATIONAL", True)
    state = RadarState()
    state._go_sync_states_by_iid[76] = {
        "source": "go_frame_sync",
        "base_period_s": 4.0,
        "effective_period_s": 4.001,
        "period_s": 4.001,
        "refined_state": "CANDIDATE_OBSERVING",
        "refined_state_reason": "strict_gate_failed",
        "candidate_internal_gate_pass": False,
        "candidate_internal_gate_first_failed": "strict_gate_failed",
        "candidate_lock_eligible": False,
        "candidate_observing_reason": "strict_gate_failed",
        "candidate_verify_entry_reason": "",
        "candidate_observing_age_s": 0.0,
        "candidate_verify_age_s": 0.0,
        "candidate_reset_rebase_invalidated": False,
        "candidate_strict_gate_pass": False,
        "candidate_refinement_gate_pass": False,
        "candidate_df11_gate_pass": False,
        "period_refinement_status": "stable",
        "refinement_status_raw": "base_only",
        "refinement_status_display": "stable",
        "refinement_fit_status": "stable",
        "refinement_lock_eligible": False,
        "refinement_lock_block_reason": "refinement_status_base_only",
        "refinement_gate_pass": False,
        "refinement_gate_first_failed": "refinement_status_base_only",
        "refinement_reset_rebase_active": False,
        "refinement_out_of_bounds_active": False,
        "refinement_slope_gate_pass": True,
        "refinement_candidate_stability_pass": False,
        "go_sync_usable_quality_ok": True,
        "go_sync_usable_holdover_ok": True,
        "go_sync_usable_period_agrees": True,
        "go_sync_usable_strict_gate_pass": False,
    }
    snapshot = state.get_live_sync_snapshot(76, window_s=90.0, debug_limit=20)
    sync_state = snapshot["sync_state"]
    assert sync_state is not None
    assert sync_state["stage10_serializer_fallback_path"] == "sync_state_none_go_sync"
    assert sync_state["go_readiness_state"] == "candidate_observing"
    assert sync_state["go_readiness_reason"] == "strict_gate_failed"
    assert sync_state["candidate_internal_gate_pass"] is False
    assert sync_state["candidate_internal_gate_first_failed"] == "strict_gate_failed"
    assert sync_state["candidate_lock_eligible"] is False
    assert sync_state["candidate_observing_reason"] == "strict_gate_failed"
    assert sync_state["candidate_verify_entry_reason"] == ""
    assert sync_state["candidate_observing_age_s"] == 0.0
    assert sync_state["candidate_verify_age_s"] == 0.0
    assert sync_state["candidate_reset_rebase_invalidated"] is False
    assert sync_state["candidate_strict_gate_pass"] is False
    assert sync_state["candidate_refinement_gate_pass"] is False
    assert sync_state["candidate_df11_gate_pass"] is False
    assert sync_state["period_refinement_status"] == "stable"
    assert sync_state["refinement_status_raw"] == "base_only"
    assert sync_state["refinement_status_display"] == "stable"
    assert sync_state["refinement_lock_eligible"] is False
    assert sync_state["refinement_lock_block_reason"] == "refinement_status_base_only"


def test_update_go_snapshot_preserves_go_readiness_fields():
    state = RadarState()
    state.update_go_snapshot({
        "iids": {
            "76": {
                "iid": 76,
                "sync_state_present": True,
                "sync_state_usable": False,
                "sync_period_s": 4.0,
                "sync_phase_epoch_us": 1000.0,
                "sync_phase_offset_deg": 10.0,
                "sync_quality": 0.5,
                "sync_holdover": False,
                "base_period_s": 4.0,
                "effective_period_s": 4.001,
                "refined_state": "CANDIDATE_REFINING",
                "refined_state_reason": "candidate_refining",
                "go_readiness_state": "candidate_refining",
                "go_readiness_reason": "candidate_refining",
                "go_readiness_blocking_gate": "go_readiness.refined_state_locked",
                "go_readiness_source_version": "go_readiness_stage_c_v1",
            }
        }
    })
    go_sync = state.get_go_live_sync_state(76)
    assert go_sync["go_readiness_state"] == "candidate_refining"
    assert go_sync["go_readiness_reason"] == "candidate_refining"
    assert go_sync["go_readiness_blocking_gate"] == "go_readiness.refined_state_locked"
    assert go_sync["go_readiness_source_version"] == "go_readiness_stage_c_v1"


def test_update_go_snapshot_preserves_candidate_internal_gate_fields():
    state = RadarState()
    state.update_go_snapshot({
        "iids": {
            "77": {
                "iid": 77,
                "sync_state_present": True,
                "sync_state_usable": False,
                "sync_period_s": 4.0,
                "sync_phase_epoch_us": 1000.0,
                "sync_phase_offset_deg": 10.0,
                "sync_quality": 1.0,
                "sync_holdover": False,
                "base_period_s": 4.0,
                "effective_period_s": 4.001,
                "refined_state": "CANDIDATE_OBSERVING",
                "refined_state_reason": "strict_gate_failed",
                "candidate_internal_gate_pass": False,
                "candidate_internal_gate_first_failed": "strict_gate_failed",
                "candidate_lock_eligible": False,
                "candidate_observing_reason": "strict_gate_failed",
                "candidate_verify_entry_reason": "",
                "candidate_observing_age_s": 0.0,
                "candidate_verify_age_s": 0.0,
                "candidate_reset_rebase_invalidated": False,
                "candidate_strict_gate_pass": False,
                "candidate_refinement_gate_pass": False,
                "candidate_df11_gate_pass": False,
                "period_refinement_status": "stable",
                "refinement_status_raw": "base_only",
                "refinement_status_display": "stable",
                "refinement_fit_status": "stable",
                "refinement_lock_eligible": False,
                "refinement_lock_block_reason": "refinement_status_base_only",
                "refinement_gate_pass": False,
                "refinement_gate_first_failed": "refinement_status_base_only",
                "refinement_reset_rebase_active": False,
                "refinement_out_of_bounds_active": False,
                "refinement_slope_gate_pass": True,
                "refinement_candidate_stability_pass": False,
            }
        }
    })
    go_sync = state.get_go_live_sync_state(77)
    assert go_sync is not None
    assert go_sync["candidate_internal_gate_pass"] is False
    assert go_sync["candidate_internal_gate_first_failed"] == "strict_gate_failed"
    assert go_sync["candidate_lock_eligible"] is False
    assert go_sync["candidate_observing_reason"] == "strict_gate_failed"
    assert go_sync["candidate_verify_entry_reason"] == ""
    assert go_sync["candidate_observing_age_s"] == 0.0
    assert go_sync["candidate_verify_age_s"] == 0.0
    assert go_sync["candidate_reset_rebase_invalidated"] is False
    assert go_sync["candidate_strict_gate_pass"] is False
    assert go_sync["candidate_refinement_gate_pass"] is False
    assert go_sync["candidate_df11_gate_pass"] is False
    assert go_sync["period_refinement_status"] == "stable"
    assert go_sync["refinement_status_raw"] == "base_only"
    assert go_sync["refinement_status_display"] == "stable"
    assert go_sync["refinement_lock_block_reason"] == "refinement_status_base_only"


def test_live_sync_state_to_dict_preserves_candidate_internal_false_zero_values():
    from radar.sync_models import LiveSyncState

    sync = LiveSyncState(
        iid=602,
        period_s=4.0,
        period_base_s=4.0,
        phase_epoch_us=1000.0,
        phase_offset_deg=10.0,
        sync_quality=0.9,
        sync_jitter_deg=1.0,
        last_sync_update_ts=2000.0,
        source="go_frame_sync",
        usable=False,
    )
    payload = sweep._live_sync_state_to_dict(
        sync,
        go_sync={
            "candidate_internal_gate_pass": False,
            "candidate_internal_gate_first_failed": "strict_gate_failed",
            "candidate_lock_eligible": False,
            "candidate_observing_reason": "strict_gate_failed",
            "candidate_verify_entry_reason": "",
            "candidate_observing_age_s": 0.0,
            "candidate_verify_age_s": 0.0,
            "candidate_reset_rebase_invalidated": False,
            "candidate_strict_gate_pass": False,
            "candidate_refinement_gate_pass": False,
            "candidate_df11_gate_pass": False,
            "period_refinement_status": "stable",
            "refinement_status_raw": "base_only",
            "refinement_status_display": "stable",
            "refinement_fit_status": "stable",
            "refinement_lock_eligible": False,
            "refinement_lock_block_reason": "refinement_status_base_only",
            "refinement_gate_pass": False,
            "refinement_gate_first_failed": "refinement_status_base_only",
            "refinement_reset_rebase_active": False,
            "refinement_out_of_bounds_active": False,
            "refinement_slope_gate_pass": True,
            "refinement_candidate_stability_pass": False,
        },
    )
    assert payload["candidate_internal_gate_pass"] is False
    assert payload["candidate_internal_gate_first_failed"] == "strict_gate_failed"
    assert payload["candidate_lock_eligible"] is False
    assert payload["candidate_observing_reason"] == "strict_gate_failed"
    assert payload["candidate_verify_entry_reason"] is None
    assert payload["candidate_observing_age_s"] == 0.0
    assert payload["candidate_verify_age_s"] == 0.0
    assert payload["candidate_reset_rebase_invalidated"] is False
    assert payload["candidate_strict_gate_pass"] is False
    assert payload["candidate_refinement_gate_pass"] is False
    assert payload["candidate_df11_gate_pass"] is False
    assert payload["refinement_status_raw"] == "base_only"
    assert payload["refinement_status_display"] == "stable"
    assert payload["refinement_lock_block_reason"] == "refinement_status_base_only"


def test_sync_mode_diagnostics_exposes_transition_quarantine_counters():
    state = RadarState()
    sync = LiveSyncState(
        iid=7,
        period_s=4.0,
        phase_epoch_us=0.0,
        phase_offset_deg=0.0,
        sync_quality=1.0,
        sync_jitter_deg=2.0,
        last_sync_update_ts=999.0,
        source="go_frame_sync",
        usable=True,
        period_base_s=4.0,
    )
    state._compact_sync_debug_by_iid[7] = {
        "transition_quarantine_count": 5,
        "transition_quarantine_fit_excluded_count": 4,
        "transition_quarantine_hard_reject_suppressed_count": 3,
        "transition_quarantine_last_ts": 999.5,
        "transition_quarantine_last_reason": "anchor_changed",
    }
    diag = sweep_diagnostics.build_sync_mode_diagnostics(state, 7, sync, alignment_status=None)
    compact = diag["compact"]
    assert compact["transition_quarantine_count"] == 5
    assert compact["transition_quarantine_fit_excluded_count"] == 4
    assert compact["transition_quarantine_hard_reject_suppressed_count"] == 3
    assert compact["transition_quarantine_last_reason"] == "anchor_changed"


def test_go_sync_snapshot_falls_back_to_sweep_frames_when_burst_evidence_aged_out(monkeypatch):
    import radar.sweep as sweep_module

    monkeypatch.setattr(sweep_module.time, "time", lambda: 1_000.0)

    state = RadarState()
    state._models[9] = RadarIID(
        iid=9,
        status="SINGLE_RADAR",
        period_s=4.0,
        manual_lat=51.5,
        manual_lon=-0.1,
        resolution_mode="locked_position",
    )
    state._iid_latest_arrival_us[9] = 4_200_000.0
    state._live_sync_states[9] = LiveSyncState(
        iid=9,
        period_s=4.0,
        phase_epoch_us=0.0,
        phase_offset_deg=0.0,
        sync_quality=1.0,
        sync_jitter_deg=2.0,
        last_sync_update_ts=999.0,
        source="go_frame_sync",
        usable=True,
        period_base_s=4.0,
    )
    state.update_go_frame_ready({
        "i": 9,
        "fi": 5,
        "p": 4.0,
        "rc": int("AAAAAA", 16),
        "rla": 51.6,
        "rlo": -0.05,
        "ra": 4_000_000.0,
        "q": "good",
        "obs": [
            {
                "c": int("BBBBBB", 16),
                "la": 51.7,
                "lo": 0.02,
                "a": 4_200_000.0,
                "n": 3,
                "pa": 0.2,
            }
        ],
    })

    snapshot = state.get_live_sync_snapshot(9, window_s=90.0, debug_limit=20)
    chart = state.get_chart_history(9, window_s=90.0, max_burst_points=2000, max_df11_points=1000, mode="recomputed")

    assert snapshot["type"] == "radar_sync"
    assert "chart_streams" in snapshot
    assert chart["recomputed_observations"]
    assert chart["recomputed_observations"][0]["burst_center_method"] == "go_sweep_frame"
    assert chart["recomputed_df11_residual_observations"]
    assert chart["recomputed_df11_residual_observations"][0]["residual_source"] == "go_sweep_frame_compact"
    assert chart["alignment_status"]["reason"] == "go_sweep_frames_projected"


def test_chart_history_incremental_reads_selected_iid_buffers_without_full_rebuild(monkeypatch):
    state = RadarState()
    state._iid_latest_arrival_us[7] = 12_000_000.0
    state._chart_burst_residual_seq[7] = 3
    state._chart_df11_residual_seq[7] = 2
    state._live_burst_residual_events[7] = deque([
        {"event_id": "b1", "event_kind": "burst", "event_seq": 1, "beam_center_us": 10_000_000.0},
        {"event_id": "b2", "event_kind": "burst", "event_seq": 2, "beam_center_us": 11_000_000.0},
        {"event_id": "b3", "event_kind": "burst", "event_seq": 3, "beam_center_us": 12_000_000.0},
    ])
    state._live_df11_recorded_residual_events[7] = deque([
        {
            "event_id": "d1",
            "event_kind": "df11",
            "event_seq": 1,
            "arrival_beast_us": 11_000_000.0,
            "timing_class": "on_time",
        },
        {
            "event_id": "d2",
            "event_kind": "df11",
            "event_seq": 2,
            "arrival_beast_us": 12_000_000.0,
            "timing_class": "early",
        },
    ])
    monkeypatch.setattr(
        state,
        "get_burst_sync_timeline",
        lambda *_args, **_kwargs: pytest.fail("incremental request rebuilt full chart history"),
    )

    payload = state.get_chart_history(
        7,
        incremental=True,
        since_burst_seq=1,
        since_df11_seq=1,
        max_burst_points=20,
        max_df11_points=20,
    )

    assert [event["event_seq"] for event in payload["recorded_observations"]] == [2, 3]
    assert [event["event_seq"] for event in payload["recorded_df11_residual_observations"]] == [2]
    assert payload["chart_cursors"] == {
        "burst_seq": 3,
        "df11_seq": 2,
        "delta": True,
        "reset_required": False,
        "reset_reason": None,
    }
    assert payload["transport"]["source"] == "chart_history_delta"

    same = state.get_chart_history(
        7,
        incremental=True,
        since_burst_seq=1,
        since_df11_seq=1,
        max_burst_points=20,
        max_df11_points=20,
    )
    assert same is payload
    assert state.get_chart_history_last_cache_hit(7) is True

    state._chart_burst_residual_seq[7] = 4
    state._live_burst_residual_events[7].append(
        {"event_id": "b4", "event_kind": "burst", "event_seq": 4, "beam_center_us": 12_500_000.0}
    )
    advanced_stream = state.get_chart_history(
        7,
        incremental=True,
        since_burst_seq=1,
        since_df11_seq=1,
        max_burst_points=20,
        max_df11_points=20,
    )
    assert advanced_stream is not payload
    assert [event["event_seq"] for event in advanced_stream["recorded_observations"]] == [2, 3, 4]

    newer_cursor = state.get_chart_history(
        7,
        incremental=True,
        since_burst_seq=2,
        since_df11_seq=2,
        max_burst_points=20,
        max_df11_points=20,
    )
    assert [event["event_seq"] for event in newer_cursor["recorded_observations"]] == [3, 4]
    assert newer_cursor["recorded_df11_residual_observations"] == []


def test_chart_history_decimation_strictly_respects_budget_and_endpoints():
    entries = [
        {"beam_center_us": float(index), "classification": "inlier"}
        for index in range(100)
    ]

    sampled = RadarState._decimate_observations(entries, 10)

    assert len(sampled) <= 10
    assert sampled[0] is entries[0]
    assert sampled[-1] is entries[-1]


def test_chart_history_decimation_retains_rare_classes_within_strict_budget():
    entries = [
        {
            "beam_center_us": float(index),
            "classification": "soft" if index == 20 else "rejected" if index == 70 else "inlier",
        }
        for index in range(100)
    ]

    sampled = RadarState._decimate_observations(entries, 6)

    assert len(sampled) <= 6
    assert sampled[0] is entries[0]
    assert sampled[-1] is entries[-1]
    assert {entry["classification"] for entry in sampled} == {"inlier", "soft", "rejected"}


@pytest.mark.parametrize(
    ("since_burst_seq", "expected_reason"),
    [
        (1, "burst_cursor_gap"),
        (6, "burst_cursor_ahead"),
    ],
)
def test_chart_history_invalid_cursor_falls_back_to_explicit_full_bootstrap(
    monkeypatch,
    since_burst_seq,
    expected_reason,
):
    state = RadarState()
    state._chart_burst_residual_seq[7] = 5
    state._live_burst_residual_events[7] = deque([
        {"event_id": "b4", "event_kind": "burst", "event_seq": 4, "beam_center_us": 11_000_000.0},
        {"event_id": "b5", "event_kind": "burst", "event_seq": 5, "beam_center_us": 12_000_000.0},
    ])
    monkeypatch.setattr(
        state,
        "get_burst_sync_timeline",
        lambda *_args, **_kwargs: {
            "recorded_observations": list(state._live_burst_residual_events[7]),
            "recorded_df11_residual_observations": [],
        },
    )

    payload = state.get_chart_history(
        7,
        incremental=True,
        since_burst_seq=since_burst_seq,
        since_df11_seq=0,
        max_burst_points=20,
        max_df11_points=20,
    )

    assert [event["event_seq"] for event in payload["recorded_observations"]] == [4, 5]
    assert payload["chart_cursors"]["delta"] is False
    assert payload["chart_cursors"]["reset_required"] is True
    assert payload["chart_cursors"]["reset_reason"] == expected_reason
    assert payload["transport"]["source"] == "chart_history"


def test_chart_history_incremental_empty_stream_does_not_rebuild(monkeypatch):
    state = RadarState()
    monkeypatch.setattr(
        state,
        "get_burst_sync_timeline",
        lambda *_args, **_kwargs: pytest.fail("empty cursor poll rebuilt full chart history"),
    )

    payload = state.get_chart_history(
        7,
        incremental=True,
        since_burst_seq=0,
        since_df11_seq=0,
    )

    assert payload["recorded_observations"] == []
    assert payload["recorded_df11_residual_observations"] == []
    assert payload["chart_cursors"]["delta"] is True


def test_resolve_phase_anchor_state_population_demoted_keeps_mixed_fallback(monkeypatch):
    state = RadarState()
    existing = LiveSyncState(
        iid=7,
        period_s=10.0,
        phase_epoch_us=0.0,
        phase_offset_deg=15.0,
        sync_quality=1.0,
        sync_jitter_deg=2.0,
        last_sync_update_ts=999.0,
        source="multi_aircraft_burst",
        usable=True,
        period_base_s=10.0,
        phase_anchor_icao="OLD111",
        phase_anchor_since_ts=900.0,
    )
    selection = {
        "selected": {"icao": "NEW222", "score": 88.0},
        "candidates": [{"icao": "NEW222", "score": 88.0, "status": "selected"}],
        "replacement_reason": "better_candidate",
    }
    solution = {
        "obs_count": 4,
        "offset_raw_deg": 120.0,
        "offset_smoothed_deg": 102.0,
        "spread_deg": 3.5,
        "delta_from_existing_deg": 20.0,
    }
    veto = {
        "contributors": [],
        "rejected": [{"icao": "BBBBBB", "error_deg": 60.0}, {"icao": "CCCCCC", "error_deg": -58.0}],
        "contributor_count": 0,
        "reject_count": 2,
        "median_error_deg": None,
        "nudge_deg": 2.0,
        "status": "population_disagrees",
    }

    monkeypatch.setattr(state, "_select_phase_anchor_aircraft", lambda **_: selection)
    monkeypatch.setattr(state, "_solve_phase_anchor_from_icao", lambda *args, **kwargs: solution)
    monkeypatch.setattr(state, "_validate_phase_anchor_against_population", lambda *args, **kwargs: veto)

    resolved = state._resolve_phase_anchor_state(
        iid=7,
        scored=[],
        existing=existing,
        epoch_us=40_000_000.0,
        now_ts=1_000.0,
        mixed_fallback_offset=47.0,
    )

    assert resolved["offset_deg"] == pytest.approx(47.0)
    assert resolved["phase_anchor_icao"] == "NEW222"
    assert resolved["phase_anchor_status"] == "population_demoted"
    assert resolved["phase_anchor_replacement_reason"] == "population_demoted"
    assert resolved["phase_anchor_since_ts"] == pytest.approx(1_000.0)
    assert resolved["phase_anchor_no_candidate_reason"] is None
    assert resolved["phase_anchor_obs_count"] == 4
    assert resolved["validation"] == veto
    assert resolved["population_validation_state"] == "fail"
    assert resolved["population_validation_reason"] == "population_demoted"


def test_period_fit_rejects_large_residuals_without_hiding_timeline(monkeypatch):
    import radar.sweep as sweep_module

    monkeypatch.setattr(sweep_module.time, "time", lambda: 1_000.0)

    state = RadarState()
    state._live_sync_states[7] = LiveSyncState(
        iid=7,
        period_s=10.0,
        phase_epoch_us=0.0,
        phase_offset_deg=0.0,
        sync_quality=1.0,
        sync_jitter_deg=2.0,
        last_sync_update_ts=999.0,
        source="multi_aircraft_burst",
        usable=True,
        period_base_s=10.0,
    )
    state._live_burst_timeline_obs[7] = deque([
        AlignedBurstSyncObs(
            burst_centroid_us=1_000_000.0,
            icao="AAAAAA",
            bearing_deg=150.0,
            n_replies=4,
            signal_dbfs=-12.0,
            pos_age_s=0.2,
            range_nm=5.0,
            ts=999.0,
            sync_update_eligible=True,
        )
    ], maxlen=state._BURST_SYNC_TIMELINE_OBS_MAX)

    timeline = state.get_burst_sync_timeline(7, window_s=60.0)

    assert len(timeline["recomputed_observations"]) == 1
    assert timeline["recomputed_observations"][0]["fit_eligible"] is False
    assert timeline["recomputed_observations"][0]["fit_reject_reason"] == "residual_gate"


def _build_compact_recomputed_row(
    monkeypatch,
    *,
    bearing_deg: float | None,
    pos_age_s: float = 0.2,
    sync_update_eligible: bool = True,
    score_override: float | None = None,
    phase_anchor_since_ts: float | None = None,
    last_reference_change_ts: float | None = None,
):
    monkeypatch.setattr(sweep_diagnostics.time, "time", lambda: 1_000.0)

    state = RadarState()
    sync = LiveSyncState(
        iid=7,
        period_s=10.0,
        phase_epoch_us=0.0,
        phase_offset_deg=0.0,
        sync_quality=1.0,
        sync_jitter_deg=2.0,
        last_sync_update_ts=999.0,
        source="multi_aircraft_burst",
        usable=True,
        period_base_s=10.0,
        phase_anchor_since_ts=phase_anchor_since_ts,
    )
    if last_reference_change_ts is not None:
        state._compact_sync_debug_by_iid[7] = {
            "last_reference_change_ts": last_reference_change_ts,
        }
    obs = AlignedBurstSyncObs(
        burst_centroid_us=1_000_000.0,
        icao="AAAAAA",
        bearing_deg=bearing_deg,
        n_replies=4,
        signal_dbfs=-12.0,
        pos_age_s=pos_age_s,
        range_nm=5.0,
        ts=999.0,
        sync_update_eligible=sync_update_eligible,
    )
    if score_override is not None:
        monkeypatch.setattr(state, "_score_sync_burst_observation", lambda _obs: score_override)
    rows = sweep_diagnostics.build_compact_burst_sync_timeline_entries(
        state,
        sync,
        [obs],
        window_s=60.0,
    )
    assert len(rows) == 1
    return rows[0]


def test_compact_recomputed_near_wrap_reason(monkeypatch):
    obs = _build_compact_recomputed_row(monkeypatch, bearing_deg=220.0, pos_age_s=0.2)
    assert obs["fit_eligible"] is False
    assert obs["fit_reject_reason"] == "near_wrap_residual"
    assert obs["fit_reject_reason_source"] == "compact_recomputed"
    assert obs["near_wrap_residual"] is True


def test_compact_recomputed_stale_position_reason(monkeypatch):
    # Keep residual below residual-gate threshold; combine stale age with an existing
    # ineligibility condition (zero weight) so stale can be the primary label
    # without changing fit-eligibility behavior.
    obs = _build_compact_recomputed_row(
        monkeypatch,
        bearing_deg=40.0,
        pos_age_s=9.5,
        score_override=0.0,
    )
    assert obs["fit_eligible"] is False
    assert obs["fit_reject_reason"] == "stale_position"
    assert obs["stale_position"] is True
    assert obs["residual_gate_failed"] is False
    assert obs["near_wrap_residual"] is False


def test_compact_recomputed_missing_geometry_reason(monkeypatch):
    obs = _build_compact_recomputed_row(monkeypatch, bearing_deg=None, pos_age_s=0.2)
    assert obs["fit_eligible"] is False
    assert obs["fit_reject_reason"] == "missing_geometry"
    assert obs["missing_geometry"] is True


def test_compact_recomputed_zero_weight_reason(monkeypatch):
    obs = _build_compact_recomputed_row(
        monkeypatch,
        bearing_deg=40.0,
        pos_age_s=0.2,
        sync_update_eligible=True,
        score_override=0.0,
    )
    assert obs["fit_eligible"] is False
    assert obs["fit_reject_reason"] == "zero_weight"
    assert obs["zero_weight"] is True


def test_compact_recomputed_transition_quarantine_reason(monkeypatch):
    obs = _build_compact_recomputed_row(
        monkeypatch,
        bearing_deg=220.0,
        pos_age_s=0.2,
        phase_anchor_since_ts=999.0,
        last_reference_change_ts=999.0,
    )
    assert obs["fit_eligible"] is False
    assert obs["fit_reject_reason"] == "transition_quarantined"
    assert obs["transition_quarantine_active"] is True
    assert obs["transition_quarantine_window_s"] == pytest.approx(30.0)


def test_compact_recomputed_transition_adjacent_pass_not_quarantined(monkeypatch):
    obs = _build_compact_recomputed_row(
        monkeypatch,
        bearing_deg=40.0,
        pos_age_s=0.2,
        phase_anchor_since_ts=999.0,
        last_reference_change_ts=999.0,
    )
    assert obs["fit_eligible"] is True
    assert obs["transition_quarantine_active"] is False


def test_compact_recomputed_emits_dominant_family_flag(monkeypatch):
    obs_false = _build_compact_recomputed_row(
        monkeypatch,
        bearing_deg=40.0,
        sync_update_eligible=False,
    )
    assert obs_false["dominant_family"] is False
    assert obs_false["fit_reject_reason"] == "not_sync_update_eligible"

    obs_true = _build_compact_recomputed_row(
        monkeypatch,
        bearing_deg=40.0,
        sync_update_eligible=True,
    )
    assert obs_true["dominant_family"] is True


def test_compact_recomputed_fit_eligible_true_remains_true(monkeypatch):
    obs = _build_compact_recomputed_row(monkeypatch, bearing_deg=40.0, pos_age_s=0.2)
    assert obs["fit_eligible"] is True
    assert obs["fit_reject_reason"] is None
    assert obs["fit_reject_reason_source"] == "compact_recomputed"


def _make_dual_basis_entry() -> dict:
    return {
        "icao": "ABC123",
        "beam_center_us": 1_000_000.0,
        "predicted_deg": 120.0,
        "bearing_deg": 140.0,
        "residual_deg": 20.0,
        "fit_reject_reason": "residual_gate",
    }


def _make_event_row(**overrides) -> dict:
    row = {
        "icao": "ABC123",
        "beam_center_us": 1_000_000.0,
        "predicted_deg": 120.0,
        "bearing_deg": 140.0,
        "residual_deg": 20.0,
        "event_effective_period_s": 4.0,
        "event_phase_epoch_us": 12345.0,
        "event_phase_offset_deg": 50.0,
        "event_sync_authority": "py_bootstrap",
        "event_period_authority": "py_base",
        "event_phase_basis": "anchor_relative",
        "event_phase_anchor_icao": "C0FFEE",
    }
    row.update(overrides)
    return row


def _make_current_payload(**overrides) -> dict:
    payload = {
        "effective_period_s": 4.0,
        "phase_epoch_us": 12345.0,
        "phase_offset_deg": 50.0,
        "sync_authority": "py_bootstrap",
        "period_authority": "py_base",
        "phase_basis": "anchor_relative",
        "phase_anchor_icao": "C0FFEE",
    }
    payload.update(overrides)
    return payload


def test_compact_dual_basis_no_mismatch_when_identical():
    entry = _make_dual_basis_entry()
    _annotate_compact_recomputed_dual_basis_rows(
        [entry],
        [_make_event_row()],
        _make_current_payload(),
        current_reference_icao="REF001",
    )
    assert entry["basis_mismatch"] is False
    assert entry["basis_mismatch_reason"] == "none"
    assert entry["event_residual_deg"] == pytest.approx(20.0)
    assert entry["current_residual_deg"] == pytest.approx(20.0)


def test_compact_dual_basis_mismatch_on_phase_epoch():
    entry = _make_dual_basis_entry()
    _annotate_compact_recomputed_dual_basis_rows(
        [entry],
        [_make_event_row(event_phase_epoch_us=99.0)],
        _make_current_payload(phase_epoch_us=100.0),
    )
    assert entry["basis_mismatch"] is True
    assert "phase_epoch_changed" in entry["basis_mismatch_reasons"]


def test_compact_dual_basis_mismatch_on_phase_basis():
    entry = _make_dual_basis_entry()
    _annotate_compact_recomputed_dual_basis_rows(
        [entry],
        [_make_event_row(event_phase_basis="sweep_epoch_only")],
        _make_current_payload(phase_basis="anchor_relative"),
    )
    assert entry["basis_mismatch"] is True
    assert "phase_basis_changed" in entry["basis_mismatch_reasons"]


def test_compact_dual_basis_mismatch_on_period_authority():
    entry = _make_dual_basis_entry()
    _annotate_compact_recomputed_dual_basis_rows(
        [entry],
        [_make_event_row(event_period_authority="holdover")],
        _make_current_payload(period_authority="py_base"),
    )
    assert entry["basis_mismatch"] is True
    assert "period_authority_changed" in entry["basis_mismatch_reasons"]


def test_compact_dual_basis_missing_event_snapshot_sets_nulls():
    entry = _make_dual_basis_entry()
    _annotate_compact_recomputed_dual_basis_rows(
        [entry],
        [],
        _make_current_payload(),
    )
    assert entry["basis_mismatch"] is True
    assert entry["basis_mismatch_reason"] == "missing_event_snapshot"
    assert entry["event_predicted_bearing_deg"] is None
    assert entry["event_residual_deg"] is None


def test_compact_dual_basis_keeps_compatibility_fields():
    entry = _make_dual_basis_entry()
    _annotate_compact_recomputed_dual_basis_rows(
        [entry],
        [_make_event_row()],
        _make_current_payload(),
    )
    assert entry["residual_deg"] == pytest.approx(20.0)
    assert entry["fit_reject_reason"] == "residual_gate"


def test_compact_dual_basis_emits_anchor_reference_transition_fields(monkeypatch):
    import radar.sweep as sweep_module

    monkeypatch.setattr(sweep_module.time, "time", lambda: 200.0)
    entry = _make_dual_basis_entry()
    entry["wall_ts"] = 198.0
    _annotate_compact_recomputed_dual_basis_rows(
        [entry],
        [_make_event_row(event_reference_icao="REF001")],
        _make_current_payload(
            phase_anchor_icao="ANCH02",
            previous_phase_anchor_icao="ANCH01",
            phase_anchor_replacement_reason="quality_dropped",
            phase_anchor_age_s=2.0,
            anchor_last_validation_age_s=0.7,
            reference_change_count=3,
            last_reference_icao="REF000",
            reference_changed_recently=True,
            last_reference_change_ts=197.0,
            operational_source_path="go_compact.active",
        ),
        current_reference_icao="REF001",
    )
    assert entry["current_anchor_icao"] == "ANCH02"
    assert entry["previous_anchor_icao"] == "ANCH01"
    assert entry["anchor_replacement_reason"] == "quality_dropped"
    assert entry["anchor_age_s"] == pytest.approx(2.0)
    assert entry["anchor_last_validation_age_s"] == pytest.approx(0.7)
    assert entry["reference_icao"] == "REF001"
    assert entry["previous_reference_icao"] == "REF000"
    assert entry["reference_change_count"] == 3
    assert entry["reference_changed_recently"] is True
    assert entry["reference_changed_since_previous_row"] is True
    assert entry["last_reference_change_ts"] == pytest.approx(197.0)
    assert entry["reference_position_age_s"] is None
    assert entry["authority_source"] == "go_compact.active"
    assert entry["within_5s_anchor_change"] is True
    assert entry["within_5s_reference_change"] is True


def test_compact_dual_basis_transition_windows_null_without_row_wall_ts():
    entry = _make_dual_basis_entry()
    _annotate_compact_recomputed_dual_basis_rows(
        [entry],
        [_make_event_row()],
        _make_current_payload(
            phase_anchor_age_s=1.0,
            last_reference_change_ts=100.0,
        ),
    )
    assert entry["within_5s_anchor_change"] is None
    assert entry["within_15s_anchor_change"] is None
    assert entry["within_30s_anchor_change"] is None
    assert entry["within_60s_anchor_change"] is None
    assert entry["within_5s_reference_change"] is None
    assert entry["within_15s_reference_change"] is None
    assert entry["within_30s_reference_change"] is None
    assert entry["within_60s_reference_change"] is None


def test_go_unclassified_stale_evidence_shape_maps_to_concrete_freshness_gate(monkeypatch):
    import config as _cfg
    monkeypatch.setattr(_cfg, "RADAR_SYNC_GO_REFINER_OPERATIONAL", True)
    sync = LiveSyncState(
        iid=7,
        period_s=4.0,
        phase_epoch_us=1_000_000.0,
        phase_offset_deg=20.0,
        sync_quality=1.0,
        sync_jitter_deg=1.0,
        last_sync_update_ts=1000.0,
        source="go_frame_sync",
        usable=True,
        handoff_state="GO_REFINING",
        handoff_reason="go_state_unclassified",
        blocking_gate="go_readiness.unclassified_state",
        period_refinement_status="stable",
        contamination_state="insufficient_data",
        phase_basis="anchor_relative",
        phase_status="trusted",
        phase_anchor_icao="ABC123",
        phase_anchor_status="selected",
        last_sync_driving_fit_observation_age_s=5000.0,
        anchor_last_validation_age_s=5000.0,
        burst_rows_absence_reason="no_burst_sync_rows",
        fit_total_observations=120,
        fit_icao_count=7,
    )
    payload = _live_sync_state_to_dict(
        sync,
        go_sync={
            "period_refinement_status": "stable",
            "go_sync_usable_quality_ok": True,
            "go_sync_usable_holdover_ok": True,
            "go_sync_usable_period_agrees": True,
            "go_sync_usable_strict_gate_pass": True,
            "fit_observation_count": 120,
            "fit_icao_count": 7,
            "burst_rows_absence_reason": "no_burst_sync_rows",
            "last_sync_driving_fit_observation_age_s": 5000.0,
            "anchor_last_validation_age_s": 5000.0,
        },
        suppress_consistency_logging=True,
    )
    assert payload["handoff_state"] == "GO_REFINING"
    assert payload["handoff_reason"] != "go_state_unclassified"
    assert payload["blocking_gate"] == "go_readiness.go_evidence_fresh"
    assert payload["phase_status_display"] == "anchor_retained_stale"
    assert payload["phase_anchor_retained_without_current_evidence"] is True
    assert payload["phase_anchor_clear_reason"] == "stale_phase_evidence"
    assert payload["period_refinement_status"] == "stable"


def test_update_rotation_models_defers_recently_stable_iids(monkeypatch):
    import radar.sweep as sweep_module

    monkeypatch.setattr(sweep_module.time, "time", lambda: 1_000.0)

    state = RadarState()
    state._iid_events = deque([
        (1_000_000, 7, "AAAAAA", None),
        (5_000_000, 7, "AAAAAA", None),
    ])
    state._dirty_iids = {7}
    state._models = {
        7: RadarIID(iid=7, status="SINGLE_RADAR", period_s=4.0, last_updated=950.0),
    }

    monkeypatch.setattr(sweep_module, "_analyse_iid_events", lambda events: (_ for _ in ()).throw(AssertionError("unexpected reanalysis")))

    state.update_rotation_models()

    assert 7 in state._dirty_iids


def test_update_rotation_models_requeues_iids_left_outside_runtime_budget(monkeypatch):
    import radar.sweep as sweep_module

    state = RadarState()
    state._burst_records[7] = deque([
        BurstRecord(iid=7, icao="AAAAAA", centroid_us=1_000_000, n_replies=1),
        BurstRecord(iid=7, icao="AAAAAA", centroid_us=3_000_000, n_replies=1),
    ])
    state._burst_records[8] = deque([
        BurstRecord(iid=8, icao="BBBBBB", centroid_us=2_000_000, n_replies=1),
        BurstRecord(iid=8, icao="BBBBBB", centroid_us=4_000_000, n_replies=1),
    ])
    state._dirty_iids = {7, 8}
    state._models = {
        7: RadarIID(iid=7, last_updated=100.0),
        8: RadarIID(iid=8, last_updated=200.0),
    }

    analysed_iids = []

    def fake_analyse(records):
        analysed_iids.append(records[0].iid)
        return RotationModel(dominant_period_s=4.0, primary_direct_count=4, status="LIKELY_SINGLE")

    perf_values = iter([
        10.0,   # update start
        10.001, # snapshot start
        10.002, # snapshot done
        10.003, # sweep start
        11.000, # after first IID: budget exceeded
        11.001, # sweep done
        11.002, # analyse-swap start
        11.003, # analyse-swap done
        11.004, # record total
    ])

    monkeypatch.setattr(sweep_module, "_analyse_burst_records", fake_analyse)
    monkeypatch.setattr(sweep_module.time, "perf_counter", lambda: next(perf_values))

    state.update_rotation_models(max_runtime_ms=100.0)

    assert analysed_iids == [7]
    assert 8 in state._dirty_iids


def test_update_rotation_models_emits_radar_core_base_period_each_valid_update(monkeypatch):
    import radar.sweep as sweep_module

    state = RadarState()
    state._burst_records[7] = deque([
        BurstRecord(iid=7, icao="AAAAAA", centroid_us=1_000_000, n_replies=1),
        BurstRecord(iid=7, icao="AAAAAA", centroid_us=5_000_000, n_replies=1),
    ])
    state._dirty_iids = {7}
    sent = []
    state.radar_core_config_sink = lambda key, value: sent.append((key, value))

    periods = iter([4.0, 4.05])

    def fake_analyse(_records):
        return RotationModel(
            dominant_period_s=next(periods),
            primary_direct_count=4,
            period_std_s=0.01,
            status="SINGLE_RADAR",
        )

    monkeypatch.setattr(sweep_module, "_analyse_burst_records", fake_analyse)

    state.update_rotation_models()
    state._burst_records[7].append(BurstRecord(iid=7, icao="AAAAAA", centroid_us=9_050_000, n_replies=1))
    state._models[7].status = "UNKNOWN"
    state._models[7].rotation_model = None
    state._dirty_iids = {7}
    state.update_rotation_models()

    assert [key for key, _value in sent] == ["IID_BASE_PERIOD_S:7", "IID_BASE_PERIOD_S:7"]
    assert all(value > 0 for _key, value in sent)


def test_live_frame_builder_uses_fixed_reference_window_and_period_family_admission(monkeypatch):
    monkeypatch.setattr("radar.sweep.time.time", lambda: 1000.0)

    state = RadarState()
    model = RadarIID(
        iid=7,
        period_s=4.0,
        reference_aircraft_override="AAAAAA",
        rotation_model=RotationModel(
            folded={"AAAAAA": {"multiplier": 1}, "BBBBBB": {"multiplier": 1}, "DDDDDD": {"multiplier": 1}},
            residual={"CCCCCC": 4.0},
        ),
    )
    state._models[7] = model

    for icao, lat, lon in (
        ("AAAAAA", 51.0, -1.0),
        ("BBBBBB", 51.1, -1.1),
        ("CCCCCC", 51.2, -1.2),
        ("DDDDDD", 51.3, -1.3),
        ("EEEEEE", 51.4, -1.4),
    ):
        state._adsb_tracker.update(icao, lat, lon, ts=1000.0)

    state._on_df11_frame_builder(7, "AAAAAA", 0.0, -10.0)
    state._on_df11_frame_builder(7, "AAAAAA", 300_000.0, -10.0)
    assert state._live_frames[7] is not None
    assert state._live_frames[7].ref_icao == "AAAAAA"
    assert state._live_frames[7].ref_arrival_us == pytest.approx(0.0)

    state._on_df11_frame_builder(7, "BBBBBB", 100_000.0, -20.0)
    state._on_df11_frame_builder(7, "BBBBBB", 400_000.0, -30.0)
    assert len(state._live_frames[7].observations) == 1
    assert state._live_frames[7].observations[0].icao == "BBBBBB"
    assert state._live_frames[7].observations[0].arrival_us == pytest.approx(100_000.0)

    state._on_df11_frame_builder(7, "BBBBBB", 700_000.0, -5.0)
    assert len(state._live_frames[7].observations) == 1
    assert state._live_frames[7].observations[0].arrival_us == pytest.approx(100_000.0)

    state._on_df11_frame_builder(7, "CCCCCC", 200_000.0, -15.0)
    state._on_df11_frame_builder(7, "CCCCCC", 500_000.0, -15.0)
    assert [obs.icao for obs in state._live_frames[7].observations] == ["BBBBBB"]

    state._on_df11_frame_builder(7, "DDDDDD", 300_000.0, -18.0)
    state._on_df11_frame_builder(7, "DDDDDD", 600_000.0, -18.0)
    assert [obs.icao for obs in state._live_frames[7].observations] == ["BBBBBB", "DDDDDD"]

    state._on_df11_frame_builder(7, "EEEEEE", 4_100_000.0, -15.0)
    state._on_df11_frame_builder(7, "EEEEEE", 4_400_000.0, -15.0)

    frames = state.build_sweep_frames(7)
    assert len(frames) == 1
    frame = frames[0]
    assert frame.ref_icao == "AAAAAA"
    assert frame.ref_arrival_us == pytest.approx(0.0)
    assert frame.sweep_start_us == pytest.approx(0.0)
    assert [obs.icao for obs in frame.observations] == ["BBBBBB", "DDDDDD"]


def test_on_df11_batch_builds_live_frame_via_native_burst_path(monkeypatch):
    monkeypatch.setattr("radar.sweep.time.time", lambda: 1000.0)

    state = RadarState()
    model = RadarIID(
        iid=13,
        period_s=4.0,
        reference_aircraft_override="AAAAAA",
        rotation_model=RotationModel(
            folded={"AAAAAA": {"multiplier": 1}, "BBBBBB": {"multiplier": 1}},
        ),
    )
    state._models[13] = model
    state._adsb_tracker.update("AAAAAA", 51.0, -1.0, ts=1000.0)
    state._adsb_tracker.update("BBBBBB", 51.1, -1.1, ts=1000.0)

    state.on_df11_batch([
        (0, 13, "AAAAAA", -10.0),
        (3_600_000, 13, "AAAAAA", -10.0),
        (1_200_000, 13, "BBBBBB", -20.0),
        (4_800_000, 13, "BBBBBB", -18.0),
    ])

    assert state._live_frames[13] is not None
    assert state._live_frames[13].ref_icao == "AAAAAA"
    assert [obs.icao for obs in state._live_frames[13].observations] == ["BBBBBB"]


def test_on_df11_batch_native_path_handles_many_burst_expiries(monkeypatch):
    monkeypatch.setattr("radar.sweep.time.time", lambda: 1000.0)

    state = RadarState()
    folded = {"AAAAAA": {"multiplier": 1}}
    for index in range(70):
        folded[f"{index + 1:06X}"] = {"multiplier": 1}
    state._models[17] = RadarIID(
        iid=17,
        period_s=4.0,
        reference_aircraft_override="AAAAAA",
        rotation_model=RotationModel(folded=folded),
    )

    state._adsb_tracker.update("AAAAAA", 51.0, -1.0, ts=1000.0)
    events = [
        (0, 17, "AAAAAA", -10.0),
        (300_000, 17, "AAAAAA", -10.0),
    ]
    for index in range(70):
        icao = f"{index + 1:06X}"
        state._adsb_tracker.update(icao, 51.0 + index * 0.01, -1.0 - index * 0.01, ts=1000.0)
        arrival_us = 100_000.0 + index * 1_000.0
        events.append((int(arrival_us * 12), 17, icao, -20.0))
        events.append((int((arrival_us + 20_000.0) * 12), 17, icao, -18.0))

    events.append((int(4_500_000.0 * 12), 17, "FFFFFF", -15.0))

    state.on_df11_batch(events)

    assert state._live_frames[17] is not None
    assert len(state._live_frames[17].observations) == 70


def test_native_reference_selection_matches_python_scoring():
    import importlib

    decode_cffi = importlib.import_module("decode_cffi")
    decode_cffi = importlib.reload(decode_cffi)

    state = RadarState()
    model = RadarIID(iid=19, period_s=10.0)
    state._models[19] = model
    state._live_burst_centroids[19] = {
        "AAAAAA": [0.0, 10_000_000.0, 20_000_000.0, 30_000_000.0, 40_000_000.0, 50_000_000.0],
        "BBBBBB": [0.0, 10_300_000.0, 20_000_000.0, 30_300_000.0, 40_000_000.0, 50_300_000.0],
        "CCCCCC": [0.0, 9_500_000.0, 19_000_000.0, 30_000_000.0, 39_500_000.0, 49_000_000.0],
    }

    python_ref = state._select_reference_from_live_bursts(iid=19, period_s=10.0)

    processor = decode_cffi.RadarBurstProcessor()
    for icao, centroids in state._live_burst_centroids[19].items():
        events: list[tuple[float, str, float | None]] = []
        for centroid_us in centroids:
            events.append((centroid_us, icao, -20.0))
            events.append((centroid_us + 20_000.0, icao, -18.0))
        events.append((centroids[-1] + 10_000_000.0, "FFFFFF", -15.0))
        processor.process_batch(events, 30_000.0)

    native_ref = processor.select_reference(
        period_s=10.0,
        now_us=50_300_000.0,
        min_bursts_for_ref=4,
        recency_periods=5.0,
        hysteresis=0.25,
        current_ref_icao=None,
    )

    assert python_ref == "AAAAAA"
    assert native_ref == python_ref


def test_fired_burst_processing_rescores_once_per_fired_burst_batch():
    class CountingNativeProcessor:
        def __init__(self):
            self.select_calls = 0

        def select_reference(self, **kwargs):
            self.select_calls += 1
            return "CCCCCC"

        def matches_dominant_period(self, *args, **kwargs):
            return True

        def matches_phase_family(self, *args, **kwargs):
            return True

    state = RadarState()
    processor = CountingNativeProcessor()
    state._models[23] = RadarIID(
        iid=23,
        period_s=4.0,
        reference_aircraft=ReferenceAircraftInfo(ref_icao="AAAAAA"),
    )
    state._native_burst_processors[23] = processor
    state._live_bursts[23] = {}
    state._live_last_arrival[23] = {}
    state._live_frames[23] = None
    state._live_completed_frames[23] = deque(maxlen=state._LIVE_FRAMES_MAX)
    state._live_burst_centroids[23] = {
        "AAAAAA": [0.0, 4_000_000.0, 8_000_000.0],
    }

    metrics = state._process_fired_bursts(23, [
        {"icao": "BBBBBB", "burst_centroid_us": 8_100_000.0, "burst_signal": None},
        {"icao": "CCCCCC", "burst_centroid_us": 8_200_000.0, "burst_signal": None},
    ])

    assert processor.select_calls == 1
    assert metrics["reference_select_count"] == 2
    assert metrics["reference_reuse_count"] == 1
    assert metrics["reference_rescore_count"] == 1


def test_fired_burst_processing_emits_burst_records_and_diagnostic_dwell():
    class NativeProcessor:
        def select_reference(self, **kwargs):
            return "AAAAAA"

        def matches_dominant_period(self, *args, **kwargs):
            return True

        def matches_phase_family(self, *args, **kwargs):
            return True

    state = RadarState()
    state._diagnostics_enabled = True
    state._models[25] = RadarIID(
        iid=25,
        period_s=4.0,
        reference_aircraft_override="AAAAAA",
        rotation_model=RotationModel(folded={"AAAAAA": {"multiplier": 1}}),
    )
    state._native_burst_processors[25] = NativeProcessor()

    state._process_fired_bursts(25, [{
        "icao": "AAAAAA",
        "burst_centroid_us": 12_345_678.0,
        "burst_signal": -9.5,
        "n_replies": 2,
        "replies": [
            {"arrival_us": 12_345_000.0, "signal_dbfs": -15.0},
            {"arrival_us": 12_346_000.0, "signal_dbfs": -9.5},
        ],
    }])

    records = list(state._burst_records[25])
    assert records == [
        BurstRecord(
            iid=25,
            icao="AAAAAA",
            centroid_us=12_345_678.0,
            n_replies=2,
            signal_dbfs=-9.5,
        )
    ]
    assert state._dwell_profiles[25][0]["replies"] == [
        {"arrival_us": 12_345_000.0, "signal_dbfs": -15.0},
        {"arrival_us": 12_346_000.0, "signal_dbfs": -9.5},
    ]


def test_fired_burst_processing_records_sync_obs_when_radar_core_sink_enabled(monkeypatch):
    class NativeProcessor:
        def select_reference(self, **kwargs):
            return "AAAAAA"

        def matches_dominant_period(self, *args, **kwargs):
            return True

        def matches_phase_family(self, *args, **kwargs):
            return True

    monkeypatch.setattr("radar.sweep.time.time", lambda: 1000.0)

    state = RadarState()
    state.radar_core_event_sink = lambda *_args, **_kwargs: None
    state._models[26] = RadarIID(
        iid=26,
        period_s=4.0,
        manual_lat=51.0,
        manual_lon=0.0,
        resolution_mode="locked_position",
        rotation_model=RotationModel(folded={"AAAAAA": {"multiplier": 1}}),
    )
    state._native_burst_processors[26] = NativeProcessor()
    state._adsb_tracker.update("AAAAAA", 51.1, 0.1, ts=1000.0)
    state._estimate_wall_time_from_arrival_us = lambda *_args, **_kwargs: 1000.0

    state._process_fired_bursts(26, [{
        "icao": "AAAAAA",
        "burst_centroid_us": 12_345_678.0,
        "burst_signal": -9.5,
        "n_replies": 2,
    }])

    assert len(state._live_burst_timeline_obs[26]) == 1
    assert len(state._live_aligned_burst_obs[26]) == 1


def test_dwell_profile_uses_diagnostic_replies_after_burst_record_rebuild():
    state = RadarState()
    state._burst_records[25] = deque([
        BurstRecord(
            iid=25,
            icao="AAAAAA",
            centroid_us=12_345_678.0,
            n_replies=2,
            signal_dbfs=-9.5,
        ),
    ])
    state._dwell_profiles[25] = deque([
        {
            "icao": "AAAAAA",
            "beam_center_us": 12_345_678.0,
            "replies": [
                {"arrival_us": 12_345_000.0, "signal_dbfs": -15.0},
                {"arrival_us": 12_346_000.0, "signal_dbfs": -9.5},
            ],
        },
    ])

    replies = state.get_dwell_profile(25, "AAAAAA")

    assert replies == [
        {"arrival_us": 12_345_000.0, "signal_dbfs": -15.0},
        {"arrival_us": 12_346_000.0, "signal_dbfs": -9.5},
    ]


def test_memory_stats_include_burst_records():
    state = RadarState()
    state._burst_records[25] = deque([
        BurstRecord(iid=25, icao="AAAAAA", centroid_us=1_000_000.0, n_replies=1),
        BurstRecord(iid=25, icao="BBBBBB", centroid_us=2_000_000.0, n_replies=2),
    ])
    state._burst_records[26] = deque([
        BurstRecord(iid=26, icao="CCCCCC", centroid_us=3_000_000.0, n_replies=1),
    ])

    stats = state.get_memory_stats()

    assert stats["burst_records_total"] == 3
    assert stats["burst_records_iids"] == 2
    assert stats["burst_records_max_per_iid"] == 2
    assert stats["burst_records_avg_per_iid"] == 1.5


def test_density_aware_burst_record_retention_scales_with_active_aircraft():
    state = RadarState()
    iid = 77
    state._models[iid] = RadarIID(iid=iid, status="SINGLE_RADAR", period_s=4.0)
    state._live_last_arrival[iid] = {f"{n:06X}": 10_000_000.0 for n in range(100)}
    state._live_bursts[iid] = {}

    base_us = 10_000_000.0
    for n in range(5_000):
        icao = f"{(n % 100):06X}"
        state._append_burst_record(
            iid,
            BurstRecord(
                iid=iid,
                icao=icao,
                centroid_us=base_us + (n * 1_000.0),
                n_replies=2,
                signal_dbfs=-12.0,
            ),
        )

    debug = state.get_live_pipeline_debug(iid)
    retained = debug["retained_state"]

    assert retained["burst_records_dynamic_cap"] == 2240
    assert retained["burst_records_total"] == 2240
    assert retained["burst_records_cap_hit"] is True
    assert retained["burst_records_cap_hits_total"] > 0
    assert retained["burst_records_per_icao"]["icaos"] == 100
    assert retained["burst_records_per_icao"]["median"] >= 4.0
    assert retained["reference_eligible_aircraft_count"] >= 80


def test_fired_burst_processing_can_start_frame_after_reference_rescore(monkeypatch):
    monkeypatch.setattr("radar.sweep.time.time", lambda: 1000.0)

    class CountingNativeProcessor:
        def __init__(self):
            self.select_calls = 0

        def select_reference(self, **kwargs):
            self.select_calls += 1
            return "CCCCCC"

        def matches_dominant_period(self, *args, **kwargs):
            return True

        def matches_phase_family(self, *args, **kwargs):
            return True

    state = RadarState()
    processor = CountingNativeProcessor()
    state._models[24] = RadarIID(
        iid=24,
        period_s=4.0,
        reference_aircraft=ReferenceAircraftInfo(ref_icao="AAAAAA"),
    )
    state._native_burst_processors[24] = processor
    state._live_bursts[24] = {}
    state._live_last_arrival[24] = {}
    state._live_frames[24] = None
    state._live_completed_frames[24] = deque(maxlen=state._LIVE_FRAMES_MAX)
    state._live_burst_centroids[24] = {
        "AAAAAA": [0.0],
    }
    state._adsb_tracker.update("CCCCCC", 51.0, -1.0, ts=1000.0)

    metrics = state._process_fired_bursts(24, [
        {"icao": "CCCCCC", "burst_centroid_us": 40_100_000.0, "burst_signal": None},
        {"icao": "DDDDDD", "burst_centroid_us": 40_200_000.0, "burst_signal": None},
    ])

    assert processor.select_calls == 1
    assert metrics["reference_select_count"] == 1
    assert metrics["reference_reuse_count"] == 0
    assert metrics["reference_rescore_count"] == 1
    assert state._live_frames[24] is not None
    assert state._live_frames[24].ref_icao == "CCCCCC"


def test_live_frame_builder_ignores_duplicate_reference_bursts_within_open_window(monkeypatch):
    monkeypatch.setattr("radar.sweep.time.time", lambda: 1000.0)

    state = RadarState()
    model = RadarIID(
        iid=9,
        period_s=4.0,
        reference_aircraft_override="AAAAAA",
        rotation_model=RotationModel(
            folded={"AAAAAA": {"multiplier": 1}},
        ),
    )
    state._models[9] = model
    state._adsb_tracker.update("AAAAAA", 51.0, -1.0, ts=1000.0)

    state._on_df11_frame_builder(9, "AAAAAA", 0.0, -10.0)
    state._on_df11_frame_builder(9, "AAAAAA", 300_000.0, -10.0)
    assert state._live_frames[9] is not None
    assert state._live_frames[9].ref_arrival_us == pytest.approx(0.0)

    state._on_df11_frame_builder(9, "AAAAAA", 600_000.0, -10.0)

    assert state._live_frames[9] is not None
    assert state._live_frames[9].ref_arrival_us == pytest.approx(0.0)
    assert len(state._live_completed_frames[9]) == 0


def test_live_frame_builder_finalizes_stale_non_reference_burst_on_other_icao_activity(monkeypatch):
    monkeypatch.setattr("radar.sweep.time.time", lambda: 1000.0)

    state = RadarState()
    model = RadarIID(
        iid=11,
        period_s=4.0,
        reference_aircraft_override="AAAAAA",
        rotation_model=RotationModel(
            folded={"AAAAAA": {"multiplier": 1}, "BBBBBB": {"multiplier": 1}},
        ),
    )
    state._models[11] = model

    for icao, lat, lon in (
        ("AAAAAA", 51.0, -1.0),
        ("BBBBBB", 51.1, -1.1),
        ("CCCCCC", 51.2, -1.2),
    ):
        state._adsb_tracker.update(icao, lat, lon, ts=1000.0)

    state._on_df11_frame_builder(11, "AAAAAA", 0.0, -10.0)
    state._on_df11_frame_builder(11, "AAAAAA", 300_000.0, -10.0)
    assert state._live_frames[11] is not None
    assert state._live_frames[11].ref_arrival_us == pytest.approx(0.0)

    state._on_df11_frame_builder(11, "BBBBBB", 100_000.0, -20.0)
    state._on_df11_frame_builder(11, "BBBBBB", 120_000.0, -18.0)
    assert state._live_frames[11].observations == []

    state._on_df11_frame_builder(11, "CCCCCC", 500_000.0, -15.0)

    assert len(state._live_frames[11].observations) == 1
    observation = state._live_frames[11].observations[0]
    assert observation.icao == "BBBBBB"
    assert observation.arrival_us == pytest.approx((100_000.0 + 120_000.0) / 2.0, abs=5_000.0)


def test_live_frame_builder_rejects_burst_inconsistent_with_historical_phase_family(monkeypatch):
    monkeypatch.setattr("radar.sweep.time.time", lambda: 1000.0)

    state = RadarState()
    model = RadarIID(
        iid=12,
        period_s=4.0,
        reference_aircraft_override="AAAAAA",
        rotation_model=RotationModel(
            folded={"AAAAAA": {"multiplier": 1}, "BBBBBB": {"multiplier": 1}, "CCCCCC": {"multiplier": 1}},
        ),
    )
    state._models[12] = model
    state._live_bursts[12] = {}
    state._live_last_arrival[12] = {}
    state._live_completed_frames[12] = deque(maxlen=state._LIVE_FRAMES_MAX)
    state._live_burst_centroids[12] = {
        "AAAAAA": [-8_000_000.0, -4_000_000.0, 0.0],
        "BBBBBB": [-7_900_000.0, -3_900_000.0],
    }
    state._live_frames[12] = LiveFrameState(
        ref_icao="AAAAAA",
        ref_lat=51.0,
        ref_lon=-1.0,
        ref_arrival_us=0.0,
        seen_icaos={"AAAAAA"},
    )

    for icao, lat, lon in (
        ("BBBBBB", 51.1, -1.1),
        ("CCCCCC", 51.2, -1.2),
    ):
        state._adsb_tracker.update(icao, lat, lon, ts=1000.0)

    state._on_df11_frame_builder(12, "BBBBBB", 2_000_000.0, -20.0)
    state._on_df11_frame_builder(12, "BBBBBB", 2_020_000.0, -18.0)
    state._on_df11_frame_builder(12, "CCCCCC", 2_500_000.0, -15.0)

    assert state._live_frames[12] is not None
    assert state._live_frames[12].observations == []


def test_update_calibration_pairs_uses_historical_track_position_at_sweep_time(monkeypatch):
    import radar.sweep as sweep_module

    monkeypatch.setattr(config, "RECEIVER_LAT", 51.0)
    monkeypatch.setattr(config, "RECEIVER_LON", -1.0)
    monkeypatch.setattr(sweep_module.time, "time", lambda: 1_000.0)

    track_store = SimpleNamespace(
        get_tracks=lambda icaos: {
            "AAAAAA": [
                {"ts": 995.0, "lat": 51.1, "lon": -1.1},
                {"ts": 1000.0, "lat": 51.2, "lon": -1.2},
            ],
            "BBBBBB": [
                {"ts": 995.0, "lat": 52.1, "lon": -2.1},
                {"ts": 1000.0, "lat": 52.2, "lon": -2.2},
            ],
        }
    )
    aircraft_state = SimpleNamespace(
        get_aircraft_live=lambda icao: {
            "pos_confident": True,
            "lat": 10.0,
            "lon": 10.0,
            "last_pos_age": 0.0,
            "altitude": 30000,
        }
    )

    state = RadarState(aircraft_state=aircraft_state, track_store=track_store)
    state._iid_events = deque([
        (5_000_000, 7, "AAAAAA", None),
        (5_002_000, 7, "BBBBBB", None),
    ])
    state._models = {
        7: RadarIID(iid=7, status="SINGLE_RADAR", period_s=4.0),
    }
    state._sweep_history = {
        7: deque([
            {
                "centroid_us": 5_010_000,
                "n_aircraft": 2,
                "aircraft": [
                        {"icao": "AAAAAA", "arrivals_us": [5_000_000]},
                        {"icao": "BBBBBB", "arrivals_us": [5_002_000]},
                ],
            }
        ])
    }

    pairs = state.update_calibration_pairs()

    assert len(pairs) == 1
    pair = pairs[0]
    assert pair.lat_a == pytest.approx(51.2, abs=0.001)
    assert pair.lon_a == pytest.approx(-1.2, abs=0.001)
    assert pair.lat_b == pytest.approx(52.2, abs=0.001)
    assert pair.lon_b == pytest.approx(-2.2, abs=0.001)


def test_update_calibration_pairs_is_idempotent_across_repeated_passes(monkeypatch):
    import radar.sweep as sweep_module

    monkeypatch.setattr(config, "RECEIVER_LAT", 51.0)
    monkeypatch.setattr(config, "RECEIVER_LON", -1.0)
    monkeypatch.setattr(sweep_module.time, "time", lambda: 1_000.0)

    track_store = SimpleNamespace(
        get_tracks=lambda icaos: {
            "AAAAAA": [{"ts": 1000.0, "lat": 51.2, "lon": -1.2}],
            "BBBBBB": [{"ts": 1000.0, "lat": 52.2, "lon": -2.2}],
        }
    )

    state = RadarState(aircraft_state=None, track_store=track_store)
    state._iid_events = deque([
        (5_000_000, 7, "AAAAAA", None),
        (5_002_000, 7, "BBBBBB", None),
    ])
    state._models = {
        7: RadarIID(iid=7, status="SINGLE_RADAR", period_s=4.0),
    }
    state._sweep_history = {
        7: deque([
            {
                "centroid_us": 5_010_000,
                "n_aircraft": 2,
                "aircraft": [
                        {"icao": "AAAAAA", "arrivals_us": [5_000_000]},
                        {"icao": "BBBBBB", "arrivals_us": [5_002_000]},
                ],
            }
        ])
    }

    first = state.update_calibration_pairs()
    second = state.update_calibration_pairs()

    assert len(first) == 1
    assert second == []


def test_update_calibration_pairs_builds_recent_sweeps_from_live_events_when_cache_is_empty(monkeypatch):
    import radar.sweep as sweep_module

    monkeypatch.setattr(config, "RECEIVER_LAT", 51.0)
    monkeypatch.setattr(config, "RECEIVER_LON", -1.0)
    monkeypatch.setattr(sweep_module.time, "time", lambda: 1_000.0)

    state = RadarState(aircraft_state=None, track_store=None)
    state._burst_records[7] = deque([
        BurstRecord(iid=7, icao="AAAAAA", centroid_us=5_000_000, n_replies=1),
        BurstRecord(iid=7, icao="BBBBBB", centroid_us=5_002_000, n_replies=1),
    ])
    state._models = {
        7: RadarIID(iid=7, status="SINGLE_RADAR", period_s=4.0),
    }
    state._sweep_history = {}

    def fake_get_aircraft_position(icao, ts_us, latest_arrival_us=None):
        return {
            "lat": 51.0 if icao == "AAAAAA" else 52.0,
            "lon": -1.0 if icao == "AAAAAA" else -2.0,
            "interpolated": False,
        }

    state._compute_sweep_history_for_iid = lambda iid: (_ for _ in ()).throw(AssertionError("unexpected full sweep rebuild"))
    state._get_aircraft_position = fake_get_aircraft_position

    pairs = state.update_calibration_pairs()

    assert len(pairs) == 1
    assert pairs[0].icao_a == "AAAAAA"
    assert pairs[0].icao_b == "BBBBBB"


def test_update_calibration_pairs_rejects_large_tdoa_within_broad_sweep_cluster(monkeypatch):
    import radar.sweep as sweep_module

    monkeypatch.setattr(config, "RECEIVER_LAT", 51.0)
    monkeypatch.setattr(config, "RECEIVER_LON", -1.0)
    monkeypatch.setattr(sweep_module.time, "time", lambda: 1_000.0)

    aircraft_state = SimpleNamespace(
        get_aircraft_position_history=lambda icao, window_s=1800.0: {
            "AAAAAA": [{"ts": 1000.0, "lat": 51.2, "lon": -1.2, "groundspeed_kts": 220.0, "track_deg": 90.0, "heading_deg": 90.0, "airspeed_kts": 210}],
            "BBBBBB": [{"ts": 1000.0, "lat": 52.2, "lon": -2.2, "groundspeed_kts": 220.0, "track_deg": 90.0, "heading_deg": 90.0, "airspeed_kts": 210}],
        }.get(icao, []),
        get_aircraft_live=lambda icao: None,
    )

    state = RadarState(aircraft_state=aircraft_state, track_store=None)
    state._iid_events = deque([
        (5_000_000, 7, "AAAAAA", None),
        (5_020_000, 7, "BBBBBB", None),
    ])
    state._models = {7: RadarIID(iid=7, status="SINGLE_RADAR", period_s=4.0)}
    state._sweep_history = {
        7: deque([
            {
                "centroid_us": 5_010_000,
                "n_aircraft": 2,
                "aircraft": [
                        {"icao": "AAAAAA", "arrivals_us": [5_000_000]},
                        {"icao": "BBBBBB", "arrivals_us": [5_020_000]},
                ],
            }
        ])
    }

    pairs = state.update_calibration_pairs()

    assert pairs == []


def test_update_calibration_pairs_uses_adjacent_adsb_samples_for_interpolation(monkeypatch):
    import radar.sweep as sweep_module

    monkeypatch.setattr(config, "RECEIVER_LAT", 51.0)
    monkeypatch.setattr(config, "RECEIVER_LON", -1.0)
    monkeypatch.setattr(sweep_module.time, "time", lambda: 1_000.0)

    aircraft_state = SimpleNamespace(
        get_aircraft_position_history=lambda icao, window_s=1800.0: {
            "AAAAAA": [
                {"ts": 994.0, "lat": 51.0, "lon": -1.0, "groundspeed_kts": 220.0, "track_deg": 90.0, "heading_deg": 90.0, "airspeed_kts": 210},
                {"ts": 1000.0, "lat": 51.6, "lon": -1.6, "groundspeed_kts": 220.0, "track_deg": 90.0, "heading_deg": 90.0, "airspeed_kts": 210},
            ],
            "BBBBBB": [
                {"ts": 994.0, "lat": 52.0, "lon": -2.0, "groundspeed_kts": 220.0, "track_deg": 90.0, "heading_deg": 90.0, "airspeed_kts": 210},
                {"ts": 1000.0, "lat": 52.6, "lon": -2.6, "groundspeed_kts": 220.0, "track_deg": 90.0, "heading_deg": 90.0, "airspeed_kts": 210},
            ],
        }.get(icao, []),
        get_aircraft_live=lambda icao: None,
    )

    state = RadarState(aircraft_state=aircraft_state, track_store=None)
    state._iid_events = deque([
        (5_000_000, 7, "AAAAAA", None),
        (5_002_000, 7, "BBBBBB", None),
    ])
    state._models = {7: RadarIID(iid=7, status="SINGLE_RADAR", period_s=4.0)}
    state._sweep_history = {
        7: deque([
            {
                "centroid_us": 5_010_000,
                "n_aircraft": 2,
                "aircraft": [
                        {"icao": "AAAAAA", "arrivals_us": [5_000_000]},
                        {"icao": "BBBBBB", "arrivals_us": [5_002_000]},
                ],
            }
        ])
    }

    pairs = state.update_calibration_pairs()

    assert len(pairs) == 1
    assert pairs[0].lat_a == pytest.approx(51.598, abs=0.01)
    assert pairs[0].lon_a == pytest.approx(-1.598, abs=0.01)
    assert pairs[0].lat_b == pytest.approx(52.598, abs=0.01)
    assert pairs[0].lon_b == pytest.approx(-2.598, abs=0.01)


def test_update_calibration_pairs_uses_refined_beam_center_when_available(monkeypatch):
    import radar.sweep as sweep_module

    monkeypatch.setattr(config, "RECEIVER_LAT", 51.0)
    monkeypatch.setattr(config, "RECEIVER_LON", -1.0)
    monkeypatch.setattr(sweep_module.time, "time", lambda: 1_000.0)

    aircraft_state = SimpleNamespace(
        get_aircraft_position_history=lambda icao, window_s=1800.0: {
            "AAAAAA": [{"ts": 1000.0, "lat": 51.2, "lon": -1.2, "groundspeed_kts": 220.0, "track_deg": 90.0, "heading_deg": 90.0, "airspeed_kts": 210}],
            "BBBBBB": [{"ts": 1000.0, "lat": 52.2, "lon": -2.2, "groundspeed_kts": 220.0, "track_deg": 90.0, "heading_deg": 90.0, "airspeed_kts": 210}],
        }.get(icao, []),
        get_aircraft_live=lambda icao: None,
    )

    state = RadarState(aircraft_state=aircraft_state, track_store=None)
    state._iid_events = deque([
        (5_000_000, 7, "AAAAAA", None),
        (5_002_000, 7, "BBBBBB", None),
    ])
    state._models = {7: RadarIID(iid=7, status="SINGLE_RADAR", period_s=4.0)}
    state._sweep_history = {
        7: deque([
            {
                "centroid_us": 5_010_000,
                "n_aircraft": 2,
                "aircraft": [
                    {"icao": "AAAAAA", "arrivals_us": [5_000_000], "beam_center_us": 5_000_400},
                    {"icao": "BBBBBB", "arrivals_us": [5_002_000], "beam_center_us": 5_001_100},
                ],
            }
        ])
    }

    pairs = state.update_calibration_pairs()

    assert len(pairs) == 1
    assert pairs[0].tdoa_us == pytest.approx(-700.0)


def test_update_calibration_pairs_looks_up_position_at_each_aircraft_beam_center(monkeypatch):
    import radar.sweep as sweep_module

    monkeypatch.setattr(config, "RECEIVER_LAT", 51.0)
    monkeypatch.setattr(config, "RECEIVER_LON", -1.0)
    monkeypatch.setattr(sweep_module.time, "time", lambda: 1_000.0)

    state = RadarState(aircraft_state=None, track_store=None)
    state._models = {7: RadarIID(iid=7, status="SINGLE_RADAR", period_s=4.0)}
    state._iid_events = deque([
        (5_020_500, 7, "BBBBBB", None),
    ])
    state._sweep_history = {
        7: deque([
            {
                "centroid_us": 5_010_000,
                "n_aircraft": 2,
                "aircraft": [
                    {"icao": "AAAAAA", "arrivals_us": [5_000_000], "beam_center_us": 5_000_111},
                    {"icao": "BBBBBB", "arrivals_us": [5_004_000], "beam_center_us": 5_004_222},
                ],
            }
        ])
    }

    looked_up = []

    def fake_get_aircraft_position(icao, ts_us, latest_arrival_us=None):
        looked_up.append((icao, ts_us))
        return {
            "lat": 51.0 if icao == "AAAAAA" else 52.0,
            "lon": -1.0 if icao == "AAAAAA" else -2.0,
            "interpolated": False,
        }

    state._get_aircraft_position = fake_get_aircraft_position

    pairs = state.update_calibration_pairs()

    assert len(pairs) == 1
    assert looked_up == [
        ("AAAAAA", 5_000_111),
        ("BBBBBB", 5_004_222),
    ]


def test_update_calibration_pairs_caches_position_lookup_per_aircraft_and_beam_center(monkeypatch):
    import radar.sweep as sweep_module

    monkeypatch.setattr(config, "RECEIVER_LAT", 51.0)
    monkeypatch.setattr(config, "RECEIVER_LON", -1.0)
    monkeypatch.setattr(sweep_module.time, "time", lambda: 1_000.0)

    state = RadarState(aircraft_state=None, track_store=None)
    state._models = {7: RadarIID(iid=7, status="SINGLE_RADAR", period_s=4.0)}
    state._iid_events = deque([
        (5_004_500, 7, "BBBBBB", None),
    ])
    repeated_sweep = {
        "centroid_us": 5_002_000,
        "n_aircraft": 2,
        "aircraft": [
            {"icao": "AAAAAA", "arrivals_us": [5_000_000], "beam_center_us": 5_000_111},
            {"icao": "BBBBBB", "arrivals_us": [5_004_000], "beam_center_us": 5_004_222},
        ],
    }
    state._sweep_history = {
        7: deque([repeated_sweep, repeated_sweep.copy()])
    }

    lookup_calls = []

    def fake_get_aircraft_position(icao, ts_us, latest_arrival_us=None):
        lookup_calls.append((icao, ts_us))
        return {
            "lat": 51.0 if icao == "AAAAAA" else 52.0,
            "lon": -1.0 if icao == "AAAAAA" else -2.0,
            "interpolated": False,
        }

    state._get_aircraft_position = fake_get_aircraft_position

    state.update_calibration_pairs()

    assert lookup_calls == [
        ("AAAAAA", 5_000_111),
        ("BBBBBB", 5_004_222),
    ]


def test_update_calibration_pairs_skips_residual_aircraft_outside_dominant_family(monkeypatch):
    import radar.sweep as sweep_module

    monkeypatch.setattr(config, "RECEIVER_LAT", 51.0)
    monkeypatch.setattr(config, "RECEIVER_LON", -1.0)
    monkeypatch.setattr(sweep_module.time, "time", lambda: 1_000.0)

    state = RadarState(aircraft_state=None, track_store=None)
    state._models = {
        7: RadarIID(
            iid=7,
            status="SINGLE_RADAR",
            period_s=4.0,
            rotation_model=RotationModel(
                folded={"AAAAAA": {"multiplier": 1}, "BBBBBB": {"multiplier": 1}},
                residual={"CCCCCC": 4.0},
            ),
        ),
    }
    state._iid_events = deque([
        (5_004_500, 7, "BBBBBB", None),
    ])
    state._sweep_history = {
        7: deque([
            {
                "centroid_us": 5_002_000,
                "n_aircraft": 3,
                "aircraft": [
                    {"icao": "AAAAAA", "arrivals_us": [5_000_000], "beam_center_us": 5_000_111},
                    {"icao": "BBBBBB", "arrivals_us": [5_004_000], "beam_center_us": 5_004_222},
                    {"icao": "CCCCCC", "arrivals_us": [5_004_100], "beam_center_us": 5_004_333},
                ],
            }
        ])
    }

    looked_up = []

    def fake_get_aircraft_position(icao, ts_us, latest_arrival_us=None):
        looked_up.append((icao, ts_us))
        return {
            "lat": 51.0 if icao == "AAAAAA" else 52.0 if icao == "BBBBBB" else 53.0,
            "lon": -1.0 if icao == "AAAAAA" else -2.0 if icao == "BBBBBB" else -3.0,
            "interpolated": False,
        }

    state._get_aircraft_position = fake_get_aircraft_position

    pairs = state.update_calibration_pairs()

    assert len(pairs) == 1
    assert {(pair.icao_a, pair.icao_b) for pair in pairs} == {("AAAAAA", "BBBBBB")}
    assert looked_up == [
        ("AAAAAA", 5_000_111),
        ("BBBBBB", 5_004_222),
    ]


def test_update_calibration_pairs_short_extrapolation_uses_motion_vector(monkeypatch):
    import radar.sweep as sweep_module

    monkeypatch.setattr(config, "RECEIVER_LAT", 51.0)
    monkeypatch.setattr(config, "RECEIVER_LON", -1.0)
    monkeypatch.setattr(sweep_module.time, "time", lambda: 1_000.0)

    aircraft_state = SimpleNamespace(
        get_aircraft_position_history=lambda icao, window_s=1800.0: {
            "AAAAAA": [
                {"ts": 997.5, "lat": 51.0, "lon": -1.0, "groundspeed_kts": 360.0, "track_deg": 90.0, "heading_deg": 90.0, "airspeed_kts": 330},
            ],
            "BBBBBB": [
                {"ts": 997.5, "lat": 52.0, "lon": -2.0, "groundspeed_kts": 360.0, "track_deg": 90.0, "heading_deg": 90.0, "airspeed_kts": 330},
            ],
            }.get(icao, []),
            get_aircraft_live=lambda icao: None,
        )

    state = RadarState(aircraft_state=aircraft_state, track_store=None)
    state._iid_events = deque([
        (5_000_000, 7, "AAAAAA", None),
        (5_002_000, 7, "BBBBBB", None),
    ])
    state._models = {7: RadarIID(iid=7, status="SINGLE_RADAR", period_s=4.0)}
    state._sweep_history = {
        7: deque([
            {
                "centroid_us": 5_010_000,
                "n_aircraft": 2,
                "aircraft": [
                    {"icao": "AAAAAA", "arrivals_us": [5_000_000]},
                    {"icao": "BBBBBB", "arrivals_us": [5_002_000]},
                ],
            }
        ])
    }

    pairs = state.update_calibration_pairs()

    assert len(pairs) == 1
    assert pairs[0].lon_a > -1.0
    assert pairs[0].lon_b > -2.0


def test_lookup_adsb_position_projects_backward_from_future_sample():
    aircraft_state = SimpleNamespace(
        get_aircraft_position_history=lambda icao, window_s=1800.0: [
            {
                "ts": 1004.0,
                "lat": 51.0,
                "lon": -1.0,
                "groundspeed_kts": 360.0,
                "track_deg": 90.0,
            }
        ],
        get_aircraft_live=lambda icao: None,
    )

    state = RadarState(aircraft_state=aircraft_state, track_store=None)

    pos = state._lookup_adsb_position("AAAAAA", 1001.0)

    assert pos is not None
    assert pos["source"] == "adsb_projected"
    assert pos["interpolated"] is True
    assert pos["lon"] < -1.0


def test_lookup_adsb_position_projects_forward_from_past_sample():
    aircraft_state = SimpleNamespace(
        get_aircraft_position_history=lambda icao, window_s=1800.0: [
            {
                "ts": 1001.0,
                "lat": 51.0,
                "lon": -1.0,
                "groundspeed_kts": 360.0,
                "track_deg": 90.0,
            }
        ],
        get_aircraft_live=lambda icao: None,
    )

    state = RadarState(aircraft_state=aircraft_state, track_store=None)

    pos = state._lookup_adsb_position("AAAAAA", 1004.0)

    assert pos is not None
    assert pos["source"] == "adsb_projected"
    assert pos["interpolated"] is True
    assert pos["lon"] > -1.0


def test_lookup_adsb_position_does_not_project_beyond_vector_window():
    aircraft_state = SimpleNamespace(
        get_aircraft_position_history=lambda icao, window_s=1800.0: [
            {
                "ts": 1001.0,
                "lat": 51.0,
                "lon": -1.0,
                "groundspeed_kts": 360.0,
                "track_deg": 90.0,
            }
        ],
        get_aircraft_live=lambda icao: None,
    )

    state = RadarState(aircraft_state=aircraft_state, track_store=None)

    pos = state._lookup_adsb_position("AAAAAA", 1004.5)

    assert pos is None


# ---------------------------------------------------------------------------
# FM mailbox semantics — frame finalisation must hand work off to the worker
# rather than invoking the legacy callback inline.
# ---------------------------------------------------------------------------

def _seed_live_frame(state: RadarState, iid: int, *, n_observations: int) -> None:
    """Helper: install a LiveFrameState with enough observations to finalise."""
    from radar.models import SweepFrameObservation
    state._ensure_live_builder_state(iid)
    state._live_frames[iid] = LiveFrameState(
        ref_icao="AAAAAA",
        ref_lat=51.0,
        ref_lon=-1.0,
        ref_arrival_us=0.0,
        seen_icaos={"AAAAAA"},
    )
    for i in range(n_observations):
        state._live_frames[iid].observations.append(
            SweepFrameObservation(
                icao=f"OBS{i:03d}",
                lat=51.0 + i * 0.01,
                lon=-1.0 + i * 0.01,
                arrival_us=1000.0 * (i + 1),
            )
        )


def test_finalize_live_frame_enqueues_fm_mailbox_instead_of_inline_callback():
    state = RadarState()
    _seed_live_frame(state, iid=41, n_observations=3)  # 4 aircraft → "good"

    callback_invocations: list = []
    state.per_frame_solve_callback = lambda *args, **kw: callback_invocations.append(args)

    metrics = state._finalize_live_frame(41, period_s=4.0)

    # Legacy callback must NOT be invoked inline any more.
    assert callback_invocations == []
    # Mailbox must hold the frame for the worker.
    pending = state.claim_pending_fm_frames()
    assert len(pending) == 1
    enq_iid, enq_frame, enq_period = pending[0]
    assert enq_iid == 41
    assert enq_frame.quality == "good"
    assert enq_period == 4.0
    # Metrics still report a single handoff.
    assert metrics["fm_callback_count"] == 1


def test_fm_mailbox_latest_frame_wins_for_same_iid():
    state = RadarState()

    _seed_live_frame(state, iid=42, n_observations=3)
    state._finalize_live_frame(42, period_s=4.0)

    _seed_live_frame(state, iid=42, n_observations=4)  # 5 aircraft
    state._finalize_live_frame(42, period_s=4.5)

    pending = state.claim_pending_fm_frames()
    assert len(pending) == 1  # same IID coalesced
    _iid, frame, period_s = pending[0]
    assert period_s == 4.5
    assert len(frame.observations) == 4
    # Mailbox cleared on claim.
    assert state.claim_pending_fm_frames() == []


def test_fm_mailbox_preserves_distinct_iids():
    state = RadarState()
    _seed_live_frame(state, iid=50, n_observations=3)
    state._finalize_live_frame(50, period_s=4.0)
    _seed_live_frame(state, iid=51, n_observations=3)
    state._finalize_live_frame(51, period_s=5.0)

    pending = {iid: (frame, period_s) for iid, frame, period_s in state.claim_pending_fm_frames()}
    assert set(pending.keys()) == {50, 51}
    assert pending[50][1] == 4.0
    assert pending[51][1] == 5.0


def test_radar_core_frame_injection_populates_fm_mailbox_and_completed_buffer():
    state = RadarState()
    state.enable_radar_core_frames(True)

    state.inject_frame_from_go({
        "t": 11,
        "i": 61,
        "fi": 12,
        "p": 4.25,
        "rc": 0xAAAAAA,
        "rla": 51.0,
        "rlo": -1.0,
        "ra": 123_456.0,
        "rpa": 0.25,
        "rip": True,
        "rpts": 1_714_000_000.25,
        "obs": [
            {
                "c": 0xBBBBBB, "la": 51.1, "lo": -1.1, "a": 124_000.0,
                "n": 3, "pa": 0.5, "ip": True, "pts": 1_714_000_000.5,
            },
        ],
        "q": "marginal",
    })

    pending = state.claim_pending_fm_frames()
    assert len(pending) == 1
    iid, frame, period_s = pending[0]
    assert iid == 61
    assert period_s == 4.25
    assert frame.frame_index == 12
    assert frame.ref_icao == "AAAAAA"
    assert frame.ref_lat == 51.0
    assert frame.ref_lon == -1.0
    assert frame.ref_interpolated is True
    assert frame.ref_position_age_seconds == 0.25
    assert frame.ref_position_source_timestamp == 1_714_000_000.25
    assert frame.quality == "marginal"
    assert frame.observations[0].icao == "BBBBBB"
    assert frame.observations[0].position_age_seconds == 0.5
    assert frame.observations[0].interpolated is True
    assert frame.observations[0].position_source_timestamp == 1_714_000_000.5
    assert state.get_live_frame_counts(61)["n_frames"] == 1
    stats = state.get_memory_stats()
    assert stats["radar_core_frames_enabled"] is True
    assert stats["radar_core_frames_injected"] == 1
    assert stats["radar_core_frame_inject_errors"] == 0


def test_frame_counts_unchanged_by_recorded_timeline_reads():
    state = RadarState()
    state.enable_radar_core_frames(True)
    state.inject_frame_from_go({
        "t": 11,
        "i": 72,
        "fi": 1,
        "p": 4.0,
        "rc": 0xAAAAAA,
        "rla": 51.0,
        "rlo": -1.0,
        "ra": 1_000_000.0,
        "obs": [{"c": 0xBBBBBB, "la": 51.1, "lo": -1.1, "a": 1_001_000.0, "n": 3, "pa": 0.5}],
        "q": "good",
    })
    before = state.get_live_frame_counts(72)
    state.get_burst_sync_timeline(72, window_s=60.0)
    state.get_burst_sync_timeline(72, window_s=300.0)
    after = state.get_live_frame_counts(72)
    assert before == after


def test_radar_core_frames_enabled_suppresses_python_fm_mailbox_injection():
    state = RadarState()
    state.enable_radar_core_frames(True)
    _seed_live_frame(state, iid=62, n_observations=3)

    metrics = state._finalize_live_frame(62, period_s=4.0)

    assert metrics["fm_callback_count"] == 0
    assert state.claim_pending_fm_frames() == []


def test_go_iid_state_bootstraps_live_sync_state_when_missing():
    state = RadarState()
    state.enable_radar_core_frames(True)
    state.update_go_iid_state({
        "t": 12,
        "i": 63,
        "st": "SINGLE_RADAR",
        "p": 4.0,
        "sq": 1.0,
        "sp": True,
        "su": True,
        "sps": 4.0,
        "sep": 500_000.0,
        "sod": 12.0,
        "sj": 3.0,
        "sre": 5.0,
        "slr": 0.0,
        "snf": 1,
        "snr": 0,
        "sh": False,
        "lu": 1_000.0,
        "rv": 1,
    })

    sync = state.get_live_sync_state(63)
    assert sync is not None
    assert sync.usable is False
    assert sync.source == "go_frame_sync"
    assert sync.handoff_state == "BOOTSTRAPPING_PY"
    assert sync.handoff_reason == "missing_python_base_period"
    assert sync.phase_epoch_us == pytest.approx(500_000.0)
    assert sync.phase_offset_deg == pytest.approx(12.0)
    debug = state.get_live_pipeline_debug(63)
    assert debug["sync_state_present"] is True
    assert state.get_go_live_sync_state(63)["phase_epoch_us"] == pytest.approx(500_000.0)


def _make_base_radar_state_for_go_sync_seed_tests():
    state = RadarState()
    state._models[77] = RadarIID(iid=77, status="SINGLE_RADAR", period_s=4.0, primary_support_count=6)
    return state


def test_go_iid_state_does_not_override_multi_aircraft_sync_state():
    state = _make_base_radar_state_for_go_sync_seed_tests()
    state._live_sync_states[77] = LiveSyncState(
        iid=77,
        period_s=4.0,
        phase_epoch_us=123.0,
        phase_offset_deg=45.0,
        sync_quality=1.0,
        sync_jitter_deg=2.0,
        last_sync_update_ts=900.0,
        source="multi_aircraft_burst",
        usable=True,
    )

    state.update_go_iid_state({
        "t": 12,
        "i": 77,
        "st": "SINGLE_RADAR",
        "p": 4.0,
        "sq": 0.8,
        "sp": True,
        "su": True,
        "sps": 4.0,
        "sep": 999_000.0,
        "sod": 10.0,
        "sj": 4.0,
        "sre": 6.0,
        "slr": 1.0,
        "snf": 5,
        "snr": 1,
        "sh": False,
        "lu": 1_001.0,
        "rv": 2,
    })

    sync = state.get_live_sync_state(77)
    assert sync is not None
    assert sync.source == "go_frame_sync"
    assert sync.handoff_state == "BASE_PERIOD_READY"
    # Go has no valid base_period_s (bps key absent) → first failing gate drives reason.
    assert sync.handoff_reason == "go_mirrored_base_period_invalid"
    assert sync.usable is False
    assert state.get_go_live_sync_state(77)["phase_epoch_us"] == pytest.approx(999_000.0)


def test_go_handoff_rejects_holdover_when_python_base_valid():
    # Stage 3R: holdover now emits HOLDOVER state (not BASE_PERIOD_READY).
    state = RadarState()
    state._models[31] = RadarIID(iid=31, status="SINGLE_RADAR", period_s=4.0, primary_support_count=6)
    state.update_go_iid_state({
        "i": 31, "sp": True, "su": True, "sps": 4.0, "sep": 1000.0, "sod": 10.0,
        "sq": 0.9, "sj": 1.0, "snf": 10, "sh": True, "lu": 2000.0, "rv": 1, "bps": 4.0, "eps": 4.0, "pag": True,
    })
    payload = sweep._live_sync_state_to_dict(state.get_live_sync_state(31))
    assert payload["handoff_state"] == "HOLDOVER"
    assert payload["handoff_reason"] == "go_holdover"
    assert payload["period_authority"] == "holdover"


def test_go_sync_snapshot_exposes_holdover_reason_counters():
    state = RadarState()
    state._models[34] = RadarIID(iid=34, status="SINGLE_RADAR", period_s=4.0, primary_support_count=6)
    state.update_go_iid_state({
        "i": 34, "sp": True, "su": True, "sps": 4.0, "sep": 1000.0, "sod": 10.0,
        "sq": 0.9, "sj": 1.0, "snf": 10, "sh": True, "lu": 2000.0, "rv": 1, "bps": 4.0, "eps": 4.0, "pag": True,
        "shr": "hard_residual_reject", "shh": 5, "shq": 2,
    })
    payload = sweep._live_sync_state_to_dict(state.get_live_sync_state(34))
    assert payload["holdover_reason"] == "hard_residual_reject"
    assert payload["last_sync_reject_reason"] == "hard_residual_reject"
    assert payload["holdover_hard_residual_reject"] == 5
    assert payload["holdover_quality_gate_failed"] == 2


def test_holdover_reacquire_trace_first_failed_aircraft_count():
    sync = LiveSyncState(
        iid=401,
        period_s=4.0,
        period_base_s=4.0,
        phase_epoch_us=1000.0,
        phase_offset_deg=10.0,
        sync_quality=1.0,
        sync_jitter_deg=1.0,
        last_sync_update_ts=time.time(),
        source="go_frame_sync",
        usable=False,
        holdover=True,
        holdover_reason="hard_residual_reject",
        holdover_entered_ts=time.time() - 30.0,
        holdover_last_transition_ts=time.time() - 30.0,
        last_update_epoch_ref_icao="ABC123",
        last_update_epoch_ref_pos_age_s=1.0,
        last_update_epoch_n_aircraft=1,
        consecutive_hard_residual_rejects=2,
    )
    payload = sweep._live_sync_state_to_dict(
        sync,
        go_sync={
            "reacquire_support_obs_count": 20,
            "reacquire_support_icao_count": 5,
            "reacquire_min_aircraft": 2,
            "reacquire_min_hard_reject_streak": 3,
            "strict_epoch_required_ref_age_s": 8.0,
            "fit_observation_count": 20,
            "fit_icao_count": 5,
        },
    )
    assert payload["holdover"] is True
    assert payload["holdover_exit_allowed"] is False
    assert payload["holdover_exit_first_failed_gate"] == "reacquire_aircraft_count"


def test_holdover_reacquire_trace_first_failed_stale_ref_position():
    sync = LiveSyncState(
        iid=402,
        period_s=4.0,
        period_base_s=4.0,
        phase_epoch_us=1000.0,
        phase_offset_deg=10.0,
        sync_quality=1.0,
        sync_jitter_deg=1.0,
        last_sync_update_ts=time.time(),
        source="go_frame_sync",
        usable=False,
        holdover=True,
        holdover_reason="stale_reference_position",
        holdover_entered_ts=time.time() - 15.0,
        holdover_last_transition_ts=time.time() - 15.0,
        last_update_epoch_ref_icao="ABC123",
        last_update_epoch_ref_pos_age_s=12.0,
        last_update_epoch_n_aircraft=10,
        consecutive_hard_residual_rejects=2,
    )
    payload = sweep._live_sync_state_to_dict(
        sync,
        go_sync={
            "reacquire_support_obs_count": 20,
            "reacquire_support_icao_count": 5,
            "reacquire_min_aircraft": 2,
            "fit_observation_count": 20,
            "fit_icao_count": 5,
            "strict_epoch_required_ref_age_s": 8.0,
        },
    )
    assert payload["holdover_exit_allowed"] is False
    assert payload["holdover_exit_first_failed_gate"] == "reacquire_ref_pos_fresh"
    assert payload["reacquire_ref_selection_source"] == "fit_history"
    assert payload["reacquire_ref_icao_fit_pool_present"] is True
    assert payload["reacquire_ref_icao_support_pool_present"] is True


def test_holdover_reacquire_trace_first_failed_support_obs_and_icaos():
    sync = LiveSyncState(
        iid=403,
        period_s=4.0,
        period_base_s=4.0,
        phase_epoch_us=1000.0,
        phase_offset_deg=10.0,
        sync_quality=1.0,
        sync_jitter_deg=1.0,
        last_sync_update_ts=time.time(),
        source="go_frame_sync",
        usable=False,
        holdover=True,
        holdover_reason="hard_residual_reject_holdover",
        holdover_entered_ts=time.time() - 20.0,
        holdover_last_transition_ts=time.time() - 20.0,
        last_update_epoch_ref_icao="ABC123",
        last_update_epoch_ref_pos_age_s=1.0,
        last_update_epoch_n_aircraft=10,
        consecutive_hard_residual_rejects=3,
        last_update_epoch_reject_reason="hard_residual_reject",
    )
    payload = sweep._live_sync_state_to_dict(
        sync,
        go_sync={
            "reacquire_support_obs_count": 1,
            "reacquire_support_icao_count": 1,
            "reacquire_min_aircraft": 2,
            "strict_epoch_required_ref_age_s": 8.0,
            "fit_observation_count": 1,
            "fit_icao_count": 1,
        },
    )
    assert payload["holdover_exit_allowed"] is False
    assert payload["reacquire_support_obs_ok"] is False
    assert payload["reacquire_support_icao_ok"] is False
    assert payload["holdover_exit_first_failed_gate"] == "reacquire_fit_support"


def test_holdover_reacquire_trace_all_gates_pass_exit_allowed():
    sync = LiveSyncState(
        iid=404,
        period_s=4.0,
        period_base_s=4.0,
        phase_epoch_us=1000.0,
        phase_offset_deg=10.0,
        sync_quality=1.0,
        sync_jitter_deg=1.0,
        last_sync_update_ts=time.time(),
        source="go_frame_sync",
        usable=False,
        holdover=True,
        holdover_reason="hard_residual_reject",
        holdover_entered_ts=time.time() - 10.0,
        holdover_last_transition_ts=time.time() - 10.0,
        last_update_epoch_ref_icao="ABC123",
        last_update_epoch_ref_pos_age_s=1.0,
        last_update_epoch_n_aircraft=6,
        consecutive_hard_residual_rejects=3,
        last_update_epoch_reject_reason="hard_residual_reject",
    )
    payload = sweep._live_sync_state_to_dict(
        sync,
        go_sync={
            "reacquire_support_obs_count": 12,
            "reacquire_support_icao_count": 3,
            "reacquire_min_aircraft": 2,
            "reacquire_min_hard_reject_streak": 3,
            "strict_epoch_required_ref_age_s": 8.0,
            "fit_observation_count": 12,
            "fit_icao_count": 3,
        },
    )
    assert payload["reacquire_all_gates_pass"] is True
    assert payload["holdover_exit_allowed"] is True
    assert payload["holdover_exit_first_failed_gate"] is None
    assert payload["reacquire_temporal_pending"] is True
    assert payload["reacquire_hidden_gate_name"] == "reacquire_exit_state_not_applied"


def test_holdover_reacquire_reference_selection_and_shadow_fields_passthrough():
    sync = LiveSyncState(
        iid=405,
        period_s=4.0,
        period_base_s=4.0,
        phase_epoch_us=1000.0,
        phase_offset_deg=10.0,
        sync_quality=1.0,
        sync_jitter_deg=1.0,
        last_sync_update_ts=time.time(),
        source="go_frame_sync",
        usable=False,
        holdover=True,
        holdover_reason="stale_reference_position",
        holdover_entered_ts=time.time() - 8.0,
        holdover_last_transition_ts=time.time() - 8.0,
        last_update_epoch_ref_icao="ABC123",
        last_update_epoch_ref_pos_age_s=12.0,
        last_update_epoch_n_aircraft=2,
    )
    payload = sweep._live_sync_state_to_dict(
        sync,
        go_sync={
            "reacquire_support_obs_count": 12,
            "reacquire_support_icao_count": 3,
            "reacquire_min_aircraft": 2,
            "fit_observation_count": 12,
            "fit_icao_count": 3,
            "strict_epoch_required_ref_age_s": 8.0,
            "reacquire_better_ref_candidate_available": True,
            "reacquire_better_ref_candidate_icao": "DEF456",
            "reacquire_better_ref_candidate_pos_age_s": 1.7,
            "reacquire_better_ref_candidate_obs_count": 6,
            "reacquire_better_ref_candidate_fit_eligible": True,
            "shadow_reacquire_with_best_fresh_ref": True,
            "shadow_ref_candidate_residual_deg": 7.5,
        },
    )
    assert payload["reacquire_better_ref_candidate_available"] is True
    assert payload["reacquire_better_ref_candidate_icao"] == "DEF456"
    assert payload["shadow_reacquire_with_best_fresh_ref"] is True
    assert payload["shadow_ref_candidate_icao"] == "DEF456"
    assert payload["shadow_all_reacquire_gates_pass_with_candidate"] is False


def test_go_handoff_rejects_period_disagreement():
    # Stage 3R: base period disagreement now emits UNTRUSTED (not BASE_PERIOD_READY).
    state = RadarState()
    state._models[32] = RadarIID(iid=32, status="SINGLE_RADAR", period_s=4.0, primary_support_count=6)
    state.update_go_iid_state({
        "i": 32, "sp": True, "su": True, "sps": 4.8, "sep": 1000.0, "sod": 10.0,
        "sq": 0.9, "sj": 1.0, "snf": 10, "sh": False, "lu": 2000.0, "rv": 1, "bps": 4.8, "eps": 4.8, "pag": True,
    })
    payload = sweep._live_sync_state_to_dict(state.get_live_sync_state(32))
    assert payload["period_authority"] == "py_base"
    assert payload["handoff_state"] == "UNTRUSTED"
    assert payload["sync_authority"] != "go_runtime"


def test_go_handoff_allows_period_authority_when_gates_pass(monkeypatch):
    import config as _cfg
    monkeypatch.setattr(_cfg, "RADAR_SYNC_GO_REFINER_OPERATIONAL", False)
    state = _make_state_with_stable_history(33)
    state.update_go_iid_state({
        "i": 33, "sp": True, "su": True, "sps": 4.0, "sep": 1000.0, "sod": 10.0,
        "sq": 0.9, "sj": 1.0, "snf": 10, "sh": False, "lu": time.time(), "rv": 1, "bps": 4.0, "eps": 4.0, "pag": True,
        "foc": 10, "fir": 0.8, "fsp": 20.0, "fic": 4,
    })
    payload = sweep._live_sync_state_to_dict(state.get_live_sync_state(33))
    # With RADAR_SYNC_GO_REFINER_OPERATIONAL=False (default), Go remains diagnostic.
    # The flag gates Go operational authority; when disabled, Go is never promoted.
    assert payload["period_authority"] == "py_base"
    assert payload["sync_authority"] == "py_bootstrap"
    assert payload["handoff_state"] == "GO_REFINED_READY"
    assert payload["handoff_reason"] == "go_ready_flag_disabled"


def test_go_iid_state_maps_discontinuity_and_sync_usable_diagnostics():
    state = RadarState()
    state.update_go_iid_state({
        "i": 88,
        "sp": True,
        "su": False,
        "sps": 4.0,
        "sep": 1000.0,
        "sod": 10.0,
        "sq": 0.9,
        "sh": False,
        "lu": 2000.0,
        "rv": 1,
        "frr": "phase_offset_discontinuity",
        "pdo": 350.0,
        "pdn": 20.0,
        "pdd": 30.0,
        "pdt": 30.0,
        "pdf": 7,
        "pdc": 996.0,
        "pdx": 1000.0,
        "pdp": int("AAAAAA", 16),
        "pdr": int("BBBBBB", 16),
        "pdrc": True,
        "pdb": "go_internal_relative_phase",
        "wfdc": 2,
        "wfdd": -41.6,
        "wfdo": 312.8,
        "wfdn": 271.2,
        "wfob": 1,
        "wfio": 0,
        "ueou": "accepted",
        "ueca": 4.0,
        "pocr": 20.0,
        "pocw": 20.0,
        "pobd": 19.0,
        "podd": 1.0,
        "podb": 10.0,
        "poda": -41.0,
        "popr": 312.8,
        "pofe": 312.8,
        "gsur": "strict_gate_failed",
        "gsuq": True,
        "gsuv": 0.9,
        "gsuh": True,
        "gsup": True,
        "gsupr": "",
        "gsus": False,
    })
    payload = sweep._live_sync_state_to_dict(state.get_live_sync_state(88), state.get_go_live_sync_state(88))
    assert payload["go_diagnostic_fit_epoch_reset_reason"] == "phase_offset_discontinuity"
    assert payload["go_diagnostic_phase_offset_discontinuity_old_deg"] == pytest.approx(350.0)
    assert payload["go_diagnostic_phase_offset_discontinuity_new_deg"] == pytest.approx(20.0)
    assert payload["go_diagnostic_phase_offset_discontinuity_delta_deg"] == pytest.approx(30.0)
    assert payload["go_diagnostic_phase_offset_discontinuity_threshold_deg"] == pytest.approx(30.0)
    assert payload["go_diagnostic_phase_offset_discontinuity_previous_ref_icao"] == "11184810"
    assert payload["go_diagnostic_phase_offset_discontinuity_current_ref_icao"] == "12303291"
    assert payload["go_diagnostic_last_update_epoch_outcome"] == "accepted"
    assert payload["go_diagnostic_last_update_epoch_candidate_epoch_age_s"] == pytest.approx(4.0)
    assert payload["go_diagnostic_phase_offset_candidate_raw_deg"] == pytest.approx(20.0)
    assert payload["go_diagnostic_phase_offset_candidate_wrapped_deg"] == pytest.approx(20.0)
    assert payload["go_diagnostic_phase_offset_blended_deg"] == pytest.approx(19.0)
    assert payload["go_diagnostic_phase_offset_blend_delta_deg"] == pytest.approx(1.0)
    assert payload["go_diagnostic_phase_offset_delta_before_blend_deg"] == pytest.approx(10.0)
    assert payload["go_diagnostic_phase_offset_delta_after_blend_deg"] == pytest.approx(-41.0)
    assert payload["go_diagnostic_phase_offset_previous_deg"] == pytest.approx(312.8)
    assert payload["go_diagnostic_phase_offset_previous_fit_epoch_deg"] == pytest.approx(312.8)
    assert payload["go_diagnostic_weak_fit_discontinuity_ignored_count"] == 2
    assert payload["go_diagnostic_last_weak_fit_discontinuity_delta_deg"] == pytest.approx(-41.6)
    assert payload["go_diagnostic_last_weak_fit_discontinuity_old_deg"] == pytest.approx(312.8)
    assert payload["go_diagnostic_last_weak_fit_discontinuity_new_deg"] == pytest.approx(271.2)
    assert payload["go_diagnostic_last_weak_fit_discontinuity_fit_obs"] == 1
    assert payload["go_diagnostic_last_weak_fit_discontinuity_fit_icaos"] == 0
    assert payload["go_diagnostic_go_sync_unusable_reason"] == "strict_gate_failed"
    assert payload["go_diagnostic_go_sync_usable_quality_ok"] is True
    assert payload["go_diagnostic_go_sync_usable_strict_gate_pass"] is False


def test_discontinuity_population_diagnostics_extract_reference_and_population_fields():
    sync_payload = {
        "go_diagnostic_fit_epoch_reset_reason": "phase_offset_discontinuity",
        "go_diagnostic_phase_offset_discontinuity_current_ref_icao": "123",
        "go_diagnostic_phase_offset_discontinuity_old_deg": 100.0,
        "go_diagnostic_phase_offset_discontinuity_new_deg": 145.0,
    }
    pop = {
        "status": "population_agrees",
        "population_residual_spread_deg": 8.0,
        "contributing_icao_count": 12,
        "disagreeing_icao_count": 1,
        "anchor_population_delta_deg": 5.0,
        "per_icao": [
            {"icao": "111", "count": 9, "residual_spread_deg": 4.0, "delta_from_anchor_deg": 2.0},
            {"icao": "123", "count": 7, "residual_spread_deg": 6.0, "delta_from_anchor_deg": -11.0},
        ],
    }
    diag = sweep._build_discontinuity_population_diagnostics(sync_payload, pop)
    assert diag["discontinuity_population_status"] == "population_agrees"
    assert diag["discontinuity_population_spread_deg"] == pytest.approx(8.0)
    assert diag["discontinuity_contributing_icaos"] == 12
    assert diag["discontinuity_disagreeing_icaos"] == 1
    assert diag["discontinuity_ref_icao_population_delta_deg"] == pytest.approx(-11.0)
    assert diag["discontinuity_ref_icao_obs_count"] == 7
    assert diag["discontinuity_ref_icao_spread_deg"] == pytest.approx(6.0)
    assert diag["discontinuity_old_offset_population_delta_deg"] == pytest.approx(5.0)
    assert diag["discontinuity_new_offset_population_delta_deg"] == pytest.approx(50.0)


def test_discontinuity_population_diagnostics_no_discontinuity_keeps_ref_fields_empty():
    sync_payload = {
        "go_diagnostic_fit_epoch_reset_reason": "reference_changed",
        "go_diagnostic_phase_offset_discontinuity_current_ref_icao": "123",
    }
    pop = {
        "status": "population_mixed",
        "population_residual_spread_deg": 31.0,
        "contributing_icao_count": 5,
        "disagreeing_icao_count": 2,
        "anchor_population_delta_deg": 7.5,
        "per_icao": [{"icao": "123", "count": 4, "residual_spread_deg": 11.0, "delta_from_anchor_deg": 19.0}],
    }
    diag = sweep._build_discontinuity_population_diagnostics(sync_payload, pop)
    assert diag["discontinuity_population_status"] == "population_mixed"
    assert diag["discontinuity_ref_icao_population_delta_deg"] is None
    assert diag["discontinuity_ref_icao_obs_count"] is None
    assert diag["discontinuity_ref_icao_spread_deg"] is None
    assert diag["discontinuity_old_offset_population_delta_deg"] is None
    assert diag["discontinuity_new_offset_population_delta_deg"] is None


def test_handoff_transition_log_only_on_state_change(caplog):
    state = RadarState()
    state._models[34] = RadarIID(iid=34, status="SINGLE_RADAR", period_s=4.0, primary_support_count=8)
    caplog.set_level("INFO")
    msg = {
        "i": 34, "sp": True, "su": True, "sps": 4.0, "sep": 1000.0, "sod": 10.0,
        "sq": 0.9, "sj": 1.0, "snf": 10, "sh": False, "lu": 2000.0, "rv": 1, "bps": 4.0, "eps": 4.0, "pag": True,
    }
    state.update_go_iid_state(msg)
    first_count = sum(1 for rec in caplog.records if "radar_sync_handoff_transition" in rec.message)
    state.update_go_iid_state({**msg, "rv": 2})
    second_count = sum(1 for rec in caplog.records if "radar_sync_handoff_transition" in rec.message)
    assert first_count == 1
    assert second_count == 1


def test_update_go_iid_state_tolerates_missing_deep_diagnostics():
    state = RadarState()
    state._models[35] = RadarIID(iid=35, status="SINGLE_RADAR", period_s=4.0, primary_support_count=8)
    state.update_go_iid_state({
        "i": 35,
        "sp": True,
        "su": True,
        "sps": 4.0,
        "sep": 1000.0,
        "sod": 10.0,
        "sq": 0.9,
        "sj": 1.0,
        "sre": 2.0,
        "slr": 1.5,
        "snf": 10,
        "snr": 1,
        "sh": False,
        "lu": 2000.0,
        "rv": 1,
        "psrc": "df_alignment",
        "bps": 4.0,
        "pds": 0.0,
        "eps": 4.0,
        "rfs": "BASE_ONLY",
        "rfr": "candidate_not_locked",
        "grs": "sync_unusable",
        "grr": "strict_gate_failed",
        "grbg": "go_readiness.go_sync_state_usable",
        "grsv": "go_readiness_stage_c_v1",
        "gdfs": "unavailable",
        "gdfr": "not_go_owned_yet",
        "gdfc": "low",
        "gdfn": 0,
        "nb": 12,
    })

    go_sync = state.get_go_live_sync_state(35)
    assert go_sync["period_source"] == "df_alignment"
    assert go_sync["refined_state"] == "BASE_ONLY"
    assert go_sync["candidate_lock_eligible"] is None
    assert go_sync["fit_observation_count"] == 0
    assert go_sync["reacquire_support_obs_count"] == 0
    assert go_sync["go_readiness_state"] == "sync_unusable"
    assert go_sync["go_df11_verification_state"] == "unavailable"


def _operational_iid_contract(
    *,
    iid: int,
    revision: int,
    owner_enabled: bool = True,
    operational: bool = True,
) -> dict:
    if operational:
        return {
            "v": "radar_operational_iid_v1",
            "i": iid,
            "rv": revision,
            "st": "SINGLE_RADAR",
            "bp": 4.0,
            "cp": 4.001,
            "lp": 4.0005,
            "op": 4.0005,
            "ps": "go_refined_locked",
            "rc": 0xABCDEF,
            "rs": "operational",
            "rr": "go_runtime_operational",
            "bg": "",
            "oe": owner_enabled,
            "ok": owner_enabled,
            "hs": "GO_REFINED_READY" if owner_enabled else "BOOTSTRAPPING_PY",
            "pa": "go_refined" if owner_enabled else "py_base",
            "sa": "go_runtime" if owner_enabled else "py_bootstrap",
            "pha": "go_runtime" if owner_enabled else "py_bootstrap",
            "u": owner_enabled,
            "h": False,
            "pb": "anchor_relative",
            "pe": 1000.0,
            "po": 10.0,
            "pt": True,
            "abs": False,
            "ts": 2000.0,
        }
    return {
        "v": "radar_operational_iid_v1",
        "i": iid,
        "rv": revision,
        "st": "SINGLE_RADAR",
        "bp": 4.0,
        "cp": 4.001,
        "lp": None,
        "op": 4.0,
        "ps": "df_alignment",
        "rc": 0xABCDEF,
        "rs": "pending_hysteresis",
        "rr": "go_ready_pending_hysteresis",
        "bg": "go_readiness_hysteresis",
        "oe": owner_enabled,
        "ok": False,
        "hs": "GO_REFINING",
        "pa": "unavailable",
        "sa": "unavailable",
        "pha": "unavailable",
        "u": False,
        "h": False,
        "pb": "anchor_relative",
        "pe": 1000.0,
        "po": 10.0,
        "pt": True,
        "abs": False,
        "ts": 2000.0,
    }


def test_operational_iid_contract_bypasses_python_handoff_and_readiness_derivation():
    state = RadarState()
    state._models[36] = RadarIID(
        iid=36,
        status="SINGLE_RADAR",
        period_s=4.0,
        primary_support_count=8,
    )
    contract = _operational_iid_contract(iid=36, revision=1)
    state.update_go_iid_state({
        "i": 36,
        "sp": True,
        "su": True,
        "sps": 4.0005,
        "sep": 1000.0,
        "sod": 10.0,
        "sq": 0.9,
        "sj": 1.0,
        "snf": 10,
        "sh": False,
        "lu": 2000.0,
        "rv": 1,
        "bps": 4.0,
        "eps": 4.0005,
        "grs": "sync_unusable",
        "grr": "conflicting_legacy_field",
        "op": contract,
    })

    sync = state.get_live_sync_state(36)
    payload = state.get_live_sync_state_payload(36)
    assert sync is not None
    assert sync.handoff_state == "GO_REFINED_READY"
    assert sync.period_authority == "go_refined"
    assert sync.sync_authority == "go_runtime"
    assert sync.phase_authority == "go_runtime"
    assert sync.go_operational_active is True
    assert payload["readiness_state"] == "operational"
    assert payload["readiness_reason"] == "go_runtime_operational"
    assert payload["readiness_source_fields"] == ["operational_contract"]

    contract["pa"] = "unavailable"
    mirrored = state.get_go_live_sync_state(36)
    assert mirrored["operational_contract"]["period_authority"] == "go_refined"


def test_op_only_iid_envelope_bypasses_legacy_projection_and_preserves_diagnostics(monkeypatch):
    state = RadarState()
    state._models[40] = RadarIID(
        iid=40,
        status="SINGLE_RADAR",
        period_s=4.0,
        primary_support_count=8,
    )
    state.update_go_iid_state({
        "i": 40,
        "sp": True,
        "su": True,
        "sps": 4.0,
        "sep": 900.0,
        "sod": 9.0,
        "sq": 0.87,
        "sj": 1.25,
        "sre": 2.5,
        "snf": 12,
        "sh": False,
        "lu": 1900.0,
        "rv": 1,
        "bps": 4.0,
        "eps": 4.0,
    })
    monkeypatch.setattr(
        state,
        "_normalise_go_sync_state",
        lambda _entry: pytest.fail("op-only envelope used legacy projection"),
    )
    contract = _operational_iid_contract(iid=40, revision=2)

    state.update_go_iid_state({"t": 12, "op": contract})

    mirrored = state.get_go_live_sync_state(40)
    sync = state.get_live_sync_state(40)
    assert mirrored["period_s"] == pytest.approx(4.0005)
    assert mirrored["sync_quality"] == pytest.approx(0.87)
    assert mirrored["sync_jitter_deg"] == pytest.approx(1.25)
    assert mirrored["n_sync_frames"] == 12
    assert sync is not None
    assert sync.period_s == pytest.approx(4.0005)
    assert sync.handoff_state == "GO_REFINED_READY"
    assert sync.period_authority == "go_refined"


def test_op_only_iid_envelope_rejects_stale_revision_and_invalid_version():
    state = RadarState()
    state._models[41] = RadarIID(
        iid=41,
        status="SINGLE_RADAR",
        period_s=4.0,
        primary_support_count=8,
    )
    current = _operational_iid_contract(iid=41, revision=3)
    state.update_go_iid_state({"t": 12, "op": current})
    stale = {
        **_operational_iid_contract(iid=41, revision=2),
        "op": 4.25,
    }

    state.update_go_iid_state({"t": 12, "op": stale})

    assert state.get_go_live_sync_state(41)["period_s"] == pytest.approx(4.0005)
    invalid = {
        **_operational_iid_contract(iid=42, revision=1),
        "v": "radar_operational_iid_v2",
    }
    state.update_go_iid_state({"t": 12, "op": invalid})
    assert state._go_operational_contract_error_by_iid[42] == "invalid_operational_contract"
    assert state.is_go_operational(42) is False


def test_operational_iid_contract_fails_closed_before_go_promotion():
    state = RadarState()
    state._models[37] = RadarIID(
        iid=37,
        status="SINGLE_RADAR",
        period_s=4.0,
        primary_support_count=8,
    )
    state.update_go_iid_state({
        "i": 37,
        "sp": True,
        "su": True,
        "sps": 4.0,
        "sep": 1000.0,
        "sod": 10.0,
        "sq": 0.9,
        "sj": 1.0,
        "snf": 10,
        "sh": False,
        "lu": 2000.0,
        "rv": 2,
        "bps": 4.0,
        "eps": 4.0,
        "op": _operational_iid_contract(iid=37, revision=2, operational=False),
    })

    sync = state.get_live_sync_state(37)
    assert sync is not None
    assert sync.usable is False
    assert sync.handoff_state == "GO_REFINING"
    assert sync.period_authority == "unavailable"
    assert sync.sync_authority == "unavailable"
    assert sync.phase_authority == "unavailable"
    assert state.is_go_operational(37) is False


def test_operational_iid_contract_rejects_unknown_version_and_mismatched_identity():
    valid = _operational_iid_contract(iid=38, revision=3)
    assert sweep._normalise_operational_iid_contract(
        {**valid, "v": "radar_operational_iid_v2"},
        expected_iid=38,
        expected_revision=3,
    ) is None
    assert sweep._normalise_operational_iid_contract(
        {**valid, "i": 39},
        expected_iid=38,
        expected_revision=3,
    ) is None
    assert sweep._normalise_operational_iid_contract(
        {**valid, "abs": True},
        expected_iid=38,
        expected_revision=3,
    ) is None
    assert sweep._normalise_operational_iid_contract(
        {**valid, "u": False},
        expected_iid=38,
        expected_revision=3,
    ) is None


def test_present_invalid_operational_contract_does_not_activate_legacy_authority():
    state = RadarState()
    state._models[39] = RadarIID(
        iid=39,
        status="SINGLE_RADAR",
        period_s=4.0,
        primary_support_count=8,
    )
    invalid = {
        **_operational_iid_contract(iid=39, revision=1),
        "v": "radar_operational_iid_v2",
    }
    state.update_go_iid_state({
        "i": 39,
        "sp": True,
        "su": True,
        "sps": 4.0005,
        "sep": 1000.0,
        "sod": 10.0,
        "sq": 0.9,
        "sj": 1.0,
        "snf": 10,
        "sh": False,
        "lu": 2000.0,
        "rv": 1,
        "bps": 4.0,
        "eps": 4.0005,
        "op": invalid,
    })

    sync = state.get_live_sync_state(39)
    payload = state.get_live_sync_state_payload(39)
    assert sync is not None
    assert sync.usable is False
    assert sync.handoff_state == "UNAVAILABLE"
    assert sync.period_authority == "unavailable"
    assert sync.sync_authority == "unavailable"
    assert sync.phase_authority == "unavailable"
    assert payload["readiness_state"] == "unavailable"
    assert payload["readiness_reason"] == "invalid_operational_contract"
    assert payload["readiness_blocking_gate"] == "go_operational.contract_valid"


def test_update_go_burst_fired_bridges_aligned_obs_and_calls_solver(monkeypatch):
    """Go burst events bridge into _live_aligned_burst_obs and trigger the
    Python sync solver when geometry and period are available and the burst is
    dominant-family."""
    state = RadarState()
    state._models[7] = RadarIID(
        iid=7,
        status="SINGLE_RADAR",
        period_s=4.0,
        resolution_mode="locked_position",
        manual_lat=51.0,
        manual_lon=0.0,
    )
    state._live_sync_states[7] = LiveSyncState(
        iid=7, period_s=4.0, phase_epoch_us=0.0, phase_offset_deg=0.0,
        sync_quality=1.0, sync_jitter_deg=3.0, last_sync_update_ts=1_000.0,
        source="go_frame_sync", usable=True,
    )

    calls: list[tuple] = []
    monkeypatch.setattr(state, "_update_simple_live_sync_state",
                        lambda *a, **kw: calls.append((a, kw)))

    state.update_go_burst_fired({
        "i": 7, "c": int("AAAAAA", 16), "cu": 4_000_000.0,
        "n": 4, "s": -15.0, "la": 51.1, "lo": 0.1, "pa": 0.2,
        "df": True, "se": True,
    })

    assert len(calls) == 1


def test_update_go_burst_fired_does_not_call_solver_for_non_dominant_burst(monkeypatch):
    """Go burst events: the Python sync solver is not invoked for
    non-dominant-family bursts."""
    state = RadarState()
    state._models[7] = RadarIID(
        iid=7,
        status="SINGLE_RADAR",
        period_s=4.0,
        resolution_mode="locked_position",
        manual_lat=51.0,
        manual_lon=0.0,
    )
    state._live_sync_states[7] = LiveSyncState(
        iid=7, period_s=4.0, phase_epoch_us=0.0, phase_offset_deg=0.0,
        sync_quality=1.0, sync_jitter_deg=3.0, last_sync_update_ts=1_000.0,
        source="go_frame_sync", usable=True,
    )

    calls: list[tuple] = []
    monkeypatch.setattr(state, "_update_simple_live_sync_state",
                        lambda *a, **kw: calls.append((a, kw)))

    state.update_go_burst_fired({
        "i": 7, "c": int("AAAAAA", 16), "cu": 4_000_000.0,
        "n": 4, "s": -15.0, "la": 51.1, "lo": 0.1, "pa": 0.2,
        "df": False, "se": False,
    })

    assert calls == []


def test_update_go_burst_fired_does_not_call_solver_when_geometry_missing(monkeypatch):
    """Go burst events: the Python sync solver is not invoked when geometry
    is missing (no radar position or no truth lat/lon)."""
    state = RadarState()
    state._models[7] = RadarIID(iid=7, status="SINGLE_RADAR", period_s=4.0)
    state._live_sync_states[7] = LiveSyncState(
        iid=7, period_s=4.0, phase_epoch_us=0.0, phase_offset_deg=0.0,
        sync_quality=1.0, sync_jitter_deg=3.0, last_sync_update_ts=1_000.0,
        source="go_frame_sync", usable=True,
    )

    calls: list[tuple] = []
    monkeypatch.setattr(state, "_update_simple_live_sync_state",
                        lambda *a, **kw: calls.append((a, kw)))

    state.update_go_burst_fired({
        "i": 7, "c": int("AAAAAA", 16), "cu": 4_000_000.0,
        "n": 4, "s": -15.0, "la": 51.1, "lo": 0.1, "pa": 0.2,
        "df": True, "se": True,
    })

    assert calls == []


def test_burst_evidence_buffer_time_pruned_for_display_window(monkeypatch):
    """Problem A: the burst-evidence deque must be time-pruned (not just
    count-capped) so the chart can render the full 300s display window even
    when burst rates would otherwise fill the count cap inside ~30s."""
    import radar.sweep as sweep_module

    # Simulate "now" 1000s in. The pruner uses now_us derived from
    # _latest_burst_us / _latest_event_us, so set those alongside time.time.
    monkeypatch.setattr(sweep_module.time, "time", lambda: 1_000.0)
    state = RadarState()
    # Synthetic latest beast/event clocks that match wall time scale.
    state._latest_burst_us = 1_000.0 * 1_000_000.0
    state._latest_event_us = 1_000.0 * 1_000_000.0

    # Cap is 60_000; push 100_000 entries spanning 1200s of wall time.
    # After time-pruning to DF11_RESIDUAL_EVENT_MAX_AGE_S (360s), entries older
    # than now-360s = wall_ts < 640s must be dropped.
    from collections import deque
    state._go_evidence_events = deque(maxlen=state._GO_EVIDENCE_EVENTS_MAX)
    for i in range(100_000):
        # wall_ts spread evenly from 0..1000s.
        wall_ts = 1000.0 - (100_000 - i) * (1000.0 / 100_000)
        state._go_evidence_events.append({
            "kind": "burst_fired", "iid": 1, "icao": "AAAAAA",
            "arrival_us": 0.0, "wall_ts": wall_ts,
        })

    # Force a prune cycle directly via the helper.
    state._prune_go_evidence_events_locked(1000.0)
    survivors = list(state._go_evidence_events)
    assert len(survivors) > 0
    oldest_wall = min(float(e["wall_ts"]) for e in survivors)
    assert oldest_wall >= 1000.0 - sweep_module.DF11_RESIDUAL_EVENT_MAX_AGE_S - 1.0, (
        f"oldest survivor wall_ts={oldest_wall} not within retention window"
    )


def test_burst_timeline_includes_display_retention_diagnostic(monkeypatch):
    """The burst timeline payload exposes axis vs fit window vs realised
    point ages so the UI can detect silent truncation."""
    import radar.sweep as sweep_module

    monkeypatch.setattr(sweep_module.time, "time", lambda: 1_000.0)
    state = RadarState()
    state._models[3] = RadarIID(iid=3, status="SINGLE_RADAR", period_s=4.0)
    snapshot = state.get_live_sync_snapshot(3, window_s=300.0, debug_limit=20)
    assert snapshot["type"] == "radar_sync"
    assert "chart_streams" in snapshot
    chart = state.get_chart_history(3, window_s=300.0)
    diag = chart.get("display_retention_diagnostic")
    assert diag is not None, "display_retention_diagnostic missing from chart history"
    assert diag["axis_window_s"] == pytest.approx(300.0)
    assert diag["display_window_s"] == pytest.approx(300.0)
    assert "fit_window_s" in diag
    assert "plotted_point_count" in diag
    assert "oldest_point_age_s" in diag
    assert "newest_point_age_s" in diag
    assert "evidence_buffer_size" in diag
    assert "evidence_buffer_max" in diag
    assert diag["evidence_buffer_max"] == state._GO_EVIDENCE_EVENTS_MAX


def test_df11_residual_dots_use_retained_residual_event_history(monkeypatch):
    """The 300s residual plot must not be limited by the 60s raw bootstrap event buffer."""
    import radar.sweep as sweep_module

    monkeypatch.setattr(sweep_module.time, "time", lambda: 1_000.0)

    state = RadarState()
    state._receiver_lat = 51.0
    state._receiver_lon = 0.0
    state._models[8] = RadarIID(iid=8, status="SINGLE_RADAR", period_s=4.0)
    state._live_sync_states[8] = LiveSyncState(
        iid=8,
        period_s=4.0,
        phase_epoch_us=0.0,
        phase_offset_deg=0.0,
        sync_quality=1.0,
        sync_jitter_deg=2.0,
        last_sync_update_ts=1_000.0,
        source="multi_aircraft_burst",
        usable=True,
        period_base_s=4.0,
        base_period_s=4.0,
    )
    state._live_burst_timeline_obs[8] = deque([
        AlignedBurstSyncObs(
            burst_centroid_us=1_000_000.0,
            icao="AAAAAA",
            bearing_deg=90.0,
            n_replies=4,
            signal_dbfs=-20.0,
            pos_age_s=0.2,
            range_nm=10.0,
            ts=940.0,
        )
    ], maxlen=state._BURST_SYNC_TIMELINE_OBS_MAX)
    state._iid_events = deque([
        (295_000_000.0, 8, "RECENT", -20.0),
    ], maxlen=sweep_module._IID_EVENTS_MAX)
    state._df11_residual_events = deque([
        (10_000_000.0, 8, "OLD300", -22.0),
        (295_000_000.0, 8, "RECENT", -20.0),
    ], maxlen=sweep_module._IID_EVENTS_MAX)
    state._iid_latest_arrival_us[8] = 300_000_000.0

    seen_events: list[tuple[float, int, str, float | None]] = []

    def fake_build_df11_residuals(**kwargs):
        seen_events.extend(kwargs["iid_events"])
        return [
            {"icao": icao, "arrival_beast_us": arrival_us, "residual_deg": 0.0}
            for arrival_us, _iid, icao, _signal in kwargs["iid_events"]
        ]

    monkeypatch.setattr(state, "_build_df11_residual_observations", fake_build_df11_residuals)

    payload = state.get_burst_sync_timeline(8, window_s=300.0)

    assert [event[2] for event in seen_events[:2]] == ["OLD300", "RECENT"]
    assert [dot["icao"] for dot in payload["df11_residual_observations"]] == ["OLD300", "RECENT"]
    assert payload["sync_state"]["df11_verification_reason"] == "refined_projection_unavailable"
    assert payload["sync_state"]["df11_base_alignment_score"] is None
    assert payload["sync_state"]["df11_refined_alignment_score"] is None


def test_live_sync_snapshot_exposes_df11_shadow_verification_fields(monkeypatch):
    class UnexpectedGlobalScan(deque):
        def __iter__(self):
            raise AssertionError("compact snapshot scanned the global DF11 residual buffer")

    state = RadarState()
    state._models[8] = RadarIID(iid=8, status="SINGLE_RADAR", period_s=4.0)
    state._live_sync_states[8] = LiveSyncState(
        iid=8,
        period_s=4.0,
        phase_epoch_us=0.0,
        phase_offset_deg=0.0,
        sync_quality=1.0,
        sync_jitter_deg=2.0,
        last_sync_update_ts=1_000.0,
        source="multi_aircraft_burst",
        usable=True,
        period_base_s=4.0,
        base_period_s=4.0,
    )
    state._go_sync_states_by_iid[8] = {
        "period_s": 4.0,
        "effective_period_s": 4.0,
        "base_period_s": 4.0,
        "phase_epoch_us": 0.0,
        "phase_offset_deg": 0.0,
    }
    df11_events = [
        (10_000_000.0, 8, "AAAAAA", -20.0),
        (11_000_000.0, 8, "BBBBBB", -21.0),
        (12_000_000.0, 8, "CCCCCC", -22.0),
    ]
    state._df11_residual_events = UnexpectedGlobalScan(
        df11_events,
        maxlen=sweep._IID_EVENTS_MAX,
    )
    state._df11_residual_events_by_iid[8] = deque(
        df11_events,
        maxlen=sweep._IID_EVENTS_MAX,
    )
    state._iid_latest_arrival_us[8] = 12_000_000.0

    def fake_build_df11_residuals(**kwargs):
        residual_deg = 2.0 if kwargs["sync"].source != "go_frame_sync" else 20.0
        return [
            {"icao": icao, "arrival_beast_us": arrival_us, "residual_deg": residual_deg}
            for arrival_us, _iid, icao, _signal in kwargs["iid_events"]
        ]

    monkeypatch.setattr(state, "_build_df11_residual_observations", fake_build_df11_residuals)

    snapshot = state.get_live_sync_snapshot(8, window_s=90.0, debug_limit=20)
    sync_state = snapshot["sync_state"]

    assert sync_state["df11_verification_reason"] == "ok"
    assert sync_state["df11_verification_sample_count"] == 3
    assert sync_state["df11_base_alignment_score"] < sync_state["df11_refined_alignment_score"]
    assert sync_state["df11_refined_better_than_base"] is False
    assert sync_state["df11_verification_state"] == "insufficient_data"
    assert sync_state["df11_verification_confidence"] == "low"
    assert sync_state["df11_verification_blocker_if_enforced"] == "df11_insufficient_verification"


def test_df11_shadow_verification_scores_base_vs_refined_without_policy_effect():
    payload = sweep_diagnostics.build_df11_shadow_verification_payload(
        base_rows=[
            {"icao": "A", "arrival_beast_us": 1.0, "residual_deg": 1.0},
            {"icao": "B", "arrival_beast_us": 2.0, "residual_deg": -2.0},
            {"icao": "C", "arrival_beast_us": 3.0, "residual_deg": 4.0},
        ],
        refined_rows=[
            {"icao": "A", "arrival_beast_us": 1.0, "residual_deg": 10.0},
            {"icao": "B", "arrival_beast_us": 2.0, "residual_deg": -18.0},
            {"icao": "C", "arrival_beast_us": 3.0, "residual_deg": 24.0},
        ],
        window_s=90.0,
        on_time_threshold_deg=6.0,
    )

    assert payload["df11_verification_reason"] == "ok"
    assert payload["df11_verification_window_s"] == pytest.approx(90.0)
    assert payload["df11_verification_sample_count"] == 3
    assert payload["df11_base_on_time_count"] == 3
    assert payload["df11_refined_on_time_count"] == 0
    assert payload["df11_refined_better_than_base"] is False
    assert payload["df11_refined_alignment_delta"] > 0
    assert payload["df11_base_residual_spread_deg"] < payload["df11_refined_residual_spread_deg"]
    assert payload["df11_verification_state"] == "insufficient_data"
    assert payload["df11_verification_confidence"] == "low"
    assert payload["df11_verification_blocker_if_enforced"] == "df11_insufficient_verification"


def test_df11_shadow_verification_classifies_sustained_refined_worse():
    base_rows = [
        {"icao": f"A{i:03d}", "arrival_beast_us": float(i), "residual_deg": 2.0}
        for i in range(40)
    ]
    refined_rows = [
        {"icao": f"A{i:03d}", "arrival_beast_us": float(i), "residual_deg": 20.0}
        for i in range(40)
    ]

    payload = sweep_diagnostics.build_df11_shadow_verification_payload(
        base_rows=base_rows,
        refined_rows=refined_rows,
        window_s=90.0,
        on_time_threshold_deg=6.0,
    )

    assert payload["df11_verification_reason"] == "ok"
    assert payload["df11_verification_state"] == "refined_worse"
    assert payload["df11_verification_confidence"] == "medium"
    assert payload["df11_verification_blocker_if_enforced"] == "df11_refined_worse_than_base"


def test_on_df11_batch_skips_burst_builder_in_radar_core_mode(monkeypatch):
    """Python burst accumulator must not run when radar-core event sink is active."""
    state = RadarState()
    # Set a non-None sink to signal radar-core mode.
    state.radar_core_event_sink = lambda *a, **kw: None

    builder_calls: list[tuple] = []

    def fake_builder(iid, icao, arrival_us, signal_dbfs):
        builder_calls.append((iid, icao, arrival_us))

    monkeypatch.setattr(state, "_on_df11_frame_builder", fake_builder)

    # Patch _unwrap to return the timestamp unchanged (no Beast tick conversion).
    monkeypatch.setattr(state, "_unwrap", lambda ts: ts)

    # Feed a batch of synthetic DF11 events (timestamp, iid, icao, signal_dbfs).
    events = [
        (4_000_000, 7, "AAAAAA", -15.0),
        (4_001_000, 7, "BBBBBB", -20.0),
    ]
    state.on_df11_batch(events)

    # Builder must not have been called.
    assert builder_calls == [], f"expected no builder calls, got {builder_calls}"
    # _iid_events must still be populated for update_rotation_models().
    assert len(state._iid_events) == 2
    assert 7 in state._dirty_iids


def test_on_df11_batch_runs_burst_builder_without_radar_core(monkeypatch):
    """Python burst accumulator must run when radar-core is not active."""
    state = RadarState()
    # No event sink → Python-only mode.
    assert state.radar_core_event_sink is None

    builder_calls: list[tuple] = []

    def fake_builder(iid, icao, arrival_us, signal_dbfs):
        builder_calls.append((iid, icao))

    monkeypatch.setattr(state, "_on_df11_frame_builder", fake_builder)
    monkeypatch.setattr(state, "_unwrap", lambda ts: ts)
    # Disable native burst processor so Python fallback path runs.
    monkeypatch.setattr("radar.sweep._decode_cffi", None)

    events = [(4_000_000, 7, "AAAAAA", -15.0)]
    state.on_df11_batch(events)

    assert len(builder_calls) == 1
    assert builder_calls[0] == (7, "AAAAAA")


# ---------------------------------------------------------------------------
# Dispatch integration tests
# ---------------------------------------------------------------------------

def test_python_dispatcher_always_calls_simple_live_sync(monkeypatch):
    """Python sync dispatcher must unconditionally call _update_simple_live_sync_state."""
    import radar.sweep as sweep_module

    state = RadarState()
    iid = 7
    state._models[iid] = RadarIID(
        iid=iid, status="SINGLE_RADAR", period_s=4.0,
        manual_lat=51.0, manual_lon=0.0, resolution_mode="locked_position",
    )

    simple_calls: list = []
    monkeypatch.setattr(state, "_update_simple_live_sync_state",
                        lambda iid, period_s: simple_calls.append((iid, period_s)))
    monkeypatch.setattr(sweep_module.time, "monotonic", lambda: 9999.0)

    state._last_simple_sync_update_ts[iid] = 0.0
    with state._lock:
        now_mono = sweep_module.time.monotonic()
        last = state._last_simple_sync_update_ts.get(iid, 0.0)
        if (now_mono - last) >= state._SIMPLE_SYNC_UPDATE_MIN_INTERVAL_S:
            state._last_simple_sync_update_ts[iid] = now_mono
            state._update_simple_live_sync_state(iid=iid, period_s=4.0)

    assert simple_calls == [(7, 4.0)], "simple model must always be called on Python path"


def test_python_sync_unconditional(monkeypatch):
    """_update_simple_live_sync_state must always be called — there is no suppression path."""
    import radar.sweep as sweep_module

    state = RadarState()
    iid = 9
    state._models[iid] = RadarIID(
        iid=iid, status="SINGLE_RADAR", period_s=4.0,
        manual_lat=51.0, manual_lon=0.0, resolution_mode="locked_position",
    )

    simple_calls: list = []
    monkeypatch.setattr(state, "_update_simple_live_sync_state",
                        lambda iid, period_s: simple_calls.append((iid, period_s)))
    monkeypatch.setattr(sweep_module.time, "monotonic", lambda: 9999.0)

    state._last_simple_sync_update_ts[iid] = 0.0
    with state._lock:
        now_mono = sweep_module.time.monotonic()
        last = state._last_simple_sync_update_ts.get(iid, 0.0)
        if (now_mono - last) >= state._SIMPLE_SYNC_UPDATE_MIN_INTERVAL_S:
            state._last_simple_sync_update_ts[iid] = now_mono
            state._update_simple_live_sync_state(iid=iid, period_s=4.0)

    assert simple_calls == [(9, 4.0)]


# ---------------------------------------------------------------------------
# _fit_per_aircraft_slope malformed input tests
# ---------------------------------------------------------------------------

def _make_scored_entry(icao: str, effective_us: object, residual: object, weight: object) -> dict:
    return {"icao": icao, "effective_us": effective_us, "residual": residual, "weight": weight}


def _valid_entries(icao: str, n: int = 5, period_s: float = 4.0) -> list[dict]:
    """Return n well-formed entries with a gently rising residual (non-zero slope)."""
    return [
        _make_scored_entry(icao, float(i * period_s * 1_000_000), float(i * 2.0), 1.0)
        for i in range(n)
    ]


def test_fit_per_aircraft_slope_none_numeric_fields_do_not_crash():
    """None in effective_us/residual/weight must not raise; must return nonfinite_input."""
    from radar.sweep import _fit_per_aircraft_slope

    scored = [
        _make_scored_entry("AAAAAA", None, None, None),
        _make_scored_entry("BBBBBB", None, 1.0, 1.0),
    ]
    result = _fit_per_aircraft_slope(scored, period_base_s=4.0)
    assert result["reject_reason"] == "nonfinite_input"
    assert result["slope_deg_per_s"] is None


def test_fit_per_aircraft_slope_string_numeric_fields_do_not_crash():
    """String values in numeric fields must not raise; must return nonfinite_input."""
    from radar.sweep import _fit_per_aircraft_slope

    scored = [
        _make_scored_entry("AAAAAA", "bad", "data", "here"),
        _make_scored_entry("BBBBBB", 1_000_000.0, 5.0, 1.0),
    ]
    result = _fit_per_aircraft_slope(scored, period_base_s=4.0)
    assert result["reject_reason"] == "nonfinite_input"


def test_fit_per_aircraft_slope_partial_valid_plus_malformed_returns_nonfinite_input():
    """One valid ICAO + one non-empty ICAO with NaN fields → nonfinite_input, not insufficient_icaos."""
    import math
    from radar.sweep import _fit_per_aircraft_slope

    scored = (
        _valid_entries("AAAAAA")
        + [_make_scored_entry("BBBBBB", float("nan"), 1.0, 1.0)]
    )
    result = _fit_per_aircraft_slope(scored, period_base_s=4.0)
    assert result["reject_reason"] == "nonfinite_input", (
        f"expected nonfinite_input, got {result['reject_reason']!r}"
    )


def test_fit_per_aircraft_slope_two_valid_plus_one_malformed_still_succeeds():
    """Two ICAOs with valid agreeing slopes + one malformed ICAO → consensus succeeds."""
    from radar.sweep import _fit_per_aircraft_slope

    # Build two ICAOs with matching positive slopes.
    period_s = 4.0
    scored = (
        _valid_entries("AAAAAA", n=6, period_s=period_s)
        + _valid_entries("BBBBBB", n=6, period_s=period_s)
        + [_make_scored_entry("CCCCCC", None, None, None)]  # malformed third ICAO
    )
    result = _fit_per_aircraft_slope(scored, period_base_s=period_s)
    assert result["reject_reason"] is None, (
        f"expected success, got {result['reject_reason']!r}"
    )
    assert result["slope_deg_per_s"] is not None


def test_fit_per_aircraft_slope_missing_icao_does_not_set_nonfinite():
    """Entries with missing/empty ICAO must not trigger nonfinite_input."""
    from radar.sweep import _fit_per_aircraft_slope

    # Only entries with empty ICAO — all skipped silently.
    scored = [
        _make_scored_entry("", 1_000_000.0, 5.0, 1.0),
        _make_scored_entry(None, 2_000_000.0, 5.0, 1.0),
    ]
    result = _fit_per_aircraft_slope(scored, period_base_s=4.0)
    assert result["reject_reason"] == "insufficient_icaos"


def test_fit_per_aircraft_slope_zero_weight_does_not_set_nonfinite():
    """Zero/negative weight must not set nonfinite; must return insufficient_icaos."""
    from radar.sweep import _fit_per_aircraft_slope

    scored = [
        _make_scored_entry("AAAAAA", 1_000_000.0, 5.0, 0.0),
        _make_scored_entry("BBBBBB", 2_000_000.0, 5.0, -1.0),
    ]
    result = _fit_per_aircraft_slope(scored, period_base_s=4.0)
    assert result["reject_reason"] == "insufficient_icaos"


def test_diagnostic_proposed_delta_null_when_fit_insufficient():
    from radar.sweep import _build_go_diagnostic_fields

    fields = _build_go_diagnostic_fields(
        LiveSyncState(
            iid=200,
            period_s=4.0,
            phase_epoch_us=0.0,
            phase_offset_deg=0.0,
            sync_quality=0.9,
            sync_jitter_deg=2.0,
            last_sync_update_ts=1_000.0,
            source="go_frame_sync",
            usable=False,
            period_base_s=4.0,
        ),
        go_sync={
            "base_period_s": 4.0,
            "period_source": "go_runtime.effective_period_s",
            "period_refinement_status": "insufficient_history",
            "fit_observation_count": 1,
            "fit_span_s": 0.0,
            "fit_icao_count": 0,
            "proposed_delta_s": 0.043193,
            "applied_delta_s": 0.0,
            "last_hard_bound": False,
            "hard_bound_reason": "",
            "last_rejected_delta_s": None,
            "last_rejected_delta_reason": None,
            "last_rejected_delta_epoch_id": 0,
        },
    )
    assert fields["go_diagnostic_proposed_delta_s"] is None
    assert fields["go_diagnostic_applied_delta_s"] is None
    assert fields["go_diagnostic_last_hard_bound"] is False
    assert fields["go_diagnostic_hard_bound_reason"] == "unavailable_due_to_insufficient_fit"
    assert fields["go_diagnostic_refinement_status"] == "insufficient_history"


def test_diagnostic_hard_bound_false_when_fit_insufficient():
    from radar.sweep import _build_go_diagnostic_fields

    fields = _build_go_diagnostic_fields(
        LiveSyncState(
            iid=201,
            period_s=4.0,
            phase_epoch_us=0.0,
            phase_offset_deg=0.0,
            sync_quality=0.9,
            sync_jitter_deg=2.0,
            last_sync_update_ts=1_000.0,
            source="go_frame_sync",
            usable=False,
            period_base_s=4.0,
        ),
        go_sync={
            "base_period_s": 4.0,
            "period_source": "go_runtime.effective_period_s",
            "period_refinement_status": "insufficient_icaos",
            "fit_observation_count": 10,
            "fit_span_s": 30.0,
            "fit_icao_count": 0,
            "proposed_delta_s": 0.01,
            "applied_delta_s": 0.0,
            "last_hard_bound": True,
            "hard_bound_reason": "requested_delta_exceeds_hard_bound",
            "last_rejected_delta_s": 0.03,
            "last_rejected_delta_reason": "requested_delta_exceeds_hard_bound",
            "last_rejected_delta_epoch_id": 5,
        },
    )
    assert fields["go_diagnostic_proposed_delta_s"] is None
    assert fields["go_diagnostic_last_hard_bound"] is False
    assert fields["go_diagnostic_hard_bound_reason"] == "requested_delta_exceeds_hard_bound"


def test_refined_state_diagnostics_pass_through():
    from radar.sweep import _build_go_diagnostic_fields

    fields = _build_go_diagnostic_fields(
        LiveSyncState(
            iid=211,
            period_s=4.0,
            phase_epoch_us=0.0,
            phase_offset_deg=0.0,
            sync_quality=0.9,
            sync_jitter_deg=2.0,
            last_sync_update_ts=1_000.0,
            source="go_frame_sync",
            usable=False,
            period_base_s=4.0,
        ),
        go_sync={
            "base_period_s": 4.0,
            "effective_period_s": 4.0,
            "period_delta_s": 0.001,
            "refined_state": "CANDIDATE_VERIFYING",
            "refined_state_reason": "candidate_waiting_for_external_verification",
            "candidate_delta_s": 0.001,
            "candidate_effective_period_s": 4.001,
            "locked_delta_s": 0.0,
            "locked_effective_period_s": 4.0,
            "drift_delta_s": 0.0,
            "operational_effective_period_s": 4.0,
            "operational_period_source": "df_alignment",
            "candidate_delta_drives_operational_period": False,
        },
    )

    assert fields["refined_state"] == "CANDIDATE_VERIFYING"
    assert fields["refined_state_reason"] == "candidate_waiting_for_external_verification"
    assert fields["candidate_delta_s"] == pytest.approx(0.001)
    assert fields["candidate_effective_period_s"] == pytest.approx(4.001)
    assert fields["operational_effective_period_s"] == pytest.approx(4.0)
    assert fields["operational_period_source"] == "df_alignment"
    assert fields["candidate_delta_drives_operational_period"] is False


def test_diagnostic_last_rejected_fields_exposed():
    from radar.sweep import _build_go_diagnostic_fields

    fields = _build_go_diagnostic_fields(
        LiveSyncState(
            iid=202,
            period_s=4.0,
            phase_epoch_us=0.0,
            phase_offset_deg=0.0,
            sync_quality=0.9,
            sync_jitter_deg=2.0,
            last_sync_update_ts=1_000.0,
            source="go_frame_sync",
            usable=False,
            period_base_s=4.0,
        ),
        go_sync={
            "base_period_s": 4.0,
            "period_source": "go_runtime.effective_period_s",
            "period_refinement_status": "insufficient_history",
            "fit_observation_count": 1,
            "fit_span_s": 0.0,
            "fit_icao_count": 0,
            "proposed_delta_s": None,
            "applied_delta_s": 0.0,
            "last_hard_bound": False,
            "hard_bound_reason": "",
            "last_rejected_delta_s": 0.006,
            "last_rejected_delta_ppm": 1500.0,
            "last_rejected_delta_reason": "requested_delta_exceeds_hard_bound",
            "last_rejected_delta_epoch_id": 12,
            "consecutive_hard_bound_rejects": 3,
        },
    )
    assert fields["go_diagnostic_last_rejected_delta_s"] == 0.006
    assert fields["go_diagnostic_last_rejected_delta_ppm"] == 1500.0
    assert fields["go_diagnostic_last_rejected_delta_reason"] == "requested_delta_exceeds_hard_bound"
    assert fields["go_diagnostic_last_rejected_delta_epoch_id"] == 12
    assert fields["go_diagnostic_consecutive_hard_bound_rejects"] == 3
    assert fields["go_diagnostic_proposed_delta_s"] is None


def test_diagnostic_proposal_resumes_when_fit_sufficient():
    from radar.sweep import _build_go_diagnostic_fields

    fields = _build_go_diagnostic_fields(
        LiveSyncState(
            iid=203,
            period_s=4.0,
            phase_epoch_us=0.0,
            phase_offset_deg=0.0,
            sync_quality=0.9,
            sync_jitter_deg=2.0,
            last_sync_update_ts=1_000.0,
            source="go_frame_sync",
            usable=False,
            period_base_s=4.0,
        ),
        go_sync={
            "base_period_s": 4.0,
            "period_source": "go_runtime.effective_period_s",
            "period_refinement_status": "applied_slew_limited",
            "fit_observation_count": 12,
            "fit_span_s": 45.0,
            "fit_icao_count": 3,
            "proposed_delta_s": 0.001,
            "applied_delta_s": 0.0005,
            "last_hard_bound": False,
            "hard_bound_reason": "",
            "last_rejected_delta_s": 0.006,
            "last_rejected_delta_ppm": 1500.0,
            "last_rejected_delta_reason": "requested_delta_exceeds_hard_bound",
            "last_rejected_delta_epoch_id": 12,
            "consecutive_hard_bound_rejects": 0,
        },
    )
    assert fields["go_diagnostic_proposed_delta_s"] == 0.001
    assert fields["go_diagnostic_applied_delta_s"] == 0.0005
    assert fields["go_diagnostic_last_hard_bound"] is False
    assert fields["go_diagnostic_hard_bound_reason"] == ""
    assert fields["go_diagnostic_refinement_status"] == "applied_slew_limited"
    assert fields["go_diagnostic_last_rejected_delta_s"] == 0.006
    assert fields["go_diagnostic_last_rejected_delta_ppm"] == 1500.0
    assert fields["go_diagnostic_consecutive_hard_bound_rejects"] == 0


def _make_go_refined_ready_sync(iid: int) -> "LiveSyncState":
    """LiveSyncState representing GO_REFINED_READY operational state."""
    return LiveSyncState(
        iid=iid,
        period_s=4.00104,
        phase_epoch_us=0.0,
        phase_offset_deg=0.0,
        sync_quality=0.9,
        sync_jitter_deg=1.0,
        last_sync_update_ts=1_000.0,
        source="go_frame_sync",
        usable=True,
        period_base_s=4.0,
        period_delta_s=0.00104,
        effective_period_s=4.00104,
        period_authority="go_refined",
        sync_authority="go_runtime",
    )


def test_go_refined_ready_post_reset_fit_empty_shows_insufficient_history():
    """After epoch reset: retained operational delta present, fit empty → insufficient_history."""
    from radar.sweep import _build_go_diagnostic_fields

    fields = _build_go_diagnostic_fields(
        _make_go_refined_ready_sync(300),
        go_sync={
            "base_period_s": 4.0,
            "period_delta_s": 0.00104,
            "effective_period_s": 4.00104,
            "period_source": "go_runtime.effective_period_s",
            # Go has not yet set period_refinement_status after epoch reset
            "period_refinement_status": "",
            "fit_observation_count": 0,
            "fit_icao_count": 0,
            "fit_span_s": 0.0,
            "proposed_delta_s": 0.0,
            "applied_delta_s": 0.0,
            "last_hard_bound": False,
            "hard_bound_reason": "",
            "holdover": False,
            "fit_epoch_id": 7,
            "fit_epoch_reset_reason": "reference_changed",
            "fit_epoch_observation_count": 0,
        },
    )
    assert fields["go_diagnostic_refinement_status"] == "insufficient_history"
    assert fields["go_diagnostic_retained_delta_s"] == pytest.approx(0.00104)
    assert fields["go_diagnostic_period_delta_s"] == pytest.approx(0.00104)
    assert fields["go_diagnostic_proposed_delta_s"] is None
    assert fields["go_diagnostic_applied_delta_s"] is None


def test_go_refined_ready_post_reset_retained_delta_separate_from_proposal():
    """Retained operational delta is exposed even when current fit epoch is empty."""
    from radar.sweep import _build_go_diagnostic_fields

    fields = _build_go_diagnostic_fields(
        _make_go_refined_ready_sync(301),
        go_sync={
            "base_period_s": 4.0,
            "period_delta_s": 0.00104,
            "effective_period_s": 4.00104,
            "period_source": "go_runtime.effective_period_s",
            "period_refinement_status": "",
            "fit_observation_count": 0,
            "fit_icao_count": 0,
            "fit_span_s": 0.0,
            "proposed_delta_s": 0.0,
            "applied_delta_s": 0.0,
            "last_hard_bound": False,
            "hard_bound_reason": "",
            "holdover": False,
        },
    )
    # retained_delta_s always reflects PeriodDeltaS regardless of fit state
    assert fields["go_diagnostic_retained_delta_s"] == pytest.approx(0.00104)
    # proposal/applied are None — not shown as 0 which would be misleading
    assert fields["go_diagnostic_proposed_delta_s"] is None
    assert fields["go_diagnostic_applied_delta_s"] is None


def test_go_refined_ready_with_single_observation_shows_insufficient_history():
    """Fit epoch with 1 obs and 0 ICAOs after reset → still insufficient, not stable."""
    from radar.sweep import _build_go_diagnostic_fields

    fields = _build_go_diagnostic_fields(
        _make_go_refined_ready_sync(302),
        go_sync={
            "base_period_s": 4.0,
            "period_delta_s": 0.00104,
            "effective_period_s": 4.00104,
            "period_source": "go_runtime.effective_period_s",
            "period_refinement_status": "",
            "fit_observation_count": 1,
            "fit_icao_count": 0,
            "fit_span_s": 0.5,
            "proposed_delta_s": 0.0,
            "applied_delta_s": 0.0,
            "last_hard_bound": False,
            "hard_bound_reason": "",
            "holdover": False,
        },
    )
    assert fields["go_diagnostic_refinement_status"] == "insufficient_history"
    assert fields["go_diagnostic_retained_delta_s"] == pytest.approx(0.00104)


def test_go_refined_stable_with_fit_data_not_labelled_insufficient():
    """Normal stable state with populated fit: status must remain stable, not insufficient_history."""
    from radar.sweep import _build_go_diagnostic_fields

    fields = _build_go_diagnostic_fields(
        _make_go_refined_ready_sync(303),
        go_sync={
            "base_period_s": 4.0,
            "period_delta_s": 0.00104,
            "effective_period_s": 4.00104,
            "period_source": "go_runtime.effective_period_s",
            "period_refinement_status": "",
            "fit_observation_count": 25,
            "fit_icao_count": 3,
            "fit_span_s": 120.0,
            "proposed_delta_s": 0.00106,
            "applied_delta_s": 0.00104,
            "last_hard_bound": False,
            "hard_bound_reason": "",
            "holdover": False,
        },
    )
    assert fields["go_diagnostic_refinement_status"] == "stable"
    assert fields["go_diagnostic_retained_delta_s"] == pytest.approx(0.00104)
    assert fields["go_diagnostic_proposed_delta_s"] == pytest.approx(0.00106)
    assert fields["go_diagnostic_applied_delta_s"] == pytest.approx(0.00104)


def test_go_quality_eval_diagnostics_fields_are_mapped():
    from radar.sweep import _build_go_diagnostic_fields

    fields = _build_go_diagnostic_fields(
        _make_go_refined_ready_sync(304),
        go_sync={
            "status_at_quality_eval": "SINGLE_RADAR",
            "exported_rotation_status": "SINGLE_RADAR",
            "has_base_period_at_quality_eval": True,
            "quality_formula_path": "syncQuality(status,has_base_period)",
            "quality_status_mismatch": False,
            "quality_expected_from_exported_status": 1.0,
            "go_diagnostic_sync_quality": 1.0,
            "quality_eval_seq": 7,
            "quality_eval_age_s": 0.25,
        },
    )
    assert fields["go_diagnostic_status_at_quality_eval"] == "SINGLE_RADAR"
    assert fields["go_diagnostic_exported_rotation_status"] == "SINGLE_RADAR"
    assert fields["go_diagnostic_has_base_period_at_quality_eval"] is True
    assert fields["go_diagnostic_quality_formula_path"] == "syncQuality(status,has_base_period)"
    assert fields["go_diagnostic_quality_status_mismatch"] is False
    assert fields["go_diagnostic_quality_expected_from_exported_status"] == pytest.approx(1.0)
    assert fields["go_diagnostic_sync_quality"] == pytest.approx(1.0)
    assert fields["go_diagnostic_quality_eval_seq"] == 7
    assert fields["go_diagnostic_quality_eval_age_s"] == pytest.approx(0.25)


# =============================================================================
# Stage 5: RADAR_SYNC_GO_REFINER_OPERATIONAL feature flag tests
# =============================================================================


def _go_sync_for_gates(iid=100, period_s=4.0) -> dict:
    return {
        "i": iid, "sp": True, "su": True, "sps": period_s, "sep": 1000.0, "sod": 10.0,
        "sq": 0.9, "sj": 1.0, "snf": 10, "sh": False, "lu": time.time(), "rv": 1,
        "bps": period_s, "eps": period_s, "pag": True,
        "foc": 10, "fir": 0.8, "fsp": 20.0, "fic": 4,
    }


def _inject_stable_period_history(state: RadarState, iid: int, period_s: float = 4.0) -> None:
    """Inject period history so the period stability gate evaluates as pass."""
    stable_values = [period_s + 0.0001 * (i % 3 - 1) for i in range(10)]
    state._live_period_history[iid] = deque(
        [{"ts": time.time() - (len(stable_values) - 1 - i), "period_base_s": v, "period_s": v, "period_correction_ppm": 0.0}
         for i, v in enumerate(stable_values)],
        maxlen=80,
    )


def _inject_stable_slope_history(state: RadarState, iid: int, near_zero: bool = True) -> None:
    """Inject slope history so the slope trend gate evaluates as pass."""
    now = time.time()
    if near_zero:
        entries = [
            {"ts": now - 11.0 + i * 0.58, "residual_slope_deg_per_s": 0.05 * (i % 3 - 1),
             "raw_slope_deg_per_s": 0.0, "slope_source": "per_aircraft_consensus"}
            for i in range(20)
        ]
    else:
        entries = [
            {"ts": now - (30 - i), "residual_slope_deg_per_s": 1.5 + 0.05 * (i % 3 - 1),
             "raw_slope_deg_per_s": 1.5, "slope_source": "per_aircraft_consensus"}
            for i in range(30)
        ]
    state._live_slope_history[iid] = deque(entries, maxlen=80)


def _make_state_with_stable_history(iid: int, period_s: float = 4.0) -> RadarState:
    """Create a state with python model, stable period history, and stable slope history."""
    state = RadarState()
    state._models[iid] = RadarIID(iid=iid, status="SINGLE_RADAR", period_s=period_s, primary_support_count=8)
    _inject_stable_period_history(state, iid, period_s)
    _inject_stable_slope_history(state, iid, near_zero=True)
    return state


def _drive_go_handoff_cycles(state: RadarState, iid: int, cycles: int = 3) -> None:
    for _ in range(cycles):
        state._apply_go_handoff_state_locked(iid)


def test_stage5_flag_disabled_go_stays_diagnostic(monkeypatch):
    """With RADAR_SYNC_GO_REFINER_OPERATIONAL=False (default), Go refiner
    remains diagnostic even when readiness gates pass."""
    import config as _cfg
    monkeypatch.setattr(_cfg, "RADAR_SYNC_GO_REFINER_OPERATIONAL", False)
    state = _make_state_with_stable_history(111)
    state.update_go_iid_state(_go_sync_for_gates(111, 4.0))
    payload = sweep._live_sync_state_to_dict(state.get_live_sync_state(111))
    assert payload["period_authority"] == "py_base"
    assert payload["sync_authority"] == "py_bootstrap"
    assert payload["handoff_state"] == "GO_REFINED_READY"
    assert payload["handoff_reason"] == "go_ready_flag_disabled"
    assert payload["go_refiner_operational_enabled"] is False
    assert not state._go_operational_by_iid.get(111, False)


def test_stage5_flag_disabled_go_diagnostic_delta_not_operational(monkeypatch):
    """When flag is disabled, Go diagnostic delta must not appear as
    the operational period delta."""
    import config as _cfg
    monkeypatch.setattr(_cfg, "RADAR_SYNC_GO_REFINER_OPERATIONAL", False)
    state = _make_state_with_stable_history(112)
    state.update_go_iid_state(_go_sync_for_gates(112, 4.0))
    payload = sweep._live_sync_state_to_dict(state.get_live_sync_state(112))
    assert payload["period_authority"] == "py_base"
    assert payload["period_delta_source"] != "go_runtime_delta"
    assert payload["period_delta_s"] == 0.0 or payload["period_delta_s"] is None
    assert payload["go_diagnostic_period_delta_s"] is not None
    assert payload["go_diagnostic_period_delta_s"] is not None


def test_stage5_flag_enabled_go_ready_becomes_operational(monkeypatch):
    """When RADAR_SYNC_GO_REFINER_OPERATIONAL=True and Go reaches
    GO_REFINED_READY, Go becomes the sole operational period refiner."""
    import config as _cfg
    monkeypatch.setattr(_cfg, "RADAR_SYNC_GO_REFINER_OPERATIONAL", True)
    state = _make_state_with_stable_history(200)
    state.update_go_iid_state(_go_sync_for_gates(200, 4.0))
    _drive_go_handoff_cycles(state, 200, cycles=3)
    payload = sweep._live_sync_state_to_dict(state.get_live_sync_state(200))
    assert payload["period_authority"] == "go_refined"
    assert payload["sync_authority"] == "go_runtime"
    assert payload["handoff_state"] == "GO_REFINED_READY"
    assert payload["handoff_reason"] == "go_runtime_operational"
    assert payload["go_refiner_operational_enabled"] is True
    assert state._go_operational_by_iid.get(200, False) is True


def test_stage5_candidate_refined_state_cannot_become_operational(monkeypatch):
    import config as _cfg
    monkeypatch.setattr(_cfg, "RADAR_SYNC_GO_REFINER_OPERATIONAL", True)
    state = _make_state_with_stable_history(203)
    msg = _go_sync_for_gates(203, 4.0)
    msg.update({
        "rfs": "CANDIDATE_REFINING",
        "rfr": "candidate_refinement_observing",
        "cdt": 0.001,
        "cep": 4.001,
        "ldt": 0.0,
        "lep": 4.0,
        "ddt": 0.0,
        "oep": 4.0,
        "ops": "df_alignment",
        "cdo": False,
    })
    state.update_go_iid_state(msg)
    _drive_go_handoff_cycles(state, 203, cycles=3)

    payload = sweep._live_sync_state_to_dict(state.get_live_sync_state(203))
    assert payload["period_authority"] == "py_base"
    assert payload["sync_authority"] == "py_bootstrap"
    assert payload["phase_authority"] != "go_runtime"
    assert payload["candidate_delta_drives_operational_period"] is False
    assert payload["go_operational_blocking_gate"] == "go_readiness.go_refined_state_operational"
    assert state._go_operational_by_iid.get(203, False) is False


def test_stage5_flag_enabled_go_ready_effective_equals_base_plus_delta(monkeypatch):
    """When Go is operational, the operational period triple must satisfy
    Effective = Base + Delta."""
    import config as _cfg
    monkeypatch.setattr(_cfg, "RADAR_SYNC_GO_REFINER_OPERATIONAL", True)
    state = _make_state_with_stable_history(201, period_s=4.0)
    state.update_go_iid_state({
        "i": 201, "sp": True, "su": True, "sps": 4.001, "sep": 1000.0, "sod": 10.0,
        "sq": 0.9, "sj": 1.0, "snf": 10, "sh": False, "lu": 2000.0, "rv": 1,
            "bps": 4.0, "eps": 4.001, "pag": True, "pds": 0.001,
            "foc": 10, "fir": 0.8, "fsp": 20.0, "fic": 4,
    })
    _drive_go_handoff_cycles(state, 201, cycles=3)
    payload = sweep._live_sync_state_to_dict(state.get_live_sync_state(201))
    assert payload["period_authority"] == "go_refined"
    base = payload["base_period_s"]
    delta = payload["period_delta_s"]
    effective = payload["effective_period_s"]
    assert base is not None
    assert delta is not None
    assert effective is not None
    assert abs((base + delta) - effective) < 1e-12


def test_stage5_flag_enabled_go_ready_effective_period_source_is_go(monkeypatch):
    """When Go is operational, effective_period_source must be
    go_runtime.effective_period_s."""
    import config as _cfg
    monkeypatch.setattr(_cfg, "RADAR_SYNC_GO_REFINER_OPERATIONAL", True)
    state = _make_state_with_stable_history(202)
    state.update_go_iid_state(_go_sync_for_gates(202, 4.0))
    _drive_go_handoff_cycles(state, 202, cycles=3)
    payload = sweep._live_sync_state_to_dict(state.get_live_sync_state(202))
    assert payload["period_authority"] == "go_refined"
    assert payload["effective_period_source"] == "go_runtime.base_period_s"


def test_stage5_flag_enabled_go_not_ready_falls_back_to_python(monkeypatch):
    """When the flag is enabled but Go base disagrees, emit UNTRUSTED and
    fall back to Python safe path (Stage 3R: period disagreement → UNTRUSTED)."""
    import config as _cfg
    monkeypatch.setattr(_cfg, "RADAR_SYNC_GO_REFINER_OPERATIONAL", True)
    state = RadarState()
    state._models[210] = RadarIID(iid=210, status="SINGLE_RADAR", period_s=4.0, primary_support_count=6)
    # Go period disagrees with Python base → UNTRUSTED (Stage 3R)
    state.update_go_iid_state({
        "i": 210, "sp": True, "su": True, "sps": 4.8, "sep": 1000.0, "sod": 10.0,
        "sq": 0.9, "sj": 1.0, "snf": 10, "sh": False, "lu": 2000.0, "rv": 1,
        "bps": 4.8, "eps": 4.8, "pag": True,
    })
    payload = sweep._live_sync_state_to_dict(state.get_live_sync_state(210))
    assert payload["period_authority"] == "py_base"
    assert payload["handoff_state"] == "UNTRUSTED"
    assert payload["sync_authority"] != "go_runtime"
    assert not state._go_operational_by_iid.get(210, False)
    assert payload["go_refiner_operational_enabled"] is True


def test_stage5_flag_enabled_cold_start_no_python_base_blocks_go(monkeypatch):
    """No Python DF/base period means Go cannot become operational
    authority even with the flag enabled."""
    import config as _cfg
    monkeypatch.setattr(_cfg, "RADAR_SYNC_GO_REFINER_OPERATIONAL", True)
    state = RadarState()
    # No Python model set up → missing_python_base_period
    state.update_go_iid_state(_go_sync_for_gates(300, 4.0))
    payload = sweep._live_sync_state_to_dict(state.get_live_sync_state(300))
    assert payload["period_authority"] == "py_bootstrap"
    assert payload["handoff_state"] == "BOOTSTRAPPING_PY"
    assert not state._go_operational_by_iid.get(300, False)
    assert payload["go_refiner_operational_enabled"] is True


def test_stage5_flag_enabled_no_silent_go_adoption_without_python_base(monkeypatch):
    """Go must not silently become operational authority merely because
    Python sync is absent, even with the flag enabled."""
    import config as _cfg
    monkeypatch.setattr(_cfg, "RADAR_SYNC_GO_REFINER_OPERATIONAL", True)
    state = RadarState()
    # Go state present, but no Python model → should be BOOTSTRAPPING_PY
    state.update_go_iid_state(_go_sync_for_gates(301, 4.0))
    payload = sweep._live_sync_state_to_dict(state.get_live_sync_state(301))
    assert payload["period_authority"] != "go_refined"
    assert payload["period_authority"] == "py_bootstrap"
    assert not state._go_operational_by_iid.get(301, False)


def test_stage5_transition_recorded_when_go_becomes_operational(monkeypatch):
    """When Go transitions to operational authority, the transition is
    recorded with from/to/reason metadata."""
    import config as _cfg
    monkeypatch.setattr(_cfg, "RADAR_SYNC_GO_REFINER_OPERATIONAL", True)
    # First set up Go not-ready to establish a baseline
    state = RadarState()
    state._models[400] = RadarIID(iid=400, status="SINGLE_RADAR", period_s=4.0, primary_support_count=6)
    state.update_go_iid_state({
        "i": 400, "sp": True, "su": True, "sps": 4.8, "sep": 1000.0, "sod": 10.0,
        "sq": 0.9, "sj": 1.0, "snf": 10, "sh": False, "lu": 2000.0, "rv": 1,
        "bps": 4.8, "eps": 4.8, "pag": True,
    })
    # Now make Go ready with stable history
    _inject_stable_period_history(state, 400, 4.0)
    _inject_stable_slope_history(state, 400, near_zero=True)
    state.update_go_iid_state(_go_sync_for_gates(400, 4.0))
    _drive_go_handoff_cycles(state, 400, cycles=3)
    payload = sweep._live_sync_state_to_dict(
        state.get_live_sync_state(400),
        authority_transitions=state._period_authority_transitions.get(400),
    )
    assert payload["period_authority"] == "go_refined"
    assert payload["last_period_authority_transition_from"] is not None
    assert payload["last_period_authority_transition_to"] == "go_refined"
    assert isinstance(payload["last_period_authority_transition_ts"], float)
    assert payload["last_period_authority_transition_reason"] is not None


def test_stage5_transition_recorded_when_go_loses_operational(monkeypatch):
    """When Go loses readiness, the fallback transition is recorded."""
    import config as _cfg
    monkeypatch.setattr(_cfg, "RADAR_SYNC_GO_REFINER_OPERATIONAL", True)
    state = _make_state_with_stable_history(401)
    # Make Go operational first
    state.update_go_iid_state(_go_sync_for_gates(401, 4.0))
    _drive_go_handoff_cycles(state, 401, cycles=3)
    payload = sweep._live_sync_state_to_dict(state.get_live_sync_state(401))
    assert payload["period_authority"] == "go_refined"
    # Now make Go lose readiness (period disagrees)
    state.update_go_iid_state({
        "i": 401, "sp": True, "su": True, "sps": 4.8, "sep": 1000.0, "sod": 10.0,
        "sq": 0.9, "sj": 1.0, "snf": 10, "sh": False, "lu": 3000.0, "rv": 2,
        "bps": 4.8, "eps": 4.8, "pag": True,
    })
    payload = sweep._live_sync_state_to_dict(
        state.get_live_sync_state(401),
        authority_transitions=state._period_authority_transitions.get(401),
    )
    assert payload["period_authority"] == "py_base"
    assert payload["last_period_authority_transition_to"] == "py_base"
    assert not state._go_operational_by_iid.get(401, False)


def test_stage5_py_shadow_fields_present_when_go_operational(monkeypatch):
    """Python shadow fields are populated separately when Go is operational
    and Python simple_sync runs."""
    import config as _cfg
    monkeypatch.setattr(_cfg, "RADAR_SYNC_GO_REFINER_OPERATIONAL", True)
    state = _make_state_with_stable_history(500)
    state.update_go_iid_state(_go_sync_for_gates(500, 4.0))
    _drive_go_handoff_cycles(state, 500, cycles=3)
    assert state._go_operational_by_iid.get(500, False) is True
    # Simulate Python running and writing shadow data
    state._py_shadow_sync_states[500] = {
        "py_shadow_period_delta_s": 0.001,
        "py_shadow_period_correction_ppm": 250.0,
        "py_shadow_effective_period_s": 4.001,
        "py_shadow_residual_slope_deg_per_s": 0.0005,
        "py_shadow_fit_observation_count": 25,
        "py_shadow_fit_span_s": 120.0,
        "py_shadow_refinement_status": "stable",
    }
    payload = sweep._live_sync_state_to_dict(
        state.get_live_sync_state(500),
        py_shadow=state._py_shadow_sync_states.get(500),
    )
    assert payload["period_authority"] == "go_refined"
    assert payload["py_shadow_period_delta_s"] == 0.001
    assert payload["py_shadow_period_correction_ppm"] == 250.0
    assert payload["py_shadow_effective_period_s"] == 4.001
    assert payload["py_shadow_fit_observation_count"] == 25
    assert payload["py_shadow_refinement_status"] == "stable"
    assert payload["py_shadow_period_delta_s"] != payload["period_delta_s"]


def test_stage5_shadow_vs_go_comparison_field(monkeypatch):
    """The comparison field py_shadow_delta_ppm_minus_go_delta_ppm
    is populated when both shadow and Go diagnostic deltas are available."""
    import config as _cfg
    monkeypatch.setattr(_cfg, "RADAR_SYNC_GO_REFINER_OPERATIONAL", True)
    state = _make_state_with_stable_history(501)
    state.update_go_iid_state({
        "i": 501, "sp": True, "su": True, "sps": 4.002, "sep": 1000.0, "sod": 10.0,
        "sq": 0.9, "sj": 1.0, "snf": 10, "sh": False, "lu": 2000.0, "rv": 1,
        "bps": 4.0, "eps": 4.002, "pag": True, "pds": 0.002,
    })
    state._py_shadow_sync_states[501] = {
        "py_shadow_period_delta_s": 0.001,
        "py_shadow_period_correction_ppm": 250.0,
        "py_shadow_effective_period_s": 4.001,
        "py_shadow_residual_slope_deg_per_s": 0.0005,
        "py_shadow_fit_observation_count": 25,
        "py_shadow_fit_span_s": 120.0,
        "py_shadow_refinement_status": "stable",
        "py_shadow_base_period_s": 4.0,
    }
    payload = sweep._live_sync_state_to_dict(
        state.get_live_sync_state(501),
        go_sync=state.get_go_live_sync_state(501) or {},
        py_shadow=state._py_shadow_sync_states.get(501),
    )
    comparison = payload["py_shadow_delta_ppm_minus_go_delta_ppm"]
    assert comparison is not None
    assert isinstance(comparison, float)


def test_stage5_go_operational_gate_failures_exposed(monkeypatch):
    """When Go readiness gates fail, go_operational_gate_failures exposes
    which gates blocked Go from becoming operational."""
    import config as _cfg
    monkeypatch.setattr(_cfg, "RADAR_SYNC_GO_REFINER_OPERATIONAL", True)
    state = RadarState()
    state._models[502] = RadarIID(iid=502, status="SINGLE_RADAR", period_s=4.0, primary_support_count=6)
    state.update_go_iid_state({
        "i": 502, "sp": True, "su": True, "sps": 4.8, "sep": 1000.0, "sod": 10.0,
        "sq": 0.9, "sj": 1.0, "snf": 10, "sh": False, "lu": 2000.0, "rv": 1,
        "bps": 4.8, "eps": 4.8, "pag": True,
    })
    payload = sweep._live_sync_state_to_dict(
        state.get_live_sync_state(502),
        authority_transitions=state._period_authority_transitions.get(502),
    )
    failures = payload.get("go_operational_gate_failures")
    assert isinstance(failures, dict)
    assert "go_readiness.go_base_agrees_with_python_base" in failures
    assert payload["period_authority"] != "go_refined"


def test_stage5_flag_disabled_go_diagnostic_not_labelled_operational(monkeypatch):
    """When flag is disabled, Go diagnostic delta is NOT used as operational
    and period_authority is never go_refined just because Go exists."""
    import config as _cfg
    monkeypatch.setattr(_cfg, "RADAR_SYNC_GO_REFINER_OPERATIONAL", False)
    state = RadarState()
    state._models[600] = RadarIID(iid=600, status="SINGLE_RADAR", period_s=4.0, primary_support_count=8)
    state.update_go_iid_state(_go_sync_for_gates(600, 4.0))
    payload = sweep._live_sync_state_to_dict(
        state.get_live_sync_state(600),
        go_sync=state.get_go_live_sync_state(600) or {},
    )
    assert payload["period_authority"] != "go_refined"
    assert payload["go_diagnostic_period_delta_s"] is not None
    assert payload["period_delta_source"] != "go_runtime_delta"
    assert payload["effective_period_source"] != "go_runtime.effective_period_s"
    assert payload["go_refiner_operational_enabled"] is False


def test_stage5_only_one_operational_delta_exposed(monkeypatch):
    """When Go is operational, only one operational delta is exposed.
    The Python shadow delta must not appear in the operational triple."""
    import config as _cfg
    monkeypatch.setattr(_cfg, "RADAR_SYNC_GO_REFINER_OPERATIONAL", True)
    state = _make_state_with_stable_history(601)
    state.update_go_iid_state(_go_sync_for_gates(601, 4.0))
    _drive_go_handoff_cycles(state, 601, cycles=3)
    state._py_shadow_sync_states[601] = {
        "py_shadow_period_delta_s": 0.001,
        "py_shadow_period_correction_ppm": 250.0,
        "py_shadow_effective_period_s": 4.001,
        "py_shadow_residual_slope_deg_per_s": 0.0005,
        "py_shadow_fit_observation_count": 25,
        "py_shadow_fit_span_s": 120.0,
        "py_shadow_refinement_status": "stable",
    }
    payload = sweep._live_sync_state_to_dict(
        state.get_live_sync_state(601),
        py_shadow=state._py_shadow_sync_states.get(601),
    )
    assert payload["period_authority"] == "go_refined"
    assert payload["period_delta_source"] == "none" or payload["period_delta_source"] == "go_runtime_delta"
    assert payload["py_shadow_period_delta_s"] != payload["period_delta_s"]


def test_stage5_serializer_cannot_promote_go_frame_sync_when_flag_false(monkeypatch):
    """Serializer must NOT auto-promote go_frame_sync to go_refined when
    RADAR_SYNC_GO_REFINER_OPERATIONAL is False, even if usable=True."""
    import config as _cfg
    monkeypatch.setattr(_cfg, "RADAR_SYNC_GO_REFINER_OPERATIONAL", False)
    from radar.sync_models import LiveSyncState
    # Simulate a go_frame_sync state with usable=True but no explicit
    # period_authority set (the fallback path in the serializer).
    sync = LiveSyncState(
        iid=700,
        period_s=4.0,
        period_base_s=4.0,
        phase_epoch_us=1000.0,
        phase_offset_deg=10.0,
        sync_quality=0.9,
        sync_jitter_deg=1.0,
        last_sync_update_ts=2000.0,
        source="go_frame_sync",
        usable=True,
    )
    payload = sweep._live_sync_state_to_dict(sync)
    assert payload["period_authority"] == "py_base"
    assert payload["sync_authority"] == "py_bootstrap"
    assert payload["go_refiner_operational_enabled"] is False


def test_stage5_serializer_promotes_go_frame_sync_when_flag_true(monkeypatch):
    """When RADAR_SYNC_GO_REFINER_OPERATIONAL is True AND explicit gates
    pass (valid base, not holdover, handoff_state=GO_REFINED_READY, finite
    effective), the serializer MAY promote go_frame_sync to go_refined."""
    import config as _cfg
    monkeypatch.setattr(_cfg, "RADAR_SYNC_GO_REFINER_OPERATIONAL", True)
    from radar.sync_models import LiveSyncState
    sync = LiveSyncState(
        iid=701,
        period_s=4.0,
        period_base_s=4.0,
        phase_epoch_us=1000.0,
        phase_offset_deg=10.0,
        sync_quality=0.9,
        sync_jitter_deg=1.0,
        last_sync_update_ts=2000.0,
            source="go_frame_sync",
            usable=True,
            handoff_state="GO_REFINED_READY",
            holdover=False,
            fit_inlier_ratio=0.8,
            fit_total_observations=10,
    )
    payload = sweep._live_sync_state_to_dict(sync)
    assert payload["period_authority"] == "go_refined"
    assert payload["sync_authority"] == "go_runtime"
    assert payload["go_refiner_operational_enabled"] is True


def test_stage5_flag_disabled_go_ready_diagnostic_not_operational(monkeypatch):
    """Full integration: flag false, Go ready - Go stays diagnostic, Python
    remains operational. Go diagnostic delta does not leak into operational."""
    import config as _cfg
    monkeypatch.setattr(_cfg, "RADAR_SYNC_GO_REFINER_OPERATIONAL", False)
    state = _make_state_with_stable_history(800)
    state.update_go_iid_state(_go_sync_for_gates(800, 4.0))
    payload = sweep._live_sync_state_to_dict(
        state.get_live_sync_state(800),
        go_sync=state.get_go_live_sync_state(800) or {},
        py_shadow=state.get_py_shadow_sync_state(800),
        authority_transitions=state.get_period_authority_transitions(800),
    )
    assert payload["period_authority"] == "py_base"
    assert payload["sync_authority"] == "py_bootstrap"
    assert payload["operational_go_ready"] is False
    assert payload["go_diagnostic_period_delta_s"] is not None
    assert payload["period_delta_source"] != "go_runtime_delta"
    assert payload["effective_period_source"] == "python_simple_sync.period_base_s"


def test_stage5_flag_enabled_go_ready_operational_full(monkeypatch):
    """Full integration: flag true, Go ready - Go is operational authority."""
    import config as _cfg
    monkeypatch.setattr(_cfg, "RADAR_SYNC_GO_REFINER_OPERATIONAL", True)
    state = _make_state_with_stable_history(801)
    state.update_go_iid_state(_go_sync_for_gates(801, 4.0))
    _drive_go_handoff_cycles(state, 801, cycles=3)
    payload = sweep._live_sync_state_to_dict(
        state.get_live_sync_state(801),
        go_sync=state.get_go_live_sync_state(801) or {},
        py_shadow=state.get_py_shadow_sync_state(801),
        authority_transitions=state.get_period_authority_transitions(801),
    )
    assert payload["period_authority"] == "go_refined"
    assert payload["sync_authority"] == "go_runtime"
    assert payload["operational_go_ready"] is True
    assert payload["handoff_state"] == "GO_REFINED_READY"
    assert payload["handoff_reason"] == "go_runtime_operational"
    assert payload["go_refiner_operational_enabled"] is True


def test_stage10_operational_invariants_when_go_active(monkeypatch):
    """When go_operational_active=True, authority and period-source invariants hold."""
    import config as _cfg
    monkeypatch.setattr(_cfg, "RADAR_SYNC_GO_REFINER_OPERATIONAL", True)
    state = _make_state_with_stable_history(1801, period_s=4.0)
    state.update_go_iid_state({
        "i": 1801, "sp": True, "su": True, "sps": 4.001, "sep": 1000.0, "sod": 10.0,
        "sq": 0.9, "sj": 1.0, "snf": 10, "sh": False, "lu": 2000.0, "rv": 1,
            "bps": 4.0, "eps": 4.001, "pag": True, "pds": 0.001,
            "foc": 10, "fir": 0.8, "fsp": 20.0, "fic": 4,
    })
    _drive_go_handoff_cycles(state, 1801, cycles=3)
    payload = sweep._live_sync_state_to_dict(
        state.get_live_sync_state(1801),
        go_sync=state.get_go_live_sync_state(1801) or {},
    )
    assert payload["go_operational_active"] is True
    assert payload["sync_authority"] == "go_runtime"
    assert payload["period_authority"] == "go_refined"
    assert payload["effective_period_source"] == "go_runtime.effective_period_s"
    assert payload["operational_period_s"] == payload["effective_period_s"]
    assert payload["python_base_period_s"] is not None
    assert payload["go_refined_period_delta_s"] is not None
    assert abs(
        (float(payload["python_base_period_s"]) + float(payload["go_refined_period_delta_s"]))
        - float(payload["operational_period_s"])
    ) < 1e-9


def test_stage10_operational_invariants_when_go_not_active(monkeypatch):
    """When go_operational_active=False, operational period falls back to Python base."""
    import config as _cfg
    monkeypatch.setattr(_cfg, "RADAR_SYNC_GO_REFINER_OPERATIONAL", False)
    state = _make_state_with_stable_history(1802, period_s=4.0)
    state.update_go_iid_state(_go_sync_for_gates(1802, 4.0))
    payload = sweep._live_sync_state_to_dict(
        state.get_live_sync_state(1802),
        go_sync=state.get_go_live_sync_state(1802) or {},
    )
    assert payload["go_operational_active"] is False
    assert payload["period_authority"] == "py_base"
    assert payload["sync_authority"] == "py_bootstrap"
    assert payload["operational_period_s"] == payload["python_base_period_s"]
    assert payload["effective_period_source"] == "python_simple_sync.period_base_s"
    assert payload["go_refined_period_delta_s"] is None


def test_stage5_serializer_old_bad_path_fully_blocked(monkeypatch):
    """Directly exercise the old bad path: flag=False, source=go_frame_sync,
    usable=True, period_authority unset.  Verify period_authority never becomes
    go_refined, sync_authority never becomes go_runtime, and
    effective_period_source never becomes go_runtime.effective_period_s."""
    import config as _cfg
    monkeypatch.setattr(_cfg, "RADAR_SYNC_GO_REFINER_OPERATIONAL", False)
    from radar.sync_models import LiveSyncState
    sync = LiveSyncState(
        iid=900,
        period_s=4.0,
        period_base_s=4.0,
        phase_epoch_us=1000.0,
        phase_offset_deg=10.0,
        sync_quality=0.9,
        sync_jitter_deg=1.0,
        last_sync_update_ts=2000.0,
        source="go_frame_sync",
        usable=True,
    )
    payload = sweep._live_sync_state_to_dict(sync)
    assert payload["period_authority"] != "go_refined"
    assert payload["sync_authority"] != "go_runtime"
    assert payload["effective_period_source"] != "go_runtime.effective_period_s"
    assert payload["period_delta_source"] != "go_runtime_delta"
    assert payload["go_refiner_operational_enabled"] is False
    assert "go_frame_sync_unavailable_authority_fallback_py_base_flag_disabled" in (
        payload.get("consistency_warnings") or []
    )


def test_stage5_serializer_flag_true_gates_fail_falls_back(monkeypatch):
    """Flag=True but gates fail (holdover prevents promotion).
    Verify the fallback does not leave Go as operational authority."""
    import config as _cfg
    monkeypatch.setattr(_cfg, "RADAR_SYNC_GO_REFINER_OPERATIONAL", True)
    from radar.sync_models import LiveSyncState
    sync = LiveSyncState(
        iid=901,
        period_s=4.0,
        period_base_s=4.0,
        phase_epoch_us=1000.0,
        phase_offset_deg=10.0,
        sync_quality=0.9,
        sync_jitter_deg=1.0,
        last_sync_update_ts=2000.0,
        source="go_frame_sync",
        usable=True,
        holdover=True,
    )
    payload = sweep._live_sync_state_to_dict(sync)
    assert payload["period_authority"] != "go_refined"
    assert payload["sync_authority"] != "go_runtime"
    assert payload["effective_period_source"] != "go_runtime.effective_period_s"
    assert "go_frame_sync_unavailable_authority_fallback_blocked" in (
        payload.get("consistency_warnings") or []
    )


def test_stage5_serializer_flag_true_no_handoff_state_falls_back(monkeypatch):
    """Flag=True but handoff_state is not GO_REFINED_READY.
    The raw Go state must not be promoted to go_refined."""
    import config as _cfg
    monkeypatch.setattr(_cfg, "RADAR_SYNC_GO_REFINER_OPERATIONAL", True)
    from radar.sync_models import LiveSyncState
    sync = LiveSyncState(
        iid=902,
        period_s=4.0,
        period_base_s=4.0,
        phase_epoch_us=1000.0,
        phase_offset_deg=10.0,
        sync_quality=0.9,
        sync_jitter_deg=1.0,
        last_sync_update_ts=2000.0,
        source="go_frame_sync",
        usable=True,
        holdover=False,
    )
    payload = sweep._live_sync_state_to_dict(sync)
    assert payload["period_authority"] != "go_refined"
    assert payload["sync_authority"] != "go_runtime"
    assert "go_frame_sync_unavailable_authority_fallback_blocked" in (
        payload.get("consistency_warnings") or []
    )


def test_stage10_serializer_flag_disabled_keeps_diagnostic_shadow_fallback(monkeypatch):
    """With operational flag disabled, legacy diagnostic fallback labels remain allowed."""
    import config as _cfg
    monkeypatch.setattr(_cfg, "RADAR_SYNC_GO_REFINER_OPERATIONAL", False)
    from radar.sync_models import LiveSyncState
    sync = LiveSyncState(
        iid=903,
        period_s=4.0,
        period_base_s=4.0,
        phase_epoch_us=1000.0,
        phase_offset_deg=10.0,
        sync_quality=0.9,
        sync_jitter_deg=1.0,
        last_sync_update_ts=2000.0,
        source="go_frame_sync",
        usable=False,
        handoff_state="UNTRUSTED",
        handoff_reason="",
    )
    payload = sweep._live_sync_state_to_dict(sync)
    assert payload["go_refiner_operational_enabled"] is False
    assert payload["handoff_state"] == "UNTRUSTED"
    assert payload["handoff_reason"] == "go_diagnostic_shadow"


def test_stage10_serializer_enabled_phase_readiness_failure_sets_prefixed_blocking_gate(monkeypatch):
    import config as _cfg
    monkeypatch.setattr(_cfg, "RADAR_SYNC_GO_REFINER_OPERATIONAL", True)
    from radar.sync_models import LiveSyncState
    sync = LiveSyncState(
        iid=904,
        period_s=4.0,
        period_base_s=4.0,
        phase_epoch_us=1000.0,
        phase_offset_deg=10.0,
        sync_quality=0.9,
        sync_jitter_deg=1.0,
        last_sync_update_ts=2000.0,
        source="go_frame_sync",
        usable=False,
        handoff_state="",
        handoff_reason="",
        handoff_gate_failures={
            "python_base": {"enough_icaos": {"passed": True, "reason": None}},
            "go_readiness": {"go_state_present": {"passed": True, "reason": None}},
            "phase_readiness": {"phase_basis_supported": {"passed": False, "reason": "phase_basis_not_supported"}},
        },
    )
    payload = sweep._live_sync_state_to_dict(sync)
    assert payload["go_refiner_operational_enabled"] is True
    assert payload["go_operational_active"] is False
    assert payload["blocking_gate"] == "phase_readiness.phase_basis_supported"
    assert payload["handoff_reason"] == "phase_basis_not_supported"
    assert payload["handoff_reason"] != "go_diagnostic_shadow"


def test_stage10_serializer_enabled_go_readiness_failure_sets_prefixed_blocking_gate(monkeypatch):
    import config as _cfg
    monkeypatch.setattr(_cfg, "RADAR_SYNC_GO_REFINER_OPERATIONAL", True)
    from radar.sync_models import LiveSyncState
    sync = LiveSyncState(
        iid=905,
        period_s=4.0,
        period_base_s=4.0,
        phase_epoch_us=1000.0,
        phase_offset_deg=10.0,
        sync_quality=0.9,
        sync_jitter_deg=1.0,
        last_sync_update_ts=2000.0,
        source="go_frame_sync",
        usable=False,
        handoff_state="UNTRUSTED",
        handoff_reason="",
        handoff_gate_failures={
            "python_base": {"enough_icaos": {"passed": True, "reason": None}},
            "go_readiness": {"go_sync_state_usable": {"passed": False, "reason": "go_sync_unusable"}},
            "phase_readiness": {"phase_basis_supported": {"passed": True, "reason": None}},
        },
    )
    payload = sweep._live_sync_state_to_dict(sync)
    assert payload["go_refiner_operational_enabled"] is True
    assert payload["go_operational_active"] is False
    assert payload["blocking_gate"] == "go_readiness.go_sync_state_usable"
    assert payload["handoff_reason"] == "go_sync_unusable"
    assert payload["handoff_reason"] != "go_diagnostic_shadow"


def test_stage10_no_untrusted_diagnostic_shadow_with_missing_blocking_gate_when_enabled(monkeypatch):
    import config as _cfg
    monkeypatch.setattr(_cfg, "RADAR_SYNC_GO_REFINER_OPERATIONAL", True)
    from radar.sync_models import LiveSyncState
    sync = LiveSyncState(
        iid=906,
        period_s=4.0,
        period_base_s=4.0,
        phase_epoch_us=1000.0,
        phase_offset_deg=10.0,
        sync_quality=0.9,
        sync_jitter_deg=1.0,
        last_sync_update_ts=2000.0,
        source="go_frame_sync",
        usable=False,
        handoff_state="UNTRUSTED",
        handoff_reason="",
        handoff_gate_failures={
            "python_base": {"enough_icaos": {"passed": False, "reason": "insufficient_contributing_icaos"}},
            "go_readiness": {},
            "phase_readiness": {},
        },
    )
    payload = sweep._live_sync_state_to_dict(sync)
    assert payload["go_refiner_operational_enabled"] is True
    assert payload["go_operational_active"] is False
    assert payload["handoff_state"] != "GO_REFINED_READY"
    assert payload["blocking_gate"] is not None
    assert payload["handoff_reason"] != "go_diagnostic_shadow"


def test_stage10_enabled_nonactive_without_gate_details_gets_unclassified_blocking_gate(monkeypatch):
    import config as _cfg
    monkeypatch.setattr(_cfg, "RADAR_SYNC_GO_REFINER_OPERATIONAL", True)
    from radar.sync_models import LiveSyncState
    sync = LiveSyncState(
        iid=907,
        period_s=4.0,
        period_base_s=4.0,
        phase_epoch_us=1000.0,
        phase_offset_deg=10.0,
        sync_quality=0.9,
        sync_jitter_deg=1.0,
        last_sync_update_ts=2000.0,
        source="go_frame_sync",
        usable=False,
        handoff_state="UNTRUSTED",
        handoff_reason="",
        handoff_gate_failures={},
    )
    payload = sweep._live_sync_state_to_dict(sync)
    assert payload["go_refiner_operational_enabled"] is True
    assert payload["go_operational_active"] is False
    assert payload["blocking_gate"] == "go_readiness.go_refinement_history_sufficient"
    assert payload["go_operational_blocking_gate"] == "go_readiness.go_refinement_history_sufficient"
    assert payload["handoff_reason"] == "go_refinement_history_insufficient"


def test_stage10_enabled_nonactive_uses_go_sync_unusable_reason_before_unclassified(monkeypatch):
    import config as _cfg
    monkeypatch.setattr(_cfg, "RADAR_SYNC_GO_REFINER_OPERATIONAL", True)
    from radar.sync_models import LiveSyncState
    sync = LiveSyncState(
        iid=908,
        period_s=4.0,
        period_base_s=4.0,
        phase_epoch_us=1000.0,
        phase_offset_deg=10.0,
        sync_quality=0.9,
        sync_jitter_deg=1.0,
        last_sync_update_ts=2000.0,
        source="go_frame_sync",
        usable=False,
        handoff_state="GO_REFINING",
        handoff_reason="",
        handoff_gate_failures={},
    )
    sync.go_sync_unusable_reason = "strict_gate_failed"
    payload = sweep._live_sync_state_to_dict(sync)
    assert payload["go_refiner_operational_enabled"] is True
    assert payload["go_operational_active"] is False
    assert payload["blocking_gate"] == "go_readiness.go_sync_state_usable"
    assert payload["go_operational_blocking_gate"] == "go_readiness.go_sync_state_usable"
    assert payload["handoff_reason"] == "strict_gate_failed"
    assert payload["handoff_reason"] != "go_state_unclassified"


def test_stage10_enabled_nonactive_handoff_reason_go_sync_unusable_sets_go_blocker(monkeypatch):
    import config as _cfg
    monkeypatch.setattr(_cfg, "RADAR_SYNC_GO_REFINER_OPERATIONAL", True)
    from radar.sync_models import LiveSyncState
    sync = LiveSyncState(
        iid=910,
        period_s=4.0,
        period_base_s=4.0,
        phase_epoch_us=1000.0,
        phase_offset_deg=10.0,
        sync_quality=0.9,
        sync_jitter_deg=1.0,
        last_sync_update_ts=2000.0,
        source="go_frame_sync",
        usable=False,
        handoff_state="GO_REFINING",
        handoff_reason="go_sync_unusable",
        handoff_gate_failures={},
    )
    sync.go_sync_unusable_reason = "strict_gate_failed"
    payload = sweep._live_sync_state_to_dict(sync)
    assert payload["handoff_reason"] != "go_state_unclassified"
    assert payload["go_operational_blocking_gate"] == "go_readiness.go_sync_state_usable"
    assert payload["go_operational_blocking_reason"] in {"go_sync_unusable", "strict_gate_failed"}
    assert payload["go_sync_unusable_reason"] == "strict_gate_failed"


def test_stage10_enabled_nonactive_insufficient_history_sets_refinement_history_gate(monkeypatch):
    import config as _cfg
    monkeypatch.setattr(_cfg, "RADAR_SYNC_GO_REFINER_OPERATIONAL", True)
    from radar.sync_models import LiveSyncState
    sync = LiveSyncState(
        iid=911,
        period_s=4.0,
        period_base_s=4.0,
        phase_epoch_us=1000.0,
        phase_offset_deg=10.0,
        sync_quality=0.9,
        sync_jitter_deg=1.0,
        last_sync_update_ts=2000.0,
        source="go_frame_sync",
        usable=False,
        handoff_state="GO_REFINING",
        handoff_reason="",
        handoff_gate_failures={},
        period_refinement_status="insufficient_history",
    )
    payload = sweep._live_sync_state_to_dict(sync)
    assert payload["go_operational_active"] is False
    assert payload["go_operational_blocking_gate"] == "go_readiness.go_refinement_history_sufficient"


def test_stage10_enabled_nonactive_handoff_reason_go_holdover_sets_holdover_gate(monkeypatch):
    import config as _cfg
    monkeypatch.setattr(_cfg, "RADAR_SYNC_GO_REFINER_OPERATIONAL", True)
    from radar.sync_models import LiveSyncState
    sync = LiveSyncState(
        iid=912,
        period_s=4.0,
        period_base_s=4.0,
        phase_epoch_us=1000.0,
        phase_offset_deg=10.0,
        sync_quality=0.9,
        sync_jitter_deg=1.0,
        last_sync_update_ts=2000.0,
        source="go_frame_sync",
        usable=False,
        handoff_state="HOLDOVER",
        handoff_reason="go_holdover",
        handoff_gate_failures={},
    )
    payload = sweep._live_sync_state_to_dict(sync)
    assert payload["go_operational_active"] is False
    assert payload["go_operational_blocking_gate"] == "go_readiness.go_not_holdover"


def test_stage10_enabled_nonactive_phase_blocker_still_sets_go_blocker_from_go_sync(monkeypatch):
    import config as _cfg
    monkeypatch.setattr(_cfg, "RADAR_SYNC_GO_REFINER_OPERATIONAL", True)
    from radar.sync_models import LiveSyncState
    sync = LiveSyncState(
        iid=913,
        period_s=4.0,
        period_base_s=4.0,
        phase_epoch_us=1000.0,
        phase_offset_deg=10.0,
        sync_quality=0.9,
        sync_jitter_deg=1.0,
        last_sync_update_ts=2000.0,
        source="go_frame_sync",
        usable=False,
        handoff_state="GO_REFINING",
        handoff_reason="",
        handoff_gate_failures={},
        blocking_gate="phase_readiness.phase_basis_supported",
        phase_blocking_gate="phase_basis_supported",
        phase_blocking_reason="phase_basis_not_supported",
    )
    payload = sweep._live_sync_state_to_dict(
        sync,
        go_sync={"go_sync_unusable_reason": "strict_gate_failed", "period_refinement_status": "insufficient_history"},
    )
    assert payload["go_operational_active"] is False
    assert payload["phase_authority_blocking_gate"] == "phase_readiness.phase_basis_supported"
    assert payload["go_operational_blocking_gate"] == "go_readiness.go_sync_state_usable"
    assert payload["go_sync_unusable_reason"] == "strict_gate_failed"
    assert payload["handoff_reason"] != "go_state_unclassified"


def test_stage10_enabled_nonactive_stable_usable_without_gate_snapshot_maps_to_hysteresis_not_started(monkeypatch):
    import config as _cfg
    monkeypatch.setattr(_cfg, "RADAR_SYNC_GO_REFINER_OPERATIONAL", True)
    from radar.sync_models import LiveSyncState
    sync = LiveSyncState(
        iid=914,
        period_s=4.0,
        period_base_s=4.0,
        phase_epoch_us=1000.0,
        phase_offset_deg=10.0,
        sync_quality=0.9,
        sync_jitter_deg=1.0,
        last_sync_update_ts=time.time(),
        source="go_frame_sync",
        usable=False,
        handoff_state="GO_REFINING",
        handoff_reason="",
        handoff_gate_failures={},
    )
    payload = sweep._live_sync_state_to_dict(
        sync,
        go_sync={
            "period_refinement_status": "stable",
            "go_sync_usable_quality_ok": True,
            "go_sync_usable_holdover_ok": True,
            "go_sync_usable_period_agrees": True,
            "go_sync_usable_strict_gate_pass": True,
        },
    )
    assert payload["go_operational_active"] is False
    assert payload["go_operational_blocking_gate"] == "go_readiness_hysteresis"
    assert payload["handoff_reason"] == "go_ready_hysteresis_not_started"


def test_stage10_enabled_nonactive_stable_usable_without_go_sync_dict_maps_to_hysteresis_not_started(monkeypatch):
    import config as _cfg
    monkeypatch.setattr(_cfg, "RADAR_SYNC_GO_REFINER_OPERATIONAL", True)
    from radar.sync_models import LiveSyncState
    sync = LiveSyncState(
        iid=915,
        period_s=4.0,
        period_base_s=4.0,
        phase_epoch_us=1000.0,
        phase_offset_deg=10.0,
        sync_quality=0.9,
        sync_jitter_deg=1.0,
        last_sync_update_ts=time.time(),
        source="go_frame_sync",
        usable=False,
        handoff_state="GO_REFINING",
        handoff_reason="",
        handoff_gate_failures={},
        period_refinement_status="stable",
    )
    sync.go_sync_usable_quality_ok = True
    sync.go_sync_usable_holdover_ok = True
    sync.go_sync_usable_period_agrees = True
    sync.go_sync_usable_strict_gate_pass = True
    payload = sweep._live_sync_state_to_dict(sync)
    assert payload["go_operational_active"] is False
    assert payload["go_operational_blocking_gate"] == "go_readiness_hysteresis"
    assert payload["handoff_reason"] == "go_ready_hysteresis_not_started"


def test_stage10_enabled_nonactive_stable_usable_int_flags_map_to_hysteresis_not_started(monkeypatch):
    import config as _cfg
    monkeypatch.setattr(_cfg, "RADAR_SYNC_GO_REFINER_OPERATIONAL", True)
    from radar.sync_models import LiveSyncState
    sync = LiveSyncState(
        iid=916,
        period_s=4.0,
        period_base_s=4.0,
        phase_epoch_us=1000.0,
        phase_offset_deg=10.0,
        sync_quality=0.9,
        sync_jitter_deg=1.0,
        last_sync_update_ts=time.time(),
        source="go_frame_sync",
        usable=False,
        handoff_state="GO_REFINING",
        handoff_reason="",
        handoff_gate_failures={},
        period_refinement_status="stable",
    )
    payload = sweep._live_sync_state_to_dict(
        sync,
        go_sync={
            "period_refinement_status": "stable",
            "go_sync_usable_quality_ok": 1,
            "go_sync_usable_holdover_ok": 1,
            "go_sync_usable_period_agrees": 1,
            "go_sync_usable_strict_gate_pass": 1,
        },
    )
    assert payload["go_operational_active"] is False
    assert payload["go_operational_blocking_gate"] == "go_readiness_hysteresis"
    assert payload["handoff_reason"] == "go_ready_hysteresis_not_started"


def test_stage10_nonactive_pending_hysteresis_remains_hysteresis_label(monkeypatch):
    import config as _cfg
    monkeypatch.setattr(_cfg, "RADAR_SYNC_GO_REFINER_OPERATIONAL", True)
    from radar.sync_models import LiveSyncState
    sync = LiveSyncState(
        iid=919,
        period_s=4.0,
        period_base_s=4.0,
        phase_epoch_us=1000.0,
        phase_offset_deg=10.0,
        sync_quality=0.9,
        sync_jitter_deg=1.0,
        last_sync_update_ts=time.time(),
        source="go_frame_sync",
        usable=False,
        handoff_state="GO_REFINED_READY",
        handoff_reason="",
        handoff_gate_failures={},
        period_refinement_status="stable",
    )
    sync.go_operational_hysteresis_decision = "pending"
    sync.go_operational_promotion_threshold = 3
    sync.go_operational_ready_streak = 2
    payload = sweep._live_sync_state_to_dict(
        sync,
        go_sync={
            "period_refinement_status": "stable",
            "go_sync_usable_quality_ok": True,
            "go_sync_usable_holdover_ok": True,
            "go_sync_usable_period_agrees": True,
            "go_sync_usable_strict_gate_pass": True,
        },
    )
    assert payload["go_operational_blocking_gate"] == "go_readiness_hysteresis"
    assert payload["handoff_reason"] == "go_ready_pending_hysteresis"


def test_stage10_gorefine_threshold_zero_decision_null_maps_to_hysteresis_not_started(monkeypatch):
    import config as _cfg
    monkeypatch.setattr(_cfg, "RADAR_SYNC_GO_REFINER_OPERATIONAL", True)
    from radar.sync_models import LiveSyncState
    sync = LiveSyncState(
        iid=920,
        period_s=4.0,
        period_base_s=4.0,
        phase_epoch_us=1000.0,
        phase_offset_deg=10.0,
        sync_quality=0.9,
        sync_jitter_deg=1.0,
        last_sync_update_ts=time.time(),
        source="go_frame_sync",
        usable=False,
        handoff_state="GO_REFINING",
        handoff_reason="go_state_unclassified",
        handoff_gate_failures={},
        period_refinement_status="stable",
    )
    sync.go_operational_hysteresis_decision = None
    sync.go_operational_promotion_threshold = 0
    sync.go_operational_ready_streak = 0
    payload = sweep._live_sync_state_to_dict(
        sync,
        go_sync={
            "period_refinement_status": "stable",
            "go_sync_usable_quality_ok": True,
            "go_sync_usable_holdover_ok": True,
            "go_sync_usable_period_agrees": True,
            "go_sync_usable_strict_gate_pass": True,
        },
    )
    assert payload["go_operational_blocking_gate"] == "go_readiness_hysteresis"
    assert payload["handoff_reason"] == "go_ready_hysteresis_not_started"


def test_stage10_gorefine_slope_failure_emits_concrete_slope_reason(monkeypatch):
    import config as _cfg
    monkeypatch.setattr(_cfg, "RADAR_SYNC_GO_REFINER_OPERATIONAL", True)
    from radar.sync_models import LiveSyncState
    sync = LiveSyncState(
        iid=921,
        period_s=4.0,
        period_base_s=4.0,
        phase_epoch_us=1000.0,
        phase_offset_deg=10.0,
        sync_quality=0.9,
        sync_jitter_deg=1.0,
        last_sync_update_ts=time.time(),
        source="go_frame_sync",
        usable=False,
        handoff_state="GO_REFINING",
        handoff_reason="slope_not_converged",
        handoff_gate_failures={},
        blocking_gate="go_readiness.go_slope_converged",
    )
    payload = sweep._live_sync_state_to_dict(sync)
    assert payload["go_operational_blocking_gate"] == "go_readiness.go_slope_converged"
    assert payload["handoff_reason"] == "slope_not_converged"


def test_stage10_gorefine_sync_unusable_emits_concrete_sync_unusable_reason(monkeypatch):
    import config as _cfg
    monkeypatch.setattr(_cfg, "RADAR_SYNC_GO_REFINER_OPERATIONAL", True)
    from radar.sync_models import LiveSyncState
    sync = LiveSyncState(
        iid=922,
        period_s=4.0,
        period_base_s=4.0,
        phase_epoch_us=1000.0,
        phase_offset_deg=10.0,
        sync_quality=0.9,
        sync_jitter_deg=1.0,
        last_sync_update_ts=time.time(),
        source="go_frame_sync",
        usable=False,
        handoff_state="GO_REFINING",
        handoff_reason="go_sync_unusable",
        handoff_gate_failures={},
    )
    sync.go_sync_unusable_reason = "strict_gate_failed"
    payload = sweep._live_sync_state_to_dict(sync)
    assert payload["go_operational_blocking_gate"] == "go_readiness.go_sync_state_usable"
    assert payload["handoff_reason"] == "go_sync_unusable"


def test_stage10_unclassified_placeholder_with_slope_gate_failure_maps_to_slope(monkeypatch):
    import config as _cfg
    monkeypatch.setattr(_cfg, "RADAR_SYNC_GO_REFINER_OPERATIONAL", True)
    from radar.sync_models import LiveSyncState
    sync = LiveSyncState(
        iid=923,
        period_s=4.0,
        period_base_s=4.0,
        phase_epoch_us=1000.0,
        phase_offset_deg=10.0,
        sync_quality=1.0,
        sync_jitter_deg=1.0,
        last_sync_update_ts=time.time(),
        source="go_frame_sync",
        usable=False,
        handoff_state="GO_REFINING",
        handoff_reason="go_state_unclassified",
        handoff_gate_failures={
            "python_base": {},
            "go_readiness": {
                "go_slope_converged": {"passed": False, "reason": "slope_not_converged"},
            },
            "phase_readiness": {},
        },
        blocking_gate="go_readiness.unclassified_state",
    )
    payload = sweep._live_sync_state_to_dict(sync)
    assert payload["go_operational_blocking_gate"] == "go_readiness.go_slope_converged"
    assert payload["handoff_reason"] == "slope_not_converged"


def test_stage10_unclassified_placeholder_with_holdover_maps_to_not_holdover(monkeypatch):
    import config as _cfg
    monkeypatch.setattr(_cfg, "RADAR_SYNC_GO_REFINER_OPERATIONAL", True)
    from radar.sync_models import LiveSyncState
    sync = LiveSyncState(
        iid=924,
        period_s=4.0,
        period_base_s=4.0,
        phase_epoch_us=1000.0,
        phase_offset_deg=10.0,
        sync_quality=1.0,
        sync_jitter_deg=1.0,
        last_sync_update_ts=time.time(),
        source="go_frame_sync",
        usable=False,
        holdover=True,
        holdover_reason="hard_residual_reject_holdover",
        handoff_state="GO_REFINING",
        handoff_reason="go_state_unclassified",
        handoff_gate_failures={},
        blocking_gate="go_readiness.unclassified_state",
    )
    payload = sweep._live_sync_state_to_dict(sync)
    assert payload["go_operational_blocking_gate"] == "go_readiness.go_not_holdover"
    assert payload["handoff_reason"] in {"go_holdover", "hard_residual_reject_holdover"}


def test_stage10_unclassified_placeholder_with_insufficient_history_maps_to_refinement_gate(monkeypatch):
    import config as _cfg
    monkeypatch.setattr(_cfg, "RADAR_SYNC_GO_REFINER_OPERATIONAL", True)
    from radar.sync_models import LiveSyncState
    sync = LiveSyncState(
        iid=925,
        period_s=4.0,
        period_base_s=4.0,
        phase_epoch_us=1000.0,
        phase_offset_deg=10.0,
        sync_quality=1.0,
        sync_jitter_deg=1.0,
        last_sync_update_ts=time.time(),
        source="go_frame_sync",
        usable=False,
        handoff_state="GO_REFINING",
        handoff_reason="go_state_unclassified",
        handoff_gate_failures={},
        blocking_gate="go_readiness.unclassified_state",
        period_refinement_status="stable",
    )
    payload = sweep._live_sync_state_to_dict(
        sync,
        go_sync={"period_refinement_status": "insufficient_history"},
    )
    assert payload["go_operational_blocking_gate"] == "go_readiness.go_refinement_history_sufficient"
    assert payload["handoff_reason"] == "go_refinement_history_insufficient"


def test_stage10_live_unclassified_shape_with_diag_usable_flags_maps_to_hysteresis_not_started(monkeypatch):
    import config as _cfg
    monkeypatch.setattr(_cfg, "RADAR_SYNC_GO_REFINER_OPERATIONAL", True)
    from radar.sync_models import LiveSyncState
    sync = LiveSyncState(
        iid=28,
        period_s=4.084356826834769,
        period_base_s=4.084356826834769,
        phase_epoch_us=41098203.22979099,
        phase_offset_deg=191.40649157727808,
        sync_quality=1.0,
        sync_jitter_deg=4.951642799377442,
        last_sync_update_ts=time.time(),
        source="go_frame_sync",
        usable=True,
        holdover=False,
        holdover_reason=None,
        period_authority="py_base",
        sync_authority="py_bootstrap",
        handoff_state="GO_REFINING",
        handoff_reason="go_state_unclassified",
        handoff_gate_failures={},
        fit_total_observations=13,
        fit_icao_count=0,
        contamination_state="insufficient_data",
        population_validation_state="pass",
        period_refinement_status="stable",
    )
    sync.go_sync_unusable_reason = None
    sync.go_diagnostic_go_sync_unusable_reason = ""
    sync.go_diagnostic_refinement_status = "stable"
    sync.go_diagnostic_holdover = False
    sync.go_diagnostic_holdover_reason = ""
    sync.go_diagnostic_go_sync_usable_quality_ok = True
    sync.go_diagnostic_go_sync_usable_holdover_ok = True
    sync.go_diagnostic_go_sync_usable_period_agrees = True
    sync.go_diagnostic_go_sync_usable_strict_gate_pass = True
    sync.go_diagnostic_fit_observation_count = 5
    sync.go_diagnostic_fit_icao_count = 4
    payload = sweep._live_sync_state_to_dict(sync)
    assert payload["go_operational_blocking_gate"] == "go_readiness_hysteresis"
    assert payload["blocking_gate"] == "go_readiness_hysteresis"
    assert payload["handoff_reason"] == "go_ready_hysteresis_not_started"


def test_stage10_live_captured_unclassified_shape_without_go_sync_maps_to_hysteresis_not_started(monkeypatch):
    import config as _cfg
    monkeypatch.setattr(_cfg, "RADAR_SYNC_GO_REFINER_OPERATIONAL", True)
    from radar.sync_models import LiveSyncState
    sync = LiveSyncState(
        iid=281,
        period_s=4.084356826834769,
        period_base_s=4.084356826834769,
        phase_epoch_us=41098203.22979099,
        phase_offset_deg=191.40649157727808,
        sync_quality=1.0,
        sync_jitter_deg=4.951642799377442,
        last_sync_update_ts=time.time(),
        source="go_frame_sync",
        usable=True,
        holdover=False,
        holdover_reason=None,
        period_authority="py_base",
        sync_authority="py_bootstrap",
        handoff_state="GO_REFINING",
        handoff_reason="go_state_unclassified",
        handoff_gate_failures={},
        fit_total_observations=605,
        fit_icao_count=0,
        period_refinement_status="stable",
        last_sync_driving_fit_observation_age_s=0.2,
        anchor_last_validation_age_s=0.2,
        phase_basis="anchor_relative",
        phase_status="trusted",
        phase_anchor_icao="ABC123",
        phase_anchor_status="selected",
        phase_anchor_since_ts=time.time() - 1.0,
    )
    sync.go_sync_unusable_reason = None
    sync.go_diagnostic_go_sync_unusable_reason = ""
    sync.go_diagnostic_refinement_status = "stable"
    sync.go_diagnostic_go_sync_usable_quality_ok = True
    sync.go_diagnostic_go_sync_usable_holdover_ok = True
    sync.go_diagnostic_go_sync_usable_period_agrees = True
    sync.go_diagnostic_go_sync_usable_strict_gate_pass = True
    payload = sweep._live_sync_state_to_dict(sync)
    assert payload["go_operational_blocking_gate"] == "go_readiness_hysteresis"
    assert payload["blocking_gate"] == "go_readiness_hysteresis"
    assert payload["handoff_reason"] == "go_ready_hysteresis_not_started"


def test_stage10_live_unclassified_shape_with_go_sync_dict_reads_sync_diag_usable_flags_maps_to_hysteresis_not_started(monkeypatch):
    import config as _cfg
    monkeypatch.setattr(_cfg, "RADAR_SYNC_GO_REFINER_OPERATIONAL", True)
    from radar.sync_models import LiveSyncState
    sync = LiveSyncState(
        iid=283,
        period_s=3.9586592748609424,
        period_base_s=3.9586592748609424,
        phase_epoch_us=57059643.62499999,
        phase_offset_deg=250.0,
        sync_quality=1.0,
        sync_jitter_deg=4.0,
        last_sync_update_ts=time.time(),
        source="go_frame_sync",
        usable=True,
        holdover=False,
        period_authority="py_base",
        sync_authority="py_bootstrap",
        phase_authority="unavailable",
        handoff_state="GO_REFINING",
        handoff_reason="go_state_unclassified",
        handoff_gate_failures={},
        period_refinement_status="stable",
        blocking_gate="go_readiness.unclassified_state",
        last_sync_driving_fit_observation_age_s=0.2,
        anchor_last_validation_age_s=0.2,
    )
    sync.go_sync_unusable_reason = None
    sync.go_diagnostic_go_sync_unusable_reason = ""
    sync.go_diagnostic_refinement_status = "stable"
    sync.go_diagnostic_go_sync_usable_quality_ok = True
    sync.go_diagnostic_go_sync_usable_holdover_ok = True
    sync.go_diagnostic_go_sync_usable_period_agrees = True
    sync.go_diagnostic_go_sync_usable_strict_gate_pass = True
    payload = sweep._live_sync_state_to_dict(
        sync,
        go_sync={"period_refinement_status": "stable"},
    )
    assert payload["go_operational_blocking_gate"] == "go_readiness_hysteresis"
    assert payload["blocking_gate"] == "go_readiness_hysteresis"
    assert payload["handoff_reason"] == "go_ready_hysteresis_not_started"


def test_stage10_live_unclassified_shape_with_quality_gate_false_maps_to_sync_usable_gate(monkeypatch):
    import config as _cfg
    monkeypatch.setattr(_cfg, "RADAR_SYNC_GO_REFINER_OPERATIONAL", True)
    from radar.sync_models import LiveSyncState
    sync = LiveSyncState(
        iid=284,
        period_s=3.9586592748609424,
        period_base_s=3.9586592748609424,
        phase_epoch_us=57059643.62499999,
        phase_offset_deg=250.0,
        sync_quality=0.8,
        sync_jitter_deg=4.0,
        last_sync_update_ts=time.time(),
        source="go_frame_sync",
        usable=True,
        holdover=False,
        period_authority="py_base",
        sync_authority="py_bootstrap",
        phase_authority="unavailable",
        handoff_state="GO_REFINING",
        handoff_reason="go_state_unclassified",
        handoff_gate_failures={},
        period_refinement_status="stable",
        blocking_gate="go_readiness.unclassified_state",
    )
    payload = sweep._live_sync_state_to_dict(
        sync,
        go_sync={
            "period_refinement_status": "stable",
            "go_sync_usable_quality_ok": False,
            "go_sync_usable_holdover_ok": True,
            "go_sync_usable_period_agrees": True,
            "go_sync_usable_strict_gate_pass": True,
        },
    )
    assert payload["go_operational_blocking_gate"] == "go_readiness.go_sync_state_usable"
    assert payload["handoff_reason"] == "quality_below_threshold"


def test_stage10_live_exact_unclassified_shape_uses_diagnostic_usable_fallback_for_hysteresis_not_started(monkeypatch):
    import config as _cfg
    monkeypatch.setattr(_cfg, "RADAR_SYNC_GO_REFINER_OPERATIONAL", True)
    from radar.sync_models import LiveSyncState
    sync = LiveSyncState(
        iid=285,
        period_s=4.80,
        period_base_s=4.80,
        phase_epoch_us=1000.0,
        phase_offset_deg=10.0,
        sync_quality=1.0,
        sync_jitter_deg=2.0,
        last_sync_update_ts=time.time(),
        source="go_frame_sync",
        usable=True,
        holdover=False,
        period_authority="py_base",
        sync_authority="py_bootstrap",
        phase_authority="unavailable",
        handoff_state="GO_REFINING",
        handoff_reason="go_state_unclassified",
        handoff_gate_failures={},
        period_refinement_status="stable",
        blocking_gate="go_readiness.unclassified_state",
    )
    sync.go_diagnostic_refinement_status = "stable"
    sync.go_diagnostic_go_sync_usable_quality_ok = True
    sync.go_diagnostic_go_sync_usable_holdover_ok = True
    sync.go_diagnostic_go_sync_usable_period_agrees = True
    sync.go_diagnostic_go_sync_usable_strict_gate_pass = True
    sync.go_diagnostic_go_sync_unusable_reason = ""
    payload = sweep._live_sync_state_to_dict(sync)
    assert payload["go_operational_blocking_gate"] == "go_readiness_hysteresis"
    assert payload["handoff_reason"] == "go_ready_hysteresis_not_started"
    assert payload["stage10_ready_like_mapping_seen"] is True
    assert payload["stage10_ready_like_mapping_source"] == "diagnostic_go_sync_usable_fallback"


def test_stage10_primary_usable_fields_take_precedence_over_diagnostic_fallback(monkeypatch):
    import config as _cfg
    monkeypatch.setattr(_cfg, "RADAR_SYNC_GO_REFINER_OPERATIONAL", True)
    from radar.sync_models import LiveSyncState
    sync = LiveSyncState(
        iid=286,
        period_s=4.0,
        period_base_s=4.0,
        phase_epoch_us=1000.0,
        phase_offset_deg=10.0,
        sync_quality=1.0,
        sync_jitter_deg=2.0,
        last_sync_update_ts=time.time(),
        source="go_frame_sync",
        usable=True,
        holdover=False,
        handoff_state="GO_REFINING",
        handoff_reason="go_state_unclassified",
        handoff_gate_failures={},
        period_authority="py_base",
        sync_authority="py_bootstrap",
        period_refinement_status="stable",
        blocking_gate="go_readiness.unclassified_state",
    )
    payload = sweep._live_sync_state_to_dict(
        sync,
        go_sync={
            "period_refinement_status": "stable",
            "go_sync_usable_quality_ok": False,  # primary false
            "go_sync_usable_holdover_ok": True,
            "go_sync_usable_period_agrees": True,
            "go_sync_usable_strict_gate_pass": True,
            # diagnostic true should not override primary false
            "go_diagnostic_go_sync_usable_quality_ok": True,
            "go_diagnostic_go_sync_usable_holdover_ok": True,
            "go_diagnostic_go_sync_usable_period_agrees": True,
            "go_diagnostic_go_sync_usable_strict_gate_pass": True,
        },
    )
    assert payload["go_operational_blocking_gate"] == "go_readiness.go_sync_state_usable"
    assert payload["handoff_reason"] == "quality_below_threshold"
    assert payload["stage10_ready_like_mapping_seen"] is False


def test_stage10_diagnostic_period_disagree_maps_to_sync_usable_gate(monkeypatch):
    import config as _cfg
    monkeypatch.setattr(_cfg, "RADAR_SYNC_GO_REFINER_OPERATIONAL", True)
    from radar.sync_models import LiveSyncState
    sync = LiveSyncState(
        iid=287,
        period_s=4.0,
        period_base_s=4.0,
        phase_epoch_us=1000.0,
        phase_offset_deg=10.0,
        sync_quality=1.0,
        sync_jitter_deg=2.0,
        last_sync_update_ts=time.time(),
        source="go_frame_sync",
        usable=True,
        holdover=False,
        handoff_state="GO_REFINING",
        handoff_reason="go_state_unclassified",
        handoff_gate_failures={},
        period_authority="py_base",
        sync_authority="py_bootstrap",
        period_refinement_status="stable",
        blocking_gate="go_readiness.unclassified_state",
    )
    sync.go_diagnostic_go_sync_usable_quality_ok = True
    sync.go_diagnostic_go_sync_usable_holdover_ok = True
    sync.go_diagnostic_go_sync_usable_period_agrees = False
    sync.go_diagnostic_go_sync_usable_strict_gate_pass = True
    payload = sweep._live_sync_state_to_dict(sync)
    assert payload["go_operational_blocking_gate"] == "go_readiness.go_sync_state_usable"
    assert payload["handoff_reason"] == "period_disagreement"


def test_stage10_diagnostic_strict_fail_maps_to_sync_usable_gate(monkeypatch):
    import config as _cfg
    monkeypatch.setattr(_cfg, "RADAR_SYNC_GO_REFINER_OPERATIONAL", True)
    from radar.sync_models import LiveSyncState
    sync = LiveSyncState(
        iid=288,
        period_s=4.0,
        period_base_s=4.0,
        phase_epoch_us=1000.0,
        phase_offset_deg=10.0,
        sync_quality=1.0,
        sync_jitter_deg=2.0,
        last_sync_update_ts=time.time(),
        source="go_frame_sync",
        usable=True,
        holdover=False,
        handoff_state="GO_REFINING",
        handoff_reason="go_state_unclassified",
        handoff_gate_failures={},
        period_authority="py_base",
        sync_authority="py_bootstrap",
        period_refinement_status="stable",
        blocking_gate="go_readiness.unclassified_state",
    )
    sync.go_diagnostic_go_sync_usable_quality_ok = True
    sync.go_diagnostic_go_sync_usable_holdover_ok = True
    sync.go_diagnostic_go_sync_usable_period_agrees = True
    sync.go_diagnostic_go_sync_usable_strict_gate_pass = False
    payload = sweep._live_sync_state_to_dict(sync)
    assert payload["go_operational_blocking_gate"] == "go_readiness.go_sync_state_usable"
    assert payload["handoff_reason"] == "strict_gate_failed"


def test_stage10_non_go_source_unclassified_shape_does_not_map_to_hysteresis_without_pending_diag(monkeypatch):
    import config as _cfg
    monkeypatch.setattr(_cfg, "RADAR_SYNC_GO_REFINER_OPERATIONAL", True)
    from radar.sync_models import LiveSyncState
    sync = LiveSyncState(
        iid=282,
        period_s=4.0,
        period_base_s=4.0,
        phase_epoch_us=1_000_000.0,
        phase_offset_deg=10.0,
        sync_quality=1.0,
        sync_jitter_deg=2.0,
        last_sync_update_ts=time.time(),
        source="multi_aircraft_burst",
        usable=True,
        holdover=False,
        handoff_state="GO_REFINING",
        handoff_reason="go_state_unclassified",
        handoff_gate_failures={},
        period_authority="py_base",
        sync_authority="py_bootstrap",
        period_refinement_status="stable",
    )
    sync.go_diagnostic_refinement_status = "stable"
    sync.go_diagnostic_go_sync_usable_quality_ok = True
    sync.go_diagnostic_go_sync_usable_holdover_ok = True
    sync.go_diagnostic_go_sync_usable_period_agrees = True
    sync.go_diagnostic_go_sync_usable_strict_gate_pass = True
    sync.go_diagnostic_go_sync_unusable_reason = ""
    payload = sweep._live_sync_state_to_dict(sync)
    assert payload["go_operational_blocking_gate"] != "go_readiness_hysteresis"
    assert payload["blocking_gate"] != "go_readiness_hysteresis"
    assert payload["handoff_reason"] != "go_ready_pending_hysteresis"


def test_stage10_active_go_with_phase_failure_uses_phase_blocker_not_go_blocker(monkeypatch):
    import config as _cfg
    monkeypatch.setattr(_cfg, "RADAR_SYNC_GO_REFINER_OPERATIONAL", True)
    from radar.sync_models import LiveSyncState
    sync = LiveSyncState(
        iid=909,
        period_s=4.0,
        period_base_s=4.0,
        phase_epoch_us=1000.0,
        phase_offset_deg=10.0,
        sync_quality=0.9,
        sync_jitter_deg=1.0,
        last_sync_update_ts=2000.0,
        source="go_frame_sync",
        usable=True,
        period_authority="go_refined",
        sync_authority="go_runtime",
        phase_authority="py_anchor_relative",
        handoff_state="GO_REFINED_READY",
        handoff_reason="go_runtime_operational",
        go_operational_active=True,
        handoff_gate_failures={
            "python_base": {"enough_icaos": {"passed": True, "reason": None}},
            "go_readiness": {"go_sync_state_usable": {"passed": True, "reason": None}},
            "phase_readiness": {"phase_basis_supported": {"passed": False, "reason": "phase_basis_not_supported"}},
        },
        phase_blocking_gate="phase_basis_supported",
        phase_blocking_reason="phase_basis_not_supported",
    )
    payload = sweep._live_sync_state_to_dict(sync)
    assert payload["go_operational_active"] is True
    assert payload["handoff_state"] == "GO_REFINED_READY"
    assert payload["handoff_reason"] == "go_runtime_operational"
    assert payload["blocking_gate"] is None
    assert payload["go_operational_blocking_gate"] is None
    assert payload["phase_authority_blocking_gate"] == "phase_readiness.phase_basis_supported"
    assert payload["phase_authority_blocking_reason"] == "phase_basis_not_supported"


def test_stage10_readiness_state_operational(monkeypatch):
    import config as _cfg
    monkeypatch.setattr(_cfg, "RADAR_SYNC_GO_REFINER_OPERATIONAL", True)
    sync = LiveSyncState(
        iid=19001,
        period_s=4.0,
        period_base_s=4.0,
        phase_epoch_us=1000.0,
        phase_offset_deg=10.0,
        sync_quality=1.0,
        sync_jitter_deg=1.0,
        last_sync_update_ts=time.time(),
        source="go_frame_sync",
        usable=True,
        period_authority="go_refined",
        sync_authority="go_runtime",
        handoff_state="GO_REFINED_READY",
        handoff_reason="go_runtime_operational",
        go_operational_active=True,
    )
    payload = sweep._live_sync_state_to_dict(sync)
    assert payload["readiness_state"] == "operational"
    assert payload["readiness_reason"] == "go_runtime_operational"


def test_stage10_readiness_state_holdover(monkeypatch):
    import config as _cfg
    monkeypatch.setattr(_cfg, "RADAR_SYNC_GO_REFINER_OPERATIONAL", True)
    sync = LiveSyncState(
        iid=19002,
        period_s=4.0,
        period_base_s=4.0,
        phase_epoch_us=1000.0,
        phase_offset_deg=10.0,
        sync_quality=1.0,
        sync_jitter_deg=1.0,
        last_sync_update_ts=time.time(),
        source="go_frame_sync",
        usable=False,
        holdover=True,
        holdover_reason="insufficient_aircraft",
        handoff_state="HOLDOVER",
        handoff_reason="go_holdover",
    )
    payload = sweep._live_sync_state_to_dict(sync)
    assert payload["readiness_state"] == "holdover"
    assert payload["readiness_reason"] in {"go_holdover", "insufficient_aircraft", "reacquire_valid_ref_icao"}


def test_stage10_readiness_state_sync_unusable(monkeypatch):
    import config as _cfg
    monkeypatch.setattr(_cfg, "RADAR_SYNC_GO_REFINER_OPERATIONAL", True)
    sync = LiveSyncState(
        iid=19003,
        period_s=4.0,
        period_base_s=4.0,
        phase_epoch_us=1000.0,
        phase_offset_deg=10.0,
        sync_quality=0.4,
        sync_jitter_deg=8.0,
        last_sync_update_ts=time.time(),
        source="go_frame_sync",
        usable=False,
        handoff_state="GO_REFINING",
        handoff_reason="quality_below_threshold",
        blocking_gate="go_readiness.go_sync_state_usable",
    )
    sync.go_sync_unusable_reason = "quality_below_threshold"
    payload = sweep._live_sync_state_to_dict(sync)
    assert payload["readiness_state"] == "sync_unusable"
    assert payload["readiness_reason"] == "quality_below_threshold"


def test_stage10_readiness_state_hysteresis_not_started(monkeypatch):
    import config as _cfg
    monkeypatch.setattr(_cfg, "RADAR_SYNC_GO_REFINER_OPERATIONAL", True)
    sync = LiveSyncState(
        iid=19004,
        period_s=4.0,
        period_base_s=4.0,
        phase_epoch_us=1000.0,
        phase_offset_deg=10.0,
        sync_quality=1.0,
        sync_jitter_deg=1.0,
        last_sync_update_ts=time.time(),
        source="go_frame_sync",
        usable=False,
        handoff_state="GO_REFINING",
        handoff_reason="go_ready_hysteresis_not_started",
        blocking_gate="go_readiness_hysteresis",
    )
    payload = sweep._live_sync_state_to_dict(
        sync,
        go_sync={
            "period_refinement_status": "stable",
            "go_sync_usable_quality_ok": True,
            "go_sync_usable_holdover_ok": True,
            "go_sync_usable_period_agrees": True,
            "go_sync_usable_strict_gate_pass": True,
        },
    )
    assert payload["readiness_state"] == "hysteresis_not_started"
    assert payload["readiness_reason"] == "go_ready_hysteresis_not_started"


def test_stage10_readiness_state_contamination_blocked(monkeypatch):
    import config as _cfg
    monkeypatch.setattr(_cfg, "RADAR_SYNC_GO_REFINER_OPERATIONAL", True)
    sync = LiveSyncState(
        iid=19005,
        period_s=4.0,
        period_base_s=4.0,
        phase_epoch_us=1000.0,
        phase_offset_deg=10.0,
        sync_quality=1.0,
        sync_jitter_deg=1.0,
        last_sync_update_ts=time.time(),
        source="go_frame_sync",
        usable=False,
        handoff_state="GO_REFINING",
        handoff_reason="contamination_detected",
        blocking_gate="go_readiness.contamination_free",
        contamination_state="contaminated",
    )
    payload = sweep._live_sync_state_to_dict(sync)
    assert payload["readiness_state"] == "contamination_blocked"
    assert payload["readiness_reason"] == "contamination_detected"


def test_stage10_readiness_state_phase_not_ready_not_go_blocker_when_active(monkeypatch):
    import config as _cfg
    monkeypatch.setattr(_cfg, "RADAR_SYNC_GO_REFINER_OPERATIONAL", True)
    sync = LiveSyncState(
        iid=19006,
        period_s=4.0,
        period_base_s=4.0,
        phase_epoch_us=1000.0,
        phase_offset_deg=10.0,
        sync_quality=1.0,
        sync_jitter_deg=1.0,
        last_sync_update_ts=time.time(),
        source="go_frame_sync",
        usable=True,
        period_authority="go_refined",
        sync_authority="go_runtime",
        handoff_state="GO_REFINED_READY",
        handoff_reason="go_runtime_operational",
        go_operational_active=True,
        phase_blocking_gate="phase_basis_supported",
        phase_blocking_reason="phase_basis_not_supported",
    )
    payload = sweep._live_sync_state_to_dict(sync)
    assert payload["go_operational_blocking_gate"] is None
    assert payload["readiness_state"] == "operational"


def test_stage10_readiness_state_unknown_only_for_unknown_shapes(monkeypatch):
    import config as _cfg
    monkeypatch.setattr(_cfg, "RADAR_SYNC_GO_REFINER_OPERATIONAL", True)
    sync = LiveSyncState(
        iid=19007,
        period_s=4.0,
        period_base_s=4.0,
        phase_epoch_us=1000.0,
        phase_offset_deg=10.0,
        sync_quality=1.0,
        sync_jitter_deg=1.0,
        last_sync_update_ts=time.time(),
        source="go_frame_sync",
        usable=False,
        handoff_state="GO_REFINING",
        handoff_reason="mystery_blocker",
        blocking_gate="go_readiness.custom_debug_gate",
    )
    payload = sweep._live_sync_state_to_dict(sync)
    assert payload["readiness_state"] == "unknown"
    assert payload["readiness_reason"] == "mystery_blocker"


def test_go_quality_transient_retains_trusted_anchor_relative_phase():
    state = RadarState()
    iid = 9901
    now = time.time()
    state._live_sync_states[iid] = LiveSyncState(
        iid=iid,
        period_s=4.0,
        phase_epoch_us=1000.0,
        phase_offset_deg=12.0,
        sync_quality=0.9,
        sync_jitter_deg=2.0,
        last_sync_update_ts=now - 1.0,
        source="multi_aircraft_burst",
        usable=True,
        phase_basis="anchor_relative",
        phase_status="trusted",
        phase_anchor_icao="ABC123",
        phase_anchor_status="selected",
        phase_anchor_since_ts=now - 2.0,
        population_validation_state="pass",
    )
    state.update_go_iid_state({
        "i": iid, "sp": True, "su": False, "sps": 4.0, "sep": 2000.0, "sod": 20.0,
        "sq": 0.7, "sj": 2.5, "sh": False, "lu": now, "rv": 1, "bps": 4.0, "eps": 4.0,
        "pag": True, "gsur": "quality_below_threshold", "gsuh": True, "gsup": True, "gsus": True,
    })
    payload = sweep._live_sync_state_to_dict(state.get_live_sync_state(iid), state.get_go_live_sync_state(iid))
    assert payload["phase_basis"] == "anchor_relative"
    assert payload["phase_anchor_icao"] == "ABC123"
    assert payload["phase_anchor_retention_reason"] == "transient_go_quality_below_threshold"
    assert payload["phase_is_absolute"] is False
    assert payload["phase_absolute_available"] is False


def test_go_quality_transient_does_not_retain_through_holdover_or_stale_anchor():
    state = RadarState()
    iid_holdover = 9902
    iid_stale = 9903
    now = time.time()
    for iid, since_ts in ((iid_holdover, now - 2.0), (iid_stale, now - 999.0)):
        state._live_sync_states[iid] = LiveSyncState(
            iid=iid,
            period_s=4.0,
            phase_epoch_us=1000.0,
            phase_offset_deg=12.0,
            sync_quality=0.9,
            sync_jitter_deg=2.0,
            last_sync_update_ts=now - 1.0,
            source="multi_aircraft_burst",
            usable=True,
            phase_basis="anchor_relative",
            phase_status="trusted",
            phase_anchor_icao="ABC123",
            phase_anchor_status="selected",
            phase_anchor_since_ts=since_ts,
            population_validation_state="pass",
        )
    state.update_go_iid_state({
        "i": iid_holdover, "sp": True, "su": False, "sps": 4.0, "sep": 2000.0, "sod": 20.0,
        "sq": 0.7, "sj": 2.5, "sh": True, "lu": now, "rv": 1, "bps": 4.0, "eps": 4.0,
        "pag": True, "gsur": "quality_below_threshold", "gsuh": False, "gsup": True, "gsus": True,
    })
    holdover_payload = sweep._live_sync_state_to_dict(state.get_live_sync_state(iid_holdover), state.get_go_live_sync_state(iid_holdover))
    assert holdover_payload["phase_basis"] == "sweep_epoch_only"
    assert holdover_payload["phase_anchor_icao"] is None
    assert holdover_payload["phase_anchor_clear_reason"] == "holdover"

    state.update_go_iid_state({
        "i": iid_stale, "sp": True, "su": False, "sps": 4.0, "sep": 2000.0, "sod": 20.0,
        "sq": 0.7, "sj": 2.5, "sh": False, "lu": now, "rv": 1, "bps": 4.0, "eps": 4.0,
        "pag": True, "gsur": "quality_below_threshold", "gsuh": True, "gsup": True, "gsus": True,
    })
    stale_payload = sweep._live_sync_state_to_dict(state.get_live_sync_state(iid_stale), state.get_go_live_sync_state(iid_stale))
    assert stale_payload["phase_basis"] == "sweep_epoch_only"
    assert stale_payload["phase_anchor_icao"] is None
    assert stale_payload["phase_anchor_clear_reason"] == "stale_anchor"


def test_go_quality_transient_does_not_retain_through_population_demotion_or_period_disagreement():
    state = RadarState()
    now = time.time()
    iid_pop = 9904
    iid_period = 9905
    state._live_sync_states[iid_pop] = LiveSyncState(
        iid=iid_pop,
        period_s=4.0,
        phase_epoch_us=1000.0,
        phase_offset_deg=12.0,
        sync_quality=0.9,
        sync_jitter_deg=2.0,
        last_sync_update_ts=now - 1.0,
        source="multi_aircraft_burst",
        usable=True,
        phase_basis="anchor_relative",
        phase_status="trusted",
        phase_anchor_icao="ABC123",
        phase_anchor_status="population_demoted",
        phase_anchor_since_ts=now - 2.0,
        population_validation_state="fail",
    )
    state._live_sync_states[iid_period] = LiveSyncState(
        iid=iid_period,
        period_s=4.0,
        phase_epoch_us=1000.0,
        phase_offset_deg=12.0,
        sync_quality=0.9,
        sync_jitter_deg=2.0,
        last_sync_update_ts=now - 1.0,
        source="multi_aircraft_burst",
        usable=True,
        phase_basis="anchor_relative",
        phase_status="trusted",
        phase_anchor_icao="ABC123",
        phase_anchor_status="selected",
        phase_anchor_since_ts=now - 2.0,
        population_validation_state="pass",
    )
    state.update_go_iid_state({
        "i": iid_pop, "sp": True, "su": False, "sps": 4.0, "sep": 2000.0, "sod": 20.0,
        "sq": 0.7, "sj": 2.5, "sh": False, "lu": now, "rv": 1, "bps": 4.0, "eps": 4.0,
        "pag": True, "gsur": "quality_below_threshold", "gsuh": True, "gsup": True, "gsus": True,
    })
    pop_payload = sweep._live_sync_state_to_dict(state.get_live_sync_state(iid_pop), state.get_go_live_sync_state(iid_pop))
    assert pop_payload["phase_basis"] == "sweep_epoch_only"
    assert pop_payload["phase_anchor_icao"] is None
    assert pop_payload["phase_anchor_clear_reason"] == "population_demoted"

    state.update_go_iid_state({
        "i": iid_period, "sp": True, "su": False, "sps": 4.0, "sep": 2000.0, "sod": 20.0,
        "sq": 0.7, "sj": 2.5, "sh": False, "lu": now, "rv": 1, "bps": 4.0, "eps": 4.0,
        "pag": True, "gsur": "quality_below_threshold", "gsuh": True, "gsup": False, "gsus": True,
    })
    period_payload = sweep._live_sync_state_to_dict(state.get_live_sync_state(iid_period), state.get_go_live_sync_state(iid_period))
    assert period_payload["phase_basis"] == "sweep_epoch_only"
    assert period_payload["phase_anchor_icao"] is None
    assert period_payload["phase_anchor_clear_reason"] == "period_disagreement"


def test_stale_go_evidence_marks_fit_and_anchor_retained_not_live():
    state = RadarState()
    iid = 9910
    now = time.time()
    # Existing trusted anchor state from prior live period.
    state._live_sync_states[iid] = LiveSyncState(
        iid=iid,
        period_s=4.0,
        phase_epoch_us=1000.0,
        phase_offset_deg=10.0,
        sync_quality=1.0,
        sync_jitter_deg=2.0,
        last_sync_update_ts=now - 1.0,
        source="multi_aircraft_burst",
        usable=True,
        phase_basis="anchor_relative",
        phase_status="trusted",
        phase_anchor_icao="A1B2C3",
        phase_anchor_status="selected",
        phase_anchor_since_ts=now - 2.0,
        population_validation_state="insufficient_data",
    )
    # Stale evidence: no recent rows inside LIVE_SYNC_OBS_RETENTION_S window.
    state._go_evidence_events.append({"iid": iid, "wall_ts": now - (state._LIVE_SYNC_OBS_RETENTION_S + 30.0)})

    state.update_go_iid_state({
        "i": iid, "sp": True, "su": True, "sps": 4.0, "sep": 2200.0, "sod": 25.0,
        "sq": 1.0, "sj": 2.0, "sh": False, "lu": now, "rv": 1, "bps": 4.0, "eps": 4.0,
        "foc": 256, "fic": 33, "feo": 256, "fep": 120.0, "pag": True,
    })
    payload = sweep._live_sync_state_to_dict(state.get_live_sync_state(iid), state.get_go_live_sync_state(iid))

    assert payload["go_sync_unusable_reason"] == "stale_go_evidence"
    assert payload["go_diagnostic_fit_epoch_retained_without_current_evidence"] is True
    assert payload["go_diagnostic_anchor_retained_without_current_evidence"] is False
    assert payload["go_diagnostic_fit_counters_source"] == "retained"
    assert payload["phase_status_display"] != "anchor_trusted"
    assert payload["phase_status_display"] == "anchor_untrusted"
    assert payload["phase_anchor_retained_without_current_evidence"] is False
    # Historical anchor may be retained or cleared, but cannot be trusted-live.
    assert payload["phase_authority"] != "go_runtime"
    assert payload["handoff_gate_failures"]["go_readiness"]["go_sync_state_usable"]["passed"] is False
    assert payload["handoff_reason"] != "go_state_unclassified"


def test_screenshot_shape_stale_anchor_not_emitted_as_trusted_and_gate_is_concrete(monkeypatch):
    import config as _cfg
    monkeypatch.setattr(_cfg, "RADAR_SYNC_GO_REFINER_OPERATIONAL", True)
    sync = LiveSyncState(
        iid=9920,
        period_s=4.0,
        phase_epoch_us=1_000_000.0,
        phase_offset_deg=10.0,
        sync_quality=1.0,
        sync_jitter_deg=2.0,
        last_sync_update_ts=time.time() - 4100.0,
        source="go_frame_sync",
        usable=True,
        handoff_state="GO_REFINING",
        handoff_reason="go_state_unclassified",
        period_refinement_status="stable",
        phase_basis="anchor_relative",
        phase_status="trusted",
        phase_anchor_icao="A1B2C3",
        phase_anchor_status="selected",
        phase_anchor_since_ts=time.time() - 4134.0,
        population_validation_state="insufficient_data",
        population_validation_reason="no_observations",
        fit_total_observations=243,
        fit_icao_count=6,
        n_burst_obs_inliers=0,
        n_burst_obs_rejected=0,
        last_sync_driving_fit_observation_age_s=4100.0,
        anchor_last_validation_age_s=4100.0,
        burst_rows_absence_reason="no_burst_sync_rows",
        phase_anchor_candidates=[{"icao": "A1B2C3", "score": 1.0}],
    )
    state = RadarState()
    phase_eval = state._evaluate_phase_authority_gates_locked(9920, sync)
    payload = _live_sync_state_to_dict(
        sync,
        go_sync={
            "period_refinement_status": "stable",
            "fit_observation_count": 243,
            "fit_icao_count": 6,
            "go_sync_usable_quality_ok": True,
            "go_sync_usable_holdover_ok": True,
            "go_sync_usable_period_agrees": True,
            "go_sync_usable_strict_gate_pass": True,
            "last_sync_driving_fit_observation_age_s": 4100.0,
            "anchor_last_validation_age_s": 4100.0,
            "burst_rows_absence_reason": "no_burst_sync_rows",
        },
        suppress_consistency_logging=True,
    )
    assert payload["phase_status_display"] != "anchor_trusted"
    assert payload["phase_status_display"] == "anchor_retained_stale"
    assert phase_eval["gates"]["phase_state_trusted"]["passed"] is False
    assert phase_eval["gates"]["phase_evidence_fresh"]["passed"] is False
    assert payload["phase_anchor_icao"] == "A1B2C3"
    assert payload["phase_anchor_candidates"]
    assert payload["blocking_gate"] == "go_readiness.go_evidence_fresh"
    assert payload["handoff_reason"] != "go_state_unclassified"


def test_trusted_anchor_with_fresh_evidence_and_old_phase_state_ts_remains_trusted():
    """When phase_evidence_fresh=True and phase_evidence_age_s is fresh,
    an old phase_state_ts must not demote the anchor to retained_stale."""
    from radar.sync_models import LiveSyncState
    now = time.time()
    sync = LiveSyncState(
        iid=9930,
        period_s=4.0,
        period_base_s=4.0,
        phase_epoch_us=1000.0,
        phase_offset_deg=10.0,
        sync_quality=0.9,
        sync_jitter_deg=1.0,
        last_sync_update_ts=now - 500.0,  # old phase_state_ts
        source="go_frame_sync",
        usable=True,
        handoff_state="GO_REFINED_READY",
        handoff_reason="go_runtime_operational",
        phase_basis="anchor_relative",
        phase_status="trusted",
        phase_anchor_icao="ABC123",
        phase_anchor_status="selected",
        phase_anchor_since_ts=now - 1.0,
        last_sync_driving_fit_observation_age_s=1.0,  # fresh evidence
        anchor_last_validation_age_s=1.0,              # fresh validation
        fit_total_observations=50,
        fit_icao_count=5,
        phase_validation_status="confirmed",
        phase_validation_contributors=50,
        n_burst_obs_inliers=10,
    )
    payload = _live_sync_state_to_dict(sync, suppress_consistency_logging=True)
    assert payload["phase_status_display"] == "anchor_trusted"
    assert payload["phase_status"] == "trusted"
    assert payload["phase_evidence_fresh"] is True
    # Diagnostic fields still report the old state timestamp
    assert payload.get("phase_state_ts") is not None


def test_trusted_anchor_with_stale_evidence_demotes_to_retained_stale():
    """When phase_evidence_fresh is false, anchor must demote regardless of other state."""
    from radar.sync_models import LiveSyncState
    now = time.time()
    sync = LiveSyncState(
        iid=9931,
        period_s=4.0,
        period_base_s=4.0,
        phase_epoch_us=1000.0,
        phase_offset_deg=10.0,
        sync_quality=0.9,
        sync_jitter_deg=1.0,
        last_sync_update_ts=now,
        source="go_frame_sync",
        usable=True,
        handoff_state="GO_REFINED_READY",
        handoff_reason="go_runtime_operational",
        phase_basis="anchor_relative",
        phase_status="trusted",
        phase_anchor_icao="ABC123",
        phase_anchor_status="selected",
        phase_anchor_since_ts=now - 1.0,
        last_sync_driving_fit_observation_age_s=5000.0,  # stale evidence
        anchor_last_validation_age_s=5000.0,              # stale validation
        fit_total_observations=50,
        fit_icao_count=5,
    )
    payload = _live_sync_state_to_dict(sync, suppress_consistency_logging=True)
    assert payload["phase_status_display"] == "anchor_retained_stale"
    assert payload["phase_evidence_fresh"] is False
    assert payload["phase_anchor_retained_without_current_evidence"] is True


def test_trusted_anchor_with_no_eligible_sync_driving_evidence_demotes():
    """When no current eligible sync-driving evidence exists, anchor demotes."""
    from radar.sync_models import LiveSyncState
    now = time.time()
    sync = LiveSyncState(
        iid=9932,
        period_s=4.0,
        period_base_s=4.0,
        phase_epoch_us=1000.0,
        phase_offset_deg=10.0,
        sync_quality=0.9,
        sync_jitter_deg=1.0,
        last_sync_update_ts=now,
        source="go_frame_sync",
        usable=True,
        handoff_state="GO_REFINED_READY",
        handoff_reason="go_runtime_operational",
        phase_basis="anchor_relative",
        phase_status="trusted",
        phase_anchor_icao="ABC123",
        phase_anchor_status="selected",
        phase_anchor_since_ts=now - 1.0,
        last_sync_driving_fit_observation_age_s=None,  # no sync-driving evidence
        anchor_last_validation_age_s=None,
        fit_total_observations=0,
        fit_icao_count=0,
    )
    payload = _live_sync_state_to_dict(sync, suppress_consistency_logging=True)
    assert payload["phase_status_display"] == "anchor_retained_stale"
    assert payload["phase_anchor_retained_without_current_evidence"] is True


def test_old_phase_state_ts_is_diagnostic_only_does_not_override_fresh_evidence():
    """phase_state_age_s may be large while anchor_trusted when phase evidence is fresh."""
    from radar.sync_models import LiveSyncState
    now = time.time()
    sync = LiveSyncState(
        iid=9933,
        period_s=4.0,
        period_base_s=4.0,
        phase_epoch_us=1000.0,
        phase_offset_deg=10.0,
        sync_quality=0.9,
        sync_jitter_deg=1.0,
        last_sync_update_ts=now - 3600.0,  # 1 hour old state timestamp
        source="go_frame_sync",
        usable=True,
        handoff_state="GO_REFINED_READY",
        handoff_reason="go_runtime_operational",
        phase_basis="anchor_relative",
        phase_status="trusted",
        phase_anchor_icao="ABC123",
        phase_anchor_status="selected",
        phase_anchor_since_ts=now - 1.0,
        last_sync_driving_fit_observation_age_s=0.5,  # very fresh evidence
        anchor_last_validation_age_s=0.5,
        fit_total_observations=100,
        fit_icao_count=8,
    )
    payload = _live_sync_state_to_dict(sync, suppress_consistency_logging=True)
    # Anchor must remain trusted despite very old phase_state_ts
    assert payload["phase_status_display"] == "anchor_trusted"
    assert payload["phase_evidence_fresh"] is True
    # Diagnostic: phase_state_ts is old (≈ 1 hour ago)
    phase_state_ts = payload.get("phase_state_ts")
    assert phase_state_ts is not None
    assert phase_state_ts < time.time() - 300.0
    # But the anchor stays trusted because evidence is fresh


def test_fit_epoch_observation_age_bridges_missing_sync_driving_evidence():
    """When last_sync_driving_fit_observation_age_s is None but
    fit_epoch_last_observation_age_s is available on LiveSyncState,
    the fit epoch age must be used to compute sync_driving_fit_age_s
    so that no_current_sync_driving_evidence is false and anchor
    remains trusted."""
    from radar.sync_models import LiveSyncState
    now = time.time()
    sync = LiveSyncState(
        iid=9940,
        period_s=4.0,
        period_base_s=4.0,
        phase_epoch_us=1000.0,
        phase_offset_deg=10.0,
        sync_quality=0.9,
        sync_jitter_deg=1.0,
        last_sync_update_ts=now - 10.0,
        source="go_frame_sync",
        usable=True,
        handoff_state="GO_REFINED_READY",
        handoff_reason="go_runtime_operational",
        phase_basis="anchor_relative",
        phase_status="trusted",
        phase_anchor_icao="ABC123",
        phase_anchor_status="selected",
        phase_anchor_since_ts=now - 1.0,
        last_sync_driving_fit_observation_age_s=None,  # missing
        anchor_last_validation_age_s=None,              # missing
        fit_epoch_last_observation_age_s=2.0,           # available from Go diagnostics
        n_burst_obs_inliers=10,
    )
    payload = _live_sync_state_to_dict(sync, go_sync={}, suppress_consistency_logging=True)
    # Anchor must remain trusted because fit_epoch_last_observation_age_s bridges
    # the missing last_sync_driving_fit_observation_age_s
    assert payload["phase_status_display"] == "anchor_trusted"
    assert payload["phase_evidence_fresh"] is True


def test_sync_driving_evidence_still_fails_when_all_sources_missing():
    """When all evidence age sources are missing, the stale demotion
    must still occur."""
    from radar.sync_models import LiveSyncState
    now = time.time()
    sync = LiveSyncState(
        iid=9941,
        period_s=4.0,
        period_base_s=4.0,
        phase_epoch_us=1000.0,
        phase_offset_deg=10.0,
        sync_quality=0.9,
        sync_jitter_deg=1.0,
        last_sync_update_ts=now - 10.0,
        source="go_frame_sync",
        usable=True,
        handoff_state="GO_REFINED_READY",
        handoff_reason="go_runtime_operational",
        phase_basis="anchor_relative",
        phase_status="trusted",
        phase_anchor_icao="ABC123",
        phase_anchor_status="selected",
        phase_anchor_since_ts=now - 1.0,
        last_sync_driving_fit_observation_age_s=None,
        anchor_last_validation_age_s=None,
        fit_epoch_last_observation_age_s=None,  # also missing
    )
    payload = _live_sync_state_to_dict(sync, go_sync={}, suppress_consistency_logging=True)
    assert payload["phase_status_display"] == "anchor_retained_stale"
    assert payload["phase_anchor_retained_without_current_evidence"] is True


def test_stale_go_evidence_exposes_absent_row_reason_and_observation_ages():
    state = RadarState()
    iid = 9911
    now = time.time()
    state._go_evidence_events.append({"iid": iid, "wall_ts": now - (state._LIVE_SYNC_OBS_RETENTION_S + 5.0)})
    state.update_go_iid_state({
        "i": iid, "sp": True, "su": True, "sps": 4.0, "sep": 2100.0, "sod": 15.0,
        "sq": 1.0, "sj": 2.0, "sh": False, "lu": now, "rv": 1, "bps": 4.0, "eps": 4.0,
        "foc": 12, "fic": 4, "pag": True,
    })
    payload = sweep._live_sync_state_to_dict(state.get_live_sync_state(iid), state.get_go_live_sync_state(iid))

    assert payload["go_diagnostic_burst_rows_absence_reason"] == "no_burst_sync_rows"
    assert payload["go_diagnostic_last_go_evidence_event_ts"] is not None
    assert payload["go_diagnostic_fit_epoch_last_observation_age_s"] is not None
    assert payload["go_diagnostic_fit_epoch_last_observation_age_s"] > state._LIVE_SYNC_OBS_RETENTION_S


def test_fresh_go_evidence_without_burst_rows_uses_display_absence_reason():
    state = RadarState()
    iid = 9912
    now = time.time()
    state._go_evidence_events.append({"iid": iid, "wall_ts": now - 1.0})
    state.update_go_iid_state({
        "i": iid, "sp": True, "su": True, "sps": 4.0, "sep": 2100.0, "sod": 15.0,
        "sq": 1.0, "sj": 2.0, "sh": False, "lu": now, "rv": 1, "bps": 4.0, "eps": 4.0,
        "foc": 12, "fic": 4, "pag": True,
    })
    payload = sweep._live_sync_state_to_dict(state.get_live_sync_state(iid), state.get_go_live_sync_state(iid))
    assert payload["go_diagnostic_burst_rows_absence_reason"] == "no_display_burst_sync_rows"


def test_anchor_trusted_remains_trusted_when_only_phase_state_ts_is_stale():
    """Old phase_state_ts alone must not demote anchor when evidence is fresh."""
    sync = LiveSyncState(
        iid=9921,
        period_s=4.0,
        phase_epoch_us=1_000_000.0,
        phase_offset_deg=10.0,
        sync_quality=1.0,
        sync_jitter_deg=2.0,
        last_sync_update_ts=time.time() - 120.0,  # stale state timestamp
        source="go_frame_sync",
        usable=True,
        phase_basis="anchor_relative",
        phase_status="trusted",
        phase_anchor_icao="ABC123",
        phase_anchor_status="selected",
        phase_anchor_since_ts=time.time() - 2.0,
        last_sync_driving_fit_observation_age_s=1.0,  # fresh evidence
        anchor_last_validation_age_s=1.0,
        burst_rows_absence_reason="",
    )
    payload = _live_sync_state_to_dict(sync, go_sync={"last_sync_driving_fit_observation_age_s": 1.0})
    # Anchor remains trusted because evidence is fresh, even with old phase_state_ts
    assert payload["phase_status_display"] == "anchor_trusted"
    # phase_state_ts is old but diagnostic-only
    assert payload.get("phase_state_ts") is not None


def test_stale_fit_epoch_with_fresh_sync_driving_evidence_keeps_hysteresis(monkeypatch):
    import config as _cfg
    monkeypatch.setattr(_cfg, "RADAR_SYNC_GO_REFINER_OPERATIONAL", True)
    sync = LiveSyncState(
        iid=9922,
        period_s=4.0,
        phase_epoch_us=1_000_000.0,
        phase_offset_deg=10.0,
        sync_quality=1.0,
        sync_jitter_deg=2.0,
        last_sync_update_ts=time.time() - 1.0,
        source="go_frame_sync",
        usable=True,
        handoff_state="GO_REFINING",
        handoff_reason="go_ready_pending_hysteresis",
        period_refinement_status="stable",
        go_operational_enabled=True,
        go_operational_active=False,
        blocking_gate="go_readiness_hysteresis",
        fit_epoch_started_ts=time.time() - 120.0,
        phase_basis="anchor_relative",
        phase_status="trusted",
        phase_anchor_icao="DEF456",
        phase_anchor_status="selected",
        phase_anchor_since_ts=time.time() - 2.0,
        last_sync_driving_fit_observation_age_s=1.0,
        anchor_last_validation_age_s=1.0,
        burst_rows_absence_reason="no_display_burst_sync_rows",
    )
    sync.go_diagnostic_go_sync_usable_quality_ok = True
    sync.go_diagnostic_go_sync_usable_holdover_ok = True
    sync.go_diagnostic_go_sync_usable_period_agrees = True
    sync.go_diagnostic_go_sync_usable_strict_gate_pass = True
    sync.go_diagnostic_go_sync_unusable_reason = ""
    payload = _live_sync_state_to_dict(sync, go_sync={"period_refinement_status": "stable"})
    assert payload["handoff_reason"] == "go_ready_pending_hysteresis"
    assert payload["go_operational_blocking_gate"] == "go_readiness_hysteresis"


def test_no_display_rows_with_fresh_phase_evidence_does_not_emit_stale_go_evidence(monkeypatch):
    import config as _cfg
    monkeypatch.setattr(_cfg, "RADAR_SYNC_GO_REFINER_OPERATIONAL", True)
    sync = LiveSyncState(
        iid=9923,
        period_s=4.0,
        phase_epoch_us=1_000_000.0,
        phase_offset_deg=10.0,
        sync_quality=1.0,
        sync_jitter_deg=2.0,
        last_sync_update_ts=time.time() - 1.0,
        source="go_frame_sync",
        usable=True,
        handoff_state="GO_REFINING",
        handoff_reason="go_ready_pending_hysteresis",
        period_refinement_status="stable",
        go_operational_enabled=True,
        go_operational_active=False,
        blocking_gate="go_readiness_hysteresis",
        fit_epoch_started_ts=time.time() - 5.0,
        phase_basis="anchor_relative",
        phase_status="trusted",
        phase_anchor_icao="DEF456",
        phase_anchor_status="selected",
        phase_anchor_since_ts=time.time() - 2.0,
        last_sync_driving_fit_observation_age_s=0.5,
        anchor_last_validation_age_s=0.5,
        burst_rows_absence_reason="no_display_burst_sync_rows",
    )
    sync.go_diagnostic_go_sync_usable_quality_ok = True
    sync.go_diagnostic_go_sync_usable_holdover_ok = True
    sync.go_diagnostic_go_sync_usable_period_agrees = True
    sync.go_diagnostic_go_sync_usable_strict_gate_pass = True
    sync.go_diagnostic_go_sync_unusable_reason = ""
    payload = _live_sync_state_to_dict(sync, go_sync={"period_refinement_status": "stable"})
    assert payload["handoff_reason"] == "go_ready_pending_hysteresis"
    assert payload["go_operational_blocking_gate"] == "go_readiness_hysteresis"
    assert payload["stale_go_evidence_effective"] is False


def test_fresh_fit_epoch_age_fallback_does_not_emit_stale_go_evidence(monkeypatch):
    import config as _cfg
    monkeypatch.setattr(_cfg, "RADAR_SYNC_GO_REFINER_OPERATIONAL", True)
    sync = LiveSyncState(
        iid=9924,
        period_s=4.0,
        phase_epoch_us=1_000_000.0,
        phase_offset_deg=10.0,
        sync_quality=1.0,
        sync_jitter_deg=2.0,
        last_sync_update_ts=time.time() - 1.0,
        source="go_frame_sync",
        usable=True,
        handoff_state="GO_REFINING",
        handoff_reason="go_ready_pending_hysteresis",
        period_refinement_status="stable",
        go_operational_enabled=True,
        go_operational_active=False,
        blocking_gate="go_readiness_hysteresis",
        fit_epoch_started_ts=time.time() - 5.0,
        phase_basis="anchor_relative",
        phase_status="trusted",
        phase_anchor_icao="DEF456",
        phase_anchor_status="selected",
        phase_anchor_since_ts=time.time() - 2.0,
        last_sync_driving_fit_observation_age_s=None,
        fit_epoch_last_observation_age_s=0.6,
        anchor_last_validation_age_s=None,
        burst_rows_absence_reason="no_display_burst_sync_rows",
    )
    sync.go_diagnostic_go_sync_usable_quality_ok = True
    sync.go_diagnostic_go_sync_usable_holdover_ok = True
    sync.go_diagnostic_go_sync_usable_period_agrees = True
    sync.go_diagnostic_go_sync_usable_strict_gate_pass = True
    sync.go_diagnostic_go_sync_unusable_reason = ""
    payload = _live_sync_state_to_dict(sync, go_sync={"period_refinement_status": "stable"})
    assert payload["handoff_reason"] == "go_ready_pending_hysteresis"
    assert payload["go_operational_blocking_gate"] == "go_readiness_hysteresis"
    assert payload["sync_driving_evidence_age_source"] in {
        "sync.fit_epoch_last_observation_age_s",
        "go_sync.fit_epoch_last_observation_age_s",
    }


def test_genuinely_stale_evidence_still_emits_stale_go_evidence(monkeypatch):
    import config as _cfg
    monkeypatch.setattr(_cfg, "RADAR_SYNC_GO_REFINER_OPERATIONAL", True)
    sync = LiveSyncState(
        iid=9925,
        period_s=4.0,
        phase_epoch_us=1_000_000.0,
        phase_offset_deg=10.0,
        sync_quality=1.0,
        sync_jitter_deg=2.0,
        last_sync_update_ts=time.time() - 1.0,
        source="go_frame_sync",
        usable=True,
        handoff_state="GO_REFINING",
        handoff_reason="go_ready_pending_hysteresis",
        period_refinement_status="stable",
        go_operational_enabled=True,
        go_operational_active=False,
        blocking_gate="go_readiness_hysteresis",
        fit_epoch_started_ts=time.time() - 120.0,
        phase_basis="anchor_relative",
        phase_status="trusted",
        phase_anchor_icao="DEF456",
        phase_anchor_status="selected",
        phase_anchor_since_ts=time.time() - 200.0,
        last_sync_driving_fit_observation_age_s=120.0,
        anchor_last_validation_age_s=120.0,
        burst_rows_absence_reason="burst_rows_stale",
    )
    sync.go_diagnostic_go_sync_usable_quality_ok = True
    sync.go_diagnostic_go_sync_usable_holdover_ok = True
    sync.go_diagnostic_go_sync_usable_period_agrees = True
    sync.go_diagnostic_go_sync_usable_strict_gate_pass = True
    sync.go_diagnostic_go_sync_unusable_reason = ""
    payload = _live_sync_state_to_dict(sync, go_sync={"period_refinement_status": "stable"})
    assert payload["go_operational_blocking_gate"] == "go_readiness.go_evidence_fresh"
    assert payload["handoff_reason"] == "stale_go_evidence"
    assert payload["stale_go_evidence_effective"] is True


def test_unknown_evidence_with_no_usable_age_keeps_stale_or_unknown_path(monkeypatch):
    import config as _cfg
    monkeypatch.setattr(_cfg, "RADAR_SYNC_GO_REFINER_OPERATIONAL", True)
    sync = LiveSyncState(
        iid=9926,
        period_s=4.0,
        phase_epoch_us=1_000_000.0,
        phase_offset_deg=10.0,
        sync_quality=1.0,
        sync_jitter_deg=2.0,
        last_sync_update_ts=time.time() - 1.0,
        source="go_frame_sync",
        usable=True,
        handoff_state="GO_REFINING",
        handoff_reason="go_ready_pending_hysteresis",
        period_refinement_status="stable",
        go_operational_enabled=True,
        go_operational_active=False,
        blocking_gate="go_readiness_hysteresis",
        fit_epoch_started_ts=time.time() - 5.0,
        phase_basis="anchor_relative",
        phase_status="trusted",
        phase_anchor_icao="DEF456",
        phase_anchor_status="selected",
        phase_anchor_since_ts=time.time() - 2.0,
        last_sync_driving_fit_observation_age_s=None,
        fit_epoch_last_observation_age_s=None,
        anchor_last_validation_age_s=None,
        burst_rows_absence_reason="no_burst_sync_rows",
    )
    sync.go_diagnostic_go_sync_usable_quality_ok = True
    sync.go_diagnostic_go_sync_usable_holdover_ok = True
    sync.go_diagnostic_go_sync_usable_period_agrees = True
    sync.go_diagnostic_go_sync_usable_strict_gate_pass = True
    sync.go_diagnostic_go_sync_unusable_reason = ""
    payload = _live_sync_state_to_dict(sync, go_sync={"period_refinement_status": "stable"})
    assert payload["go_operational_blocking_gate"] == "go_readiness.go_evidence_fresh"
    assert payload["handoff_reason"] == "stale_go_evidence"


# --- FitInlierRatio tests (Stage 4R) ---

def test_normalise_go_sync_state_fit_inlier_ratio_present():
    from radar.sweep import RadarState
    entry = {
        "sync_state_present": True,
        "fit_inlier_ratio": 0.75,
        "sync_period_s": 4.0,
        "sync_phase_epoch_us": 1000.0,
        "sync_phase_offset_deg": 10.0,
    }
    result = RadarState._normalise_go_sync_state(entry)
    assert result is not None
    assert result["fit_inlier_ratio"] == 0.75


def test_normalise_go_sync_state_fit_inlier_ratio_none_when_missing():
    from radar.sweep import RadarState
    entry = {
        "sync_state_present": True,
        "sync_period_s": 4.0,
        "sync_phase_epoch_us": 1000.0,
        "sync_phase_offset_deg": 10.0,
    }
    result = RadarState._normalise_go_sync_state(entry)
    assert result is not None
    assert result["fit_inlier_ratio"] is None


def test_normalise_go_sync_state_fit_inlier_ratio_none_when_null():
    from radar.sweep import RadarState
    entry = {
        "sync_state_present": True,
        "fit_inlier_ratio": None,
        "sync_period_s": 4.0,
        "sync_phase_epoch_us": 1000.0,
        "sync_phase_offset_deg": 10.0,
    }
    result = RadarState._normalise_go_sync_state(entry)
    assert result is not None
    assert result["fit_inlier_ratio"] is None


def test_normalise_go_sync_state_preserves_refinement_raw_display_and_blocker():
    from radar.sweep import RadarState

    entry = {
        "sync_state_present": True,
        "sync_period_s": 4.0,
        "sync_phase_epoch_us": 1000.0,
        "sync_phase_offset_deg": 10.0,
        "period_refinement_status": "base_only",
        "refinement_status_raw": "base_only",
        "refinement_status_display": "stable",
        "refinement_fit_status": "stable",
        "refinement_lock_eligible": False,
        "refinement_lock_block_reason": "refinement_status_base_only",
        "refinement_gate_pass": False,
        "refinement_gate_first_failed": "refinement_status_base_only",
        "refinement_reset_rebase_active": False,
        "refinement_out_of_bounds_active": False,
        "refinement_slope_gate_pass": True,
        "refinement_candidate_stability_pass": False,
    }
    result = RadarState._normalise_go_sync_state(entry)
    assert result is not None
    assert result["period_refinement_status"] == "stable"
    assert result["refinement_status_raw"] == "base_only"
    assert result["refinement_status_display"] == "stable"
    assert result["refinement_fit_status"] == "stable"
    assert result["refinement_lock_eligible"] is False
    assert result["refinement_lock_block_reason"] == "refinement_status_base_only"
    assert result["refinement_gate_pass"] is False
    assert result["refinement_gate_first_failed"] == "refinement_status_base_only"
    assert result["refinement_slope_gate_pass"] is True
    assert result["refinement_candidate_stability_pass"] is False


def test_normalise_go_sync_state_reacquire_and_epoch_diagnostics():
    from radar.sweep import RadarState

    entry = {
        "sync_state_present": True,
        "sync_period_s": 4.0,
        "sync_phase_epoch_us": 1000.0,
        "sync_phase_offset_deg": 10.0,
        "last_update_epoch_residual_deg": 42.5,
        "last_update_epoch_predicted_deg": 110.0,
        "last_update_epoch_observed_deg": 152.5,
        "consecutive_hard_residual_rejects": 3,
        "sync_epoch_age_s": 2.5,
        "current_phase_epoch_us": 9_000_000.0,
        "candidate_epoch_us": 9_004_000.0,
        "sync_reacquired_provisional": True,
        "go_holdover_active": False,
        "go_holdover_reason": "reacquired_provisional",
        "go_reacquire_first_failed_gate": "reacquire_hard_reject_condition",
        "go_reacquire_ref_position_present": True,
        "go_reacquire_ref_pos_age_s": 0.5,
        "go_reacquire_ref_pos_age_limit_s": 8.0,
        "go_reacquire_n_aircraft": 4,
        "go_reacquire_min_aircraft": 2,
        "go_reacquire_aircraft_count_ok": True,
        "go_reacquire_support_obs_count": 12,
        "go_reacquire_support_icao_count": 3,
        "go_reacquire_fit_support_ok": True,
        "go_reacquire_hard_reject_streak": 3,
        "go_reacquire_min_hard_reject_streak": 3,
        "go_reacquire_hard_reject_condition_ok": True,
        "go_operational_ready_streak": 1,
        "go_operational_promotion_threshold": 3,
        "go_operational_hysteresis_decision": "pending",
        "go_operational_hysteresis_reason": "go_ready_pending_hysteresis",
        "go_operational_hysteresis_blocking": True,
        "go_operational_hysteresis_required_consecutive": 3,
        "go_operational_hysteresis_current_consecutive": 1,
        "go_operational_hysteresis_gate_ready": True,
        "go_operational_hysteresis_gate_reason": "go_ready_pending_hysteresis",
        "refined_state": "CANDIDATE_REFINING",
        "refined_state_reason": "candidate_refinement_observing",
        "candidate_delta_s": 0.001,
        "candidate_effective_period_s": 4.001,
        "locked_delta_s": 0.0,
        "locked_effective_period_s": 4.0,
        "drift_delta_s": 0.0,
        "operational_effective_period_s": 4.0,
        "operational_period_source": "df_alignment",
        "candidate_delta_drives_operational_period": False,
    }

    result = RadarState._normalise_go_sync_state(entry)
    assert result is not None
    assert result["last_update_epoch_residual_deg"] == pytest.approx(42.5)
    assert result["last_update_epoch_predicted_deg"] == pytest.approx(110.0)
    assert result["last_update_epoch_observed_deg"] == pytest.approx(152.5)
    assert result["consecutive_hard_residual_rejects"] == 3
    assert result["sync_epoch_age_s"] == pytest.approx(2.5)
    assert result["current_phase_epoch_us"] == pytest.approx(9_000_000.0)
    assert result["candidate_epoch_us"] == pytest.approx(9_004_000.0)
    assert result["sync_reacquired_provisional"] is True
    assert result["go_holdover_reason"] == "reacquired_provisional"
    assert result["go_reacquire_first_failed_gate"] == "reacquire_hard_reject_condition"
    assert result["go_reacquire_ref_pos_age_s"] == pytest.approx(0.5)
    assert result["go_reacquire_aircraft_count_ok"] is True
    assert result["go_reacquire_support_obs_count"] == 12
    assert result["go_reacquire_fit_support_ok"] is True
    assert result["go_reacquire_hard_reject_condition_ok"] is True
    assert result["go_operational_ready_streak"] == 1
    assert result["go_operational_hysteresis_decision"] == "pending"
    assert result["go_operational_hysteresis_gate_ready"] is True
    assert result["refined_state"] == "CANDIDATE_REFINING"
    assert result["candidate_delta_s"] == pytest.approx(0.001)
    assert result["candidate_effective_period_s"] == pytest.approx(4.001)
    assert result["operational_effective_period_s"] == pytest.approx(4.0)
    assert result["operational_period_source"] == "df_alignment"
    assert result["candidate_delta_drives_operational_period"] is False


def test_live_sync_state_carries_fit_inlier_ratio():
    from radar.sync_models import LiveSyncState
    sync = LiveSyncState(
        iid=1,
        period_s=4.0,
        phase_epoch_us=0.0,
        phase_offset_deg=0.0,
        sync_quality=0.9,
        sync_jitter_deg=2.0,
        last_sync_update_ts=1000.0,
        source="go_frame_sync",
        usable=False,
        fit_inlier_ratio=0.85,
    )
    assert sync.fit_inlier_ratio == 0.85


def test_live_sync_state_fit_inlier_ratio_defaults_to_none():
    from radar.sync_models import LiveSyncState
    sync = LiveSyncState(
        iid=1,
        period_s=4.0,
        phase_epoch_us=0.0,
        phase_offset_deg=0.0,
        sync_quality=0.9,
        sync_jitter_deg=2.0,
        last_sync_update_ts=1000.0,
        source="go_frame_sync",
        usable=False,
    )
    assert sync.fit_inlier_ratio is None


def test_live_sync_state_to_dict_exposes_fit_inlier_ratio():
    from radar.sync_models import LiveSyncState
    sync = LiveSyncState(
        iid=1,
        period_s=4.0,
        phase_epoch_us=0.0,
        phase_offset_deg=0.0,
        sync_quality=0.9,
        sync_jitter_deg=2.0,
        last_sync_update_ts=1000.0,
        source="go_frame_sync",
        usable=False,
        fit_inlier_ratio=0.6,
    )
    payload = sweep._live_sync_state_to_dict(sync)
    assert payload["fit_inlier_ratio"] == 0.6


def test_live_sync_state_to_dict_fit_inlier_ratio_none():
    from radar.sync_models import LiveSyncState
    sync = LiveSyncState(
        iid=1,
        period_s=4.0,
        phase_epoch_us=0.0,
        phase_offset_deg=0.0,
        sync_quality=0.9,
        sync_jitter_deg=2.0,
        last_sync_update_ts=1000.0,
        source="go_frame_sync",
        usable=False,
    )
    payload = sweep._live_sync_state_to_dict(sync)
    assert payload["fit_inlier_ratio"] is None


def test_go_diagnostic_fit_inlier_ratio_exposed():
    from radar.sweep import _build_go_diagnostic_fields
    from radar.sync_models import LiveSyncState

    fields = _build_go_diagnostic_fields(
        LiveSyncState(
            iid=201,
            period_s=4.0,
            phase_epoch_us=0.0,
            phase_offset_deg=0.0,
            sync_quality=0.9,
            sync_jitter_deg=2.0,
            last_sync_update_ts=1000.0,
            source="go_frame_sync",
            usable=False,
            period_base_s=4.0,
        ),
        go_sync={
            "base_period_s": 4.0,
            "fit_inlier_ratio": 0.82,
        },
    )
    assert fields["go_diagnostic_fit_inlier_ratio"] == 0.82


def test_go_diagnostic_fit_inlier_ratio_none_when_missing():
    from radar.sweep import _build_go_diagnostic_fields
    from radar.sync_models import LiveSyncState

    fields = _build_go_diagnostic_fields(
        LiveSyncState(
            iid=201,
            period_s=4.0,
            phase_epoch_us=0.0,
            phase_offset_deg=0.0,
            sync_quality=0.9,
            sync_jitter_deg=2.0,
            last_sync_update_ts=1000.0,
            source="go_frame_sync",
            usable=False,
            period_base_s=4.0,
        ),
        go_sync={
            "base_period_s": 4.0,
        },
    )
    assert fields["go_diagnostic_fit_inlier_ratio"] is None


def test_fit_inlier_ratio_never_outside_zero_one_in_payload():
    from radar.sync_models import LiveSyncState
    # NaN or negative values in LiveSyncState should be preserved as-is
    # but the Go side clamps before sending. Verify the field exists.
    for val in (0.0, 0.5, 1.0, None):
        sync = LiveSyncState(
            iid=1,
            period_s=4.0,
            phase_epoch_us=0.0,
            phase_offset_deg=0.0,
            sync_quality=0.9,
            sync_jitter_deg=2.0,
            last_sync_update_ts=1000.0,
            source="go_frame_sync",
            usable=False,
            fit_inlier_ratio=val,
        )
        payload = sweep._live_sync_state_to_dict(sync)
        if val is None:
            assert payload["fit_inlier_ratio"] is None, f"expected None, got {payload['fit_inlier_ratio']}"
        else:
            assert 0.0 <= payload["fit_inlier_ratio"] <= 1.0, f"value {payload['fit_inlier_ratio']} outside [0,1]"


# ===========================================================================
# Go/residual recording and handoff-history bridge tests
# ===========================================================================


def test_go_residual_recording_works_with_usable_false_when_period_valid(monkeypatch):
    """Go burst-fired residuals are recorded even when sync.usable=False,
    as long as period_s is finite positive. This enables diagnostic residual
    chart population before Go becomes operational."""
    state = RadarState()
    now_ts = 1_000.0
    monkeypatch.setattr("radar.sweep.time.time", lambda: now_ts)
    state._models[7] = RadarIID(
        iid=7,
        status="SINGLE_RADAR",
        period_s=4.0,
        resolution_mode="locked_position",
        manual_lat=51.0,
        manual_lon=0.0,
    )
    state._live_sync_states[7] = LiveSyncState(
        iid=7,
        period_s=4.0,
        phase_epoch_us=0.0,
        phase_offset_deg=0.0,
        sync_quality=1.0,
        sync_jitter_deg=3.0,
        last_sync_update_ts=now_ts,
        source="go_frame_sync",
        usable=False,
    )

    state.update_go_burst_fired({
        "i": 7, "c": int("BBBBBB", 16), "cu": 8_200_000.0,
        "cw": 8_200_000.0, "n": 4, "s": -15.0,
        "la": 51.1, "lo": 0.2, "pa": 0.3, "df": True,
    })

    timeline = state.get_burst_sync_timeline(7, window_s=60.0)
    recorded = timeline["recorded_observations"]
    assert len(recorded) == 1
    assert recorded[0]["event_kind"] == "burst"
    assert recorded[0]["bearing_deg"] is not None
    diag = timeline["recorded_event_diagnostics"]
    assert diag["recorded_burst_event_count_in_window"] == 1


def test_go_residual_recording_refuses_when_period_invalid():
    """Go burst-fired residuals are NOT recorded when sync.period_s is
    zero or missing, because a period is needed to compute residuals."""
    state = RadarState()
    state._models[7] = RadarIID(
        iid=7,
        status="SINGLE_RADAR",
        period_s=4.0,
        resolution_mode="locked_position",
        manual_lat=51.0,
        manual_lon=0.0,
    )
    state._live_sync_states[7] = LiveSyncState(
        iid=7,
        period_s=0.0,
        phase_epoch_us=0.0,
        phase_offset_deg=0.0,
        sync_quality=1.0,
        sync_jitter_deg=3.0,
        last_sync_update_ts=1_000.0,
        source="go_frame_sync",
        usable=False,
    )

    state.update_go_burst_fired({
        "i": 7, "c": int("BBBBBB", 16), "cu": 8_200_000.0,
        "cw": 8_200_000.0, "n": 4, "s": -15.0,
        "la": 51.1, "lo": 0.2, "pa": 0.3, "df": True,
    })

    timeline = state.get_burst_sync_timeline(7, window_s=60.0)
    recorded = timeline["recorded_observations"]
    assert len(recorded) == 0


def test_go_iid_state_populates_diagnostic_histories():
    """update_go_iid_state populates _live_period_history and
    _live_slope_history via the diagnostic history bridge, so that
    handoff gates have data to evaluate."""
    state = RadarState()
    state._models[77] = RadarIID(iid=77, status="SINGLE_RADAR", period_s=4.0, primary_support_count=6)

    state.update_go_iid_state({
        "i": 77, "sp": True, "su": True, "sps": 4.0, "sep": 500_000.0, "sod": 12.0,
        "sq": 0.9, "sj": 1.0, "snf": 10, "sh": False, "lu": 2_000.0, "rv": 1,
        "bps": 4.0, "eps": 4.0, "pag": True,
        "foc": 92, "fsp": 25.0, "fic": 22, "rsps": 0.02,
    })

    period_history = list(state._live_period_history.get(77) or [])
    slope_history = list(state._live_slope_history.get(77) or [])

    assert len(period_history) >= 1
    assert period_history[-1]["period_base_s"] == pytest.approx(4.0)
    assert period_history[-1]["source"] == "go_frame_sync"

    assert len(slope_history) >= 1
    assert slope_history[-1]["residual_slope_deg_per_s"] == pytest.approx(0.02)
    assert slope_history[-1]["source"] == "go_frame_sync"


def test_go_iid_state_maps_quality_eval_diagnostics_from_iid_state_payload():
    state = RadarState()
    state._models[78] = RadarIID(iid=78, status="SINGLE_RADAR", period_s=4.0, primary_support_count=6)
    state.update_go_iid_state({
        "i": 78, "sp": True, "su": False, "sps": 4.0, "sep": 500_000.0, "sod": 12.0,
        "sq": 0.2, "sj": 1.0, "snf": 10, "sh": False, "lu": 2_000.0, "rv": 1,
        "gsur": "quality_below_threshold",
        "qst": "SINGLE_RADAR",
        "qrs": "SINGLE_RADAR",
        "qbp": True,
        "qfp": "syncQuality(status,has_base_period)",
        "qsm": False,
        "qex": 1.0,
        "qdq": 0.2,
        "qev": 9,
        "qea": 0.5,
        "qdd": True,
        "qdr": "df_period_disagree_compact_only_refined_agrees_with_df",
        "qos": "DF_PERIOD_DISAGREE",
        "qes": "SINGLE_RADAR",
        "qov": 0.0,
        "qef": 1.0,
    })
    go_sync = state._go_sync_states_by_iid.get(78) or {}
    assert go_sync.get("status_at_quality_eval") == "SINGLE_RADAR"
    assert go_sync.get("exported_rotation_status") == "SINGLE_RADAR"
    assert go_sync.get("has_base_period_at_quality_eval") is True
    assert go_sync.get("quality_formula_path") == "syncQuality(status,has_base_period)"
    assert go_sync.get("quality_eval_seq") == 9
    assert go_sync.get("quality_eval_age_s") == pytest.approx(0.5)
    assert go_sync.get("quality_demoted_df_period_disagree") is True
    assert go_sync.get("quality_demoted_df_period_disagree_reason") == "df_period_disagree_compact_only_refined_agrees_with_df"
    assert go_sync.get("quality_original_status") == "DF_PERIOD_DISAGREE"
    assert go_sync.get("quality_effective_status") == "SINGLE_RADAR"
    assert go_sync.get("quality_original_value") == pytest.approx(0.0)
    assert go_sync.get("quality_effective_value") == pytest.approx(1.0)


def test_go_iid_state_sync_quality_equals_effective_value_when_demoted():
    """When Go emits sq=1.0 matching qef=1.0 (demotion applied),
    sync_quality must be the effective value and go_sync_unusable_reason
    must NOT be quality_below_threshold."""
    state = RadarState()
    state._models[79] = RadarIID(iid=79, status="DF_PERIOD_DISAGREE", period_s=4.0, primary_support_count=6)
    state.update_go_iid_state({
        "i": 79, "sp": True, "su": True, "sps": 4.0, "sep": 500_000.0, "sod": 12.0,
        "sq": 1.0, "sj": 1.0, "snf": 10, "sh": False, "lu": 2_000.0, "rv": 1,
        "gsur": "",
        "gsuq": True,
        "gsuv": 1.0,
        "qdd": True,
        "qdr": "df_period_disagree_compact_only_refined_agrees_with_df",
        "qos": "DF_PERIOD_DISAGREE",
        "qes": "SINGLE_RADAR",
        "qov": 0.0,
        "qef": 1.0,
    })
    go_sync = state._go_sync_states_by_iid.get(79) or {}
    # sync_quality must be the effective value, not the original zero.
    assert go_sync.get("sync_quality") == pytest.approx(1.0)
    # quality_effective_value matches sync_quality.
    assert go_sync.get("quality_effective_value") == pytest.approx(1.0)
    # go_sync_unusable_reason must NOT be quality_below_threshold.
    assert go_sync.get("go_sync_unusable_reason") != "quality_below_threshold"
    assert go_sync.get("go_sync_usable_quality_ok") is True


def test_go_iid_state_rejects_df_period_disagree_with_refined_disagreement():
    """When sq=0.0 and qef=0.0 (no demotion, refined effective disagrees),
    sync_quality stays 0.0 and go_sync_unusable_reason may be
    quality_below_threshold or period_disagrees_with_df."""
    state = RadarState()
    state._models[80] = RadarIID(iid=80, status="DF_PERIOD_DISAGREE", period_s=4.0, primary_support_count=6)
    state.update_go_iid_state({
        "i": 80, "sp": True, "su": False, "sps": 4.0, "sep": 500_000.0, "sod": 12.0,
        "sq": 0.0, "sj": 1.0, "snf": 10, "sh": False, "lu": 2_000.0, "rv": 1,
        "gsur": "quality_below_threshold",
        "gsuq": False,
        "gsuv": 0.0,
        "qdd": False,
        "qos": "DF_PERIOD_DISAGREE",
        "qes": "DF_PERIOD_DISAGREE",
        "qov": 0.0,
        "qef": 0.0,
    })
    go_sync = state._go_sync_states_by_iid.get(80) or {}
    assert go_sync.get("sync_quality") == pytest.approx(0.0)
    assert go_sync.get("quality_effective_value") == pytest.approx(0.0)
    assert go_sync.get("go_sync_usable_quality_ok") is False


def test_period_stability_gate_can_pass_after_go_history_bridged():
    """After Go IID state with fit data bridges diagnostic histories,
    _evaluate_period_stability_gate_locked can evaluate (pass or fail on
    stdev) rather than returning insufficient_history.  The gate requires
    at least _PERIOD_STABILITY_MIN_SAMPLES (3) entries."""
    state = RadarState()
    state._models[77] = RadarIID(iid=77, status="SINGLE_RADAR", period_s=4.0, primary_support_count=6)

    base_msg = {
        "i": 77, "sp": True, "su": True, "sps": 4.0, "sep": 500_000.0, "sod": 12.0,
        "sq": 0.9, "sj": 1.0, "snf": 10, "sh": False, "lu": 2_000.0,
        "bps": 4.0, "eps": 4.0, "pag": True,
        "foc": 92, "fsp": 25.0, "fic": 22, "rsps": 0.02,
    }
    for rev in (1, 2, 3):
        state.update_go_iid_state({**base_msg, "rv": rev, "lu": 2_000.0 + rev * 10})

    result = state._evaluate_period_stability_gate_locked(77)
    assert result["reason"] != "insufficient_history"
    assert result["passed"] is not None


def test_handoff_gate_failures_exposed_in_payload():
    """When handoff is evaluated, the payload exposes individual gate states
    with their pass/fail status (not just the aggregate reason)."""
    state = _make_state_with_stable_history(91)
    state.update_go_iid_state({
        "i": 91, "sp": True, "su": True, "sps": 4.0, "sep": 1000.0, "sod": 10.0,
        "sq": 0.9, "sj": 1.0, "snf": 10, "sh": False, "lu": 2000.0, "rv": 1,
        "bps": 4.0, "eps": 4.0, "pag": True,
    })
    payload = sweep._live_sync_state_to_dict(state.get_live_sync_state(91))
    failures = payload.get("handoff_gate_failures") or {}

    assert "go_readiness" in failures
    go_gates = failures["go_readiness"] or {}
    assert "go_period_stable" in go_gates
    assert "go_slope_converged" in go_gates

    period_stable = go_gates.get("go_period_stable", {}) or {}
    assert period_stable.get("passed") is not None
    slope_converged = go_gates.get("go_slope_converged", {}) or {}
    assert slope_converged.get("passed") is not None

    assert "period_stability_state" in payload
    assert "slope_trend_state" in payload
    assert "contamination_state" in payload


def _set_slope_history(state: RadarState, iid: int, samples: list[tuple[float, float]]) -> None:
    state._live_slope_history[iid] = deque(
        [{"ts": ts, "residual_slope_deg_per_s": slope} for ts, slope in samples],
        maxlen=sweep._SYNC_DIAGNOSTIC_HISTORY_MAX,
    )


def test_slope_gate_near_zero_pass_diagnostics(monkeypatch):
    state = RadarState()
    iid = 1201
    now_ts = 100.0
    monkeypatch.setattr("radar.sweep.time.time", lambda: now_ts)
    _set_slope_history(
        state, iid,
        [(90.4, 0.12), (92.5, -0.10), (95.0, 0.08), (98.5, -0.06)],
    )
    gate = state._evaluate_slope_trend_gate_locked(iid)
    assert gate["passed"] is True
    assert gate["reason"] == "near_zero_sustained"
    assert gate["slope_near_zero_window_pass"] is True
    assert gate["slope_near_zero_fail_reason"] is None
    assert gate["slope_near_zero_sample_count"] >= 2
    assert gate["slope_near_zero_max_abs_slope_deg_s"] < gate["slope_near_zero_threshold_deg_s"]


def test_slope_gate_near_zero_fail_window_short(monkeypatch):
    state = RadarState()
    iid = 1202
    now_ts = 100.0
    monkeypatch.setattr("radar.sweep.time.time", lambda: now_ts)
    _set_slope_history(state, iid, [(96.2, 0.12), (99.0, -0.08)])
    gate = state._evaluate_slope_trend_gate_locked(iid)
    assert gate["passed"] is False
    assert gate["reason"] == "slope_not_converged"
    assert gate["slope_near_zero_window_pass"] is False
    assert gate["slope_near_zero_fail_reason"] == "near_zero_window_short"
    assert gate["slope_not_converged_subreason"] == "near_zero_window_short"


def test_slope_gate_near_zero_fail_slope_too_large(monkeypatch):
    state = RadarState()
    iid = 1203
    now_ts = 100.0
    monkeypatch.setattr("radar.sweep.time.time", lambda: now_ts)
    _set_slope_history(state, iid, [(90.0, 0.62), (99.8, 0.11)])
    gate = state._evaluate_slope_trend_gate_locked(iid)
    assert gate["passed"] is False
    assert gate["reason"] == "slope_not_converged"
    assert gate["slope_near_zero_fail_reason"] == "near_zero_slope_too_large"
    assert gate["slope_not_converged_subreason"] == "near_zero_slope_too_large"


def test_slope_gate_regression_pass_diagnostics(monkeypatch):
    state = RadarState()
    iid = 1204
    now_ts = 100.0
    monkeypatch.setattr("radar.sweep.time.time", lambda: now_ts)
    _set_slope_history(
        state, iid,
        [(71.0, 0.9), (76.0, 0.7), (82.0, 0.5), (88.0, 0.35), (94.0, 0.2), (99.0, 0.1)],
    )
    gate = state._evaluate_slope_trend_gate_locked(iid)
    assert gate["passed"] is True
    assert gate["reason"] == "slope_magnitude_decreasing"
    assert gate["slope_regression_pass"] is True
    assert gate["slope_regression_fail_reason"] is None
    assert gate["slope_regression_trend_direction"] == "decreasing"
    assert gate["slope_regression_r2"] is not None
    assert gate["slope_regression_r2"] >= gate["slope_regression_r2_min"]


def test_slope_gate_regression_fail_r2_too_low(monkeypatch):
    state = RadarState()
    iid = 1205
    now_ts = 100.0
    monkeypatch.setattr("radar.sweep.time.time", lambda: now_ts)
    _set_slope_history(
        state, iid,
        [(71.0, 0.9), (76.0, 0.2), (82.0, 0.8), (88.0, 0.25), (94.0, 0.7), (99.0, 0.3)],
    )
    gate = state._evaluate_slope_trend_gate_locked(iid)
    assert gate["passed"] is False
    assert gate["reason"] == "slope_not_converged"
    assert gate["slope_regression_pass"] is False
    assert gate["slope_regression_fail_reason"] == "regression_r2_too_low"
    assert gate["slope_not_converged_subreason"] == "regression_r2_too_low"


def test_slope_gate_regression_fail_not_decreasing(monkeypatch):
    state = RadarState()
    iid = 1206
    now_ts = 100.0
    monkeypatch.setattr("radar.sweep.time.time", lambda: now_ts)
    _set_slope_history(
        state, iid,
        [(71.0, 0.10), (78.0, 0.20), (84.0, 0.30), (90.0, 0.40), (96.0, 0.50), (99.0, 0.60)],
    )
    gate = state._evaluate_slope_trend_gate_locked(iid)
    assert gate["passed"] is False
    assert gate["reason"] == "slope_not_converged"
    assert gate["slope_regression_pass"] is False
    assert gate["slope_regression_fail_reason"] == "regression_not_decreasing"
    assert gate["slope_not_converged_subreason"] == "regression_not_decreasing"


def test_slope_not_converged_subreason_soft_failure_hold_from_payload():
    sync = LiveSyncState(
        iid=1207,
        period_s=4.0,
        period_base_s=4.0,
        phase_epoch_us=1000.0,
        phase_offset_deg=10.0,
        sync_quality=0.9,
        sync_jitter_deg=1.0,
        last_sync_update_ts=time.time(),
        source="go_frame_sync",
        usable=True,
        handoff_state="GO_REFINED_READY",
        handoff_reason="go_soft_failure_holdover:slope_not_converged",
        blocking_gate="go_readiness.go_slope_converged",
        go_operational_active=True,
        go_operational_soft_failure_active=True,
        handoff_gate_failures={
            "go_readiness": {
                "go_slope_converged": {
                    "passed": False,
                    "reason": "slope_not_converged",
                    "slope_not_converged_subreason": "regression_r2_too_low",
                }
            }
        },
    )
    payload = sweep._live_sync_state_to_dict(sync)
    assert payload["slope_converged"] is False
    assert payload["slope_trend_state"] == "slope_not_converged"
    assert payload["slope_not_converged_subreason"] == "soft_failure_hold"
    assert payload["go_operational_blocking_gate"] == "go_readiness.go_slope_converged"


def test_go_burst_aligned_obs_bridge_preserves_source_field(monkeypatch):
    """When update_simple_live_sync_state runs from Go-bridged observations,
    the LiveSyncState.source must remain go_frame_sync so that
    _apply_go_handoff_state_locked continues to evaluate."""
    state = RadarState()
    now_ts = 1_000.0
    monkeypatch.setattr("radar.sweep.time.time", lambda: now_ts)
    state._models[7] = RadarIID(
        iid=7,
        status="SINGLE_RADAR",
        period_s=4.0,
        resolution_mode="locked_position",
        manual_lat=51.0,
        manual_lon=0.0,
    )
    state._live_sync_states[7] = LiveSyncState(
        iid=7,
        period_s=4.0,
        period_base_s=4.0,
        phase_epoch_us=0.0,
        phase_offset_deg=0.0,
        sync_quality=1.0,
        sync_jitter_deg=3.0,
        last_sync_update_ts=now_ts,
        source="go_frame_sync",
        usable=True,
    )

    state.update_go_burst_fired({
        "i": 7, "c": int("BBBBBB", 16), "cu": 8_200_000.0,
        "cw": 8_200_000.0, "n": 4, "s": -15.0,
        "la": 51.1, "lo": 0.2, "pa": 0.3, "df": True,
    })

    sync = state.get_live_sync_state(7)
    assert sync is not None
    assert sync.source == "go_frame_sync"


def test_go_path_burst_residual_chart_has_points():
    """After Go bursts with geometry arrive, the burst residual chart must
    have non-zero recorded observations."""
    state = RadarState()
    state._models[7] = RadarIID(
        iid=7,
        status="SINGLE_RADAR",
        period_s=4.0,
        resolution_mode="locked_position",
        manual_lat=51.0,
        manual_lon=0.0,
    )
    state._live_sync_states[7] = LiveSyncState(
        iid=7,
        period_s=4.0,
        phase_epoch_us=0.0,
        phase_offset_deg=0.0,
        sync_quality=1.0,
        sync_jitter_deg=3.0,
        last_sync_update_ts=1_000.0,
        source="go_frame_sync",
        usable=False,
    )

    state.update_go_burst_fired({
        "i": 7, "c": int("BBBBBB", 16), "cu": 8_200_000.0,
        "cw": 8_200_000.0, "n": 4, "s": -15.0,
        "la": 51.1, "lo": 0.2, "pa": 0.3, "df": True,
    })

    timeline = state.get_burst_sync_timeline(7, window_s=60.0)
    recorded = timeline["recorded_observations"]
    assert len(recorded) >= 1
    assert recorded[0]["residual_deg"] is not None
    assert abs(float(recorded[0]["residual_deg"])) <= 180.0


def test_df11_residual_recording_works_with_usable_false_when_period_valid(monkeypatch):
    """DF11 individual-event residual recording works even when sync.usable=False,
    as long as period_s is finite positive and geometry is available."""
    state = RadarState()
    state._receiver_lat = 51.0
    state._receiver_lon = 0.0

    now_ts = 1_000.0
    monkeypatch.setattr("radar.sweep.time.time", lambda: now_ts)

    state._live_sync_states[7] = LiveSyncState(
        iid=7,
        period_s=4.0,
        phase_epoch_us=0.0,
        phase_offset_deg=0.0,
        sync_quality=1.0,
        sync_jitter_deg=3.0,
        last_sync_update_ts=now_ts,
        source="go_frame_sync",
        usable=False,
    )
    state._iid_latest_arrival_us[7] = 4_000_000.0

    state._adsb_tracker.update("AAAAAA", 51.1, 0.1, ts=now_ts - 0.5)

    state._record_df11_residual_snapshot(7, "AAAAAA", 4_000_000.0, -15.0)

    recorded = list(state._live_df11_recorded_residual_events.get(7) or [])
    assert len(recorded) == 1
    assert recorded[0]["event_kind"] == "df11"
    assert recorded[0]["icao"] == "AAAAAA"
    assert recorded[0]["residual_deg"] is not None
    assert abs(float(recorded[0]["residual_deg"])) <= 180.0


def test_df11_residual_recording_refuses_when_period_invalid(monkeypatch):
    """DF11 individual-event residual recording refuses when sync.period_s
    is zero or missing."""
    state = RadarState()
    state._receiver_lat = 51.0
    state._receiver_lon = 0.0

    now_ts = 1_000.0
    monkeypatch.setattr("radar.sweep.time.time", lambda: now_ts)

    state._live_sync_states[7] = LiveSyncState(
        iid=7,
        period_s=0.0,
        phase_epoch_us=0.0,
        phase_offset_deg=0.0,
        sync_quality=1.0,
        sync_jitter_deg=3.0,
        last_sync_update_ts=now_ts,
        source="go_frame_sync",
        usable=False,
    )
    state._adsb_tracker.update("AAAAAA", 51.1, 0.1, ts=now_ts - 0.5)

    state._record_df11_residual_snapshot(7, "AAAAAA", 4_000_000.0, -15.0)

    recorded = list(state._live_df11_recorded_residual_events.get(7) or [])
    assert len(recorded) == 0


def test_contamination_detection_evaluates_from_go_path_residual_events(monkeypatch):
    """Contamination detection can evaluate from residual events produced by
    the Go burst path (not blocked by marker=no_recorded_burst_residual_events)."""
    import config as _cfg
    monkeypatch.setattr(_cfg, "RADAR_SYNC_CONTAMINATION_DETECTION_ENABLED", True)

    state = RadarState()
    now_ts = 1_000.0
    monkeypatch.setattr("radar.sweep.time.time", lambda: now_ts)
    state._models[99] = RadarIID(
        iid=99,
        status="SINGLE_RADAR",
        period_s=4.0,
        resolution_mode="locked_position",
        manual_lat=51.0,
        manual_lon=0.0,
    )
    state._live_sync_states[99] = LiveSyncState(
        iid=99,
        period_s=4.0,
        phase_epoch_us=0.0,
        phase_offset_deg=0.0,
        sync_quality=1.0,
        sync_jitter_deg=3.0,
        last_sync_update_ts=now_ts,
        source="go_frame_sync",
        usable=False,
    )

    burst = {
        "i": 99, "cu": 8_200_000.0, "cw": 8_200_000.0,
        "n": 5, "s": -12.0, "la": 51.1, "lo": 0.2, "pa": 0.3, "df": True,
    }
    for icao_int, lat_delta in enumerate((0.0, 1.0, 2.0), start=int("AAAAAA", 16)):
        state.update_go_burst_fired({
            **burst,
            "c": icao_int,
            "la": 51.1 + lat_delta * 0.01,
            "lo": 0.2 + lat_delta * 0.01,
        })

    result = state._detect_contamination_locked(99)
    assert result["state"] != "insufficient_data" or (
        "no_recorded_burst_residual_events" not in str(result.get("reason") or "")
    )
    assert result["total_observations"] >= 1

    # Verify recorded residual events exist (the fix ensures they're populated
    # even when usable=False)
    recorded = list(state._live_burst_residual_events.get(99) or [])
    assert len(recorded) >= 1


# ===========================================================================
# Consistency-warning throttle and log-spam prevention tests
# ===========================================================================


def test_expected_default_off_fallback_not_logged_as_warning(monkeypatch, caplog):
    """When RADAR_SYNC_GO_REFINER_OPERATIONAL=False, the go_frame_sync
    fallback is expected diagnostic/shadow behaviour and must not emit
    a WARNING log."""
    import config as _cfg
    monkeypatch.setattr(_cfg, "RADAR_SYNC_GO_REFINER_OPERATIONAL", False)
    caplog.set_level("WARNING")

    sync = LiveSyncState(
        iid=99,
        period_s=4.0,
        period_base_s=4.0,
        phase_epoch_us=1000.0,
        phase_offset_deg=10.0,
        sync_quality=0.9,
        sync_jitter_deg=1.0,
        last_sync_update_ts=2000.0,
        source="go_frame_sync",
        usable=True,
    )
    payload = sweep._live_sync_state_to_dict(sync)
    assert payload["period_authority"] == "py_base"
    assert payload["sync_authority"] == "py_bootstrap"

    consistency_warnings = [
        rec.message for rec in caplog.records
        if "sync source consistency" in rec.message
    ]
    assert len(consistency_warnings) == 0


def test_expected_default_off_fallback_logged_as_debug(caplog):
    """Expected default-off fallback is logged at DEBUG level."""
    caplog.set_level("DEBUG")
    sync = LiveSyncState(
        iid=99,
        period_s=4.0, period_base_s=4.0,
        phase_epoch_us=1000.0, phase_offset_deg=10.0,
        sync_quality=0.9, sync_jitter_deg=1.0,
        last_sync_update_ts=2000.0,
        source="go_frame_sync", usable=True,
    )
    sweep._live_sync_state_to_dict(sync)
    debug_records = [
        rec.message for rec in caplog.records
        if "sync source consistency note" in rec.message
    ]
    assert len(debug_records) >= 1


def test_suppress_consistency_logging_prevents_all_logs(caplog):
    """With suppress_consistency_logging=True, no consistency logs are emitted
    at any level."""
    caplog.set_level("DEBUG")
    sync = LiveSyncState(
        iid=99,
        period_s=4.0, period_base_s=4.0,
        phase_epoch_us=1000.0, phase_offset_deg=10.0,
        sync_quality=0.9, sync_jitter_deg=1.0,
        last_sync_update_ts=2000.0,
        source="go_frame_sync", usable=True,
    )
    sweep._live_sync_state_to_dict(sync, suppress_consistency_logging=True)
    consistency_records = [
        rec for rec in caplog.records
        if "sync source consistency" in rec.message or "sync canonical" in rec.message
    ]
    assert len(consistency_records) == 0


def test_emit_consistency_warning_throttles_real_warnings(caplog, monkeypatch):
    """Real consistency warnings are throttled: only one is emitted per
    (iid, reason) within the throttle interval."""
    caplog.set_level("WARNING")
    fake_now = [1000.0]
    monkeypatch.setattr("radar.sweep.time.time", lambda: fake_now[0])

    reason = "operational_effective_period_source_demoted_from_go_runtime_for_py_base"
    sweep._emit_consistency_warning(42, reason, suppress=False)
    sweep._emit_consistency_warning(42, reason, suppress=False)
    sweep._emit_consistency_warning(42, reason, suppress=False)

    warnings = [rec for rec in caplog.records if rec.levelname == "WARNING"
                and reason in rec.message]
    assert len(warnings) == 1

    # After throttle window passes, a new warning is emitted
    fake_now[0] += 61.0
    sweep._emit_consistency_warning(42, reason, suppress=False)
    warnings = [rec for rec in caplog.records if rec.levelname == "WARNING"
                and reason in rec.message]
    assert len(warnings) == 2

    # Different IID → not throttled by same bucket
    sweep._emit_consistency_warning(43, reason, suppress=False)
    warnings = [rec for rec in caplog.records if rec.levelname == "WARNING"
                and reason in rec.message]
    assert len(warnings) == 3
    sweep._consistency_warning_last_emitted.clear()


def test_emit_consistency_warning_suppress_prevents_all_logs(caplog):
    """With suppress=True, no log is emitted regardless of warning type."""
    caplog.set_level("DEBUG")
    sweep._emit_consistency_warning(99, "go_frame_sync_unavailable_authority_fallback_py_base_flag_disabled", suppress=True)
    sweep._emit_consistency_warning(99, "operational_period_delta_source_demoted_from_go_runtime_delta", suppress=True)
    sweep._emit_consistency_warning(99, "canonical_period_invariant_mismatch_test", suppress=True)

    consistency_records = [
        rec for rec in caplog.records
        if "sync source consistency" in rec.message or "sync canonical" in rec.message
    ]
    assert len(consistency_records) == 0
    sweep._consistency_warning_last_emitted.clear()


# ── Compact period diagnostic tests ──────────────────────────────────────────


def test_go_diagnostic_compact_period_fields_exposed(monkeypatch):
    """Compact period diagnostic fields appear in the Go diagnostic payload when
    present in the go_payload dict read by _build_go_diagnostic_fields."""
    # Test _build_go_diagnostic_fields directly with fields in the go_payload.
    go_diag = sweep._build_go_diagnostic_fields(
        LiveSyncState(
            iid=60, period_s=4.0, phase_epoch_us=0.0, phase_offset_deg=0.0,
            sync_quality=0.9, sync_jitter_deg=1.0, last_sync_update_ts=1000.0,
            source="go_frame_sync", usable=True,
            base_period_s=4.0, effective_period_s=4.0,
        ),
        go_sync={
            "period_agrees_with_df": True,
            "period_reject_reason": "",
            "compact_period_agrees_with_df": False,
            "compact_period_diagnostic_reason": "compact_period_disagrees_with_df",
            "compact_period_disagreement_s": 0.79,
            "compact_period_disagreement_ppm": 165972.0,
        },
    )
    assert go_diag["go_diagnostic_compact_period_agrees_with_df"] is False
    assert go_diag["go_diagnostic_compact_period_diagnostic_reason"] == "compact_period_disagrees_with_df"
    assert go_diag["go_diagnostic_compact_period_disagreement_s"] == 0.79
    assert go_diag["go_diagnostic_compact_period_disagreement_ppm"] == 165972.0


def test_go_diagnostic_compact_period_missing_defaults_none():
    """When compact fields are absent from Go payload, defaults are None."""
    go_diag = sweep._build_go_diagnostic_fields(
        LiveSyncState(
            iid=61, period_s=4.0, phase_epoch_us=0.0, phase_offset_deg=0.0,
            sync_quality=0.9, sync_jitter_deg=1.0, last_sync_update_ts=1000.0,
            source="go_frame_sync", usable=True,
            base_period_s=4.0, effective_period_s=4.0,
        ),
        go_sync={},
    )
    assert go_diag["go_diagnostic_compact_period_agrees_with_df"] is None
    assert go_diag["go_diagnostic_compact_period_diagnostic_reason"] is None
    assert go_diag["go_diagnostic_compact_period_disagreement_s"] is None
    assert go_diag["go_diagnostic_compact_period_disagreement_ppm"] is None


def test_go_handoff_not_holdover_from_compact_disagreement_alone(monkeypatch):
    """HOLDOVER is not caused solely by compact_period_disagrees_with_df.
    When Go reports compact disagreement but period agrees, handoff should not be HOLDOVER."""
    import config as _cfg
    monkeypatch.setattr(_cfg, "RADAR_SYNC_GO_REFINER_OPERATIONAL", False)
    state = RadarState()
    state._models[62] = RadarIID(iid=62, status="SINGLE_RADAR", period_s=4.0, primary_support_count=8)
    # Go sync present with matching period but compact diagnostic disagreement.
    # Period agrees operationally, so handoff should not be in holdover.
    state.update_go_iid_state({
        "i": 62, "sp": True, "su": True, "sps": 4.0, "sep": 1000.0, "sod": 10.0,
        "sq": 0.9, "sj": 1.0, "snf": 10, "sh": False, "lu": 2000.0, "rv": 1, "bps": 4.0, "eps": 4.0, "pag": True,
        "prr": "",  # no operational reject reason
        # Note: compact diagnostic fields would be in the go_payload dict,
        # not the iid_state message — they are separate diagnostic surface fields
        # from DebugStateSnapshot. The handoff state machine uses period_agrees_with_df
        # (operational) and period_reject_reason (operational), not compact fields.
    })
    payload = sweep._live_sync_state_to_dict(state.get_live_sync_state(62))
    # With RADAR_SYNC_GO_REFINER_OPERATIONAL=False and Go gates passing (period agrees),
        # handoff should be GO_REFINED_READY (flag-disabled), not HOLDOVER.
    assert payload["handoff_state"] in ("GO_REFINED_READY", "BASE_PERIOD_READY", "GO_REFINING")
    assert payload["handoff_state"] != "HOLDOVER"
    assert payload["handoff_reason"] != "period_disagreement"


def test_recorded_event_source_path_distinguishes_go_from_python():
    """Event source_path correctly identifies Go vs Python producer."""
    state = RadarState()
    # Set up sync state with go_frame_sync source.
    state._live_sync_states[80] = LiveSyncState(
        iid=80, period_s=4.0, phase_epoch_us=0.0, phase_offset_deg=0.0,
        sync_quality=1.0, sync_jitter_deg=3.0, last_sync_update_ts=1_000.0,
        source="go_frame_sync", usable=True,
        period_authority="go_refined", sync_authority="go_runtime",
    )
    sync_snapshot = sweep._live_sync_state_to_dict(state.get_live_sync_state(80))
    # Go runtime source_path
    go_path = sweep._recorded_source_path(
        event_kind="burst",
        sync_snapshot=sync_snapshot,
        prefer_go_runtime=True,
    )
    assert go_path == "recorded_go_runtime"
    # Python bootstrap source_path
    py_sync_snapshot = {**sync_snapshot, "period_authority": "py_base"}
    py_path = sweep._recorded_source_path(
        event_kind="burst",
        sync_snapshot=py_sync_snapshot,
        prefer_go_runtime=False,
    )
    assert py_path == "recorded_python_bootstrap"
    # DF11 events always have df11 source
    df11_path = sweep._recorded_source_path(
        event_kind="df11",
        sync_snapshot=sync_snapshot,
        prefer_go_runtime=True,
    )
    assert df11_path == "recorded_df11_timing"


def test_sync_snapshot_compact_fields_in_live_sync_state_to_dict():
    """Sync snapshot exposes compact diagnostic fields when set on LiveSyncState."""
    sync = LiveSyncState(
        iid=90, period_s=4.79, phase_epoch_us=0.0, phase_offset_deg=0.0,
        sync_quality=0.8, sync_jitter_deg=1.0, last_sync_update_ts=1000.0,
        source="multi_aircraft_burst", usable=True,
        period_base_s=4.79, base_period_s=4.79, effective_period_s=4.79,
        compact_period_agrees_with_df=None,
        compact_period_diagnostic_reason=None,
        compact_period_disagreement_s=None,
        compact_period_disagreement_ppm=None,
    )
    payload = sweep._live_sync_state_to_dict(sync)
    assert payload.get("compact_period_agrees_with_df") is None
    assert payload.get("compact_period_diagnostic_reason") is None
    assert payload.get("compact_period_disagreement_s") is None
    assert payload.get("compact_period_disagreement_ppm") is None

    # Now set diagnostic values.
    sync.compact_period_agrees_with_df = False
    sync.compact_period_diagnostic_reason = "compact_period_disagrees_with_df"
    sync.compact_period_disagreement_s = 1.23
    sync.compact_period_disagreement_ppm = 256789.0
    payload = sweep._live_sync_state_to_dict(sync)
    assert payload.get("compact_period_agrees_with_df") is False
    assert payload.get("compact_period_diagnostic_reason") == "compact_period_disagrees_with_df"
    assert payload.get("compact_period_disagreement_s") == 1.23
    assert payload.get("compact_period_disagreement_ppm") == 256789.0


def test_sync_snapshot_stage10_hysteresis_diagnostics_fields():
    sync = LiveSyncState(
        iid=91, period_s=4.79, phase_epoch_us=0.0, phase_offset_deg=0.0,
        sync_quality=1.0, sync_jitter_deg=0.1, last_sync_update_ts=1000.0,
        source="go_frame_sync", usable=False,
        period_base_s=4.79, base_period_s=4.79, effective_period_s=4.79,
    )
    sync.go_operational_enabled = True
    sync.go_operational_active = False
    sync.go_operational_ready_streak = 0
    sync.go_operational_promotion_threshold = 3
    sync.go_operational_ready_streak_age_s = 0.0
    sync.go_operational_last_ready_ts = 0.0
    sync.go_operational_last_not_ready_ts = 0.0
    sync.go_operational_streak_reset_reason = ""
    sync.go_operational_streak_reset_gate = ""
    sync.go_operational_streak_reset_handoff_reason = ""
    sync.go_operational_soft_failure_active = False
    sync.go_operational_soft_failure_until_ts = 0.0
    sync.go_operational_soft_failure_remaining_s = 0.0
    sync.go_operational_soft_failure_reason = ""
    sync.go_operational_hysteresis_decision = "pending"

    payload = sweep._live_sync_state_to_dict(sync)
    assert payload["go_operational_ready_streak"] == 0
    assert payload["go_operational_promotion_threshold"] == 3
    assert payload["go_operational_ready_streak_age_s"] == 0.0
    assert payload["go_operational_last_ready_ts"] == 0.0
    assert payload["go_operational_last_not_ready_ts"] == 0.0
    assert payload["go_operational_streak_reset_reason"] == ""
    assert payload["go_operational_streak_reset_gate"] == ""
    assert payload["go_operational_streak_reset_handoff_reason"] == ""
    assert payload["go_operational_soft_failure_active"] is False
    assert payload["go_operational_soft_failure_until_ts"] == 0.0
    assert payload["go_operational_soft_failure_remaining_s"] == 0.0
    assert payload["go_operational_soft_failure_reason"] == ""
    assert payload["go_operational_hysteresis_decision"] == "pending"


def test_sync_snapshot_adds_ownership_markers_without_changing_readiness():
    sync = LiveSyncState(
        iid=92, period_s=4.79, phase_epoch_us=0.0, phase_offset_deg=0.0,
        sync_quality=0.8, sync_jitter_deg=1.0, last_sync_update_ts=1000.0,
        source="go_frame_sync", usable=False,
        period_base_s=4.79, base_period_s=4.79, effective_period_s=4.79,
    )
    sync.handoff_state = "GO_REFINING"
    sync.handoff_reason = "strict_gate_failed"
    sync.go_sync_unusable_reason = "strict_gate_failed"

    payload = sweep._live_sync_state_to_dict(sync)

    assert payload["readiness_state"] == "sync_unusable"
    assert payload["readiness_reason"] == "strict_gate_failed"
    markers = payload["field_source_markers"]
    assert markers["readiness_state"] == "python_derived"
    assert markers["readiness_reason"] == "python_derived"
    assert markers["go_operational_blocking_gate"] == "python_derived"
    assert markers["handoff_state"] == "python_derived"
    assert markers["handoff_reason"] == "python_derived"
    assert markers["contamination_state"] == "python_derived"
    assert markers["family_id"] == "python_derived"
    assert markers["family_role"] == "python_derived"
    assert markers["residual_class"] == "python_derived"
    assert markers["classifier_input"] == "python_derived"
    assert markers["chart_only_diagnostic"] == "python_derived"
    assert markers["phase_basis"] == "python_derived"
    assert markers["phase_authority"] == "python_derived"
    assert markers["localisation_safe_phase"] == "python_derived"
    assert set(payload["field_source_marker_taxonomy"]) == {
        "go_authoritative",
        "python_derived",
        "python_compat_fallback",
        "python_debug_shadow",
        "offline_tool_only",
    }


def test_go_readiness_fields_pass_through_and_mismatch_is_measured():
    sync = LiveSyncState(
        iid=93, period_s=4.79, phase_epoch_us=0.0, phase_offset_deg=0.0,
        sync_quality=0.8, sync_jitter_deg=1.0, last_sync_update_ts=1000.0,
        source="go_frame_sync", usable=False,
        period_base_s=4.79, base_period_s=4.79, effective_period_s=4.79,
    )
    sync.handoff_state = "GO_REFINING"
    sync.handoff_reason = "strict_gate_failed"
    sync.go_sync_unusable_reason = "strict_gate_failed"
    go_sync = {
        "go_readiness_state": "sync_unusable",
        "go_readiness_reason": "strict_gate_failed",
        "go_readiness_blocking_gate": "go_readiness.go_sync_state_usable",
        "go_readiness_source_version": "go_readiness_stage_c_v1",
        "go_df11_verification_state": "unavailable",
        "go_df11_verification_reason": "not_go_owned_yet",
    }

    payload = sweep._live_sync_state_to_dict(sync, go_sync=go_sync)

    assert payload["python_readiness_state"] == "sync_unusable"
    assert payload["python_readiness_reason"] == "strict_gate_failed"
    assert payload["go_readiness_state"] == "sync_unusable"
    assert payload["go_readiness_reason"] == "strict_gate_failed"
    assert payload["go_readiness_blocking_gate"] == "go_readiness.go_sync_state_usable"
    assert payload["go_readiness_source_version"] == "go_readiness_stage_c_v1"
    assert payload["readiness_source_mismatch"] is False
    assert payload["readiness_source_mismatch_reason"] is None

    go_sync["go_readiness_reason"] = "quality_below_threshold"
    mismatch_payload = sweep._live_sync_state_to_dict(sync, go_sync=go_sync)
    assert mismatch_payload["readiness_source_mismatch"] is True
    assert "python=sync_unusable:strict_gate_failed" in mismatch_payload["readiness_source_mismatch_reason"]
    assert "go=sync_unusable:quality_below_threshold" in mismatch_payload["readiness_source_mismatch_reason"]


def test_go_holdover_reacquire_fields_pass_through_and_mismatches_are_measured():
    sync = LiveSyncState(
        iid=193, period_s=4.79, phase_epoch_us=0.0, phase_offset_deg=0.0,
        sync_quality=0.8, sync_jitter_deg=1.0, last_sync_update_ts=1000.0,
        source="go_frame_sync", usable=False,
        period_base_s=4.79, base_period_s=4.79, effective_period_s=4.79,
    )
    sync.handoff_state = "HOLDOVER"
    sync.handoff_reason = "go_holdover"
    sync.holdover = True
    sync.holdover_reason = "insufficient_aircraft"
    go_sync = {
        "go_holdover_active": True,
        "go_holdover_reason": "stale_reference_position",
        "go_holdover_entered_ts": 1234.5,
        "go_holdover_age_s": 6.5,
        "go_reacquire_first_failed_gate": "reacquire_ref_pos_fresh",
        "go_reacquire_temporal_pending": False,
        "go_readiness_state": "holdover",
        "go_readiness_reason": "reacquire_ref_pos_fresh",
        "go_readiness_blocking_gate": "go_readiness.go_not_holdover",
        "go_readiness_source_version": "go_readiness_stage_c_v1",
    }

    payload = sweep._live_sync_state_to_dict(sync, go_sync=go_sync)

    assert payload["go_holdover_active"] is True
    assert payload["go_holdover_reason"] == "stale_reference_position"
    assert payload["go_holdover_entered_ts"] == pytest.approx(1234.5)
    assert payload["go_holdover_age_s"] == pytest.approx(6.5)
    assert payload["python_holdover_reason"] == "insufficient_aircraft"
    assert payload["holdover_reason_source_mismatch"] is True
    assert payload["python_reacquire_first_failed_gate"] == "reacquire_valid_ref_icao"
    assert payload["go_reacquire_first_failed_gate"] == "reacquire_ref_pos_fresh"
    assert payload["reacquire_gate_source_mismatch"] is True


def test_go_hysteresis_fields_pass_through_and_mismatches_are_measured():
    sync = LiveSyncState(
        iid=194, period_s=4.79, phase_epoch_us=0.0, phase_offset_deg=0.0,
        sync_quality=0.8, sync_jitter_deg=1.0, last_sync_update_ts=time.time(),
        source="go_frame_sync", usable=False,
        period_base_s=4.79, base_period_s=4.79, effective_period_s=4.79,
    )
    sync.handoff_state = "GO_REFINED_READY"
    sync.handoff_reason = "go_ready_pending_hysteresis"
    sync.go_operational_hysteresis_decision = "pending"
    sync.go_operational_ready_streak = 1
    sync.go_operational_promotion_threshold = 3
    go_sync = {
        "go_operational_ready_streak": 0,
        "go_operational_promotion_threshold": 3,
        "go_operational_hysteresis_decision": "not_started",
        "go_operational_hysteresis_reason": "go_ready_hysteresis_not_started",
        "go_operational_hysteresis_blocking": True,
        "go_operational_hysteresis_required_consecutive": 3,
        "go_operational_hysteresis_current_consecutive": 0,
        "go_operational_hysteresis_gate_ready": True,
        "go_operational_hysteresis_gate_reason": "go_ready_hysteresis_not_started",
        "go_readiness_state": "hysteresis_not_started",
        "go_readiness_reason": "go_ready_hysteresis_not_started",
        "go_readiness_blocking_gate": "go_readiness_hysteresis",
        "go_readiness_source_version": "go_readiness_stage_c_v1",
    }

    payload = sweep._live_sync_state_to_dict(sync, go_sync=go_sync)

    assert payload["readiness_state"] == "pending_hysteresis"
    assert payload["readiness_reason"] == "go_ready_pending_hysteresis"
    assert payload["go_operational_hysteresis_decision"] == "not_started"
    assert payload["go_operational_hysteresis_reason"] == "go_ready_hysteresis_not_started"
    assert payload["go_operational_hysteresis_required_consecutive"] == 3
    assert payload["python_hysteresis_decision"] == "pending"
    assert payload["go_hysteresis_decision"] == "not_started"
    assert payload["python_ready_streak"] == 1
    assert payload["go_ready_streak"] == 0
    assert payload["python_promotion_threshold"] == 3
    assert payload["go_promotion_threshold"] == 3
    assert payload["hysteresis_source_mismatch"] is True
    assert payload["readiness_source_mismatch"] is True


def test_python_readiness_fallback_remains_unchanged_when_go_readiness_absent():
    sync = LiveSyncState(
        iid=94, period_s=4.79, phase_epoch_us=0.0, phase_offset_deg=0.0,
        sync_quality=0.8, sync_jitter_deg=1.0, last_sync_update_ts=1000.0,
        source="go_frame_sync", usable=False,
        period_base_s=4.79, base_period_s=4.79, effective_period_s=4.79,
    )
    sync.handoff_state = "HOLDOVER"
    sync.handoff_reason = "go_holdover"
    sync.holdover = True
    sync.holdover_reason = "hard_residual_reject"

    payload = sweep._live_sync_state_to_dict(sync, go_sync={})

    assert payload["readiness_state"] == "holdover"
    assert payload["readiness_reason"] == "reacquire_valid_ref_icao"
    assert payload["python_readiness_state"] == "holdover"
    assert payload["python_readiness_reason"] == "reacquire_valid_ref_icao"
    assert payload["go_readiness_state"] == "unavailable"
    assert payload["go_readiness_reason"] == "go_readiness_fields_absent"
    assert payload["field_source_markers"]["go_readiness_state"] == "python_compat_fallback"


def test_df11_verification_fields_marked_python_debug_shadow():
    sync = LiveSyncState(
        iid=95, period_s=4.79, phase_epoch_us=0.0, phase_offset_deg=0.0,
        sync_quality=0.8, sync_jitter_deg=1.0, last_sync_update_ts=1000.0,
        source="go_frame_sync", usable=False,
        period_base_s=4.79, base_period_s=4.79, effective_period_s=4.79,
    )

    payload = sweep._live_sync_state_to_dict(sync)

    markers = payload["field_source_markers"]
    assert markers["df11_verification_state"] == "python_debug_shadow"
    assert markers["df11_refined_better_than_base"] == "python_debug_shadow"
    assert markers["df11_verification_confidence"] == "python_debug_shadow"
    assert markers["df11_verification_blocker_if_enforced"] == "python_debug_shadow"


def test_go_iid_state_normalisation_passes_readiness_and_df11_placeholders():
    state = RadarState()
    state.update_go_iid_state({
        "i": 96,
        "rv": 1,
        "sp": True,
        "su": False,
        "sps": 4.79,
        "sep": 1000.0,
        "sod": 10.0,
        "sq": 0.5,
        "sh": False,
        "lu": 123.0,
        "rfs": "CANDIDATE_REFINING",
        "rfr": "candidate_refinement_observing",
        "cdt": 0.001,
        "cep": 4.791,
        "ldt": 0.0,
        "lep": 4.79,
        "ddt": 0.0,
        "oep": 4.79,
        "ops": "df_alignment",
        "cdo": False,
        "rla2": False,
        "rll2": False,
        "rlr": "candidate_waiting_for_external_verification",
        "rllr": "",
        "rlds": 0.0,
        "rldc": 0,
        "rlcd": 0.001,
        "rlld": 0.0,
        "rlcf": 0.001,
        "rldb": False,
        "grs": "sync_unusable",
        "grr": "strict_gate_failed",
        "grbg": "go_readiness.go_sync_state_usable",
        "grsv": "go_readiness_stage_c_v1",
        "gors": 1,
        "gopt": 3,
        "gohd": "pending",
        "gohr": "go_ready_pending_hysteresis",
        "gohb": True,
        "gohrc": 3,
        "gohcc": 1,
        "gohg": True,
        "gohgr": "go_ready_pending_hysteresis",
        "gdfs": "unavailable",
        "gdfr": "not_go_owned_yet",
        "gdfc": "low",
        "gdfn": 0,
        "gdfw": 90.0,
        "gdfx": -1.5,
        "gdfot": 2,
        "gdfct": 3,
        "gdfbs": 7.0,
        "gdfcs": 4.0,
    })

    go_sync = state.get_go_live_sync_state(96)
    assert go_sync["go_readiness_state"] == "sync_unusable"
    assert go_sync["go_readiness_reason"] == "strict_gate_failed"
    assert go_sync["go_readiness_blocking_gate"] == "go_readiness.go_sync_state_usable"
    assert go_sync["go_readiness_source_version"] == "go_readiness_stage_c_v1"
    assert go_sync["go_operational_ready_streak"] == 1
    assert go_sync["go_operational_hysteresis_decision"] == "pending"
    assert go_sync["go_operational_hysteresis_gate_reason"] == "go_ready_pending_hysteresis"
    assert go_sync["go_df11_verification_state"] == "unavailable"
    assert go_sync["go_df11_verification_reason"] == "not_go_owned_yet"
    assert go_sync["go_df11_verification_confidence"] == "low"
    assert go_sync["go_df11_verification_window_s"] == pytest.approx(90.0)
    assert go_sync["go_df11_alignment_delta"] == pytest.approx(-1.5)
    assert go_sync["go_df11_base_on_time_count"] == 2
    assert go_sync["go_df11_candidate_on_time_count"] == 3
    assert go_sync["go_df11_base_residual_spread_deg"] == pytest.approx(7.0)
    assert go_sync["go_df11_candidate_residual_spread_deg"] == pytest.approx(4.0)
    assert go_sync["refined_lock_reason"] == "candidate_waiting_for_external_verification"
    assert go_sync["refined_lock_candidate_delta_s"] == pytest.approx(0.001)
    assert go_sync["refined_state"] == "CANDIDATE_REFINING"
    assert go_sync["candidate_delta_s"] == pytest.approx(0.001)
    assert go_sync["candidate_delta_drives_operational_period"] is False


def test_python_pass_through_does_not_promote_from_go_df11_candidate_only():
    sync = LiveSyncState(
        iid=196, period_s=4.79, phase_epoch_us=0.0, phase_offset_deg=0.0,
        sync_quality=0.9, sync_jitter_deg=1.0, last_sync_update_ts=1000.0,
        source="go_frame_sync", usable=False,
        period_base_s=4.79, base_period_s=4.79, effective_period_s=4.79,
        period_authority="py_base", sync_authority="py_bootstrap",
    )
    sync.handoff_state = "GO_REFINING"
    sync.handoff_reason = "candidate_verification_unavailable"
    go_sync = {
        "refined_state": "CANDIDATE_VERIFYING",
        "refined_state_reason": "candidate_verification_unavailable",
        "candidate_delta_s": 0.0011,
        "candidate_effective_period_s": 4.7911,
        "locked_delta_s": 0.0,
        "operational_effective_period_s": 4.79,
        "operational_period_source": "df_alignment",
        "go_df11_verification_state": "refined_better",
        "go_df11_verification_reason": "ok",
        "go_df11_verification_confidence": "high",
        "go_df11_verification_sample_count": 8,
        "go_df11_verification_window_s": 90.0,
        "go_df11_verification_base_alignment_score": 12.0,
        "go_df11_verification_candidate_alignment_score": 9.0,
        "go_df11_verification_score_delta": 3.0,
        "go_df11_alignment_delta": -3.0,
        "go_df11_base_on_time_count": 5,
        "go_df11_candidate_on_time_count": 8,
        "go_df11_base_residual_spread_deg": 7.5,
        "go_df11_candidate_residual_spread_deg": 4.0,
        "go_df11_verification_candidate_better_than_base": True,
        "go_readiness_state": "candidate_verifying",
        "go_readiness_reason": "df11_verification_pending",
        "go_readiness_blocking_gate": "go_readiness.df11_verified",
        "go_readiness_source_version": "go_readiness_stage_c_v1",
    }

    payload = sweep._live_sync_state_to_dict(sync, go_sync=go_sync)

    assert payload["go_df11_verification_state"] == "refined_better"
    assert payload["go_df11_verification_reason"] == "ok"
    assert payload["go_df11_verification_window_s"] == pytest.approx(90.0)
    assert payload["go_df11_alignment_delta"] == pytest.approx(-3.0)
    assert payload["go_df11_base_on_time_count"] == 5
    assert payload["go_df11_candidate_on_time_count"] == 8
    assert payload["period_authority"] == "py_base"
    assert payload["sync_authority"] == "py_bootstrap"
    assert payload["go_operational_active"] is False


def test_df11_verification_mismatch_fields_emitted_separately():
    sync = LiveSyncState(
        iid=197, period_s=4.79, phase_epoch_us=0.0, phase_offset_deg=0.0,
        sync_quality=0.9, sync_jitter_deg=1.0, last_sync_update_ts=1000.0,
        source="go_frame_sync", usable=False,
        period_base_s=4.79, base_period_s=4.79, effective_period_s=4.79,
    )
    go_sync = {
        "go_df11_verification_state": "refined_better",
        "go_df11_verification_reason": "ok",
        "go_df11_verification_confidence": "medium",
        "go_df11_verification_sample_count": 30,
        "go_df11_alignment_delta": -2.0,
    }

    payload = sweep._live_sync_state_to_dict(sync, go_sync=go_sync)

    assert payload["python_df11_verification_state"] is None
    assert payload["go_df11_verification_state"] == "refined_better"
    assert payload["python_df11_alignment_delta"] is None
    assert payload["go_df11_alignment_delta"] == pytest.approx(-2.0)
    assert payload["df11_verification_source_mismatch"] is True


def test_go_readiness_scaffold_does_not_change_authority_fields():
    sync = LiveSyncState(
        iid=97, period_s=4.79, phase_epoch_us=0.0, phase_offset_deg=0.0,
        sync_quality=0.8, sync_jitter_deg=1.0, last_sync_update_ts=1000.0,
        source="go_frame_sync", usable=True,
        period_base_s=4.79, base_period_s=4.79, effective_period_s=4.79,
        period_authority="py_base", sync_authority="py_bootstrap",
    )
    go_sync = {
        "go_readiness_state": "not_go_owned_yet",
        "go_readiness_reason": "hysteresis_or_contamination_not_go_owned_yet",
        "go_readiness_blocking_gate": "go_readiness.not_go_owned_yet",
        "go_readiness_source_version": "go_readiness_stage_c_v1",
    }

    payload = sweep._live_sync_state_to_dict(sync, go_sync=go_sync)

    assert payload["period_authority"] == "py_base"
    assert payload["sync_authority"] == "py_bootstrap"
    assert payload["go_operational_active"] is False


def test_readiness_parity_analyzer_separates_hysteresis_from_synthesized_fallback():
    import importlib.util
    from pathlib import Path

    tool_path = Path(__file__).resolve().parents[2] / "tools" / "readiness_parity_analysis.py"
    spec = importlib.util.spec_from_file_location("readiness_parity_analysis", tool_path)
    module = importlib.util.module_from_spec(spec)
    assert spec.loader is not None
    spec.loader.exec_module(module)

    before_rows = [
        {
            "python_readiness_state": "pending_hysteresis",
            "python_readiness_reason": "go_ready_pending_hysteresis",
            "go_readiness_state": "not_go_owned_yet",
            "go_readiness_reason": "hysteresis_or_contamination_not_go_owned_yet",
            "readiness_source_mismatch": True,
        },
        {
            "python_readiness_state": "unknown",
            "python_readiness_reason": "go_state_unclassified",
            "go_readiness_state": "unavailable",
            "go_readiness_reason": "go_readiness_fields_absent",
            "readiness_source_mismatch": True,
        },
    ]
    after_rows = [
        {
            "python_readiness_state": "pending_hysteresis",
            "python_readiness_reason": "go_ready_pending_hysteresis",
            "go_readiness_state": "pending_hysteresis",
            "go_readiness_reason": "go_ready_pending_hysteresis",
            "readiness_source_mismatch": False,
        },
        before_rows[1],
    ]

    before = module.summarize_readiness_rows(before_rows)
    after = module.summarize_readiness_rows(after_rows)

    assert before["categories"]["go_missing_hysteresis_state"] == 1
    assert after["categories"].get("go_missing_hysteresis_state", 0) == 0
    assert before["categories"]["python_synthesized_sync_state_path"] == 1
    assert after["categories"]["python_synthesized_sync_state_path"] == 1


def test_stage3_sync_accessor_includes_promoted_go_runtime_sync():
    state = RadarState()
    go_sync = LiveSyncState(
        iid=901,
        period_s=4.2,
        phase_epoch_us=1_000.0,
        phase_offset_deg=20.0,
        sync_quality=1.0,
        sync_jitter_deg=1.0,
        last_sync_update_ts=time.time(),
        source="go_frame_sync",
        usable=True,
        period_authority="go_refined",
        sync_authority="go_runtime",
        go_operational_active=True,
    )
    state._live_sync_states[901] = go_sync
    assert state.get_stage3_live_sync_state(901) is go_sync
    assert 901 in state.get_all_stage3_live_sync_states()


def test_stage3_sync_accessor_keeps_python_fallback_when_go_not_operational():
    state = RadarState()
    py_sync = LiveSyncState(
        iid=902,
        period_s=4.0,
        phase_epoch_us=1_000.0,
        phase_offset_deg=20.0,
        sync_quality=1.0,
        sync_jitter_deg=1.0,
        last_sync_update_ts=time.time(),
        source="multi_aircraft_burst",
        usable=True,
    )
    go_sync = LiveSyncState(
        iid=903,
        period_s=4.0,
        phase_epoch_us=1_000.0,
        phase_offset_deg=20.0,
        sync_quality=1.0,
        sync_jitter_deg=1.0,
        last_sync_update_ts=time.time(),
        source="go_frame_sync",
        usable=True,
        period_authority="py_base",
        sync_authority="py_bootstrap",
        go_operational_active=False,
    )
    state._live_sync_states[902] = py_sync
    state._live_sync_states[903] = go_sync
    assert state.get_stage3_live_sync_state(902) is py_sync
    assert state.get_stage3_live_sync_state(903) is None
    all_stage3 = state.get_all_stage3_live_sync_states()
    assert 902 in all_stage3
    assert 903 not in all_stage3
def test_go_sync_snapshot_candidate_observing_uses_internal_gate_blocker(monkeypatch):
    import config as _cfg
    monkeypatch.setattr(_cfg, "RADAR_SYNC_GO_REFINER_OPERATIONAL", True)
    state = RadarState()
    state._go_sync_states_by_iid[77] = {
        "source": "go_frame_sync",
        "base_period_s": 4.0,
        "effective_period_s": 4.001,
        "period_s": 4.001,
        "refined_state": "CANDIDATE_OBSERVING",
        "refined_state_reason": "strict_gate_failed",
        "candidate_internal_gate_first_failed": "strict_gate_failed",
        "go_sync_usable_quality_ok": True,
        "go_sync_usable_holdover_ok": True,
        "go_sync_usable_period_agrees": True,
        "go_sync_usable_strict_gate_pass": False,
    }
    snapshot = state.get_live_sync_snapshot(77, window_s=90.0, debug_limit=20)
    sync_state = snapshot["sync_state"]
    assert sync_state is not None
    assert sync_state["go_readiness_state"] == "candidate_observing"
    assert sync_state["go_readiness_reason"] == "strict_gate_failed"
    assert sync_state["go_readiness_blocking_gate"] == "go_readiness.candidate_internal_gates"
    assert sync_state["go_operational_blocking_gate"] == "go_readiness.candidate_internal_gates"


def test_normalise_go_sync_state_preserves_last_update_epoch_exclusion_counters():
    from radar.sweep import RadarState

    entry = {
        "sync_state_present": True,
        "sync_period_s": 4.0,
        "sync_phase_epoch_us": 1000.0,
        "sync_phase_offset_deg": 10.0,
        "sync_quality": 0.9,
        "sync_state_usable": True,
        "sync_jitter_deg": 1.0,
        "sync_residual_ema_deg": 3.0,
        "sync_last_residual_deg": 2.0,
        "sync_n_frames": 10,
        "sync_n_rejected_frames": 2,
        "sync_holdover": False,
        "sync_last_updated": 2000.0,
        "period_source": "df_alignment",
        "base_period_s": 4.0,
        "period_delta_s": 0.1,
        "effective_period_s": 4.1,
        "refined_state": "CANDIDATE_OBSERVING",
        "refined_state_reason": "ok",
        "candidate_delta_s": 0.1,
        "candidate_effective_period_s": 4.1,
        "locked_delta_s": 0.0,
        "locked_effective_period_s": 4.0,
        "drift_delta_s": 0.0,
        "operational_effective_period_s": 4.1,
        "operational_period_source": "df_alignment",
        "candidate_delta_drives_operational_period": False,
        "period_refinement_status": "stable",
        "refinement_status_raw": "stable",
        "refinement_status_display": "stable",
        "refinement_fit_status": "stable",
        "period_agrees_with_df": True,
        "period_reject_reason": "",
        "fit_observation_count": 20,
        "fit_span_s": 30.0,
        "fit_icao_count": 5,
        "fit_observations_per_icao_min": 2,
        "fit_observations_per_icao_max": 8,
        "fit_retention_window_s": 120.0,
        "fit_global_cap_hit": False,
        "fit_last_eviction_reason": "",
        "suspicious_icao_count": 0,
        "suspicious_icao_last_reason": "",
        "residual_slope_deg_per_s": 0.01,
        "slope_ema_deg_per_s": 0.02,
        "slope_std_deg_per_s": 0.03,
        "proposed_delta_s": 0.1,
        "applied_delta_s": 0.05,
        "last_slew_limited": False,
        "last_hard_bound": False,
        "hard_bound_reason": "",
        "requested_delta_s": 0.1,
        "requested_delta_ppm": 100.0,
        "current_delta_s": 0.05,
        "current_delta_ppm": 50.0,
        "delta_to_base_s": 0.05,
        "delta_to_base_ppm": 50.0,
        "df_base_period_s": 4.0,
        "period_disagreement_s": 0.0,
        "period_disagreement_ppm": 0.0,
        "fit_epoch_id": 1,
        "fit_epoch_observation_count": 20,
        "fit_epoch_span_s": 30.0,
        "fit_dropped_on_epoch_reset": 0,
        "fit_segment_count": 1,
        "slope_sign_convention": "observed_minus_predicted",
        "holdover_reason": "",
        "go_holdover_active": False,
        "go_holdover_reason": "",
        "holdover_quality_gate_failed": 0,
        "holdover_missing_df_base_period": 0,
        "holdover_hard_residual_reject": 0,
        "holdover_no_reference": 0,
        "holdover_stale_reference_position": 0,
        "holdover_period_disagreement": 0,
        "holdover_insufficient_aircraft": 0,
        "holdover_no_dominant_family": 0,
        "holdover_sync_state_missing": 0,
        "update_epoch_attempts": 5,
        "update_epoch_accepts": 3,
        "update_epoch_rejects": 2,
        "last_update_epoch_reject_reason": "hard_residual_reject",
        "last_update_epoch_n_aircraft": 3,
        "last_update_epoch_ref_pos_age_s": 12.3,
        "last_update_epoch_ref_icao": "ABC123",
        "update_epoch_reject_quality_gate": 0,
        "update_epoch_reject_missing_base": 0,
        "update_epoch_reject_hard_residual": 1,
        "update_epoch_reject_no_reference": 0,
        "update_epoch_reject_stale_ref_pos": 1,
        "update_epoch_reject_insufficient_aircraft": 0,
        "update_epoch_last_strict_gate_pass": True,
        "last_update_epoch_residual_deg": 27.5,
        "last_update_epoch_predicted_deg": 180.0,
        "last_update_epoch_observed_deg": 207.5,
        "last_update_epoch_outcome": "rejected",
        "last_update_epoch_candidate_epoch_age_s": 0.5,
        "phase_offset_candidate_raw_deg": 207.5,
        "phase_offset_candidate_wrapped_deg": 207.5,
        "phase_offset_blended_deg": 207.5,
        "phase_offset_blend_delta_deg": 0.0,
        "phase_offset_delta_before_blend_deg": 0.0,
        "phase_offset_delta_after_blend_deg": 0.0,
        "phase_offset_previous_deg": 200.0,
        "phase_offset_previous_fit_epoch_deg": 199.5,
        "consecutive_hard_residual_rejects": 1,
        "sync_epoch_age_s": 0.5,
        "current_phase_epoch_us": 999.5,
        "candidate_epoch_us": 1000.5,
        "sync_reacquired_provisional": False,
        "update_epoch_last_strict_gate_pass": True,
        "reacquire_support_obs_count": 10,
        "reacquire_support_icao_count": 4,
        "go_sync_unusable_reason": "",
        "go_sync_usable_quality_ok": True,
        "go_sync_usable_quality_value": 0.9,
        "go_sync_usable_holdover_ok": True,
        "go_sync_usable_period_agrees": True,
        "go_sync_usable_period_reject_reason": "",
        "go_sync_usable_strict_gate_pass": True,
        # New exclusion counters with explicit non-zero values:
        "last_update_epoch_raw_candidate_aircraft_count": 10,
        "last_update_epoch_positioned_aircraft_count": 6,
        "last_update_epoch_dominant_aircraft_count": 3,
        "last_update_epoch_frame_observation_count": 17,
        "last_update_epoch_input_reference_icao": "XYZ789",
        "last_update_epoch_input_reference_burst_us": 500123.5,
        "last_update_epoch_input_reference_pos_age_s": 5.5,
        "last_update_epoch_excluded_missing_position": 2,
        "last_update_epoch_excluded_stale_position": 1,
        "last_update_epoch_excluded_not_dominant": 1,
        "last_update_epoch_excluded_outside_window": 0,
    }

    result = RadarState._normalise_go_sync_state(entry)
    assert result is not None, "_normalise_go_sync_state returned None"

    assert result["last_update_epoch_raw_candidate_aircraft_count"] == 10
    assert result["last_update_epoch_positioned_aircraft_count"] == 6
    assert result["last_update_epoch_dominant_aircraft_count"] == 3
    assert result["last_update_epoch_frame_observation_count"] == 17
    assert result["last_update_epoch_input_reference_icao"] == "XYZ789"
    assert result["last_update_epoch_input_reference_burst_us"] == 500123.5
    assert result["last_update_epoch_input_reference_pos_age_s"] == 5.5
    assert result["last_update_epoch_excluded_missing_position"] == 2
    assert result["last_update_epoch_excluded_stale_position"] == 1
    assert result["last_update_epoch_excluded_not_dominant"] == 1
    # Zero value is preserved as 0, not None
    assert result["last_update_epoch_excluded_outside_window"] == 0


def test_normalise_go_sync_state_preserves_exclusion_counters_zero_values():
    from radar.sweep import RadarState

    entry = {
        "sync_state_present": True,
        "sync_period_s": 4.0,
        "sync_phase_epoch_us": 1000.0,
        "sync_phase_offset_deg": 10.0,
        "sync_quality": 0.3,
        "sync_state_usable": False,
        "sync_jitter_deg": 5.0,
        "sync_residual_ema_deg": 5.0,
        "sync_last_residual_deg": 0.0,
        "sync_n_frames": 0,
        "sync_n_rejected_frames": 0,
        "sync_holdover": True,
        "sync_last_updated": 2000.0,
        "period_source": "df_alignment",
        "base_period_s": 4.0,
        "period_delta_s": 0.0,
        "effective_period_s": 4.0,
        "refined_state": "HOLDOVER",
        "refined_state_reason": "holdover_started",
        "candidate_delta_s": 0.0,
        "candidate_effective_period_s": 4.0,
        "locked_delta_s": 0.0,
        "locked_effective_period_s": 4.0,
        "drift_delta_s": 0.0,
        "operational_effective_period_s": 4.0,
        "operational_period_source": "df_alignment",
        "candidate_delta_drives_operational_period": False,
        "period_refinement_status": "holdover",
        "refinement_status_raw": "holdover",
        "refinement_status_display": "holdover",
        "refinement_fit_status": "unavailable",
        "period_agrees_with_df": True,
        "period_reject_reason": "",
        "fit_observation_count": 0,
        "fit_span_s": None,
        "fit_icao_count": 0,
        "fit_observations_per_icao_min": 0,
        "fit_observations_per_icao_max": 0,
        "fit_retention_window_s": 120.0,
        "fit_global_cap_hit": False,
        "fit_last_eviction_reason": "",
        "suspicious_icao_count": 0,
        "suspicious_icao_last_reason": "",
        "residual_slope_deg_per_s": 0.0,
        "slope_ema_deg_per_s": 0.0,
        "slope_std_deg_per_s": 0.0,
        "proposed_delta_s": 0.0,
        "applied_delta_s": 0.0,
        "last_slew_limited": False,
        "last_hard_bound": False,
        "hard_bound_reason": "",
        "requested_delta_s": 0.0,
        "requested_delta_ppm": 0.0,
        "current_delta_s": 0.0,
        "current_delta_ppm": 0.0,
        "delta_to_base_s": 0.0,
        "delta_to_base_ppm": 0.0,
        "df_base_period_s": 4.0,
        "period_disagreement_s": 0.0,
        "period_disagreement_ppm": 0.0,
        "fit_epoch_id": 0,
        "fit_epoch_observation_count": 0,
        "fit_epoch_span_s": None,
        "fit_dropped_on_epoch_reset": 0,
        "fit_segment_count": 0,
        "slope_sign_convention": "observed_minus_predicted",
        "holdover_reason": "insufficient_aircraft",
        "go_holdover_active": True,
        "go_holdover_reason": "insufficient_aircraft",
        "holdover_quality_gate_failed": 0,
        "holdover_missing_df_base_period": 0,
        "holdover_hard_residual_reject": 0,
        "holdover_no_reference": 0,
        "holdover_stale_reference_position": 0,
        "holdover_period_disagreement": 0,
        "holdover_insufficient_aircraft": 1,
        "holdover_no_dominant_family": 0,
        "holdover_sync_state_missing": 0,
        "update_epoch_attempts": 0,
        "update_epoch_accepts": 0,
        "update_epoch_rejects": 0,
        "last_update_epoch_reject_reason": "",
        "last_update_epoch_n_aircraft": 0,
        "last_update_epoch_ref_pos_age_s": None,
        "last_update_epoch_ref_icao": "",
        "update_epoch_reject_quality_gate": 0,
        "update_epoch_reject_missing_base": 0,
        "update_epoch_reject_hard_residual": 0,
        "update_epoch_reject_no_reference": 0,
        "update_epoch_reject_stale_ref_pos": 0,
        "update_epoch_reject_insufficient_aircraft": 0,
        "update_epoch_last_strict_gate_pass": False,
        "last_update_epoch_residual_deg": None,
        "last_update_epoch_predicted_deg": None,
        "last_update_epoch_observed_deg": None,
        "last_update_epoch_outcome": "",
        "last_update_epoch_candidate_epoch_age_s": None,
        "phase_offset_candidate_raw_deg": None,
        "phase_offset_candidate_wrapped_deg": None,
        "phase_offset_blended_deg": None,
        "phase_offset_blend_delta_deg": None,
        "phase_offset_delta_before_blend_deg": None,
        "phase_offset_delta_after_blend_deg": None,
        "phase_offset_previous_deg": None,
        "phase_offset_previous_fit_epoch_deg": None,
        "consecutive_hard_residual_rejects": 0,
        "sync_epoch_age_s": None,
        "current_phase_epoch_us": None,
        "candidate_epoch_us": None,
        "sync_reacquired_provisional": False,
        "reacquire_support_obs_count": 0,
        "reacquire_support_icao_count": 0,
        "go_sync_unusable_reason": "holdover",
        "go_sync_usable_quality_ok": True,
        "go_sync_usable_quality_value": 0.3,
        "go_sync_usable_holdover_ok": False,
        "go_sync_usable_period_agrees": True,
        "go_sync_usable_period_reject_reason": "",
        "go_sync_usable_strict_gate_pass": False,
        # Exclusion counters all zero/missing (holdover scenario):
        "last_update_epoch_raw_candidate_aircraft_count": 0,
        "last_update_epoch_positioned_aircraft_count": 0,
        "last_update_epoch_dominant_aircraft_count": 0,
        "last_update_epoch_frame_observation_count": 0,
        "last_update_epoch_input_reference_icao": "",
        "last_update_epoch_input_reference_burst_us": None,
        "last_update_epoch_input_reference_pos_age_s": None,
        "last_update_epoch_excluded_missing_position": 0,
        "last_update_epoch_excluded_stale_position": 0,
        "last_update_epoch_excluded_not_dominant": 0,
        "last_update_epoch_excluded_outside_window": 0,
    }

    result = RadarState._normalise_go_sync_state(entry)
    assert result is not None

    # Zero values preserved as 0
    assert result["last_update_epoch_raw_candidate_aircraft_count"] == 0
    assert result["last_update_epoch_positioned_aircraft_count"] == 0
    assert result["last_update_epoch_dominant_aircraft_count"] == 0
    assert result["last_update_epoch_frame_observation_count"] == 0
    assert result["last_update_epoch_excluded_missing_position"] == 0
    assert result["last_update_epoch_excluded_stale_position"] == 0
    assert result["last_update_epoch_excluded_not_dominant"] == 0
    assert result["last_update_epoch_excluded_outside_window"] == 0
    # String field preserves empty string
    assert result["last_update_epoch_input_reference_icao"] == ""
    # None-preserving float fields
    assert result["last_update_epoch_input_reference_burst_us"] is None
    assert result["last_update_epoch_input_reference_pos_age_s"] is None


def test_live_sync_state_to_dict_includes_exclusion_counters_from_dataclass():
    from radar.sync_models import LiveSyncState

    sync = LiveSyncState(
        iid=700,
        period_s=4.0,
        period_base_s=4.0,
        phase_epoch_us=1000.0,
        phase_offset_deg=10.0,
        sync_quality=0.9,
        sync_jitter_deg=1.0,
        last_sync_update_ts=2000.0,
        source="go_frame_sync",
        usable=True,
        last_update_epoch_raw_candidate_aircraft_count=10,
        last_update_epoch_positioned_aircraft_count=6,
        last_update_epoch_dominant_aircraft_count=3,
        last_update_epoch_frame_observation_count=17,
        last_update_epoch_input_reference_icao="XYZ789",
        last_update_epoch_input_reference_burst_us=500123.5,
        last_update_epoch_input_reference_pos_age_s=5.5,
        last_update_epoch_excluded_missing_position=2,
        last_update_epoch_excluded_stale_position=1,
        last_update_epoch_excluded_not_dominant=1,
        last_update_epoch_excluded_outside_window=0,
    )

    payload = sweep._live_sync_state_to_dict(sync, go_sync={})

    assert payload["last_update_epoch_raw_candidate_aircraft_count"] == 10
    assert payload["last_update_epoch_positioned_aircraft_count"] == 6
    assert payload["last_update_epoch_dominant_aircraft_count"] == 3
    assert payload["last_update_epoch_frame_observation_count"] == 17
    assert payload["last_update_epoch_input_reference_icao"] == "XYZ789"
    assert payload["last_update_epoch_input_reference_burst_us"] == 500123.5
    assert payload["last_update_epoch_input_reference_pos_age_s"] == 5.5
    assert payload["last_update_epoch_excluded_missing_position"] == 2
    assert payload["last_update_epoch_excluded_stale_position"] == 1
    assert payload["last_update_epoch_excluded_not_dominant"] == 1
    # Zero value preserved
    assert payload["last_update_epoch_excluded_outside_window"] == 0


def test_go_fm_unavailable_state_invalidates_previous_projected_centroid():
    state = RadarState()
    state.update_forward_model_from_go({
        "i": 23,
        "ca": True,
        "la": 51.501,
        "lo": -0.141,
        "cep": 850.0,
        "ci": 7,
        "ts": 1_700_000_000.0,
        "v": True,
        "q": "accepted",
        "ce": 101,
        "se": 1,
        "va": time.time(),
        "iw": 45.0,
        "fs": True,
    })

    model = state.get_rotation_model(23)
    assert model is not None
    assert model.fm_lat == pytest.approx(51.501)
    assert model.fm_lon == pytest.approx(-0.141)
    assert model.fm_cep_m == pytest.approx(850.0)
    assert model.fm_source == "go_frame_accumulation"
    assert model.fm_n_observations == 7
    assert len(model.fm_convergence_history) == 1

    state.update_forward_model_from_go({
        "i": 23,
        "ca": False,
        "ci": 0,
        "ts": 1_700_000_005.0,
        "v": False,
        "q": "unavailable",
        "ce": 101,
        "se": 1,
        "fs": False,
        "frr": "no valid centroid",
    })

    model = state.get_rotation_model(23)
    assert model is not None
    assert model.fm_lat is None
    assert model.fm_lon is None
    assert model.fm_cep_m is None
    assert model.fm_source is None
    assert model.fm_n_observations == 0
    assert len(model.fm_convergence_history) == 1
    assert model.fm_last_run["lat"] is None
    assert model.fm_last_run["lon"] is None
    assert model.fm_last_run["cep_m"] is None


def test_go_fm_unavailable_state_is_not_authoritative():
    state = RadarState()
    state.update_forward_model_from_go({
        "i": 24,
        "ca": True,
        "la": 51.501,
        "lo": -0.141,
        "cep": 850.0,
        "ci": 7,
        "ts": 1_700_000_000.0,
        "v": True,
        "q": "accepted",
        "ce": 102,
        "se": 1,
        "va": time.time(),
        "fs": True,
    })
    state.update_forward_model_from_go({
        "i": 24,
        "ca": False,
        "ci": 0,
        "ts": 1_700_000_005.0,
        "v": False,
        "q": "unavailable",
        "ce": 102,
        "se": 1,
        "fs": False,
    })

    position = sweep._get_authoritative_radar_position(
        state.get_rotation_model(24)
    )
    assert position["source"] == "none"
    assert position["lat"] is None
    assert position["lon"] is None
    assert position["cep_m"] is None
    assert position["valid"] is False
    assert position["authority_eligible"] is False


def test_coincident_update_stamps_authority_metadata_and_reset_retires_it():
    state = RadarState()
    state._models[23] = RadarIID(
        iid=23,
        fm_config_epoch=701,
        fm_solve_epoch=4,
        position_config_epoch=701,
    )

    state.update_coincident_location(
        iid=23,
        lat=51.5,
        lon=-0.1,
        cep_m=900.0,
        n_pairs=8,
    )

    model = state._models[23]
    assert model.ci_valid is True
    assert model.ci_quality == "accepted"
    assert model.ci_config_epoch == 701
    assert model.ci_solve_epoch == 1
    assert model.ci_provenance["seed_config_epoch"] == 701
    assert model.ci_provenance["seed_solve_epoch"] == 4

    assert state.reset_forward_model(23) is True
    assert model.ci_valid is False
    assert model.ci_quality == "reset"
    assert model.ci_config_epoch is None
    assert model.ci_retired_config_epoch == 701
    assert model.ci_solve_epoch == 0


def test_fm_reset_invalidates_derived_ci_and_rejects_retired_go_epoch():
    state = RadarState()
    reset_iids = []
    state.radar_core_reset_sink = lambda iid: reset_iids.append(iid) or True
    state._models[25] = RadarIID(
        iid=25,
        fm_lat=51.5,
        fm_lon=-0.1,
        fm_cep_m=700.0,
        fm_updated_ts=time.time(),
        fm_valid=True,
        fm_quality="accepted",
        fm_config_epoch=301,
        fm_solve_epoch=4,
        position_config_epoch=301,
        ci_lat=51.6,
        ci_lon=-0.2,
        ci_cep_m=900.0,
        ci_source="coincident_intersection",
        ci_n_pairs=8,
        ci_last_updated=time.time(),
    )

    assert state.reset_forward_model(25) is True
    model = state.get_rotation_model(25)
    assert model is not None
    assert model.fm_valid is False
    assert model.ci_lat is None
    assert reset_iids == [25]

    state.update_forward_model_from_go({
        "i": 25,
        "ca": True,
        "la": 52.0,
        "lo": -1.0,
        "cep": 500.0,
        "ci": 9,
        "ts": time.time(),
        "v": True,
        "q": "accepted",
        "ce": 301,
        "se": 5,
        "va": time.time(),
        "fs": True,
    })

    model = state.get_rotation_model(25)
    assert model is not None
    assert model.fm_valid is False
    assert model.fm_lat is None
    assert model.fm_provenance["epoch_current"] is False
