import asyncio
import os
import sys
import time
from collections import deque
from types import SimpleNamespace

import pytest

sys.path.insert(0, os.path.dirname(os.path.dirname(__file__)))

from radar import api as radar_api
from radar.models import BurstRecord, RadarIID, ReferenceAircraftInfo, SweepFrame, SweepFrameObservation
from radar.sweep import AlignedBurstSyncObs, LiveSyncState, RadarState


def _fm_authority_metadata(epoch: int = 1) -> dict:
    return {
        "fm_updated_ts": time.time(),
        "fm_valid": True,
        "fm_quality": "accepted",
        "fm_config_epoch": epoch,
        "fm_solve_epoch": 1,
        "position_config_epoch": epoch,
    }


def test_get_iids_reports_per_iid_last_seen_from_event_times():
    state = RadarState()
    state._burst_records[10] = deque([
        BurstRecord(iid=10, icao="AAAAAA", centroid_us=1_000_000, n_replies=1),
        BurstRecord(iid=10, icao="CCCCCC", centroid_us=3_000_000, n_replies=1),
    ])
    state._burst_records[11] = deque([
        BurstRecord(iid=11, icao="BBBBBB", centroid_us=1_500_000, n_replies=1),
    ])
    state._models = {
        10: RadarIID(iid=10, status="SINGLE_RADAR", period_s=4.0),
        11: RadarIID(iid=11, status="CHECK_MULTI", period_s=5.0),
    }

    prior_state = radar_api._state
    radar_api._state = state
    start = time.time()
    try:
        payload = asyncio.run(radar_api.get_iids(window_s=600.0))
    finally:
        radar_api._state = prior_state

    assert payload["window_s"] == 600.0
    rows = {row["iid"]: row for row in payload["iids"]}

    assert rows[10]["latest_icao"] == "CCCCCC"
    assert rows[11]["latest_icao"] == "BBBBBB"
    assert rows[10]["last_seen"] > rows[11]["last_seen"]

    # IID 11's latest event is 1.5 s older than IID 10's latest event.
    observed_delta = rows[10]["last_seen"] - rows[11]["last_seen"]
    assert observed_delta == 1.5

    # Sanity check that the values are anchored to the current wall clock.
    assert rows[10]["last_seen"] <= round(time.time(), 1)
    assert rows[10]["last_seen"] >= round(start - 0.5, 1)


def test_get_iid_timeline_includes_primary_harmonic_and_residual_classification():
    state = RadarState()
    state._burst_records[21] = deque([
        BurstRecord(iid=21, icao="AAAAAA", centroid_us=1_000_000, n_replies=1),
        BurstRecord(iid=21, icao="BBBBBB", centroid_us=1_500_000, n_replies=1),
        BurstRecord(iid=21, icao="CCCCCC", centroid_us=2_000_000, n_replies=1),
        BurstRecord(iid=21, icao="CCCCCC", centroid_us=4_000_000, n_replies=1),
        BurstRecord(iid=21, icao="AAAAAA", centroid_us=5_000_000, n_replies=1),
        BurstRecord(iid=21, icao="BBBBBB", centroid_us=9_500_000, n_replies=1),
    ])
    state._models = {
        21: RadarIID(
            iid=21,
            status="CHECK_MULTI",
            period_s=4.0,
            rotation_model=SimpleNamespace(
                folded={
                    "AAAAAA": {"multiplier": 1, "method": "median"},
                    "BBBBBB": {"multiplier": 2, "method": "median"},
                },
                residual={"CCCCCC": 2.0},
            ),
        ),
    }

    prior_state = radar_api._state
    radar_api._state = state
    try:
        payload = asyncio.run(radar_api.get_iid_timeline(21, window_s=600.0))
    finally:
        radar_api._state = prior_state

    rows = {row["icao"]: row for row in payload["icaos"]}
    assert rows["AAAAAA"]["classification"] == "primary"
    assert rows["AAAAAA"]["multiplier"] == 1
    assert rows["AAAAAA"]["method"] == "median"
    assert [series["family"] for series in rows["AAAAAA"]["family_series"]] == ["primary"]
    assert rows["BBBBBB"]["classification"] == "primary_harmonic"
    assert rows["BBBBBB"]["multiplier"] == 2
    assert [series["family"] for series in rows["BBBBBB"]["family_series"]] == ["primary_harmonic"]
    assert rows["CCCCCC"]["classification"] == "residual"
    assert rows["CCCCCC"]["multiplier"] is None
    assert [series["family"] for series in rows["CCCCCC"]["family_series"]] == ["residual"]


def test_get_iid_timeline_falls_back_to_go_evidence_when_burst_records_absent():
    state = RadarState()
    state._go_evidence_events = deque([
        {
            "kind": "burst_fired",
            "iid": 31,
            "icao": "AAAAAA",
            "arrival_us": 10_000_000.0,
            "wall_ts": 1_000.0,
        },
        {
            "kind": "burst_fired",
            "iid": 31,
            "icao": "BBBBBB",
            "arrival_us": 10_500_000.0,
            "wall_ts": 1_000.1,
        },
        {
            "kind": "burst_fired",
            "iid": 31,
            "icao": "AAAAAA",
            "arrival_us": 14_000_000.0,
            "wall_ts": 1_001.0,
        },
    ], maxlen=state._GO_EVIDENCE_EVENTS_MAX)

    payload = radar_api.build_iid_timeline_payload(state, 31, window_s=30.0)

    rows = {row["icao"]: row for row in payload["icaos"]}
    assert rows["AAAAAA"]["arrivals_us"] == [10_000_000.0, 14_000_000.0]
    assert rows["BBBBBB"]["arrivals_us"] == [10_500_000.0]


def test_chart_history_endpoint_forwards_incremental_cursor_contract():
    calls = []

    class FakeState:
        def get_chart_history(self, iid, **kwargs):
            calls.append((iid, kwargs))
            return {
                "iid": iid,
                "recorded_observations": [],
                "recorded_df11_residual_observations": [],
                "chart_cursors": {
                    "burst_seq": 12,
                    "df11_seq": 8,
                    "delta": True,
                    "reset_required": False,
                },
            }

    prior_state = radar_api._state
    radar_api._state = FakeState()
    try:
        payload = asyncio.run(radar_api.get_iid_chart_history(
            iid=7,
            window_s=300.0,
            max_burst_points=1200,
            max_df11_points=600,
            mode="recorded",
            basis="runtime_effective",
            since_burst_seq=10,
            since_df11_seq=6,
            incremental=True,
        ))
    finally:
        radar_api._state = prior_state

    assert calls == [(
        7,
        {
            "window_s": 300.0,
            "max_burst_points": 1200,
            "max_df11_points": 600,
            "mode": "recorded",
            "basis": "runtime_effective",
            "since_burst_seq": 10,
            "since_df11_seq": 6,
            "incremental": True,
        },
    )]
    assert payload["request"]["incremental"] is True
    assert payload["request"]["since_burst_seq"] == 10
    assert payload["request"]["since_df11_seq"] == 6


def test_get_iid_sync_snapshot_reports_bootstrap_reason_and_consistent_source_labels(monkeypatch):
    import radar.sweep as sweep_module

    monkeypatch.setattr(sweep_module.time, "time", lambda: 1_000.0)
    state = RadarState()
    state._models[23] = RadarIID(iid=23, status="SINGLE_RADAR", period_s=4.25, primary_support_count=6)
    state.update_go_snapshot({
        "iids": {
            "23": {
                "iid": 23,
                "sync_state_present": True,
                "sync_state_usable": True,
                "sync_period_s": 4.25,
                "sync_phase_epoch_us": 0.0,
                "sync_phase_offset_deg": 12.0,
                "sync_quality": 0.82,
                "sync_jitter_deg": 1.5,
                "sync_residual_ema_deg": 2.5,
                "sync_n_frames": 17,
                "sync_n_rejected_frames": 3,
                "sync_holdover": False,
                "sync_last_updated": 1_000.0,
                "base_period_s": 4.25,
                "period_delta_s": 0.001,
                "effective_period_s": 4.25,
                "residual_slope_deg_per_s": -0.02,
                "slope_ema_deg_per_s": -0.01,
                "slope_std_deg_per_s": 0.003,
                "proposed_delta_s": 0.0005,
                "applied_delta_s": 0.0001,
                "last_slew_limited": True,
                "last_hard_bound": False,
                "fit_observation_count": 14,
                "fit_span_s": 87.0,
                "fit_icao_count": 4,
                "fit_observations_per_icao_min": 2,
                "fit_observations_per_icao_median": 3.0,
                "fit_observations_per_icao_max": 5,
                "fit_retention_window_s": 120.0,
                "fit_global_cap_hit": False,
                "fit_last_eviction_reason": "window_prune",
                "suspicious_icao_count": 1,
                "suspicious_icao_last_reason": "hard_outlier",
                "slope_sign_convention": "observed_minus_predicted",
                "holdover_reason": "hard_residual_reject",
                "holdover_quality_gate_failed": 2,
                "holdover_hard_residual_reject": 7,
                "transition_quarantine_count": 11,
                "transition_quarantine_fit_excluded_count": 9,
                "transition_quarantine_hard_reject_suppressed_count": 0,
                "transition_quarantine_last_ts": 998.0,
                "transition_quarantine_last_reason": "anchor_changed",
                "transition_quarantine_window_s": 30.0,
                "period_agrees_with_df": True,
                "multi_sync_admission": {
                    "last_reason": "no_receiver_config",
                    "last_icao": 0xABCDEF,
                    "last_ts": 999.5,
                    "counts": {
                        "no_receiver_config": 7,
                        "admitted": 2,
                    },
                },
            }
        }
    })
    state._go_evidence_events = deque([
        {
            "kind": "burst_fired",
            "iid": 23,
            "icao": "ABCDEF",
            "arrival_us": 4_100_000.0,
            "wall_ts": 1_000.0,
            "n_replies": 4,
            "signal_dbfs": -18.0,
            "truth_lat": 51.5,
            "truth_lon": -0.1,
            "position_age_s": 0.4,
            "sync_eligible": True,
        },
    ], maxlen=state._GO_EVIDENCE_EVENTS_MAX)

    payload = radar_api.build_iid_sync_snapshot_payload(state, 23, window_s=60.0, debug_limit=20)
    stage0_keys = {
        "base_period_s",
        "period_delta_s",
        "effective_period_s",
        "period_authority",
        "sync_authority",
        "period_refinement_status",
        "phase_basis",
        "phase_is_absolute",
        "period_delta_source",
        "fit_observation_count",
        "fit_span_s",
        "slope_sign_convention",
        "effective_period_source",
        "handoff_state",
        "handoff_reason",
        "handoff_gate_failures",
        "last_handoff_transition_ts",
        "operational_fit_total_observations",
        "operational_fit_eligible_observations",
        "operational_period_refinement_status",
        "operational_refinement_unavailable_reason",
        "go_diagnostic_fit_observation_count",
        "go_diagnostic_proposed_delta_s",
        "go_diagnostic_applied_delta_s",
    }

    assert payload["sync_state"]["source"] == "go_frame_sync"
    assert stage0_keys.issubset(set(payload["sync_state"].keys()))
    assert payload["sync_state"]["period_authority"] == "py_base"
    assert payload["sync_state"]["sync_authority"] == "py_bootstrap"
    assert payload["sync_state"]["period_refinement_status"] == "unavailable"
    assert payload["sync_state"]["base_period_s"] == pytest.approx(4.25)
    assert payload["sync_state"]["period_delta_s"] == pytest.approx(0.0)
    assert payload["sync_state"]["effective_period_s"] == pytest.approx(4.25)
    assert payload["sync_state"]["phase_basis"] == "sweep_epoch_only"
    assert payload["sync_state"]["phase_is_absolute"] is False
    assert payload["sync_state"]["phase_status"] is None
    assert payload["sync_state"]["phase_status_display"] == "unavailable"
    assert payload["sync_state"]["period_delta_source"] == "none"
    assert payload["sync_state"]["slope_sign_convention"] == "observed_minus_predicted"
    assert payload["sync_state"]["fit_icao_count"] == 4
    assert payload["sync_state"]["fit_observations_per_icao_max"] == 5
    assert payload["sync_state"]["proposed_delta_s"] == pytest.approx(0.0005)
    assert payload["sync_state"]["applied_delta_s"] == pytest.approx(0.0001)


def test_get_iid_sync_snapshot_propagates_population_demoted_typed_fields(monkeypatch):
    import radar.sweep as sweep_module

    monkeypatch.setattr(sweep_module.time, "time", lambda: 2_000.0)
    state = RadarState()
    iid = 24
    state._models[iid] = RadarIID(iid=iid, status="CHECK_MULTI", period_s=4.0, primary_support_count=7)
    state._live_sync_states[iid] = LiveSyncState(
        iid=iid,
        period_s=4.0,
        period_base_s=4.0,
        phase_epoch_us=0.0,
        phase_offset_deg=20.0,
        sync_quality=0.9,
        sync_jitter_deg=1.0,
        last_sync_update_ts=2_000.0,
        source="multi_aircraft_burst",
        usable=True,
        phase_basis="anchor_relative",
        phase_anchor_icao="ABC123",
        phase_anchor_status="population_demoted",
        phase_trust_reason="population_demoted",
        population_validation_state="fail",
        population_validation_reason="population_demoted",
    )

    payload = radar_api.build_iid_sync_snapshot_payload(state, iid, window_s=60.0, debug_limit=20)
    sync_state = payload["sync_state"]
    assert sync_state["phase_anchor_status"] == "population_demoted"
    assert sync_state["phase_trust_reason"] == "population_demoted"
    assert sync_state["population_validation_state"] == "fail"
    assert sync_state["population_validation_reason"] == "population_demoted"


def test_get_iid_sync_event_history_endpoint_filters_and_ordering():
    state = RadarState()
    iid = 72
    now_ts = time.time()
    state._sync_event_history_by_iid[iid] = deque([
        {"ts": now_ts - 30.0, "iid": iid, "event_type": "handoff_state", "previous_value": "A", "new_value": "B"},
        {"ts": now_ts - 10.0, "iid": iid, "event_type": "holdover", "previous_value": False, "new_value": True},
        {"ts": now_ts - 5.0, "iid": iid, "event_type": "holdover", "previous_value": True, "new_value": False},
    ], maxlen=state._SYNC_EVENT_HISTORY_MAX)

    prior_state = radar_api._state
    radar_api._state = state
    try:
        payload = asyncio.run(radar_api.get_iid_sync_event_history(iid, limit=2, event_type="holdover", since_s=20.0))
    finally:
        radar_api._state = prior_state

    assert payload["available"] is True
    assert payload["count"] == 2
    assert [event["event_type"] for event in payload["events"]] == ["holdover", "holdover"]
    assert payload["events"][0]["ts"] > payload["events"][1]["ts"]


def _mk_operational_sync(iid: int) -> LiveSyncState:
    sync = LiveSyncState(
        iid=iid,
        period_s=4.0,
        phase_epoch_us=1000.0,
        phase_offset_deg=25.0,
        sync_quality=1.0,
        sync_jitter_deg=1.0,
        last_sync_update_ts=time.time(),
        source="go_frame_sync",
        usable=True,
    )
    sync.go_operational_active = True
    sync.period_authority = "go_refined"
    sync.sync_authority = "go_runtime"
    sync.holdover = False
    return sync


def test_geographic_phase_calibration_api_roundtrip_and_localisation_safe_status(tmp_path):
    state = RadarState(receiver_lat=51.0, receiver_lon=-1.0)
    state._geographic_phase_store_path = tmp_path / "geocal.json"
    state._live_sync_states[91] = _mk_operational_sync(91)
    prior_state = radar_api._state
    radar_api._state = state
    try:
        put_payload = radar_api.GeographicPhaseCalibrationPayload(offset_deg=15.0, max_age_s=600.0, notes="manual ref")
        put_res = asyncio.run(radar_api.put_geographic_phase_calibration(91, put_payload))
        assert put_res["updated"] is True
        get_res = asyncio.run(radar_api.get_geographic_phase_calibration(91))
        assert get_res["active"] is True
        assert get_res["localisation_safe_phase"] is True
        assert get_res["phase_offset_geographic_deg"] == pytest.approx(40.0)
        delete_res = asyncio.run(radar_api.delete_geographic_phase_calibration(91))
        assert delete_res["cleared"] is True
        assert delete_res["active"] is False
    finally:
        radar_api._state = prior_state


def test_geographic_phase_calibration_rejected_invalid_offset():
    state = RadarState(receiver_lat=51.0, receiver_lon=-1.0)
    prior_state = radar_api._state
    radar_api._state = state
    try:
        put_payload = radar_api.GeographicPhaseCalibrationPayload(offset_deg=float("inf"), max_age_s=600.0)
        put_res = asyncio.run(radar_api.put_geographic_phase_calibration(92, put_payload))
        assert put_res["updated"] is False
        assert put_res["reason"] == "offset_deg_must_be_finite"
    finally:
        radar_api._state = prior_state


def test_geographic_phase_calibration_persistence_reload_and_context_mismatch(tmp_path):
    store_path = tmp_path / "geocal.json"
    state1 = RadarState(receiver_lat=51.0, receiver_lon=-1.0)
    state1._geographic_phase_store_path = store_path
    state1._live_sync_states[93] = _mk_operational_sync(93)
    state1.set_geographic_phase_calibration(93, {"offset_deg": 12.0, "max_age_s": 600.0})
    state2 = RadarState(receiver_lat=51.0, receiver_lon=-1.0)
    state2._geographic_phase_store_path = store_path
    state2._load_geographic_phase_calibration_store_locked()
    assert state2.get_geographic_phase_calibration(93) is not None
    state2._live_sync_states[93] = _mk_operational_sync(93)
    ok_status = state2.get_geographic_phase_calibration_status(93)
    assert ok_status["active"] is True
    state3 = RadarState(receiver_lat=52.0, receiver_lon=-1.0)
    state3._geographic_phase_store_path = store_path
    state3._load_geographic_phase_calibration_store_locked()
    state3._live_sync_states[93] = _mk_operational_sync(93)
    bad_status = state3.get_geographic_phase_calibration_status(93)
    assert bad_status["active"] is False
    assert bad_status["reason"] == "context_mismatch_receiver_lat"


def test_geographic_phase_calibration_not_safe_in_holdover_or_non_operational(tmp_path):
    state = RadarState(receiver_lat=51.0, receiver_lon=-1.0)
    state._geographic_phase_store_path = tmp_path / "geocal.json"
    sync = _mk_operational_sync(94)
    state._live_sync_states[94] = sync
    state.set_geographic_phase_calibration(94, {"offset_deg": 12.0, "max_age_s": 600.0})
    status_ok = state.get_geographic_phase_calibration_status(94)
    assert status_ok["active"] is True
    sync.holdover = True
    status_holdover = state.get_geographic_phase_calibration_status(94)
    assert status_holdover["active"] is False
    assert status_holdover["reason"] == "holdover_active"
    sync.holdover = False
    sync.go_operational_active = False
    status_nonop = state.get_geographic_phase_calibration_status(94)
    assert status_nonop["active"] is False
    assert status_nonop["reason"] == "go_not_operational"


def test_geographic_phase_calibration_stale_demotes(tmp_path):
    state = RadarState(receiver_lat=51.0, receiver_lon=-1.0)
    state._geographic_phase_store_path = tmp_path / "geocal.json"
    state._live_sync_states[95] = _mk_operational_sync(95)
    state.set_geographic_phase_calibration(95, {"offset_deg": 12.0, "max_age_s": 5.0})
    with state._lock:
        state._geographic_phase_calibration_by_iid[95]["geographic_phase_calibrated_at_ts"] = time.time() - 30.0
    status = state.get_geographic_phase_calibration_status(95)
    assert status["active"] is False
    assert status["reason"] == "calibration_stale"


def test_get_iid_data_path_diagnostics_endpoint_reports_compact_counters():
    state = RadarState()
    state._models[7] = RadarIID(iid=7, status="SINGLE_RADAR", period_s=4.0, lat=51.0, lon=0.0)
    state._go_evidence_events = deque([
        {"kind": "burst_fired", "iid": 7, "icao": "AAAAAA", "arrival_us": 4_000_000.0, "wall_ts": 1_000.0},
    ], maxlen=state._GO_EVIDENCE_EVENTS_MAX)
    prior_state = radar_api._state
    radar_api._state = state
    try:
        payload = asyncio.run(radar_api.get_iid_data_path_diagnostics(7))
    finally:
        radar_api._state = prior_state

    assert payload["available"] is True
    assert payload["iid"] == 7
    assert payload["go_evidence_event_count"] == 1
    assert "live_frame_count" in payload
    assert "df_alignment_source_count" in payload


def test_sync_state_exposes_phase_status_alias_without_removing_legacy_value():
    state = RadarState()
    now_ts = time.time()
    state._iid_latest_arrival_us[99] = 4_100_000.0
    state._live_sync_states[99] = LiveSyncState(
        iid=99,
        period_s=4.0,
        phase_epoch_us=0.0,
        phase_offset_deg=0.0,
        sync_quality=1.0,
        sync_jitter_deg=2.0,
        last_sync_update_ts=now_ts,
        source="multi_aircraft_burst",
        usable=True,
        phase_status="trusted",
        phase_anchor_icao="ABC123",
        phase_anchor_status="selected",
        last_sync_driving_fit_observation_age_s=1.0,
        anchor_last_validation_age_s=1.0,
    )

    payload = radar_api.build_iid_sync_snapshot_payload(state, 99, window_s=60.0, debug_limit=20)
    assert payload["sync_state"]["phase_status"] == "trusted"
    assert payload["sync_state"]["phase_status_display"] == "anchor_trusted"


def test_sync_snapshot_exposes_transition_quarantine_counters_from_live_sync_state():
    state = RadarState()
    now_ts = 1_000.0
    state._iid_latest_arrival_us[98] = 4_100_000.0
    state._live_sync_states[98] = LiveSyncState(
        iid=98,
        period_s=4.0,
        phase_epoch_us=0.0,
        phase_offset_deg=0.0,
        sync_quality=1.0,
        sync_jitter_deg=2.0,
        last_sync_update_ts=now_ts,
        source="multi_aircraft_burst",
        usable=True,
        transition_quarantine_count=7,
        transition_quarantine_fit_excluded_count=5,
        transition_quarantine_hard_reject_suppressed_count=0,
        transition_quarantine_last_ts=999.0,
        transition_quarantine_last_reason="anchor_changed",
        transition_quarantine_window_s=30.0,
    )
    payload = radar_api.build_iid_sync_snapshot_payload(state, 98, window_s=60.0, debug_limit=20)
    assert payload["sync_state"]["transition_quarantine_count"] == 7
    assert payload["sync_state"]["transition_quarantine_fit_excluded_count"] == 5
    assert payload["sync_state"]["transition_quarantine_hard_reject_suppressed_count"] == 0
    assert payload["sync_state"]["transition_quarantine_last_ts"] == pytest.approx(999.0)
    assert payload["sync_state"]["transition_quarantine_last_reason"] == "anchor_changed"
    assert payload["sync_state"]["transition_quarantine_window_s"] == pytest.approx(30.0)


def test_get_iid_sync_debug_endpoint_exposes_summary_and_observation(monkeypatch):
    import config as _cfg
    monkeypatch.setattr(_cfg, "RADAR_DIAGNOSTICS", True)
    monkeypatch.setattr("radar.sweep.RADAR_DIAGNOSTICS", True)
    state = RadarState()
    now_ts = 1_000.0
    state._iid_latest_arrival_us[23] = 4_100_000.0
    state._live_sync_states[23] = LiveSyncState(
        iid=23,
        period_s=4.0,
        phase_epoch_us=0.0,
        phase_offset_deg=0.0,
        sync_quality=1.0,
        sync_jitter_deg=3.0,
        last_sync_update_ts=now_ts,
        source="multi_aircraft_burst",
        usable=True,
    )
    state._live_burst_timeline_obs[23] = deque([
        AlignedBurstSyncObs(
            burst_centroid_us=4_100_000.0,
            icao="AAAAAA",
            bearing_deg=9.0,
            n_replies=4,
            signal_dbfs=-18.0,
            pos_age_s=0.4,
            range_nm=12.0,
            ts=now_ts,
            sync_update_eligible=True,
            raw_arrival_us=4_100_000.0,
        )
    ], maxlen=state._BURST_SYNC_TIMELINE_OBS_MAX)

    prior_state = radar_api._state
    radar_api._state = state
    try:
        monkeypatch.setattr("radar.sweep.time.time", lambda: now_ts)
        payload = asyncio.run(radar_api.get_iid_sync_debug(23, window_s=60.0, limit=20))
    finally:
        radar_api._state = prior_state

    assert payload["available"] is True
    assert payload["summary"]["wall_clock_used_operationally"] is False
    assert payload["summary"]["predictors_consistent_burst_sync"] is True
    assert "motion_comp_applied_count" in payload["summary"]
    assert "period_authoritative_source" not in payload["summary"]
    assert "fit_eligible_observations" in payload["summary"]
    assert "phase_anchor_candidate_count" in payload["summary"]
    assert payload["observations"][0]["iid"] == 23
    assert "pred_position_verification_deg" in payload["observations"][0]
    assert "pred_using_wall_clock_deg" in payload["observations"][0]
    assert "motion_comp_improvement_deg" in payload["observations"][0]
    assert "residual_detrended_deg" in payload["observations"][0]
    assert "phase_deg" in payload["observations"][0]
    assert "cycle_index" in payload["observations"][0]
    assert "observation_model_diagnostics" in payload
    assert payload["observation_model_diagnostics"]["method_summary_overall"]
    assert payload["summary"]["operational_burst_timestamp_method"] is not None
    assert payload["retention_diagnostics"]["timeline"]["count"] == 1
    assert payload["summary"]["retention_diagnostics"]["timeline"]["count"] == 1


def test_get_iid_sync_snapshot_endpoint_combines_fast_sync_payloads(monkeypatch):
    import config as _cfg
    monkeypatch.setattr(_cfg, "RADAR_DIAGNOSTICS", True)
    monkeypatch.setattr("radar.sweep.RADAR_DIAGNOSTICS", True)
    state = RadarState()
    now_ts = 1_000.0
    state._models[23] = RadarIID(iid=23, status="SINGLE_RADAR", period_s=4.0)
    state._iid_latest_arrival_us[23] = 4_100_000.0
    state._live_sync_states[23] = LiveSyncState(
        iid=23,
        period_s=4.0,
        phase_epoch_us=0.0,
        phase_offset_deg=0.0,
        sync_quality=1.0,
        sync_jitter_deg=3.0,
        last_sync_update_ts=now_ts,
        source="multi_aircraft_burst",
        usable=True,
    )
    state._live_burst_timeline_obs[23] = deque([
        AlignedBurstSyncObs(
            burst_centroid_us=4_100_000.0,
            icao="AAAAAA",
            bearing_deg=9.0,
            n_replies=4,
            signal_dbfs=-18.0,
            pos_age_s=0.4,
            range_nm=12.0,
            ts=now_ts,
            sync_update_eligible=True,
            raw_arrival_us=4_100_000.0,
        )
    ], maxlen=state._BURST_SYNC_TIMELINE_OBS_MAX)

    prior_state = radar_api._state
    radar_api._state = state
    try:
        monkeypatch.setattr("radar.sweep.time.time", lambda: now_ts)
        payload = asyncio.run(radar_api.get_iid_sync_snapshot(23, window_s=60.0, debug_limit=20))
    finally:
        radar_api._state = prior_state

    assert payload["type"] == "radar_sync"
    assert payload["sequence"] >= 1
    assert payload["rotation"]["iid"] == 23
    assert "chart_streams" in payload
    assert "buffer_sizes" in payload
    assert "sync_state" in payload
    assert "period_update_history" in payload
    assert "sync_horizons" in payload
    assert payload["transport"]["source"] == "compact_sync_snapshot"


def test_build_radar_live_state_payload_prefers_go_sync_summary():
    state = RadarState()
    state._models[23] = RadarIID(iid=23, status="SINGLE_RADAR", period_s=4.0)
    state._live_sync_states[23] = LiveSyncState(
        iid=23,
        period_s=4.0,
        phase_epoch_us=0.0,
        phase_offset_deg=0.0,
        sync_quality=0.35,
        sync_jitter_deg=9.0,
        residual_ema_deg=12.0,
        n_sync_frames=2,
        n_rejected_frames=5,
        holdover=True,
        n_burst_obs_inliers=7,
        n_burst_obs_rejected=4,
        phase_anchor_icao="AAAAAA",
        last_sync_update_ts=1000.0,
        source="multi_aircraft_burst",
        usable=False,
        base_period_s=4.0,
        period_delta_s=0.25,
        effective_period_s=4.25,
        period_authority="py_refined",
        period_refinement_status="stable",
        sync_authority="py_refined",
        period_readiness={"ready": True, "state": "ready", "reason": "all_gates_pass", "blocking_gate": None, "gates": {}},
        phase_readiness={"ready": False, "state": "not_ready", "reason": "anchor_age_stale_or_missing", "blocking_gate": "phase_anchor_fresh", "gates": {}},
    )
    state.update_go_snapshot({
        "iids": {
            "23": {
                "iid": 23,
                "sync_state_present": True,
                "sync_state_usable": True,
                "sync_quality": 0.82,
                "sync_period_s": 4.25,
                "sync_jitter_deg": 1.5,
                "sync_residual_ema_deg": 2.5,
                "sync_n_frames": 17,
                "sync_n_rejected_frames": 3,
                "sync_holdover": False,
                "sync_last_updated": 1234.5,
            }
        }
    })

    payload = radar_api.build_radar_live_state_payload(state)
    row = payload["iids"][0]

    assert row["sync"]["period_s"] == 4.25
    assert row["sync"]["base_period_s"] == 4.0
    assert row["sync"]["period_delta_s"] == 0.25
    assert row["sync"]["effective_period_s"] == 4.25
    assert row["sync"]["period_authority"] == "py_refined"
    assert row["sync"]["period_refinement_status"] == "stable"
    assert row["sync"]["sync_authority"] == "py_refined"
    assert row["sync"]["base_period_s"] + row["sync"]["period_delta_s"] == row["sync"]["effective_period_s"]
    assert row["sync"]["sync_jitter_deg"] == 1.5
    assert row["sync"]["residual_ema_deg"] == 2.5
    assert row["sync"]["n_sync_frames"] == 17
    assert row["sync"]["n_rejected_frames"] == 3
    assert row["sync"]["holdover"] is False
    assert row["sync"]["usable"] is True
    assert row["sync"]["sync_quality"] == 0.82
    assert row["sync"]["phase_anchor_icao"] == "AAAAAA"
    assert row["sync"]["fit_support_count"] == 7
    assert row["sync"]["fit_reject_count"] == 4
    assert row["sync"]["period_readiness"] == state._live_sync_states[23].period_readiness
    assert row["sync"]["phase_readiness"] == state._live_sync_states[23].phase_readiness
    assert set(row["sync"]["period_readiness"]) == {"ready", "state", "reason", "blocking_gate", "gates"}


def test_get_iid_sync_snapshot_stays_python_backed_when_go_sync_exists(monkeypatch):
    import config as _cfg
    monkeypatch.setattr(_cfg, "RADAR_DIAGNOSTICS", False)
    monkeypatch.setattr("radar.sweep.RADAR_DIAGNOSTICS", False)
    state = RadarState()
    now_ts = 1_000.0
    state._models[23] = RadarIID(iid=23, status="SINGLE_RADAR", period_s=4.0)
    state._iid_latest_arrival_us[23] = 4_100_000.0
    state._live_sync_states[23] = LiveSyncState(
        iid=23,
        period_s=4.0,
        phase_epoch_us=0.0,
        phase_offset_deg=0.0,
        sync_quality=1.0,
        sync_jitter_deg=3.0,
        residual_ema_deg=4.0,
        n_sync_frames=6,
        n_rejected_frames=1,
        last_sync_update_ts=now_ts,
        source="multi_aircraft_burst",
        usable=True,
    )
    state._live_burst_timeline_obs[23] = deque([
        AlignedBurstSyncObs(
            burst_centroid_us=4_100_000.0,
            icao="AAAAAA",
            bearing_deg=9.0,
            n_replies=4,
            signal_dbfs=-18.0,
            pos_age_s=0.4,
            range_nm=12.0,
            ts=now_ts,
            sync_update_eligible=True,
            raw_arrival_us=4_100_000.0,
        )
    ], maxlen=state._BURST_SYNC_TIMELINE_OBS_MAX)
    state.update_go_snapshot({
        "iids": {
            "23": {
                "iid": 23,
                "sync_state_present": True,
                "sync_state_usable": True,
                "sync_quality": 0.82,
                "sync_period_s": 4.25,
                "sync_jitter_deg": 1.5,
                "sync_residual_ema_deg": 2.5,
                "sync_n_frames": 17,
                "sync_n_rejected_frames": 3,
                "sync_holdover": False,
                "sync_last_updated": 1234.5,
            }
        }
    })

    payload = radar_api.build_iid_sync_snapshot_payload(state, 23, window_s=60.0, debug_limit=20)

    assert payload["sync_state"]["period_s"] == 4.0
    assert payload["sync_state"]["sync_jitter_deg"] == 3.0
    assert payload["sync_state"]["residual_ema_deg"] == 4.0
    assert payload["sync_state"]["n_sync_frames"] == 6
    assert payload["sync_state"]["n_rejected_frames"] == 1


def test_get_iid_sync_snapshot_uses_compact_go_sync_diagnostics_for_go_owned_sync(monkeypatch):
    import config as _cfg
    import radar.sweep as sweep_module

    monkeypatch.setattr(_cfg, "RADAR_DIAGNOSTICS", True)
    monkeypatch.setattr("radar.sweep.RADAR_DIAGNOSTICS", True)
    monkeypatch.setattr(sweep_module.time, "time", lambda: 1_000.0)
    state = RadarState()
    now_ts = 1_000.0
    state._models[23] = RadarIID(iid=23, status="SINGLE_RADAR", period_s=4.0)
    state._iid_latest_arrival_us[23] = 4_100_000.0
    state._live_sync_states[23] = LiveSyncState(
        iid=23,
        period_s=4.0,
        phase_epoch_us=0.0,
        phase_offset_deg=0.0,
        sync_quality=1.0,
        sync_jitter_deg=3.0,
        residual_ema_deg=4.0,
        n_sync_frames=6,
        n_rejected_frames=1,
        last_sync_update_ts=now_ts,
        source="go_frame_sync",
        usable=True,
    )
    state._live_burst_timeline_obs[23] = deque([
        AlignedBurstSyncObs(
            burst_centroid_us=4_100_000.0,
            icao="AAAAAA",
            bearing_deg=9.0,
            n_replies=4,
            signal_dbfs=-18.0,
            pos_age_s=0.4,
            range_nm=12.0,
            ts=now_ts,
            sync_update_eligible=True,
            raw_arrival_us=4_100_000.0,
        )
    ], maxlen=state._BURST_SYNC_TIMELINE_OBS_MAX)

    payload = radar_api.build_iid_sync_snapshot_payload(state, 23, window_s=60.0, debug_limit=20)
    debug_payload = state.get_sync_debug_payload(23, window_s=60.0, limit=20)

    assert payload["sync_state"]["source"] == "go_frame_sync"
    assert "chart_streams" in payload
    assert "buffer_sizes" in payload
    assert debug_payload["summary"]["diagnostics_mode"] == "compact_go_sync"
    assert debug_payload["summary"]["rich_diagnostics_available"] is False


def test_get_iid_sync_snapshot_partial_sync_state_does_not_crash():
    state = RadarState()
    state._models[33] = RadarIID(iid=33, status="SINGLE_RADAR", period_s=4.0)
    state._iid_latest_arrival_us[33] = 5_000_000.0
    sync = LiveSyncState(
        iid=33,
        period_s=4.0,
        phase_epoch_us=0.0,
        phase_offset_deg=0.0,
        sync_quality=1.0,
        sync_jitter_deg=1.0,
        last_sync_update_ts=1_000.0,
        source="multi_aircraft_burst",
        usable=True,
    )
    del sync.__dict__["fit_total_observations"]
    del sync.__dict__["fit_span_s"]
    state._live_sync_states[33] = sync

    payload = radar_api.build_iid_sync_snapshot_payload(state, 33, window_s=60.0, debug_limit=20)

    assert payload["sync_state"]["fit_observation_count"] == 0
    assert payload["sync_state"]["fit_span_s"] is None


def test_get_iid_sync_snapshot_marks_cache_hits(monkeypatch):
    import config as _cfg
    monkeypatch.setattr(_cfg, "RADAR_DIAGNOSTICS", False)
    monkeypatch.setattr("radar.sweep.RADAR_DIAGNOSTICS", False)
    state = RadarState()
    now_ts = 1_000.0
    state._models[24] = RadarIID(iid=24, status="SINGLE_RADAR", period_s=4.0)
    state._iid_latest_arrival_us[24] = 5_000_000.0
    state._live_sync_states[24] = LiveSyncState(
        iid=24,
        period_s=4.0,
        phase_epoch_us=0.0,
        phase_offset_deg=0.0,
        sync_quality=1.0,
        sync_jitter_deg=2.0,
        last_sync_update_ts=now_ts,
        source="multi_aircraft_burst",
        usable=True,
    )
    state._live_burst_timeline_obs[24] = deque([
        AlignedBurstSyncObs(
            burst_centroid_us=5_000_000.0,
            icao="AAAAAA",
            bearing_deg=9.0,
            n_replies=4,
            signal_dbfs=-18.0,
            pos_age_s=0.4,
            range_nm=12.0,
            ts=now_ts,
            sync_update_eligible=True,
            raw_arrival_us=5_000_000.0,
        )
    ], maxlen=state._BURST_SYNC_TIMELINE_OBS_MAX)

    prior_state = radar_api._state
    radar_api._state = state
    try:
        first = asyncio.run(radar_api.get_iid_sync_snapshot(24, window_s=60.0, debug_limit=20))
        second = asyncio.run(radar_api.get_iid_sync_snapshot(24, window_s=60.0, debug_limit=20))
    finally:
        radar_api._state = prior_state

    assert first["transport"]["cached"] is False
    assert second["transport"]["cached"] is True
    assert second["transport"]["source"] == "shared_snapshot_cache"


def test_get_iid_selected_state_is_summary_only(monkeypatch):
    import config as _cfg
    monkeypatch.setattr(_cfg, "RADAR_DIAGNOSTICS", False)
    monkeypatch.setattr("radar.sweep.RADAR_DIAGNOSTICS", False)
    state = RadarState()
    now_ts = 2_000.0
    model = RadarIID(iid=91, status="SINGLE_RADAR", period_s=4.0, rpm=15.0)
    model.reference_aircraft = ReferenceAircraftInfo(
        ref_icao="AAAAAA",
        ref_score=1.2,
        ref_since_sweep=4,
        challengers=[{"icao": "BBBBBB", "score": 0.9, "ratio_to_best": 0.75, "status": "close_skip"}],
    )
    model.manual_lat = 51.5
    model.manual_lon = -0.2
    model.manual_note = "Known site"
    model.manual_updated_ts = now_ts - 5.0
    model.fm_lat = 51.6
    model.fm_lon = -0.1
    model.fm_cep_m = 800.0
    model.fm_source = "fm"
    model.fm_n_observations = 24
    model.fm_window_s = 180.0
    model.last_updated = now_ts
    model.fm_last_run = {"ts": now_ts, "stage": "complete", "stored": True}
    state._models[91] = model
    state._iid_latest_arrival_us[91] = 7_000_000.0
    state._live_sync_states[91] = LiveSyncState(
        iid=91,
        period_s=4.0,
        phase_epoch_us=0.0,
        phase_offset_deg=0.0,
        sync_quality=1.0,
        sync_jitter_deg=2.5,
        last_sync_update_ts=now_ts,
        source="multi_aircraft_burst",
        usable=True,
    )
    state._live_burst_timeline_obs[91] = deque([], maxlen=state._BURST_SYNC_TIMELINE_OBS_MAX)
    state._live_completed_frames[91] = deque([
        SweepFrame(
            frame_index=3,
            sweep_start_us=6_000_000.0,
            ref_icao="AAAAAA",
            ref_lat=51.5,
            ref_lon=-0.2,
            ref_arrival_us=6_000_000.0,
            observations=[
                SweepFrameObservation("BBBBBB", 51.6, -0.1, 6_200_000.0),
            ],
            quality="marginal",
            period_s=4.0,
        )
    ], maxlen=state._LIVE_FRAMES_MAX)
    state._live_frame_counters[91] = 4

    prior_state = radar_api._state
    radar_api._state = state
    try:
        payload = asyncio.run(radar_api.get_iid_selected_state(91, window_s=60.0, debug_limit=20))
    finally:
        radar_api._state = prior_state

    assert payload["type"] == "radar_selected_iid_state"
    assert payload["iid"] == 91
    assert payload["summary"]["available"] is True
    assert payload["summary"]["status"] == "SINGLE_RADAR"
    assert payload["summary"]["sync"]["present"] is True
    assert payload["summary"]["frames"]["n_frames"] == 1
    assert payload["summary"]["availability"]["sweep_frames"]["reason"].endswith("/sweep-frames")
    assert "sync" not in payload
    assert "frames" not in payload
    assert "reference" not in payload
    assert "pipeline" not in payload
    assert "fm" not in payload
    assert "solution" not in payload
    assert "control" not in payload
    assert "evidence" not in payload
    assert payload["transport"]["performance"]["payload_size_bytes"] > 0
    assert payload["transport"]["performance"]["sections"]["sweep_frames"]["skipped"] is True


def test_get_iid_selected_state_marks_cache_hits(monkeypatch):
    import config as _cfg
    monkeypatch.setattr(_cfg, "RADAR_DIAGNOSTICS", False)
    monkeypatch.setattr("radar.sweep.RADAR_DIAGNOSTICS", False)
    state = RadarState()
    now_ts = 3_000.0
    state._models[92] = RadarIID(iid=92, status="SINGLE_RADAR", period_s=4.0, last_updated=now_ts)
    state._iid_latest_arrival_us[92] = 8_000_000.0
    state._live_sync_states[92] = LiveSyncState(
        iid=92,
        period_s=4.0,
        phase_epoch_us=0.0,
        phase_offset_deg=0.0,
        sync_quality=1.0,
        sync_jitter_deg=1.5,
        last_sync_update_ts=now_ts,
        source="multi_aircraft_burst",
        usable=True,
    )

    prior_state = radar_api._state
    radar_api._state = state
    try:
        first = asyncio.run(radar_api.get_iid_selected_state(92, window_s=60.0, debug_limit=20))
        second = asyncio.run(radar_api.get_iid_selected_state(92, window_s=60.0, debug_limit=20))
    finally:
        radar_api._state = prior_state

    assert first["transport"]["cached"] is False
    assert second["transport"]["cached"] is True
    assert second["sequence"] == first["sequence"]
    assert second["revisions"] == first["revisions"]
    assert second["transport"]["source"] in {"selected_iid_state_snapshot_cache", "selected_iid_state_ttl_cache"}
    assert "source_revisions" in second["transport"]
    assert "sync_source_revision" in second["transport"]["source_revisions"]
    assert "sweep_frame_revision" in second["transport"]["source_revisions"]


def test_get_iid_selected_state_stays_small_with_large_buffers(monkeypatch):
    import config as _cfg
    monkeypatch.setattr(_cfg, "RADAR_DIAGNOSTICS", False)
    monkeypatch.setattr("radar.sweep.RADAR_DIAGNOSTICS", False)

    state = RadarState()
    state._models[93] = RadarIID(
        iid=93,
        status="SINGLE_RADAR",
        period_s=4.0,
        fm_lat=51.5,
        fm_lon=-0.2,
        fm_cep_m=1200.0,
        fm_source="go_frame_accumulation",
        last_updated=4_000.0,
    )
    state._go_evidence_events = deque(
        [{"iid": 93, "arrival_us": float(i), "wall_ts": 4_000.0 + i / 10.0} for i in range(50_000)],
        maxlen=100_000,
    )
    state._live_burst_residual_events[93] = deque(
        [{"beam_center_us": float(i), "event_id": f"b{i}"} for i in range(25_000)],
        maxlen=30_000,
    )
    state._live_df11_recorded_residual_events[93] = deque(
        [{"arrival_beast_us": float(i), "event_id": f"d{i}"} for i in range(25_000)],
        maxlen=30_000,
    )

    prior_state = radar_api._state
    radar_api._state = state
    try:
        payload = asyncio.run(radar_api.get_iid_selected_state(93, window_s=60.0, debug_limit=20))
    finally:
        radar_api._state = prior_state

    assert "summary" in payload
    assert "sync" not in payload
    assert "evidence" not in payload
    assert payload["transport"]["performance"]["payload_size_bytes"] < 40_000


def test_get_iid_position_accumulation_returns_frame_positions(monkeypatch):
    state = RadarState()
    state._models[95] = RadarIID(
        iid=95,
        status="SINGLE_RADAR",
        period_s=4.0,
        fm_lat=51.5,
        fm_lon=-0.2,
        fm_cep_m=1000.0,
        fm_source="go_frame_accumulation",
        last_updated=5_000.0,
    )
    state.update_go_snapshot({
        "iids": {
            "95": {
                "iid": 95,
                "frame_positions": [
                    {
                        "frame_index": 5,
                        "sweep_start_us": 10_000_000.0,
                        "lat": 51.5005,
                        "lon": -0.2005,
                        "cep_km": 1.1,
                        "n_contributing_arcs": 6,
                        "azimuth_spread_deg": 78.0,
                        "weight": 2.25,
                    }
                ],
            }
        }
    })
    prior_state = radar_api._state
    radar_api._state = state
    try:
        payload = asyncio.run(radar_api.get_iid_position_accumulation(95))
    finally:
        radar_api._state = prior_state

    assert payload["available"] is True
    assert payload["frame_position_count"] == 1
    assert payload["frame_positions"][0]["frame_index"] == 5


def test_get_iid_selected_state_does_not_call_heavy_builders(monkeypatch):
    state = RadarState()
    state._models[96] = RadarIID(iid=96, status="SINGLE_RADAR", period_s=4.0, last_updated=6_000.0)
    state._live_sync_states[96] = LiveSyncState(
        iid=96,
        period_s=4.0,
        phase_epoch_us=0.0,
        phase_offset_deg=0.0,
        sync_quality=0.9,
        sync_jitter_deg=2.0,
        last_sync_update_ts=6_000.0,
        source="multi_aircraft_burst",
        usable=True,
    )

    def fail_builder(*_args, **_kwargs):
        raise AssertionError("heavy FM builder should not be called by /state")

    prior_state = radar_api._state
    radar_api._state = state
    monkeypatch.setattr(radar_api, "_build_selected_iid_fm_summary", fail_builder)
    try:
        payload = asyncio.run(radar_api.get_iid_selected_state(96, window_s=60.0, debug_limit=20))
    finally:
        radar_api._state = prior_state

    assert payload["summary"]["available"] is True


def test_get_iid_selected_state_signature_ignores_unrelated_recorded_event_buffers(monkeypatch):
    state = RadarState()
    state._models[97] = RadarIID(iid=97, status="SINGLE_RADAR", period_s=4.0, last_updated=7_000.0)
    state._live_sync_states[97] = LiveSyncState(
        iid=97,
        period_s=4.0,
        phase_epoch_us=0.0,
        phase_offset_deg=0.0,
        sync_quality=0.9,
        sync_jitter_deg=2.0,
        last_sync_update_ts=7_000.0,
        source="multi_aircraft_burst",
        usable=True,
    )

    prior_state = radar_api._state
    prior_ttl = radar_api._SELECTED_IID_STATE_TTL_S
    radar_api._state = state
    monkeypatch.setattr(radar_api, "_SELECTED_IID_STATE_TTL_S", 0.0)
    try:
        first = asyncio.run(radar_api.get_iid_selected_state(97, window_s=60.0, debug_limit=20))
        state._live_burst_residual_events[97] = deque(
            [{"beam_center_us": float(i), "event_id": f"x{i}"} for i in range(500)],
            maxlen=1_000,
        )
        state._live_df11_recorded_residual_events[97] = deque(
            [{"arrival_beast_us": float(i), "event_id": f"y{i}"} for i in range(500)],
            maxlen=1_000,
        )
        second = asyncio.run(radar_api.get_iid_selected_state(97, window_s=60.0, debug_limit=20))
    finally:
        radar_api._state = prior_state
        monkeypatch.setattr(radar_api, "_SELECTED_IID_STATE_TTL_S", prior_ttl)

    assert first["revisions"]["frame_counts"] == second["revisions"]["frame_counts"]
    assert first["summary"]["frames"] == second["summary"]["frames"]


def test_get_iid_selected_state_uses_sweep_frame_source_for_displayed_counts(monkeypatch):
    state = RadarState()
    iid = 120
    state._models[iid] = RadarIID(iid=iid, status="SINGLE_RADAR", period_s=4.0, last_updated=8_000.0)
    state._live_sync_states[iid] = LiveSyncState(
        iid=iid,
        period_s=4.0,
        phase_epoch_us=0.0,
        phase_offset_deg=0.0,
        sync_quality=1.0,
        sync_jitter_deg=1.0,
        last_sync_update_ts=8_000.0,
        source="go_frame_sync",
        usable=True,
        period_authority="go_refined",
        sync_authority="go_runtime",
    )
    state._go_sweep_frames_by_iid[iid] = deque([
        SweepFrame(
            frame_index=11,
            sweep_start_us=12_000_000.0,
            ref_icao="AAAAAA",
            ref_lat=51.5,
            ref_lon=-0.2,
            ref_arrival_us=12_000_000.0,
            observations=[
                SweepFrameObservation("BBBBBB", 51.6, -0.1, 12_200_000.0),
                SweepFrameObservation("CCCCCC", 51.4, -0.3, 12_400_000.0),
            ],
            quality="good",
            period_s=4.0,
        )
    ], maxlen=state._GO_SWEEP_FRAMES_MAX)
    state._go_sweep_frames_revision[iid] = 3
    state._iid_latest_arrival_us[iid] = 12_400_000.0

    prior_state = radar_api._state
    radar_api._state = state
    try:
        payload = asyncio.run(radar_api.get_iid_selected_state(iid, window_s=60.0, debug_limit=20))
    finally:
        radar_api._state = prior_state

    frames = payload["summary"]["frames"]
    assert frames["displayed_frame_count"] == 1
    assert frames["n_frames"] == 1
    assert frames["go_sweep_frame_count"] == 1
    assert frames["legacy_live_frame_count"] == 0
    assert frames["reason"] != "no_frames_for_this_iid"
    assert frames["reason"] == "frames_available"


def test_get_iid_selected_state_authority_matches_sync_snapshot_operational_fields(monkeypatch):
    state = RadarState()
    iid = 121
    state._models[iid] = RadarIID(iid=iid, status="SINGLE_RADAR", period_s=4.0, last_updated=9_000.0)
    state._live_sync_states[iid] = LiveSyncState(
        iid=iid,
        period_s=4.0,
        phase_epoch_us=0.0,
        phase_offset_deg=0.0,
        sync_quality=1.0,
        sync_jitter_deg=1.0,
        last_sync_update_ts=9_000.0,
        source="go_frame_sync",
        usable=True,
        period_authority="go_refined",
        sync_authority="go_runtime",
        phase_authority="go_runtime",
        handoff_state="TRUSTED",
        handoff_reason="go_runtime_ready",
    )
    state._go_sync_states_by_iid[iid] = {
        "period_s": 4.0,
        "base_period_s": 4.0,
        "effective_period_s": 4.0,
        "phase_epoch_us": 0.0,
        "phase_offset_deg": 0.0,
        "period_source": "go_runtime.base_period_s",
        "last_updated": 9_000.0,
    }

    prior_state = radar_api._state
    radar_api._state = state
    try:
        state_payload = asyncio.run(radar_api.get_iid_selected_state(iid, window_s=60.0, debug_limit=20))
        sync_snapshot_payload = asyncio.run(radar_api.get_iid_sync_snapshot(iid, window_s=60.0, debug_limit=20))
    finally:
        radar_api._state = prior_state

    sync_summary = state_payload["summary"]["sync"]
    sync_state = sync_snapshot_payload["sync_state"]
    assert sync_summary["operational_period_authority"] == sync_state["period_authority"]
    assert sync_summary["operational_sync_authority"] == sync_state["sync_authority"]
    assert sync_summary["period_authority"] == sync_state["period_authority"]
    assert sync_summary["sync_authority"] == sync_state["sync_authority"]
    assert sync_summary["go_runtime_authority"] == "go_runtime"


def test_get_iid_sweep_frame_fm_geometry_uses_cache(monkeypatch):
    state = RadarState()
    state._models[31] = RadarIID(iid=31, status="SINGLE_RADAR", period_s=4.0)
    state._live_completed_frames[31] = deque([
        SweepFrame(
            frame_index=2,
            sweep_start_us=10_000_000.0,
            ref_icao="AAAAAA",
            ref_lat=51.5,
            ref_lon=0.1,
            ref_arrival_us=10_000_100.0,
            period_s=4.0,
            quality="good",
            observations=[
                SweepFrameObservation(
                    icao="BBBBBB",
                    lat=51.6,
                    lon=0.2,
                    arrival_us=10_500_000.0,
                    interpolated=False,
                ),
                SweepFrameObservation(
                    icao="CCCCCC",
                    lat=51.4,
                    lon=0.3,
                    arrival_us=11_000_000.0,
                    interpolated=False,
                ),
            ],
        )
    ], maxlen=64)

    call_count = {"value": 0}

    def fake_solve(*args, **kwargs):
        call_count["value"] += 1
        return {
            "success": False,
            "reason": "synthetic_failure",
            "detail": {"selection_diagnostics": {"source": "test"}},
            "admitted_pair_circles": [],
            "pair_circle_summary": {},
            "candidate_clusters": [],
            "scored_pair_circles": [],
        }

    import config as _cfg
    monkeypatch.setattr(_cfg, "RECEIVER_LAT", 51.5)
    monkeypatch.setattr(_cfg, "RECEIVER_LON", 0.0)
    monkeypatch.setattr("radar.forward_model.ForwardModel._solve_by_intersection_attempt", staticmethod(fake_solve))

    prior_state = radar_api._state
    prior_cache = dict(radar_api._frame_geometry_cache)
    radar_api._state = state
    radar_api._frame_geometry_cache.clear()
    try:
        first = asyncio.run(radar_api.get_iid_sweep_frame_fm_geometry(31, 2, direction=1))
        second = asyncio.run(radar_api.get_iid_sweep_frame_fm_geometry(31, 2, direction=1))
    finally:
        radar_api._state = prior_state
        radar_api._frame_geometry_cache.clear()
        radar_api._frame_geometry_cache.update(prior_cache)

    assert first["transport"]["cached"] is False
    assert second["transport"]["cached"] is True
    assert second["transport"]["source"] == "frame_geometry_cache"
    assert call_count["value"] == 1


def test_get_iid_timeline_marks_non_primary_family_points_as_residual():
    state = RadarState()
    state._burst_records[21] = deque([
        BurstRecord(iid=21, icao="AAAAAA", centroid_us=1_000_000, n_replies=1),
        BurstRecord(iid=21, icao="BBBBBB", centroid_us=2_000_000, n_replies=1),
        BurstRecord(iid=21, icao="AAAAAA", centroid_us=5_000_000, n_replies=1),
        BurstRecord(iid=21, icao="BBBBBB", centroid_us=7_000_000, n_replies=1),
    ])
    state._models = {
        21: RadarIID(
            iid=21,
            status="CHECK_MULTI",
            period_s=4.0,
            rotation_model=SimpleNamespace(
                folded={"AAAAAA": {"multiplier": 1, "method": "median"}},
                secondary_folded={},
                residual={"BBBBBB": 5.0},
            ),
        ),
    }

    prior_state = radar_api._state
    radar_api._state = state
    try:
        payload = asyncio.run(radar_api.get_iid_timeline(21, window_s=600.0))
    finally:
        radar_api._state = prior_state

    rows = {row["icao"]: row for row in payload["icaos"]}
    assert payload["secondary_period_s"] is None
    assert rows["AAAAAA"]["classification"] == "primary"
    assert [series["family"] for series in rows["AAAAAA"]["family_series"]] == ["primary"]
    assert rows["BBBBBB"]["classification"] == "residual"
    assert [series["family"] for series in rows["BBBBBB"]["family_series"]] == ["residual"]


def test_get_iid_timeline_keeps_primary_points_primary_when_row_has_secondary_series():
    state = RadarState()
    state._burst_records[21] = deque([
        BurstRecord(iid=21, icao="AAAAAA", centroid_us=1_000_000, n_replies=1),
        BurstRecord(iid=21, icao="AAAAAA", centroid_us=2_000_000, n_replies=1),
        BurstRecord(iid=21, icao="AAAAAA", centroid_us=5_000_000, n_replies=1),
        BurstRecord(iid=21, icao="AAAAAA", centroid_us=7_000_000, n_replies=1),
        BurstRecord(iid=21, icao="AAAAAA", centroid_us=9_000_000, n_replies=1),
    ])
    state._models = {
        21: RadarIID(
            iid=21,
            status="CHECK_MULTI",
            period_s=4.0,
            rotation_model=SimpleNamespace(
                folded={"AAAAAA": {"multiplier": 1, "method": "median"}},
                secondary_folded={},
                residual={"AAAAAA": 5.0},
            ),
        ),
    }

    prior_state = radar_api._state
    radar_api._state = state
    try:
        payload = asyncio.run(radar_api.get_iid_timeline(21, window_s=600.0))
    finally:
        radar_api._state = prior_state

    row = payload["icaos"][0]
    assert row["classification"] == "primary"
    families = [series["family"] for series in row["family_series"]]
    assert families == ["primary", "residual"]
    assert row["family_series"][0]["arrivals_us"] == [1_000_000, 5_000_000, 9_000_000]
    assert row["family_series"][1]["arrivals_us"] == [2_000_000, 7_000_000]


def test_get_iid_rotation_reports_reinforced_confidence():
    state = RadarState()
    state._models = {
        6: RadarIID(
            iid=6,
            status="LIKELY_SINGLE",
            period_s=4.0,
            period_std_s=0.02,
            rpm=15.0,
            primary_support_count=6,
            secondary_support_count=0,
            rotation_model=SimpleNamespace(
                status="CHECK_MULTI",
                dominant_period_s=4.02,
                secondary_period_s=None,
                period_std_s=0.03,
                rpm=14.9,
                n_qualifying=5,
                n_harmonic=1,
                n_residual=1,
                last_updated=123.0,
            ),
        ),
    }

    prior_state = radar_api._state
    radar_api._state = state
    try:
        payload = asyncio.run(radar_api.get_iid_rotation(6))
    finally:
        radar_api._state = prior_state

    assert payload["status"] == "LIKELY_SINGLE"
    assert payload["primary_readiness"] == "PROVISIONAL"
    assert payload["period_s"] == 4.0
    assert payload["secondary_period_s"] is None
    assert payload["current_status"] == "CHECK_MULTI"
    assert payload["current_period_s"] == 4.02
    assert payload["primary_confidence"] == 0.5
    assert payload["secondary_confidence"] == 0.0


def test_get_all_rotation_includes_primary_readiness():
    state = RadarState()
    state._models = {
        9: RadarIID(
            iid=9,
            status="SINGLE_RADAR",
            period_s=4.0,
            period_std_s=0.02,
            rpm=15.0,
            primary_support_count=12,
        ),
        10: RadarIID(
            iid=10,
            status="LIKELY_SINGLE",
            period_s=4.0,
            period_std_s=0.03,
            rpm=15.0,
            primary_support_count=2,
        ),
    }

    prior_state = radar_api._state
    radar_api._state = state
    try:
        payload = asyncio.run(radar_api.get_all_rotation())
    finally:
        radar_api._state = prior_state

    rows = {row["iid"]: row for row in payload}
    assert rows[9]["primary_readiness"] == "ESTABLISHED"
    assert rows[10]["primary_readiness"] == "TENTATIVE"


def test_reset_iid_rotation_endpoint_clears_iid_state(monkeypatch):
    import db as db_module

    state = RadarState()
    state._iid_events = deque([(1_000_000, 6, "AAAAAA", None)])
    state._models = {
        6: RadarIID(iid=6, status="SINGLE_RADAR", period_s=4.0, primary_support_count=8),
    }

    prior_state = radar_api._state
    persisted = []
    monkeypatch.setattr(
        db_module.stats_db,
        "delete_radar_iid_learning",
        lambda iid: persisted.append(iid) or {},
    )
    radar_api._state = state
    try:
        payload = asyncio.run(radar_api.reset_iid_rotation(6))
    finally:
        radar_api._state = prior_state

    assert payload == {"iid": 6, "reset": True}
    assert state.get_rotation_model(6) is None
    assert persisted == [6]


def test_get_iid_pipeline_health_reports_live_sweep_frames():
    state = RadarState()
    state._models = {
        7: RadarIID(iid=7, status="LIKELY_SINGLE", period_s=4.0),
    }
    state._live_completed_frames[7] = deque([
        SweepFrame(
            frame_index=0,
            sweep_start_us=0.0,
            ref_icao="AAAAAA",
            ref_lat=51.0,
            ref_lon=-1.0,
            ref_arrival_us=0.0,
            observations=[
                SweepFrameObservation("BBBBBB", 51.1, -1.1, 100_000.0),
                SweepFrameObservation("CCCCCC", 51.2, -1.2, 200_000.0),
                SweepFrameObservation("DDDDDD", 51.3, -1.3, 300_000.0),
            ],
            quality="good",
            period_s=4.0,
        )
    ], maxlen=state._LIVE_FRAMES_MAX)

    prior_state = radar_api._state
    radar_api._state = state
    try:
        payload = asyncio.run(radar_api.get_iid_pipeline_health(7))
    finally:
        radar_api._state = prior_state

    stages = payload["stages"]
    assert stages["frames"]["status"] == "working"
    assert stages["frames"]["detail"] == "1 frames (1 good)"
    assert stages["scoring"]["status"] == "accumulating"
    assert stages["scoring"]["detail"] == "Airport hypothesis not yet run"


def test_get_iid_pipeline_debug_combines_python_and_go_diagnostics():
    state = RadarState()
    state._models[7] = RadarIID(
        iid=7,
        status="SINGLE_RADAR",
        period_s=4.0,
        reference_aircraft=ReferenceAircraftInfo(ref_icao="AAAAAA"),
    )
    state._live_burst_timeline_obs[7] = deque([], maxlen=state._BURST_SYNC_TIMELINE_OBS_MAX)

    prior_state = radar_api._state
    prior_provider = radar_api._radar_core_stats_provider
    prior_fm = radar_api._fm
    radar_api._fm = SimpleNamespace(
        get_frame_pipeline_stats=lambda iid: {
            "frames_reaching_solver": 4,
            "solver_success": 3,
            "candidate_positions": 3,
            "solver_no_candidate": 1,
            "accumulation_rejected": 2,
            "accumulation_rejection_reasons": {"too_few_inlier_pair_circles": 2},
            "accumulation_accepted": 1,
            "accumulation_acceptance_tiers": {"accepted_reduced_arc_high_quality": 1},
            "accumulation_written": 1,
            "storage_errors": 0,
            "accumulated_frame_positions": 1,
            "centroid_available": False,
            "last_rejection_reason": "too_few_inlier_pair_circles",
            "last_admission_tier": "accepted_reduced_arc_high_quality",
        }
    )
    radar_api._state = state
    radar_api.register_radar_core_stats_provider(lambda: {
        "connected": True,
        "frames_received": 0,
        "latest_health": {"fe": 0},
        "latest_health_age_s": 1.0,
        "latest_snapshot_age_s": 1.0,
        "latest_snapshot": {
            "frames_emitted": 0,
            "iids": {
                "7": {
                    "status": "SINGLE_RADAR",
                    "has_period": True,
                    "period_s": 4.0,
                    "has_reference_icao": True,
                    "reference_icao": int("AAAAAA", 16),
                    "sync_state_present": False,
                    "sync_state_usable": False,
                    "sync_quality": 0.0,
                    "retained_state": {
                        "active_aircraft_estimate": 100,
                        "burst_records_total": 2240,
                        "burst_records_dynamic_cap": 2240,
                        "burst_records_cap_hit": True,
                    },
                    "frame_accumulator": {
                        "completed_frames": 0,
                        "open_frame": False,
                        "gate_counts": {
                            "ref_not_dominant": 42,
                            "frame_emitted": 0,
                        },
                    },
                }
            },
        },
    })
    try:
        payload = asyncio.run(radar_api.get_iid_pipeline_debug(7))
    finally:
        radar_api._state = prior_state
        radar_api._radar_core_stats_provider = prior_provider
        radar_api._fm = prior_fm

    assert payload["available"] is True
    assert payload["python"]["has_period"] is True
    assert payload["python"]["has_reference_icao"] is True
    assert payload["python"]["sync_state_present"] is False
    assert payload["go"]["iid_snapshot_available"] is True
    assert payload["go"]["frame_ready_seen"] is False
    assert payload["go"]["dominant_blocking_gate"] == "ref_not_dominant"
    assert payload["go"]["retained_state"]["active_aircraft_estimate"] == 100
    assert payload["frame_position_pipeline"]["go_frames_received_by_python"] == 0
    assert payload["frame_position_pipeline"]["go_frames_injected_into_python"] == 0
    assert payload["frame_position_pipeline"]["frames_reaching_solver"] == 4
    assert payload["frame_position_pipeline"]["accumulation_rejected"] == 2
    assert payload["frame_position_pipeline"]["accumulation_rejection_reasons"] == {
        "too_few_inlier_pair_circles": 2
    }
    assert payload["frame_position_pipeline"]["accumulated_frame_positions"] == 1
    assert payload["python"]["retained_state"]["burst_records_dynamic_cap"] >= 800
    assert payload["inferred_blocker"] == "go_no_frame_ready"


def test_get_iid_pipeline_debug_supports_nested_runtime_stats_provider():
    state = RadarState()
    state._models[7] = RadarIID(
        iid=7,
        status="SINGLE_RADAR",
        period_s=4.0,
        reference_aircraft=ReferenceAircraftInfo(ref_icao="AAAAAA"),
    )

    prior_state = radar_api._state
    prior_provider = radar_api._radar_core_stats_provider
    prior_fm = radar_api._fm
    radar_api._fm = SimpleNamespace(
        get_frame_pipeline_stats=lambda iid: {
            "frames_reaching_solver": 9,
            "solver_success": 7,
            "candidate_positions": 7,
            "solver_no_candidate": 2,
            "accumulation_rejected": 3,
            "accumulation_rejection_reasons": {"poor_support_score": 3},
            "accumulation_accepted": 4,
            "accumulation_acceptance_tiers": {"accepted_high_confidence": 4},
            "accumulation_written": 4,
            "storage_errors": 0,
            "accumulated_frame_positions": 4,
            "centroid_available": True,
            "last_rejection_reason": "poor_support_score",
            "last_admission_tier": "accepted_high_confidence",
        }
    )
    radar_api._state = state
    radar_api.register_radar_core_stats_provider(lambda: {
        "enabled": True,
        "frames_enabled": True,
        "backend_managed_autostart": True,
        "mode": "backend_managed",
        "worker": {
            "state": "running",
            "started_by_backend": True,
            "pid": 4242,
        },
        "client": {
            "connected": True,
            "events_sent": 123,
            "position_updates_sent": 17,
            "events_dropped": 2,
            "frames_received": 9,
            "latest_health_age_s": 1.0,
            "latest_snapshot_age_s": 1.0,
            "latest_health": {"fe": 9},
            "latest_snapshot": {
                "frames_emitted": 9,
                "iids": {
                    "7": {
                        "status": "SINGLE_RADAR",
                        "has_period": True,
                        "period_s": 4.0,
                        "has_reference_icao": True,
                        "reference_icao": int("AAAAAA", 16),
                        "sync_state_present": False,
                        "sync_state_usable": False,
                        "sync_quality": 0.0,
                        "frame_accumulator": {
                            "completed_frames": 0,
                            "open_frame": False,
                            "gate_counts": {
                                "frame_emitted": 9,
                            },
                        },
                    }
                },
            },
        },
    })
    try:
        payload = asyncio.run(radar_api.get_iid_pipeline_debug(7))
    finally:
        radar_api._state = prior_state
        radar_api._radar_core_stats_provider = prior_provider
        radar_api._fm = prior_fm

    assert payload["go"]["enabled"] is True
    assert payload["go"]["frames_enabled"] is True
    assert payload["go"]["backend_managed_autostart"] is True
    assert payload["go"]["worker_state"] == "running"
    assert payload["go"]["worker_started_by_backend"] is True
    assert payload["go"]["events_sent_to_worker"] == 123
    assert payload["go"]["position_updates_sent_to_worker"] == 17
    assert payload["go"]["frames_received_by_python"] == 9
    assert payload["frame_position_pipeline"]["go_frames_received_by_python"] == 9
    assert payload["frame_position_pipeline"]["frames_solved_for_position"] == 7
    assert payload["frame_position_pipeline"]["accumulation_accepted"] == 4
    assert payload["frame_position_pipeline"]["accumulated_frame_positions"] == 4
    assert payload["frame_position_pipeline"]["centroid_available"] is True


def test_get_iid_sweeps_uses_precomputed_sweep_positions_without_relookup(monkeypatch):
    import config as _cfg
    monkeypatch.setattr(_cfg, "RADAR_DIAGNOSTICS", True)
    state = RadarState()
    state._models = {
        7: RadarIID(
            iid=7,
            status="SINGLE_RADAR",
            period_s=4.0,
            resolution_mode="locked_position",
            manual_lat=51.5,
            manual_lon=-1.5,
        ),
    }
    state._sweep_history = {
        7: deque([
            {
                "centroid_us": 5_010_000,
                "n_aircraft": 1,
                "aircraft": [
                    {
                        "icao": "AAAAAA",
                        "centroid_us": 5_000_000,
                        "lat": 51.2,
                        "lon": -1.2,
                        "interpolated": True,
                    }
                ],
            }
        ])
    }

    def fail_relookup(*args, **kwargs):
        raise AssertionError("burst position re-lookup should not happen when sweep data already has lat/lon")

    monkeypatch.setattr(state, "get_aircraft_burst_position", fail_relookup)

    prior_state = radar_api._state
    radar_api._state = state
    try:
        payload = asyncio.run(radar_api.get_iid_sweeps(7, n=30))
    finally:
        radar_api._state = prior_state

    assert payload["iid"] == 7
    assert len(payload["sweeps"]) == 1
    az = payload["sweeps"][0]["azimuths"][0]
    assert az["icao"] == "AAAAAA"
    assert az["range_nm"] is not None
    assert az["azimuth_deg"] is not None
    assert az["interpolated"] is True


def test_get_iid_sweep_frames_includes_period_and_latest_arrival_anchor():
    state = RadarState()
    state._iid_events = deque([
        (2_500_000, 7, "AAAAAA", None),
    ])
    state._models = {
        7: RadarIID(iid=7, status="SINGLE_RADAR", period_s=4.0),
    }
    state._live_completed_frames[7] = deque([
        SweepFrame(
            frame_index=0,
            sweep_start_us=1_000_000.0,
            ref_icao="AAAAAA",
            ref_lat=51.0,
            ref_lon=-1.0,
            ref_arrival_us=1_000_000.0,
            observations=[
                SweepFrameObservation("BBBBBB", 51.1, -1.1, 1_200_000.0),
            ],
            quality="marginal",
            period_s=4.0,
        )
    ], maxlen=state._LIVE_FRAMES_MAX)

    prior_state = radar_api._state
    radar_api._state = state
    try:
        payload = asyncio.run(radar_api.get_iid_sweep_frames(7))
    finally:
        radar_api._state = prior_state

    assert payload["latest_arrival_us"] == 2_500_000
    assert payload["frames"][0]["period_s"] == 4.0
    assert payload["frames"][0]["ref_arrival_us"] == 1_000_000.0
    assert payload["frames"][0]["observations"][0]["arrival_us"] == 1_200_000.0


def test_reset_all_radar_learning_clears_memory_and_db(monkeypatch):
    state = RadarState()
    state._iid_events = deque([(1_000_000, 6, "AAAAAA", None)])
    state._models = {
        6: RadarIID(iid=6, status="SINGLE_RADAR", period_s=4.0, primary_support_count=8),
    }

    class FakeStatsDB:
        def clear_radar_learning(self):
            return {"radar_iids_deleted": 3, "calibration_deleted": 9, "frame_positions_deleted": 12}

    prior_state = radar_api._state
    prior_db_module = sys.modules.get("db")
    radar_api._state = state
    sys.modules["db"] = SimpleNamespace(stats_db=FakeStatsDB())
    try:
        payload = asyncio.run(radar_api.reset_all_radar_learning())
    finally:
        radar_api._state = prior_state
        if prior_db_module is not None:
            sys.modules["db"] = prior_db_module
        else:
            del sys.modules["db"]

    assert payload["reset"] is True
    assert payload["memory"]["models"] == 1
    assert payload["memory"]["events"] == 1
    assert payload["persisted"] == {"radar_iids_deleted": 3, "calibration_deleted": 9, "frame_positions_deleted": 12}
    assert state.get_rotation_model(6) is None
    assert list(state._iid_events) == []


def test_get_iid_sweeps_includes_range_and_azimuth_when_position_is_available(monkeypatch):
    import config as _cfg
    monkeypatch.setattr(_cfg, "RADAR_DIAGNOSTICS", True)
    state = RadarState()
    state._sweep_history = {
        7: deque([
            {
                "centroid_us": 1_000_000,
                "n_aircraft": 1,
                "aircraft": [
                    {
                        "icao": "AAAAAA",
                        "centroid_us": 1_020_000,
                        "arrivals_us": [1_000_000, 1_040_000],
                        "replies": [
                            {"arrival_us": 1_000_000, "signal_dbfs": -12.0},
                            {"arrival_us": 1_040_000, "signal_dbfs": -11.5},
                        ],
                        "signal_dbfs": -11.75,
                    }
                ],
            }
        ])
    }
    state._models = {
        7: RadarIID(
            iid=7,
            status="SINGLE_RADAR",
            resolution_mode="locked_position",
            manual_lat=51.0,
            manual_lon=-1.0,
        ),
    }

    def fake_position(_icao: str, _ts_us: int):
        return {
            "lat": 51.5,
            "lon": -0.5,
            "range_nm": 42.2,
            "bearing_deg": 33.0,
            "interpolated": True,
        }

    state.get_aircraft_burst_position = fake_position  # type: ignore[method-assign]

    prior_state = radar_api._state
    radar_api._state = state
    try:
        payload = asyncio.run(radar_api.get_iid_sweeps(7, n=30))
    finally:
        radar_api._state = prior_state

    entry = payload["sweeps"][0]["azimuths"][0]
    assert entry["icao"] == "AAAAAA"
    assert entry["range_nm"] == 42.2
    assert entry["azimuth_deg"] is not None
    assert entry["interpolated"] is True


def test_get_iid_sweeps_suppresses_azimuth_for_non_localisable_iid(monkeypatch):
    import config as _cfg
    monkeypatch.setattr(_cfg, "RADAR_DIAGNOSTICS", True)
    state = RadarState()
    state._sweep_history = {
        62: deque([
            {
                "centroid_us": 1_000_000,
                "n_aircraft": 1,
                "aircraft": [
                    {
                        "icao": "AAAAAA",
                        "centroid_us": 1_020_000,
                        "arrivals_us": [1_000_000],
                        "replies": [{"arrival_us": 1_000_000, "signal_dbfs": -10.0}],
                        "signal_dbfs": -10.0,
                    }
                ],
            }
        ])
    }
    state._models = {
        62: RadarIID(
            iid=62,
            status="CHECK_MULTI",
            multi_radar_flag=True,
            lat=51.0,
            lon=-1.0,
        ),
    }

    def fake_position(_icao: str, _ts_us: int):
        return {
            "lat": 51.5,
            "lon": -0.5,
            "range_nm": 42.2,
            "bearing_deg": 33.0,
            "interpolated": False,
        }

    state.get_aircraft_burst_position = fake_position  # type: ignore[method-assign]

    prior_state = radar_api._state
    radar_api._state = state
    try:
        payload = asyncio.run(radar_api.get_iid_sweeps(62, n=30))
    finally:
        radar_api._state = prior_state

    entry = payload["sweeps"][0]["azimuths"][0]
    assert entry["range_nm"] == 42.2
    assert entry["azimuth_deg"] is None


def test_get_iid_dwell_returns_true_per_reply_signals():
    state = RadarState()
    state._sweep_history = {
        8: deque([
            {
                "centroid_us": 2_000_000,
                "n_aircraft": 1,
                "aircraft": [
                    {
                        "icao": "BBBBBB",
                        "arrivals_us": [2_000_000, 2_030_000, 2_060_000],
                        "replies": [
                            {"arrival_us": 2_000_000, "signal_dbfs": -18.1},
                            {"arrival_us": 2_030_000, "signal_dbfs": -16.4},
                            {"arrival_us": 2_060_000, "signal_dbfs": -17.0},
                        ],
                        "signal_dbfs": -17.17,
                    }
                ],
            }
        ])
    }

    prior_state = radar_api._state
    radar_api._state = state
    try:
        payload = asyncio.run(radar_api.get_iid_dwell(8, icao="BBBBBB", sweep_idx=0))
    finally:
        radar_api._state = prior_state

    assert payload["replies"] == [
        {"arrival_us": 2_000_000, "signal_dbfs": -18.1},
        {"arrival_us": 2_030_000, "signal_dbfs": -16.4},
        {"arrival_us": 2_060_000, "signal_dbfs": -17.0},
    ]


def test_manual_position_controls_persist_and_lock(monkeypatch):
    state = RadarState()
    state._models = {
        44: RadarIID(iid=44, status="SINGLE_RADAR", period_s=4.0),
    }

    persisted = []

    class FakeStatsDB:
        def upsert_radar_iid(self, model):
            persisted.append((model.iid, model.resolution_mode, model.manual_lat, model.manual_lon))

    prior_state = radar_api._state
    prior_db_module = sys.modules.get("db")
    radar_api._state = state
    sys.modules["db"] = SimpleNamespace(stats_db=FakeStatsDB())
    try:
        manual = asyncio.run(
            radar_api.set_iid_manual_position(
                44,
                radar_api.ManualPositionPayload(lat=51.5007, lon=-0.1246, note="Tower compound"),
            )
        )
        locked = asyncio.run(radar_api.lock_iid_position(44))
        control = asyncio.run(radar_api.get_iid_control(44))
    finally:
        radar_api._state = prior_state
        if prior_db_module is not None:
            sys.modules["db"] = prior_db_module
        else:
            del sys.modules["db"]

    assert manual["updated"] is True
    assert manual["display_source"] == "none"
    assert locked["locked"] is True
    assert locked["resolution_mode"] == "locked_position"
    assert locked["display_source"] == "manual"
    assert control["manual_note"] == "Tower compound"
    assert control["display_lat"] == 51.5007
    assert control["display_lon"] == -0.1246
    assert control["best_effort_source"] == "none"
    assert control["manual_reference_error_m"] is None
    assert persisted[-1] == (44, "locked_position", 51.5007, -0.1246)


def test_control_payload_reports_manual_reference_error_against_best_effort():
    state = RadarState()
    state._models = {
        44: RadarIID(
            iid=44,
            status="SINGLE_RADAR",
            resolution_mode="locked_position",
            manual_lat=51.5007,
            manual_lon=-0.1246,
            fm_lat=51.5107,
            fm_lon=-0.1246,
            fm_cep_m=1200.0,
        ),
    }

    prior_state = radar_api._state
    radar_api._state = state
    try:
        control = asyncio.run(radar_api.get_iid_control(44))
    finally:
        radar_api._state = prior_state

    assert control["best_effort_source"] == "fm"
    assert control["manual_reference_error_m"] is not None
    assert control["manual_reference_error_m"] > 1000.0


def test_mark_unresolvable_suppresses_authoritative_position_and_can_clear(monkeypatch):
    state = RadarState()
    state._models = {
        45: RadarIID(iid=45, status="SINGLE_RADAR", lat=51.0, lon=-1.0, cep_m=1200.0),
    }

    class FakeStatsDB:
        def upsert_radar_iid(self, model):
            return None

    prior_state = radar_api._state
    prior_db_module = sys.modules.get("db")
    radar_api._state = state
    sys.modules["db"] = SimpleNamespace(stats_db=FakeStatsDB())
    try:
        marked = asyncio.run(
            radar_api.mark_iid_unresolvable(
                45,
                radar_api.UnresolvablePayload(reason="Insufficient coherent pulse family"),
            )
        )
        location = asyncio.run(radar_api.get_iid_location(45))
        cleared = asyncio.run(radar_api.clear_iid_unresolvable(45))
    finally:
        radar_api._state = prior_state
        if prior_db_module is not None:
            sys.modules["db"] = prior_db_module
        else:
            del sys.modules["db"]

    assert marked["updated"] is True
    assert marked["resolution_mode"] == "locked_unresolvable"
    assert marked["display_source"] == "none"
    assert location["status"] == "NOT_LOCALISED"
    assert location["reason"] == "IID marked unresolvable"
    assert cleared["updated"] is True
    assert cleared["resolution_mode"] == "auto"


def test_manual_tdoa_run_returns_disabled():
    # TDOA solver is disabled; the endpoint must return immediately without computation.
    prior_state = radar_api._state
    radar_api._state = RadarState()
    try:
        payload = asyncio.run(radar_api.run_iid_tdoa(46))
    finally:
        radar_api._state = prior_state

    assert payload["success"] is False
    assert payload["reason"] == "TDOA solver is disabled"


def test_get_iid_tdoa_diagnostics_returns_disabled_stub():
    # TDOA solver is disabled; endpoint must return a fast stub without loading pairs.
    state = RadarState()
    state._models = {
        46: RadarIID(
            iid=46,
            resolution_mode="auto",
            tdoa_last_run={"ts": 1300.0, "success": False},
        )
    }

    prior_state = radar_api._state
    radar_api._state = state
    try:
        payload = asyncio.run(radar_api.get_iid_tdoa_diagnostics(46))
    finally:
        radar_api._state = prior_state

    assert payload["available"] is False
    assert payload["status"] == "disabled"
    assert payload["iid"] == 46
    assert "last_run" in payload


def test_get_radar_map_uses_authoritative_display_position():
    state = RadarState()
    state._models = {
        7: RadarIID(
            iid=7,
            resolution_mode="locked_position",
            manual_lat=51.501,
            manual_lon=-0.141,
            manual_note="Visual confirmation",
            lat=51.0,
            lon=-1.0,
            fm_lat=52.0,
            fm_lon=-2.0,
        ),
        8: RadarIID(
            iid=8,
            resolution_mode="auto",
            fm_lat=53.0,
            fm_lon=-3.0,
            fm_cep_m=900.0,
            fm_source="airport_prior",
            fm_n_observations=17,
            **_fm_authority_metadata(),
        ),
        9: RadarIID(
            iid=9,
            resolution_mode="locked_unresolvable",
            lat=54.0,
            lon=-4.0,
            fm_lat=55.0,
            fm_lon=-5.0,
        ),
    }

    prior_state = radar_api._state
    radar_api._state = state
    try:
        payload = asyncio.run(radar_api.get_radar_map())
    finally:
        radar_api._state = prior_state

    features = {feature["properties"]["iid"]: feature for feature in payload["features"]}
    assert set(features) == {7, 8}
    assert features[7]["geometry"]["coordinates"] == [-0.141, 51.501]
    assert features[7]["properties"]["source"] == "manual"
    assert features[7]["properties"]["manual_note"] == "Visual confirmation"
    assert features[8]["geometry"]["coordinates"] == [-3.0, 53.0]
    assert features[8]["properties"]["source"] == "fm"


def test_get_iid_location_prefers_manual_when_locked():
    state = RadarState()
    state._models = {
        12: RadarIID(
            iid=12,
            resolution_mode="locked_position",
            manual_lat=51.61,
            manual_lon=-0.22,
            manual_updated_ts=1234.0,
            lat=51.0,
            lon=-1.0,
            fm_lat=52.0,
            fm_lon=-2.0,
            n_pairs=4,
            status="SINGLE_RADAR",
        ),
    }

    prior_state = radar_api._state
    radar_api._state = state
    try:
        payload = asyncio.run(radar_api.get_iid_location(12))
    finally:
        radar_api._state = prior_state

    assert payload["source"] == "manual"
    assert payload["lat"] == 51.61
    assert payload["lon"] == -0.22
    assert payload["display_source"] == "manual"


def test_solution_comparison_prefers_best_automatic_method(monkeypatch):
    import config as _cfg
    monkeypatch.setattr(_cfg, "RADAR_DIAGNOSTICS", True)
    state = RadarState()
    state._models = {
        30: RadarIID(
            iid=30,
            resolution_mode="auto",
            lat=51.0,
            lon=-1.0,
            cep_m=5000.0,
            fm_lat=51.1,
            fm_lon=-1.1,
            fm_cep_m=1200.0,
            ci_lat=51.08,
            ci_lon=-1.08,
            ci_cep_m=1800.0,
            ci_last_updated=time.time(),
            ci_valid=True,
            ci_quality="accepted",
            ci_config_epoch=1,
            ci_solve_epoch=1,
            **_fm_authority_metadata(),
        )
    }

    class FakeStatsDB:
        def load_calibration_pairs(self, iid, limit=2000):
            assert iid == 30
            return []

        def count_calibration_pairs(self, iid):
            assert iid == 30
            return 0

    prior_state = radar_api._state
    prior_db_module = sys.modules.get("db")
    radar_api._state = state
    sys.modules["db"] = SimpleNamespace(stats_db=FakeStatsDB())
    try:
        payload = asyncio.run(radar_api.get_iid_solution_comparison(30))
    finally:
        radar_api._state = prior_state
        if prior_db_module is not None:
            sys.modules["db"] = prior_db_module
        else:
            del sys.modules["db"]

    assert payload["selected"]["source"] == "fm"
    methods = {method["source"]: method for method in payload["methods"]}
    assert set(methods) >= {"manual", "fm", "tdoa", "coincident_illumination", "inscribed_angle", "combined"}
    assert methods["fm"]["status"] == "solved"
    assert methods["tdoa"]["status"] == "collecting"
    assert methods["coincident_illumination"]["status"] == "solved"
    assert methods["combined"]["status"] == "solved"
    assert methods["combined"]["authority_eligible"] is False


def test_solution_comparison_reports_tdoa_inactive_when_pairs_exist_but_no_solution(monkeypatch):
    import config as _cfg
    monkeypatch.setattr(_cfg, "RADAR_DIAGNOSTICS", True)
    state = RadarState()
    state._models = {
        30: RadarIID(
            iid=30,
            resolution_mode="auto",
            period_s=4.0,
        )
    }

    class FakeStatsDB:
        def load_calibration_pairs(self, iid, limit=2000):
            assert iid == 30
            return [{
                "iid": 30,
                "ts": 1000.0,
                "icao_a": "AAAAAA",
                "icao_b": "BBBBBB",
                "lat_a": 51.0,
                "lon_a": -1.0,
                "lat_b": 51.2,
                "lon_b": -1.2,
                "tdoa_us": 45.0,
                "receiver_lat": 51.1,
                "receiver_lon": -1.1,
            }]

        def count_calibration_pairs(self, iid):
            assert iid == 30
            return 1

    prior_state = radar_api._state
    prior_db_module = sys.modules.get("db")
    radar_api._state = state
    sys.modules["db"] = SimpleNamespace(stats_db=FakeStatsDB())
    try:
        payload = asyncio.run(radar_api.get_iid_solution_comparison(30))
    finally:
        radar_api._state = prior_state
        if prior_db_module is not None:
            sys.modules["db"] = prior_db_module
        else:
            del sys.modules["db"]

    methods = {method["source"]: method for method in payload["methods"]}
    assert methods["tdoa"]["status"] == "inactive"
    assert "no active TDOA background solver" in methods["tdoa"]["notes"]


def test_get_iid_location_can_return_coincident_solution():
    state = RadarState()
    state._models = {
        31: RadarIID(
            iid=31,
            resolution_mode="auto",
            ci_lat=51.25,
            ci_lon=-1.25,
            ci_cep_m=1500.0,
            ci_n_pairs=9,
            ci_last_updated=time.time(),
            ci_valid=True,
            ci_quality="accepted",
            ci_config_epoch=1,
            ci_solve_epoch=1,
            position_config_epoch=1,
        )
    }

    prior_state = radar_api._state
    radar_api._state = state
    try:
        payload = asyncio.run(radar_api.get_iid_location(31))
    finally:
        radar_api._state = prior_state

    assert payload["source"] == "coincident_illumination"
    assert payload["lat"] == 51.25
    assert payload["lon"] == -1.25


def test_get_iid_location_keeps_combined_solution_diagnostic_only():
    state = RadarState()
    state._models = {
        32: RadarIID(
            iid=32,
            resolution_mode="auto",
            lat=51.000,
            lon=-1.000,
            cep_m=4000.0,
            fm_lat=51.010,
            fm_lon=-1.010,
            fm_cep_m=1200.0,
            ci_lat=51.015,
            ci_lon=-1.005,
            ci_cep_m=1600.0,
            **_fm_authority_metadata(),
        )
    }

    prior_state = radar_api._state
    radar_api._state = state
    try:
        payload = asyncio.run(radar_api.get_iid_location(32))
    finally:
        radar_api._state = prior_state

    assert payload["source"] == "fm"
    assert payload["cep_m"] == 1200.0


def test_get_iid_tdoa_evidence_returns_disabled():
    # TDOA solver is disabled; evidence endpoint must return available=False with no layers.
    state = RadarState()
    state._models = {7: RadarIID(iid=7, status="SINGLE_RADAR")}

    prior_state = radar_api._state
    radar_api._state = state
    try:
        payload = asyncio.run(radar_api.get_iid_evidence_method(7, "tdoa"))
    finally:
        radar_api._state = prior_state

    assert payload["available"] is False
    assert payload["method"] == "tdoa"
    assert payload["layers"] == []


def test_get_iid_coincident_illumination_evidence_returns_predicted_fm_rays():
    state = RadarState()
    state._models = {
        8: RadarIID(
            iid=8,
            resolution_mode="auto",
            period_s=10.0,
            fm_lat=51.0,
            fm_lon=-1.0,
            fm_cep_m=900.0,
        )
    }
    state._live_completed_frames[8] = deque([
        SweepFrame(
            frame_index=0,
            sweep_start_us=1_000_000.0,
            ref_icao="AAAAAA",
            ref_lat=51.10,
            ref_lon=-1.0,
            ref_arrival_us=1_000_000.0,
            observations=[
                SweepFrameObservation("BBBBBB", 51.20, -1.0, 1_010_000.0),
                SweepFrameObservation("CCCCCC", 51.30, -1.0, 1_020_000.0),
                SweepFrameObservation("DDDDDD", 51.40, -1.0, 1_030_000.0),
            ],
            quality="good",
            period_s=10.0,
        ),
    ])

    prior_state = radar_api._state
    radar_api._state = state
    try:
        payload = asyncio.run(radar_api.get_iid_evidence_method(8, "coincident_illumination"))
    finally:
        radar_api._state = prior_state

    assert payload["available"] is True
    assert payload["validation"]["available"] is True
    ray_layer = next(layer for layer in payload["layers"] if layer["label"] == "Predicted Coincident Rays")
    assert ray_layer["features"]
    assert ray_layer["features"][0]["properties"]["line_type"] == "predicted_coincident_ray"
    assert ray_layer["features"][0]["properties"]["validation"] == "support"


def test_get_iid_coincident_illumination_evidence_requires_fm_solution():
    state = RadarState()
    state._models = {8: RadarIID(iid=8, resolution_mode="auto")}

    prior_state = radar_api._state
    radar_api._state = state
    try:
        payload = asyncio.run(radar_api.get_iid_evidence_method(8, "coincident_illumination"))
    finally:
        radar_api._state = prior_state

    assert payload["available"] is False
    assert payload["reason"] == "forward-model solution required"
    assert payload["layers"] == []


def test_get_iid_coincident_diagnostics_reports_solver_progress():
    pair_rows = []
    families = [
        ("AAAAAA", "AAA001", (51.05, -1.20), (51.45, -0.60)),
        ("BBBBBB", "BBB001", (51.00, -0.80), (51.50, -0.90)),
        ("CCCCCC", "CCC001", (51.15, -1.25), (51.35, -0.45)),
        ("DDDDDD", "DDD001", (50.95, -1.05), (51.55, -0.65)),
    ]
    for family_idx, (icao_a, icao_b, a, b) in enumerate(families):
        for repeat_idx, offset in enumerate((0.0, 40.0, -35.0)):
            pair_rows.append({
                "iid": 8,
                "ts": 1_000.0 + family_idx * 30.0 + repeat_idx * 5.0,
                "icao_a": icao_a,
                "icao_b": icao_b,
                "lat_a": a[0],
                "lon_a": a[1],
                "lat_b": b[0],
                "lon_b": b[1],
                "tdoa_us": 120.0 + offset,
                "receiver_lat": 51.0,
                "receiver_lon": -1.0,
            })

    class FakeStatsDB:
        def load_calibration_pairs(self, iid, limit=2000):
            assert iid == 8
            return pair_rows

    state = RadarState()
    state._models = {
        8: RadarIID(
            iid=8,
                resolution_mode="auto",
                fm_lat=51.24,
                fm_lon=-0.86,
                fm_cep_m=900.0,
                ci_lat=51.25,
                ci_lon=-0.85,
                ci_cep_m=1400.0,
            ci_n_pairs=12,
            ci_last_updated=1_234.0,
        )
    }

    prior_state = radar_api._state
    prior_db_module = sys.modules.get("db")
    radar_api._state = state
    sys.modules["db"] = SimpleNamespace(stats_db=FakeStatsDB())
    # Clear any stale cache entry that could mask a real computation failure.
    radar_api._diag_cache.pop("8:coincident", None)
    try:
        payload = asyncio.run(radar_api.get_iid_coincident_diagnostics(8))
    finally:
        radar_api._state = prior_state
        if prior_db_module is not None:
            sys.modules["db"] = prior_db_module
        else:
            del sys.modules["db"]

    assert payload["available"] is True
    assert payload["status"] == "ready"
    assert payload["stable_families"] == 4
    assert payload["coincident_pairs"] == 12
    assert payload["usable_lines"] >= 4
    assert payload["intersections"] >= 3
    assert payload["stored_solution"]["source"] == "coincident_illumination"
    assert payload["top_families"][0]["stable"] is True


def test_get_iid_fm_diagnostics_includes_last_run_status():
    state = RadarState()
    state._models = {
        8: RadarIID(
            iid=8,
            resolution_mode="auto",
            status="SINGLE_RADAR",
            period_s=10.0,
            fm_lat=51.1,
            fm_lon=-1.2,
            fm_cep_m=900.0,
            fm_n_observations=12,
            fm_last_run={
                "ts": 1234.0,
                "success": False,
                "stored": False,
                "elapsed_ms": 321.0,
                "stage": "quality_gates",
                "reason": "intersection quality gate failed: dominance_ratio",
                "detail": {"n_frames": 4, "n_pairs": 6},
            },
        )
    }

    prior_state = radar_api._state
    radar_api._state = state
    try:
        payload = asyncio.run(radar_api.get_iid_fm_diagnostics(8))
    finally:
        radar_api._state = prior_state

    assert payload["available"] is True
    last_run = payload["forward_model"]["last_run"]
    assert last_run["stage"] == "quality_gates"
    assert last_run["reason"] == "intersection quality gate failed: dominance_ratio"
    assert last_run["detail"] == {"n_frames": 4, "n_pairs": 6}


def test_get_iid_inscribed_angle_and_forward_model_evidence_returns_geometry_layers():
    state = RadarState()
    state._models = {
        9: RadarIID(iid=9, period_s=4.0, fm_lat=51.5, fm_lon=-1.5, fm_cep_m=800.0, fm_source="intersection_refined"),
    }
    state._live_completed_frames[9] = deque([
        SweepFrame(
            frame_index=0,
            sweep_start_us=0.0,
            ref_icao="AAAAAA",
            ref_lat=51.0,
            ref_lon=-1.0,
            ref_arrival_us=0.0,
            observations=[
                SweepFrameObservation("BBBBBB", 51.4, -1.2, 1_000_000.0),
                SweepFrameObservation("CCCCCC", 51.6, -1.8, 1_500_000.0),
            ],
            quality="good",
            period_s=4.0,
        )
    ], maxlen=state._LIVE_FRAMES_MAX)

    prior_state = radar_api._state
    radar_api._state = state
    try:
        inscribed = asyncio.run(radar_api.get_iid_evidence_method(9, "inscribed_angle"))
        forward_model = asyncio.run(radar_api.get_iid_evidence_method(9, "forward_model"))
        combined = asyncio.run(radar_api.get_iid_evidence(9))
    finally:
        radar_api._state = prior_state

    assert inscribed["available"] is True
    circle_layer = next(layer for layer in inscribed["layers"] if layer["label"] == "Inscribed-Angle Circles")
    assert circle_layer["features"]
    assert circle_layer["features"][0]["geometry"]["type"] == "Circle"

    assert forward_model["available"] is True
    bearing_layer = next(layer for layer in forward_model["layers"] if layer["label"] == "Predicted Bearings")
    assert bearing_layer["features"]
    assert combined["available"] is True
    assert {method["method"] for method in combined["methods"]} == {
        "tdoa",
        "coincident_illumination",
        "forward_model",
        "inscribed_angle",
    }


def test_get_iid_sweep_frame_fm_geometry_returns_pair_circles(monkeypatch):
    import config
    from radar.localiser import _bearing_deg

    true_lat, true_lon = 51.0, -1.0
    period_s = 10.0
    ref_icao, ref_lat, ref_lon = "AAAAAA", 51.4, -1.4
    aircraft = [
        ("BBBBBB", 50.6, -0.8),
        ("CCCCCC", 50.7, -1.3),
        ("DDDDDD", 51.5, -0.4),
        ("EEEEEE", 51.2, -1.5),
    ]
    ref_bearing = _bearing_deg(true_lat, true_lon, ref_lat, ref_lon)
    observations = []
    for icao, lat, lon in aircraft:
        phase_deg = (_bearing_deg(true_lat, true_lon, lat, lon) - ref_bearing) % 360.0
        observations.append(SweepFrameObservation(
            icao,
            lat,
            lon,
            int((phase_deg / 360.0) * period_s * 1_000_000),
            n_replies=3,
        ))

    monkeypatch.setattr(config, "RECEIVER_LAT", true_lat)
    monkeypatch.setattr(config, "RECEIVER_LON", true_lon)

    state = RadarState()
    state._models = {9: RadarIID(iid=9, period_s=period_s, status="SINGLE_RADAR")}
    state._live_completed_frames[9] = deque([
        SweepFrame(
            frame_index=0,
            sweep_start_us=0.0,
            ref_icao=ref_icao,
            ref_lat=ref_lat,
            ref_lon=ref_lon,
            ref_arrival_us=0.0,
            observations=observations,
            quality="good",
            period_s=period_s,
        )
    ], maxlen=state._LIVE_FRAMES_MAX)

    prior_state = radar_api._state
    radar_api._state = state
    try:
        payload = asyncio.run(radar_api.get_iid_sweep_frame_fm_geometry(9, 0))
    finally:
        radar_api._state = prior_state

    assert payload["available"] is True
    assert payload["ref_icao"] == "AAAAAA"
    assert payload["pair_circle_summary"]["total_raw_pair_circles"] == 10
    assert payload["pair_circle_summary"]["total_admitted_pair_circles"] >= 1
    circle_layer = next(layer for layer in payload["layers"] if layer["label"] == "Admitted Pair Circles")
    assert circle_layer["features"]
    assert circle_layer["features"][0]["geometry"]["type"] == "Circle"
    assert {"icao_a", "icao_b", "circle_score", "normalized_residual", "inlier"} <= set(payload["admitted_pair_circles"][0])
    assert payload["pair_circle_summary"]["admitted_pairs_not_containing_reference"] > 0


def test_get_iid_sweep_frame_fm_geometry_returns_frame_estimate_overlay(monkeypatch):
    import config
    import radar.forward_model as forward_model
    from radar.localiser import _bearing_deg

    true_lat, true_lon = 51.0, -1.0
    period_s = 10.0
    ref_icao, ref_lat, ref_lon = "AAAAAA", 51.4, -1.4
    aircraft = [
        ("BBBBBB", 50.6, -0.8),
        ("CCCCCC", 50.7, -1.3),
        ("DDDDDD", 51.5, -0.4),
        ("EEEEEE", 51.2, -1.5),
    ]
    ref_bearing = _bearing_deg(true_lat, true_lon, ref_lat, ref_lon)
    observations = []
    for icao, lat, lon in aircraft:
        phase_deg = (_bearing_deg(true_lat, true_lon, lat, lon) - ref_bearing) % 360.0
        observations.append(SweepFrameObservation(
            icao,
            lat,
            lon,
            int((phase_deg / 360.0) * period_s * 1_000_000),
            n_replies=3,
        ))

    state = RadarState()
    state._models = {9: RadarIID(iid=9, period_s=period_s, status="SINGLE_RADAR")}
    state._live_completed_frames[9] = deque([
        SweepFrame(
            frame_index=0,
            sweep_start_us=0.0,
            ref_icao=ref_icao,
            ref_lat=ref_lat,
            ref_lon=ref_lon,
            ref_arrival_us=0.0,
            observations=observations,
            quality="good",
            period_s=period_s,
        )
    ], maxlen=state._LIVE_FRAMES_MAX)

    monkeypatch.setattr(config, "RECEIVER_LAT", true_lat)
    monkeypatch.setattr(config, "RECEIVER_LON", true_lon)
    monkeypatch.setattr(forward_model, "_PER_FRAME_MIN_CONTRIBUTING_ARCS", 1)

    prior_state = radar_api._state
    radar_api._state = state
    try:
        payload = asyncio.run(radar_api.get_iid_sweep_frame_fm_geometry(9, 0))
    finally:
        radar_api._state = prior_state

    assert payload["pair_circle_summary"]["total_raw_pair_circles"] == 10
    assert payload["pair_circle_summary"]["total_admitted_pair_circles"] == len(payload["admitted_pair_circles"])
    assert payload["pair_circle_summary"]["total_inlier_pair_circles"] == len(payload["inlier_pair_circles"])
    assert payload["pair_circle_summary"]["admitted_pairs_not_containing_reference"] > 0
    assert payload["inlier_pair_circles"]
    assert all(pair["inlier"] for pair in payload["inlier_pair_circles"])
    circle_layer = next(layer for layer in payload["layers"] if layer["label"] == "Admitted Pair Circles")
    assert any(
        feature["properties"].get("inlier")
        for feature in circle_layer["features"]
        if feature["properties"].get("circle_type") == "admitted_pair_circle"
    )
