import asyncio
import os
import sys
import time
from collections import deque
from types import SimpleNamespace


sys.path.insert(0, os.path.dirname(os.path.dirname(__file__)))

from radar import api as radar_api
from radar.models import BurstRecord, RadarIID
from radar.sweep import LiveSyncState, RadarState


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
    for deq in state._burst_records.values():
        for rec in deq:
            state._reply_buckets.add(rec.centroid_us, rec.iid, rec.icao)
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




































def test_mark_unresolvable_suppresses_authoritative_position_and_can_clear(monkeypatch):
    state = RadarState()
    state._models = {
        45: RadarIID(
            iid=45,
            status="SINGLE_RADAR",
            fm_lat=51.0,
            fm_lon=-1.0,
            fm_cep_m=1200.0,
            **_fm_authority_metadata(),
        ),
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
    assert cleared["updated"] is True
    assert cleared["resolution_mode"] == "auto"












