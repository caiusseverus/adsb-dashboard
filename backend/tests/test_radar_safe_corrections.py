"""Early/late classes, the chart cache, and failures that used to be hidden."""

import logging

import pytest

import radar.sweep as sweep_module
from radar.models import RadarIID
from radar.sweep import LiveSyncState, RadarState
from radar.sweep_diagnostics import (
    build_compact_residual_observations_from_entries,
    evaluate_frame_reference_trial,
)

RECEIVER = (51.0, 0.0)
RADAR = (51.9, 0.0)  # 100 km north of the receiver
AIRCRAFT = (51.45, 0.72)  # level with the midpoint, well to the east
BEARING_FROM_RADAR = 135.0  # within a degree
ARRIVAL_US = 4_000_000.0


def _state(monkeypatch, *, receiver=RECEIVER, pinned=True):
    monkeypatch.setattr(sweep_module.time, "time", lambda: 1_000.0)
    state = RadarState(receiver_lat=receiver[0], receiver_lon=receiver[1])
    state._models[7] = RadarIID(
        iid=7, status="SINGLE_RADAR", period_s=4.0,
        resolution_mode="locked_position" if pinned else None,
        manual_lat=RADAR[0] if pinned else None,
        manual_lon=RADAR[1] if pinned else None,
    )
    # One full turn after the epoch, the beam points at the phase offset.
    state._live_sync_states[7] = LiveSyncState(
        iid=7, period_s=4.0, phase_epoch_us=0.0, phase_offset_deg=BEARING_FROM_RADAR,
        sync_quality=1.0, sync_jitter_deg=2.0, last_sync_update_ts=1_000.0,
        source="go_frame_sync", usable=True,
    )
    state._iid_latest_arrival_us[7] = ARRIVAL_US
    state._adsb_tracker.update("AAAAAA", *AIRCRAFT, ts=999.9)
    return state


def _recorded(state):
    state._record_df11_residual_snapshot(7, "AAAAAA", ARRIVAL_US, -15.0)
    return list(state._live_df11_recorded_residual_events.get(7) or [])


def _recomputed(state):
    return state._build_df11_residual_observations(
        state._live_sync_states[7], [(ARRIVAL_US, 7, "AAAAAA", -15.0)], ARRIVAL_US,
    )


@pytest.mark.parametrize("rows", [_recorded, _recomputed])
def test_reply_on_the_beam_is_on_time_when_radar_is_far_from_receiver(monkeypatch, rows):
    (row,) = rows(_state(monkeypatch))
    assert row["timing_class"] == "on_time"
    assert abs(row["residual_deg"]) < 2.0
    # The signal travels from the aircraft to the receiver, so range stays there.
    assert row["range_nm"] == pytest.approx(38.4, abs=1.0)


@pytest.mark.parametrize("rows", [_recorded, _recomputed])
def test_no_timing_class_without_a_radar_position(monkeypatch, rows):
    assert rows(_state(monkeypatch, pinned=False)) == []


def test_compact_rows_without_a_residual_are_not_called_on_time():
    rows = [{"icao": "A", "residual_deg": None, "bearing_deg": None}, {"icao": "B", "residual_deg": 1.0}]
    built = build_compact_residual_observations_from_entries(rows, "test", 6.0)
    assert [row["icao"] for row in built] == ["B"]


def test_unset_receiver_position_stays_unset(monkeypatch):
    state = _state(monkeypatch, receiver=(None, None))
    assert state._receiver_lat is None and state._receiver_lon is None
    for (row,) in (_recorded(state), _recomputed(state)):
        assert row["timing_class"] == "on_time"
        assert row["range_nm"] is None


def test_receiver_on_the_equator_or_meridian_is_a_real_position():
    state = RadarState(receiver_lat=0.0, receiver_lon=0.0)
    assert (state._receiver_lat, state._receiver_lon) == (0.0, 0.0)


def test_geographic_calibration_works_without_a_receiver_position(monkeypatch, tmp_path):
    state = _state(monkeypatch, receiver=(None, None))
    state._geographic_phase_store_path = tmp_path / "calibration.json"
    record = state.set_geographic_phase_calibration(7, {"offset_deg": 10.0, "max_age_s": 60.0})
    assert record["geographic_phase_location_lat"] is None
    result = state.evaluate_geographic_phase_calibration(7, state._live_sync_states[7])
    assert "context_mismatch" not in str(result)


def test_calibration_for_a_known_receiver_is_rejected_once_it_is_unset(monkeypatch, tmp_path):
    state = _state(monkeypatch)
    state._geographic_phase_store_path = tmp_path / "calibration.json"
    state.set_geographic_phase_calibration(7, {"offset_deg": 10.0, "max_age_s": 60.0})
    state._receiver_lat = state._receiver_lon = None
    result = state.evaluate_geographic_phase_calibration(7, state._live_sync_states[7])
    assert "context_mismatch_receiver_lat" in str(result)


def test_reference_trial_without_a_receiver_skips_the_travel_time():
    class Reply:
        def __init__(self, icao, lat, lon):
            self.icao, self.lat, self.lon = icao, lat, lon
            self.arrival_us, self.interpolated = 1_000_000.0, False

    class Frame:
        quality, ref_interpolated = "good", False
        ref_icao, ref_lat, ref_lon, ref_arrival_us = "A", 52.0, 0.1, 1_000_000.0
        observations = [Reply("B", 52.1, 0.2), Reply("C", 52.2, 0.3), Reply("D", 52.3, 0.4)]

    assert evaluate_frame_reference_trial([Frame()], 4.0, RADAR, (None, None))["frames"] == 1


def _chart_state():
    state = RadarState()
    state._iid_latest_arrival_us[7] = 12_000_000.0
    state._chart_burst_residual_seq[7] = 0
    state._chart_df11_residual_seq[7] = 0
    return state


def test_polling_with_advancing_cursors_does_not_grow_the_cache():
    state = _chart_state()
    for seq in range(200):
        state._chart_burst_residual_seq[7] = seq
        state.get_chart_history(7, incremental=True, since_burst_seq=seq, since_df11_seq=0)
    assert len(state._chart_history_cache) <= 1


def test_full_replies_are_shared_and_expired_ones_are_removed(monkeypatch):
    state = _chart_state()
    clock = [100.0]
    monkeypatch.setattr(sweep_module.time, "monotonic", lambda: clock[0])
    first = state.get_chart_history(7, window_s=60.0)
    assert state.get_chart_history(7, window_s=60.0) is first
    for width in range(50):
        clock[0] += 10.0
        state.get_chart_history(7, window_s=60.0, max_burst_points=100 + width)
    assert len(state._chart_history_cache) == 1


def test_cursor_reset_is_still_reported_after_a_plain_full_reply():
    state = _chart_state()
    assert state.get_chart_history(7)["chart_cursors"]["reset_required"] is False
    cursors = state.get_chart_history(7, incremental=True, since_burst_seq=9)["chart_cursors"]
    assert cursors["reset_required"] is True
    assert cursors["reset_reason"] == "burst_cursor_ahead"


def _batch(n=1):
    return [(12_000_000 * (i + 1), 7, "ABCDEF", -10.0) for i in range(n)]


def test_failing_event_sink_is_logged_once_and_the_batch_still_counts(caplog):
    state = RadarState(receiver_lat=51.0, receiver_lon=0.0)

    def broken_sink(*_args):
        raise RuntimeError("worker gone")

    state.radar_core_event_sink = broken_sink
    with caplog.at_level(logging.WARNING, logger="radar.sweep"):
        for _ in range(5):
            state.on_df11_batch(_batch())
    records = [r for r in caplog.records if "worker" in r.getMessage()]
    assert len(records) == 1
    assert "worker gone" in caplog.text
    assert 7 in state._iid_latest_arrival_us


def test_failing_batch_is_logged_with_the_number_hidden(monkeypatch, caplog):
    state = RadarState(receiver_lat=51.0, receiver_lon=0.0)
    clock = [100.0]
    monkeypatch.setattr(sweep_module.time, "monotonic", lambda: clock[0])

    state._open_chart(7)

    def broken(*_args):
        raise ValueError("bad residual")

    monkeypatch.setattr(state, "_record_df11_residual_snapshot", broken)
    with caplog.at_level(logging.WARNING, logger="radar.sweep"):
        for _ in range(4):
            state.on_df11_batch(_batch())
        clock[0] += 61.0
        state.on_df11_batch(_batch())
    messages = [r.getMessage() for r in caplog.records]
    assert len(messages) == 2
    assert "3 more" in messages[1]
