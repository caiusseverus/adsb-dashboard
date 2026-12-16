"""Regression contracts for ingestion timing, source ownership and position validation."""
import pytest

import aircraft_state as state
from beast_clock import TICKS_PER_S
from receiver_metrics import Second

ICAO = "4840D6"
IDENTIFICATION = bytes.fromhex("8D4840D6202CC371C32CE0576098")
NOW = 1_700_000_000.0


@pytest.fixture
def receiver(monkeypatch):
    monkeypatch.setattr(state.config, "INGEST_MODE", "beast")
    monkeypatch.setattr(state.time, "time", lambda: NOW)
    return state.AircraftState()


def frame(ticks, signal=60, stream=None, raw=IDENTIFICATION):
    return {"raw": raw, "timestamp": ticks, "signal": signal}, stream


def test_delayed_batch_preserves_receiver_interval(receiver, monkeypatch):
    receiver.process_messages_batch([frame(120)])
    ac = receiver._aircraft[ICAO]
    first = ac.last_seen
    monkeypatch.setattr(state.time, "time", lambda: NOW + 4)
    receiver.process_messages_batch([frame(120 + TICKS_PER_S)])
    assert ac.msg_count == 2
    assert ac.first_seen == first == NOW
    assert ac.last_seen - first == pytest.approx(1)


@pytest.mark.parametrize("timestamp", [99, 100, 101])
def test_reject_impossible_jump(timestamp):
    ac = state.Aircraft(icao=ICAO, lat=51, lon=0, pos_global=True, last_pos_ts=100)
    assert not state._accept_adsb_position(ac, 52, 0, True, True, timestamp)
    assert (ac.lat, ac.lon, ac.last_pos_ts) == (51, 0, 100)


def test_identification_does_not_publish_a_fix(receiver, monkeypatch):
    ac = state.Aircraft(icao=ICAO, lat=51, lon=0, pos_global=True, last_pos_ts=NOW,
                        pos_reliable_odd=10, pos_reliable_even=10)
    receiver._aircraft[ICAO] = ac
    assert state._pos_reliable(ac)
    calls = []
    monkeypatch.setattr(Second, "position", lambda self, aircraft, ts: calls.append(ts))
    receiver.process_messages_batch([frame(120)])
    assert ac.msg_count == 1
    assert not calls


def test_rejected_discontinuity_keeps_clocks_consistent(receiver):
    start = 50 * TICKS_PER_S
    receiver.process_messages_batch([
        frame(start), frame(TICKS_PER_S, raw=bytes(7)), frame(start + 12),
    ])
    assert receiver._aircraft[ICAO].msg_count == 2
    assert sum(receiver.receiver.current.rejected.values()) == 1
    assert receiver._timing_epoch == receiver._beast_clock.epoch == 1
    assert sum(receiver._sec_counts.values()) == 3


def test_mlat_fix_stays_off_radar_export(receiver, monkeypatch):
    import main

    monkeypatch.setattr(main, "_radar_core_position_last_sent", {})
    monkeypatch.setattr(main, "_radar_core_position_skipped", 0)
    receiver._aircraft[ICAO] = state.Aircraft(
        icao=ICAO, lat=51, lon=0, last_pos_ts=NOW, mlat=True, _pos_source="mlat",
    )
    position, = receiver.get_positions_snapshot()
    monkeypatch.setattr(main, "_radar_core_ineligible_origins", {})
    assert not main._should_forward_radar_core_position(position, NOW)


def test_timing_history_retains_sub_microsecond_spacing(receiver):
    receiver.process_messages_batch([frame(101), frame(112)])
    first, second = receiver._timing_events
    assert second[1] - first[1] == 11
    assert [event[1] for event in receiver.get_timing_events(0)] == [0, 0]


def test_local_signal_excludes_forwarded_and_synthetic_frames(receiver):
    receiver.process_messages_batch([
        frame(120), frame(120, 80, "aux"), frame(state._MLAT_TS_MARKER, 90, "aux"),
    ])
    second = receiver.receiver.current
    assert (second.local, second.forwarded, second.synthetic) == (1, 1, 1)
    samples = list(receiver._aircraft[ICAO].signal_recent_raws)
    assert samples == [60]


def test_hybrid_counts_overlapping_message_once(receiver, monkeypatch):
    monkeypatch.setattr(state.config, "INGEST_MODE", "hybrid")
    receiver.update_from_json([{"hex": ICAO, "messages": 100}], NOW, 100)
    ac = receiver._aircraft[ICAO]
    baseline = ac.msg_count
    receiver.process_messages_batch([frame(120)])
    assert ac.msg_count == baseline + 1
    receiver.update_from_json([{"hex": ICAO, "messages": 101}], NOW + 1, 101)
    assert ac.msg_count == baseline + 1
