"""Pre-fix ingestion probes. Remove each strict xfail when its phase lands.

Only the final contract check can xfail. Broken fixture setup, unexpected
rejections and other assertions must still fail the suite.
"""
import pytest

import aircraft_state as state
from beast_clock import TICKS_PER_S
from receiver_metrics import Second

ICAO = "4840D6"
IDENTIFICATION = bytes.fromhex("8D4840D6202CC371C32CE0576098")
NOW = 1_700_000_000.0


class KnownDefect(AssertionError):
    pass


def pending(reason):
    return pytest.mark.xfail(strict=True, raises=KnownDefect, reason=reason)


@pytest.fixture
def receiver(monkeypatch):
    monkeypatch.setattr(state.config, "INGEST_MODE", "beast")
    monkeypatch.setattr(state.time, "time", lambda: NOW)
    return state.AircraftState()


def frame(ticks, signal=60, stream=None, raw=IDENTIFICATION):
    return {"raw": raw, "timestamp": ticks, "signal": signal}, stream


@pending("C01 processing delay inflates observation freshness")
def test_delayed_batch_preserves_receiver_interval(receiver, monkeypatch):
    receiver.process_messages_batch([frame(120)])
    ac = receiver._aircraft[ICAO]
    first = ac.last_seen
    monkeypatch.setattr(state.time, "time", lambda: NOW + 4)
    receiver.process_messages_batch([frame(120 + TICKS_PER_S)])
    assert ac.msg_count == 2
    if ac.last_seen - first != pytest.approx(1):
        raise KnownDefect(f"One second on receiver became {ac.last_seen - first}s")


@pytest.mark.parametrize("timestamp", [
    pytest.param(99, marks=pending("C02 stale fix bypasses speed check")),
    pytest.param(100, marks=pending("C02 simultaneous fix bypasses speed check")),
    101,
])
def test_reject_impossible_jump(timestamp):
    ac = state.Aircraft(icao=ICAO, lat=51, lon=0, pos_global=True, last_pos_ts=100)
    if state._accept_adsb_position(ac, 52, 0, True, True, timestamp):
        raise KnownDefect(f"Accepted a 111 km jump at t={timestamp}")
    assert (ac.lat, ac.lon, ac.last_pos_ts) == (51, 0, 100)


@pending("C03 identification triggers a position callback at equal batch time")
def test_identification_does_not_publish_a_fix(receiver, monkeypatch):
    ac = state.Aircraft(icao=ICAO, lat=51, lon=0, pos_global=True, last_pos_ts=NOW,
                        pos_reliable_odd=10, pos_reliable_even=10)
    receiver._aircraft[ICAO] = ac
    assert state._pos_reliable(ac)
    calls = []
    monkeypatch.setattr(Second, "position", lambda self, aircraft, ts: calls.append(ts))
    receiver.process_messages_batch([frame(120)])
    assert ac.msg_count == 1
    if calls:
        raise KnownDefect(f"Spurious position callback at {calls}")


@pending("C04 rejected timestamp discontinuity splits rate and timing epochs")
def test_rejected_discontinuity_keeps_clocks_consistent(receiver):
    start = 50 * TICKS_PER_S
    receiver.process_messages_batch([
        frame(start), frame(TICKS_PER_S, raw=bytes(7)), frame(start + 12),
    ])
    assert receiver._aircraft[ICAO].msg_count == 2
    assert sum(receiver.receiver.current.rejected.values()) == 1
    if receiver._rate_clock.epoch != receiver._beast_clock.epoch:
        raise KnownDefect("Receiver clocks disagree on the restart")


@pending("C05 selected MLAT fix qualifies for ADS-B radar export")
def test_mlat_fix_stays_off_radar_export(receiver, monkeypatch):
    import main

    monkeypatch.setattr(main, "_radar_core_position_last_sent", {})
    monkeypatch.setattr(main, "_radar_core_position_skipped", 0)
    receiver._aircraft[ICAO] = state.Aircraft(
        icao=ICAO, lat=51, lon=0, last_pos_ts=NOW, mlat=True, _pos_source="mlat",
    )
    position, = receiver.get_positions_snapshot()
    if main._should_forward_radar_core_position(position, NOW):
        raise KnownDefect("Forwarded a fresh MLAT position")


@pending("C06 timing history discards fractional microseconds")
def test_timing_history_retains_sub_microsecond_spacing(receiver):
    receiver.process_messages_batch([frame(101), frame(112)])
    first, second = receiver._timing_events
    # Replay identical payloads. Apart from sequence, only arrival time differs.
    if first[1:] == second[1:]:
        raise KnownDefect("Eleven ticks collapsed to identical historical observations")


@pending("C08 auxiliary and synthetic samples enter local RF history")
def test_local_signal_excludes_forwarded_and_synthetic_frames(receiver):
    receiver.process_messages_batch([
        frame(120), frame(120, 80, "aux"), frame(state._MLAT_TS_MARKER, 90, "aux"),
    ])
    second = receiver.receiver.current
    assert (second.local, second.forwarded, second.synthetic) == (1, 1, 1)
    samples = list(receiver._aircraft[ICAO].signal_recent_raws)
    if samples != [60]:
        raise KnownDefect(f"Local signal history includes auxiliary samples {samples}")


@pending("C09 hybrid aircraft counter adds overlapping JSON and Beast inputs")
def test_hybrid_counts_overlapping_message_once(receiver, monkeypatch):
    monkeypatch.setattr(state.config, "INGEST_MODE", "hybrid")
    receiver.update_from_json([{"hex": ICAO, "messages": 100}], NOW, 100)
    ac = receiver._aircraft[ICAO]
    baseline = ac.msg_count
    receiver.process_messages_batch([frame(120)])
    assert ac.msg_count == baseline + 1
    receiver.update_from_json([{"hex": ICAO, "messages": 101}], NOW + 1, 101)
    if ac.msg_count != baseline + 1:
        raise KnownDefect(f"One reception added {ac.msg_count - baseline} messages")
