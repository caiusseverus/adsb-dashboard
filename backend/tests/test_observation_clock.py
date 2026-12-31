"""Replay read, processing and receiver clocks independently."""
import math
import pytest

import aircraft_state as state
from beast_clock import MLAT_TS_MARKER, TICKS_PER_S

IDENT = bytes.fromhex("8D4840D6202CC371C32CE0576098")
EVEN = bytes.fromhex("8D40621D58C382D690C8AC2863A7")
ODD = bytes.fromhex("8D40621D58C386435CC412692AD6")


@pytest.fixture
def receiver(monkeypatch):
    monkeypatch.setattr(state.config, "INGEST_MODE", "beast")
    monkeypatch.setattr(state.config, "MAX_RANGE_NM", 300)
    monkeypatch.setattr(state.config, "RECEIVER_LAT", 52)
    monkeypatch.setattr(state.config, "RECEIVER_LON", 4)
    monkeypatch.setattr(state.time, "time", lambda: 1000)
    monkeypatch.setattr(state.time, "monotonic", lambda: 100)
    return state.AircraftState()


def message(ticks, wall=1000, mono=100, raw=IDENT, **extra):
    return dict(raw=raw, timestamp=ticks, signal=50, received_wall=wall,
                received_mono=mono, **extra)


def test_queued_first_read_keeps_age_and_subsequent_spacing(receiver, monkeypatch):
    monkeypatch.setattr(state.time, "time", lambda: 1010)
    monkeypatch.setattr(state.time, "monotonic", lambda: 110)
    end = 4 * TICKS_PER_S
    for i in range(3):
        frame = message(end - (2-i) * TICKS_PER_S, 1002, 102,
                        read_end_ticks=end, enqueued_mono=102.25)
        receiver.process_messages_batch([(frame, None)])
        assert receiver._aircraft["4840D6"].last_seen == 1000 + i
        assert receiver._sec_counts[1000 + i] == 1
        assert state.decoder_phase_timings[-1]["queue_age_ms"] == 7750
    assert receiver.get_timing_now_us() == 10_000_000


def test_only_primary_advances_clock_even_when_rejected(receiver, monkeypatch):
    reads = []
    read = receiver._beast_clock.read

    def capture(raw, mono):
        reads.append((raw, mono))
        return read(raw, mono)

    monkeypatch.setattr(receiver._beast_clock, "read", capture)
    receiver.process_messages_batch([
        (message(120, raw=bytes(7)), None),
        (message(0), None),
        (message(MLAT_TS_MARKER), None),
        (message(800), "forwarded"),
        (message(132), None),
    ])
    assert reads == [(120, 100), (132, 100)]
    assert receiver.get_beast_decode_stats()["observation_time_sources"] == {"receiver": 2, "receipt": 3}
    assert [event[1] for event in receiver.get_timing_events(0)] == [1]


def test_wrap_reconnect_and_wall_adjustment_do_not_reset_time(receiver):
    receiver.process_message(message((1 << 48) - TICKS_PER_S, connection_generation=1))
    receiver.process_message(message(TICKS_PER_S, 900, 102, connection_generation=2))
    assert receiver._timing_epoch == 0
    assert receiver._aircraft["4840D6"].last_seen == 1002
    receiver.process_message(message(TICKS_PER_S // 2, 901, 103))
    assert receiver.receiver.last_message == receiver._aircraft["4840D6"].last_seen == 1002
    assert [e[1] for e in receiver.get_timing_events(0)] == [0, 2_000_000, 1_500_000]
    receiver.process_message(message(2 * TICKS_PER_S, 1200, 300))
    assert receiver._aircraft["4840D6"].last_seen == 1200


def test_a_receiver_that_restarts_soon_after_its_start_is_noticed(receiver):
    receiver.process_message(message(10 * TICKS_PER_S, connection_generation=1))
    receiver.process_message(message(20 * TICKS_PER_S, 1010, 110, connection_generation=1))
    receiver.process_message(message(5 * TICKS_PER_S, 1010, 110, connection_generation=7), "forwarded")
    receiver.process_message(message(19 * TICKS_PER_S, 1010, 110, connection_generation=1))
    assert receiver._timing_epoch == 0
    receiver.process_message(message(1 * TICKS_PER_S, 1012, 112, connection_generation=2))
    assert receiver._timing_epoch == 1


@pytest.mark.parametrize("secondary", [None, "forwarded"])
def test_cpr_does_not_pair_across_epoch_or_stream(receiver, secondary):
    receiver.process_message(message(60 * TICKS_PER_S, raw=ODD))
    receiver.process_message(message(TICKS_PER_S, 1001, 101, EVEN), secondary)
    assert receiver._timing_epoch == int(secondary is None)
    assert not receiver._aircraft["40621D"].adsb_position_history
    receiver.process_message(message(2 * TICKS_PER_S, 1002, 102, ODD), secondary)
    assert len(receiver._aircraft["40621D"].adsb_position_history) == 1


def test_slow_receiver_cannot_age_active_aircraft_out_of_live_window(receiver, monkeypatch):
    # The live feed advanced only about 5 s in 17 s of continuous reads.
    clock = [1000.0]
    monkeypatch.setattr(state.time, "time", lambda: clock[0])
    receiver._timing_wanted_until = math.inf  # as with the Timing page open
    for second in range(150):
        clock[0] = 1000 + second
        ticks = (1 + second) * TICKS_PER_S // 3
        receiver.process_message(message(ticks, clock[0], 100 + second, read_end_ticks=ticks))
        if second >= 12:
            snap = receiver.get_snapshot()
            assert snap["msg_per_sec"] > 0
            assert snap["receiver"]["last_message_age_s"] <= 5
    assert receiver._timing_epoch == 0
    assert receiver._timing_events[-1][1] == 149 * TICKS_PER_S // 3
    assert receiver.get_beast_decode_stats()["observation_time_sources"]["reanchored"] > 0
    clock[0] += 15
    assert receiver.get_snapshot()["msg_per_sec"] == 0


def test_delayed_read_catchup_and_late_frame_keep_original_times(receiver):
    receiver.process_message(message(100 * TICKS_PER_S))
    for second in (1, 2, 10):
        receiver.process_message(message((100+second)*TICKS_PER_S, 1010, 110))
        assert receiver._aircraft["4840D6"].last_seen == 1000 + second
    for delta in (0, 3, 6):
        receiver.process_message(message(103 * TICKS_PER_S, 1010+delta, 110+delta))
    assert receiver._aircraft["4840D6"].last_seen == 1010


def test_a_receiver_restart_after_the_clock_was_put_back_does_not_hold_positions(receiver):
    receiver.process_message(message(100 * TICKS_PER_S, raw=EVEN, connection_generation=1))
    receiver.process_message(message(101 * TICKS_PER_S, 1001, 101, raw=ODD, connection_generation=1))
    aircraft = receiver._aircraft["40621D"]
    assert aircraft.lat is not None
    # 300 s back, and the receiver's counter from the start again.
    for i, raw in enumerate([EVEN, ODD, EVEN]):
        receiver.process_message(message((1 + 6*i) * TICKS_PER_S, 703 + 6*i, 103 + 6*i, raw=raw, connection_generation=2))
    assert receiver._timing_epoch == 1
    assert aircraft._position_ref[0] == 1 and aircraft.last_pos_ts < 720
