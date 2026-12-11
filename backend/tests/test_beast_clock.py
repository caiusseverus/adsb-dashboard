"""One clock for the timing page and the radar, through receiver restarts.

The receiver stamps messages with a 48-bit, 12 MHz counter that starts again
when readsb does. Everything downstream needs a time that never jumps.
"""

import pytest

import aircraft_state as aircraft_state_module
from aircraft_state import AircraftState
from beast_clock import BeastClock
from radar.sweep import RadarState

TICKS_PER_S = 12_000_000
WRAP = 1 << 48
IID = 7
ICAO = 0xABC123


def _read(clock, raw_s, at_s):
    """Feed a counter value and the local time; return seconds on the timeline."""
    return clock.read(round(raw_s * TICKS_PER_S), at_s) / TICKS_PER_S


def test_runs_from_the_first_message():
    clock = BeastClock()
    assert [_read(clock, 300.0 + s, 10.0 + s) for s in (0.0, 1.0, 2.5)] == [0.0, 1.0, 2.5]
    assert clock.epoch == 0


def test_restart_continues_the_timeline():
    """Receiver up for 300 s, then restarted, as in the finding this fixes."""
    clock = BeastClock()
    for s in range(61):
        _read(clock, 300.0 + s, s)
    # Back after 4 s with the counter near zero.
    assert _read(clock, 0.5, 64.0) == pytest.approx(64.0)
    assert clock.epoch == 1
    # Passing the old starting value must not matter.
    assert _read(clock, 300.4, 363.9) == pytest.approx(363.9)
    assert _read(clock, 301.0, 364.5) == pytest.approx(364.5)
    assert clock.epoch == 1


def test_late_messages_keep_their_order():
    clock = BeastClock()
    assert _read(clock, 100.0, 0.0) == 0.0
    # The second message can be older than the first: never a huge number.
    assert _read(clock, 99.999, 0.0) == 0.0
    assert _read(clock, 101.0, 1.0) == pytest.approx(1.0)
    assert _read(clock, 100.9, 1.0) == pytest.approx(0.9)
    assert _read(clock, 101.1, 1.1) == pytest.approx(1.1)
    assert clock.epoch == 0


def test_counter_wrap_is_not_a_restart():
    clock = BeastClock()
    near_end = WRAP - TICKS_PER_S
    assert clock.read(near_end, 0.0) == 0
    assert clock.read(0, 1.0) == TICKS_PER_S
    # Late across the wrap, then on again.
    assert clock.read(WRAP - 120, 1.0) == TICKS_PER_S - 120
    assert clock.read(TICKS_PER_S, 2.0) == 2 * TICKS_PER_S
    assert clock.epoch == 0


def test_impossible_jump_forward_is_a_restart():
    clock = BeastClock()
    _read(clock, 10.0, 0.0)
    _read(clock, 11.0, 1.0)
    assert _read(clock, 50_000.0, 3.0) == pytest.approx(3.0)
    assert clock.epoch == 1
    assert _read(clock, 50_001.0, 4.0) == pytest.approx(4.0)
    assert clock.epoch == 1


def test_restart_after_months_is_not_taken_for_a_wrap():
    clock = BeastClock()
    uptime_s = 200 * 86_400.0  # more than half the counter's range
    _read(clock, uptime_s, 0.0)
    _read(clock, uptime_s + 5, 5.0)
    assert _read(clock, 1.0, 9.0) == pytest.approx(9.0)
    assert clock.epoch == 1


def test_held_up_messages_keep_the_receivers_time():
    """A paused feed delivers its backlog at once, or loses part of it."""
    clock = BeastClock()
    _read(clock, 10.0, 0.0)
    assert _read(clock, 10.1, 60.0) == pytest.approx(0.1)
    assert _read(clock, 40.0, 60.0) == pytest.approx(30.0)
    assert _read(clock, 70.0, 60.0) == pytest.approx(60.0)
    assert clock.epoch == 0


def test_timeline_keeps_single_ticks():
    clock = BeastClock()
    clock.read(13, 0.0)
    assert clock.read(26, 0.0) == 13


# ── through the decoder and into the radar ──────────────────────────────────

def _df11(iid=IID, icao=ICAO):
    data = bytes([0x5D]) + icao.to_bytes(3, "big")
    crc = 0
    for byte in data:
        crc ^= byte << 16
        for _ in range(8):
            crc = (crc << 1) ^ (0x1FFF409 if crc & 0x800000 else 0)
    return data + ((crc & 0xFFFFFF) ^ iid).to_bytes(3, "big")


@pytest.fixture
def pipeline(monkeypatch):
    mono = [0.0]
    monkeypatch.setattr(aircraft_state_module.time, "monotonic", lambda: mono[0])
    state, radar, sent = AircraftState(), RadarState(), []
    radar.radar_core_event_sink = lambda arrival_us, *_rest: sent.append(arrival_us)

    def feed(raw_ticks, at_s, stream=None):
        mono[0] = at_s
        events = state.process_messages_batch([({"raw": _df11(), "signal": 30, "timestamp": raw_ticks}, stream)])
        radar.on_df11_batch(events)
        return events

    return state, radar, sent, feed


def test_radar_and_timing_page_share_one_clock(pipeline):
    state, radar, sent, feed = pipeline
    # A message that is no use to the radar sets the starting point.
    state._timing_arrival_ref(5_000_000, None)
    feed(5_000_000 + 49_001, 0.1)
    assert sent == [pytest.approx(49_001 / 12)]
    assert state._timing_events[-1][1] == int(sent[0])
    assert radar.get_iid_latest_arrival_us(IID) == sent[0]


def test_radar_time_never_steps_back_over_a_restart(pipeline):
    state, _radar, sent, feed = pipeline
    for s in range(5):
        feed((300 + s) * TICKS_PER_S, float(s))
    for s in range(5):
        feed(s * TICKS_PER_S + 1, 8.0 + s)
    assert [round(us / 1e6, 3) for us in sent] == [0, 1, 2, 3, 4, 8, 9, 10, 11, 12]
    assert state._timing_epoch == 1


def test_mlat_messages_never_reach_the_radar(pipeline):
    _state, _radar, sent, feed = pipeline
    feed(TICKS_PER_S, 0.0)
    assert feed(99 * TICKS_PER_S, 1.0, stream="mlat") == []
    assert feed(aircraft_state_module._MLAT_TS_MARKER, 1.0) == []
    feed(2 * TICKS_PER_S, 1.0)
    assert sent == [0.0, pytest.approx(1e6)]


def test_messages_without_a_timestamp_do_not_disturb_the_clock(pipeline):
    state, _radar, sent, feed = pipeline
    feed(100 * TICKS_PER_S, 0.0)
    assert feed(0, 0.5) == []
    feed(101 * TICKS_PER_S, 1.0)
    assert sent == [0.0, pytest.approx(1e6)]
    assert state._timing_epoch == 0


def test_a_reply_is_not_given_a_radar_from_before_a_long_restart(pipeline):
    """The dwell cache compares times, so it must see the gap."""
    state, _radar, _sent, feed = pipeline
    feed(300 * TICKS_PER_S, 0.0)
    _iid, seen_us = state._last_iid_by_icao["ABC123"]
    later = state._timing_arrival_ref(TICKS_PER_S, None)
    assert later[1] >= seen_us
