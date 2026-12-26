"""One clock for the timing page and the radar, through receiver restarts.

The receiver stamps messages with a 48-bit, 12 MHz counter that starts again
when readsb does. Everything downstream needs a time that never jumps.
"""

import pytest

from beast_clock import BeastClock

# Until 15 Dec 2026 this file also tested the code-level sync (radar/sweep.py and the modules only it
# used), removed in stage 4b-4d: test_radar_and_timing_page_share_one_clock,
# test_radar_time_never_steps_back_over_a_restart, test_mlat_messages_never_reach_the_radar,
# test_messages_without_a_timestamp_do_not_disturb_the_clock,
# test_a_reply_is_not_given_a_radar_from_before_a_long_restart.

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


def test_second_restart_within_half_a_minute():
    """The receiver starts, runs 20 s and starts again: a small step back, but over a new connection."""
    clock = BeastClock()
    _read(clock, 10.0, 0.0)
    _read(clock, 20.0, 10.0)
    clock.reconnected()
    assert [_read(clock, raw, raw + 11.0) for raw in (1.0, 2.0, 9.0, 10.0, 20.0)] == [12.0, 13.0, 20.0, 21.0, 31.0]
    assert clock.epoch == 1


def test_reconnecting_to_the_same_receiver_is_not_a_restart():
    clock = BeastClock()
    _read(clock, 10.0, 0.0)
    clock.reconnected()
    assert _read(clock, 9.5, 5.0) == 0.0  # what was on its way still counts
    assert _read(clock, 15.0, 5.0) == pytest.approx(5.0)
    assert _read(clock, 5.0, 5.0) == 0.0  # caught up: late messages have their usual time again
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


