"""The length of a radar's pulse sequence: from its beat, and from copies of a shorter one."""
import numpy as np
import pytest

from radar.pulse_cycle import cycle_from_beat, find_beat, merge_copies
from radar.pulse_pattern import KNOWN

WAIT = 12_000.0


def table(pulses=128, seed=1, size=250.0):
    """How far each pulse of a sequence is from an even beat."""
    return np.random.default_rng(seed).uniform(-size, size, pulses)


def heard(shifts, seconds, wait=WAIT, share=0.05, seed=2, noise=0.8, strays=0, wander=None):
    """Some of the pulses, as short sweeps: a few in a row, then nothing for a while."""
    rng = np.random.default_rng(seed)
    count = int(seconds * 1e6 / wait)
    times = np.arange(count) * wait + np.resize(shifts, count)
    sweeps = rng.random(count // 6 + 1) < 2 * share
    times = times[np.repeat(sweeps, 6)[:count] & (rng.random(count) < 0.5)]
    times = np.concatenate([times, rng.uniform(0, seconds * 1e6, strays)])
    times += rng.normal(0, noise, len(times)) + (wander(times) if wander else 0)
    return 5e9 + np.sort(times)


def test_a_minute_is_enough_for_a_well_heard_radar():
    times = heard(table(), 60)
    assert len(times) < 300
    assert cycle_from_beat(times) == pytest.approx(128 * WAIT, abs=1)


def test_the_shortest_repeat_is_found_not_a_multiple():
    for seed in range(5):
        assert cycle_from_beat(heard(table(64, seed), 240, seed=seed)) == pytest.approx(64 * WAIT, abs=1)


def test_strays_and_a_wandering_receiver_clock():
    times = heard(table(), 600, strays=60, wander=lambda t: 25 * np.sin(t / 90e6))
    assert cycle_from_beat(times) == pytest.approx(128 * WAIT, abs=1)


def test_two_waits_with_small_shifts_on_top():
    shifts = np.tile([0.0, -2500.0], 32) + table(64, size=60)
    assert cycle_from_beat(heard(shifts, 240)) == pytest.approx(64 * WAIT, abs=1)


def test_a_step_through_a_table_is_not_taken_for_the_table():
    """Every third entry: all pulses fit in a third of the cycle as well, but only a third of those would be sent."""
    shifts = np.resize(KNOWN[0][3 * np.arange(128) % 128], 128) * WAIT / 3
    assert cycle_from_beat(heard(shifts, 180)) == pytest.approx(128 * WAIT, abs=1)
    phases = np.arange(128) * WAIT + shifts
    slots = [[float(p), 5] for p in phases]
    assert merge_copies(slots, 128 * WAIT) == (slots, 128 * WAIT)


def nearly_alike(pulses=24):
    """A sequence whose halves differ by a few µs only, as those of some radars in North America do."""
    half = table(pulses // 2, seed=5, size=900)
    apart = np.resize([2.0, 4.0, -4.0, 4.0, -14.0, 5.0, -5.0, 3.0, 14.0, -5.0, 4.0, 2.0], pulses // 2)
    return np.concatenate([half, half + apart])


def test_halves_nearly_alike_are_not_the_whole_sequence():
    for seed in range(4):
        assert cycle_from_beat(heard(nearly_alike(), 400, seed=seed)) == pytest.approx(24 * WAIT, abs=1)


def test_differences_too_small_to_tell_do_not_make_it_longer():
    shifts = np.tile(table(16), 14) + np.random.default_rng(3).normal(0, 0.4, 224)
    assert cycle_from_beat(heard(shifts, 600, noise=0.3)) == pytest.approx(16 * WAIT, abs=1)


def test_a_steady_radar_gets_a_cycle_of_usable_length():
    cycle = cycle_from_beat(heard(np.zeros(1), 120))
    assert cycle >= 100e3 and cycle / WAIT == pytest.approx(round(cycle / WAIT), abs=1e-3)


def test_waits_drawn_at_random_have_no_cycle():
    for seed in range(8):
        rng = np.random.default_rng(seed)
        pulses = np.cumsum(rng.choice([2700.0, 5300.0, 7960.0], 90_000) + rng.uniform(-20, 20, 90_000))
        assert cycle_from_beat(pulses[rng.random(len(pulses)) < 0.06][:2500]) is None
        # Or at random around a beat that does hold.
        assert cycle_from_beat(heard(rng.uniform(-300, 300, 60_000), 300, seed=seed)) is None


def test_too_little_heard_says_nothing():
    assert find_beat(np.array([0.0, 12e3, 5e6, 9e6])) is None
    assert cycle_from_beat(heard(table(), 60, share=0.004)) is None


def copies(phases, length, times, share, seed=3, noise=1.0):
    rng = np.random.default_rng(seed)
    places = (phases + length * np.arange(times)[:, None]).ravel()
    places = places[rng.random(len(places)) < share]
    return [[float(p), int(n), 10.0 * n] for p, n in
            zip((places + rng.normal(0, noise, len(places))) % (times * length), rng.integers(2, 6, len(places)))]


def test_copies_are_merged_and_their_counts_added():
    phases, length = np.arange(128) * WAIT + table() + 300, 128 * WAIT
    for times in 3, 5, 8, 12:
        slots = copies(phases, length, times, 0.6)
        merged, cycle = merge_copies(slots, times * length)
        assert cycle == pytest.approx(length)
        assert len(merged) <= 128 and sum(s[1] for s in merged) == sum(s[1] for s in slots)
        assert max(s[2] for s in merged) == max(s[2] for s in slots)
        assert [s[0] for s in merged] == sorted(s[0] for s in merged)
        assert all(np.abs(phases - s[0]).min() < 4 for s in merged)


def test_a_place_at_the_ends_of_the_cycle_is_one():
    phases, length = np.arange(20) * WAIT + table(20), 20 * WAIT
    phases -= phases[0]
    merged, _ = merge_copies(copies(phases, length, 5, 1.0), 5 * length)
    assert len(merged) == 20


def test_other_sequences_are_not_merged():
    phases = np.concatenate([np.arange(128) * WAIT + table(128, 1), np.arange(128, 256) * WAIT + table(128, 2)])
    slots = [[float(p), 4] for p in phases]
    assert merge_copies(slots, 256 * WAIT) == (slots, 256 * WAIT)
    few = [[1000.0 * k, 3] for k in range(5)]
    assert merge_copies(few, 1e6) == (few, 1e6)


def test_pulses_stored_twice_are_no_copies():
    """Aviano as heard at Ferrara: many pulses as two places 5 µs apart, in steps of three through a table."""
    phases = (np.arange(128) + KNOWN[0][3 * np.arange(128) % 128] / 3) * WAIT
    slots = sorted([[float(p), 30] for p in phases] + [[float(p) + 5.3, 25] for p in phases[::2]])
    assert merge_copies(slots, 128 * WAIT) == (slots, 128 * WAIT)
