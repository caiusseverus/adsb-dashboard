"""Radars that repeat their pulses: finding the sequence, keeping its clock, and distances from single replies."""
import math
import random
from types import SimpleNamespace

import numpy as np
import pytest

from radar import pulse_record
from radar.aircraft_pulses import PulseSequences, PulseTrain, find_cycle
from radar.aircraft_ranging import C_KM_PER_US, ecef

RX, SITE = (51.5, 0.2), (52.4, 0.6)
RX_XYZ, SITE_XYZ = ecef(*RX, 0.05), ecef(*SITE, 0.05)
START = 1e9


def sequence(pulses=64, seed=1, mean=12_000):
    """Phases of one cycle, and its length."""
    rng = random.Random(seed)
    gaps = [mean + rng.uniform(-900, 900) for _ in range(pulses)]
    return np.concatenate([[0], np.cumsum(gaps[:-1])]), float(sum(gaps))


def heard(phases, cycle, seconds, start=START, ppm=0.0, share=0.06, seed=2, noise=0.3):
    """When the pulses left that some aircraft with a known position answered."""
    rng = np.random.default_rng(seed)
    times = (phases + cycle * np.arange(int(seconds * 1e6 / cycle))[:, None]).ravel() * (1 + ppm * 1e-6)
    times = times[rng.random(len(times)) < share]
    return start + times + rng.normal(0, noise, len(times))


def taught(times, train=None):
    train = train or PulseTrain(5, SITE)
    for us in times:
        train.add(float(us))
        train.study()
    return train


def told(train, phases, cycle, us, ppm=0.0):
    """The pulses foretold for the 40 ms before us, and the true ones."""
    period = cycle * (1 + ppm * 1e-6)
    n = math.floor((us - START) / period)
    true = START + (phases + cycle * np.arange(n - 1, n + 2)[:, None]).ravel() * (1 + ppm * 1e-6)
    return train.expected(us - 40e3, us, us), true[(true >= us - 40e3) & (true <= us)]


def test_finds_the_cycle_and_tells_the_next_pulses():
    phases, cycle = sequence()
    times = heard(phases, cycle, 420)
    assert find_cycle(times) == pytest.approx(cycle, abs=0.5)
    train = taught(times)
    assert train.trusted()
    known, true = told(train, phases, cycle, times[-1] + 5e6)
    assert len(known) == len(true) >= 3
    assert known == pytest.approx(list(true), abs=2)


def test_a_clock_that_runs_fast_and_wanders_is_followed():
    phases, cycle = sequence()
    times = heard(phases, cycle, 600, ppm=2.8)
    bent = times + 15 * np.sin((times - START) / 200e6)   # up to 0.075 ppm more or less
    train = taught(bent)
    us = times[-1] + 2e6
    known, true = told(train, phases, cycle, us, ppm=2.8)
    shift = 15 * math.sin((us - START) / 200e6)
    assert known and all(min(abs(true + shift - k)) < 3 for k in known)


def test_random_pulses_foretell_nothing():
    rng = np.random.default_rng(3)
    pulses = np.cumsum(rng.choice([2700.0, 5250.0, 7950.0], 90_000) + rng.uniform(-40, 40, 90_000))
    times = START + pulses[rng.random(len(pulses)) < 0.06]
    train = taught(times)
    assert not train.trusted() and train.record() is None
    assert train.expected(times[-1], times[-1] + 1e6, times[-1]) == []


def test_a_saved_sequence_needs_only_its_clock_after_a_restart():
    phases, cycle = sequence()
    saved = taught(heard(phases, cycle, 420)).record()
    again = PulseTrain(saved["code"], SITE, saved["cycle_us"], saved["slots"])
    start = 7e9
    times = heard(phases, cycle, 90, start=start, ppm=-1.5, seed=9)
    taught(times, again)
    assert again.trusted()
    us = times[-1] + 1e6
    n = math.floor((us - start) / cycle)
    true = start + (phases + cycle * np.arange(n - 1, n + 2)[:, None]).ravel() * (1 - 1.5e-6)
    known = again.expected(us - 200e3, us, us)
    assert len(known) >= 15 and all(min(abs(true - k)) < 3 for k in known)


def test_a_radar_that_changes_its_sequence_is_learnt_again():
    phases, cycle = sequence()
    train = taught(heard(phases, cycle, 420))
    other, longer = sequence(seed=8, mean=13_000)
    later = START + 430e6
    times = heard(other, longer, 700, start=later)
    for i, us in enumerate(times):
        train.add(float(us))
        train.study()
        if i == 60:
            assert not train.trusted()
    assert train.trusted() and train.cycle_us == pytest.approx(longer, abs=0.5)


def beam(us):
    return SimpleNamespace(at_us=us, radar_id=1, code=5, lat=SITE[0], lon=SITE[1], azimuth=lambda _: 90.0)


def known_sequences():
    phases, cycle = sequence()
    times = heard(phases, cycle, 420)
    sequences = PulseSequences(RX_XYZ)
    for i in range(0, len(times), 20):
        sequences.learn([(1, 5, SITE, float(us)) for us in times[i:i + 20]])
    return sequences, phases, cycle, times


def burst(phases, cycle, times, km):
    sent = START + phases[7] + cycle * (math.floor((times[-1] - START) / cycle) + 2)
    return {"first_us": sent + km / C_KM_PER_US, "gaps_us": [phases[8] - phases[7]]}


def test_a_lone_reply_gives_the_path_length():
    sequences, phases, cycle, times = known_sequences()
    assert sequences.status() == {"known": 1, "in_step": 1}
    event = burst(phases, cycle, times, 321.0)
    us = event["first_us"]
    paths = sequences.path_lengths(event, 1, [beam(us)], set())
    assert [p.km for p in paths] == pytest.approx([321.0, 321.0], abs=0.6)
    assert paths[0].radar_id == 1 and paths[0].beam_deg == 90.0
    assert len(sequences.path_lengths(event, 1, [beam(us)], {us})) == 1  # that reply had a partner
    assert sequences.path_lengths(event, 2, [beam(us)], set()) == []


def test_no_path_shorter_than_the_way_from_radar_to_receiver():
    sequences, phases, cycle, times = known_sequences()
    straight = math.dist(SITE_XYZ, RX_XYZ)
    event = burst(phases, cycle, times, straight - 5)
    assert sequences.path_lengths(event, 1, [beam(event["first_us"])], set()) == []


def test_a_moved_radar_and_a_new_receiver_clock():
    sequences, phases, cycle, times = known_sequences()
    sequences.stop_clocks()
    assert sequences.status() == {"known": 1, "in_step": 0}
    sequences.learn([(1, 5, (SITE[0] + 0.02, SITE[1]), 1e6)])
    assert sequences.status() == {"known": 0, "in_step": 0}


def test_sequences_are_saved_and_read_back(monkeypatch, tmp_path):
    import db as db_module
    monkeypatch.setattr(db_module.config, "DB_PATH", tmp_path / "test.db")
    stats = db_module.StatsDB()
    rows = known_sequences()[0].records()
    with stats._connect() as conn:
        conn.execute("INSERT INTO radar_tracks (id, iid, number, period_s, lat, lon, spread_km, fits, recent_fits, first_seen, last_seen)"
                     " VALUES (1, 5, 1, 4.0, 52.4, 0.6, 1.0, 1, '', 0, 0)")
    stats.save_pulse_sequences(rows + [{**rows[0], "radar_id": 2}])
    assert stats.pulse_sequences() == rows          # radar 2 is no longer listed
    sequences = PulseSequences(RX_XYZ)
    sequences.load(stats.pulse_sequences())
    assert sequences.status() == {"known": 1, "in_step": 0}
    with stats._connect() as conn:
        pulse_record.ensure_schema(conn)            # again, at the next start
    assert stats.pulse_sequences() == rows
