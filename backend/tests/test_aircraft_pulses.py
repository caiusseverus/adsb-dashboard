"""Radars that repeat their pulses: finding the sequence, keeping its clock, and distances from single replies."""
import math
import random
from types import SimpleNamespace

import numpy as np
import pytest

from radar import aircraft_pulses, pulse_record
from radar.aircraft_pulses import PulseSequences, PulseTrain, find_cycle
from radar.aircraft_ranging import C_KM_PER_US, USUAL_HEIGHT_KM, ecef, slowed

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


def shaken(minutes, beat=13_700.0, seed=6, share=0.4):
    """An even beat, each pulse up to nine steps of 2.03 µs early or late: heard for 60 ms of every 4 s."""
    rng = np.random.default_rng(seed)
    n = np.arange(int(minutes * 60e6 / beat))
    times = n * beat + 2.03125 * rng.integers(-9, 10, len(n))
    return START + times[((times % 4e6) < 400e3) & (rng.random(len(n)) < share)]


@pytest.mark.parametrize("saved_beats", (None, 31))
def test_an_even_beat_shaken_at_random_is_no_sequence(saved_beats):
    train = PulseTrain(5, SITE)
    if saved_beats:                              # as learnt before false ones were told apart
        train = PulseTrain(5, SITE, saved_beats * 13_700.0, [(k * 13_700.0, 9) for k in range(saved_beats)])
    trusted = 0
    for us in shaken(12):
        train.add(float(us))
        train.study()
        trusted += train.trusted()
    assert not trusted and (train.cycle_us is None or not train.locked)


def test_a_true_sequence_is_kept_however_wrong_the_radars_place():
    """5 km off, the pulses seem up to 17 µs early or late as the beam goes round, those close together all alike."""
    phases, cycle = sequence()
    times = heard(phases, cycle, 600, share=0.4)
    train = taught(times + 12 * np.sin((times - START) / 4e6 * math.tau))
    times_longer = round(train.cycle_us / cycle)
    assert train.cycle_us == pytest.approx(times_longer * cycle, abs=5) and not train._false() and len(train._apart) >= 20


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
    train = sequences.train(1)
    train._refuse()                                 # found false: it must not come back at the next start
    stats.save_pulse_sequences(sequences.records(), sequences.without())
    assert stats.pulse_sequences() == []


def on_a_beat(pulses=64, seed=4, mean=12_000):
    """Phases of a cycle whose pulses are shifted a little from an even beat, as most radars do it."""
    phases = np.arange(pulses) * float(mean) + np.random.default_rng(seed).uniform(-250, 250, pulses)
    return phases - phases[0], float(pulses * mean)


def test_an_even_beat_is_learnt_in_little_more_than_a_minute():
    phases, cycle = on_a_beat()
    train = taught(heard(phases, cycle, 100))
    assert train.trusted() and train.cycle_us == pytest.approx(cycle, abs=0.5)


def test_saved_copies_of_a_sequence_are_merged_and_stay_in_step():
    phases, cycle = on_a_beat()
    three = np.concatenate([phases + k * cycle for k in range(3)])
    train = PulseTrain(5, SITE, 3 * cycle, [[float(p), 4] for p in three])
    assert train.cycle_us == pytest.approx(cycle) and len(train.record()["slots"]) == 64
    times = heard(phases, cycle, 90, ppm=1.0)
    taught(times, train)
    known, true = told(train, phases, cycle, times[-1] + 1e6, ppm=1.0)
    assert train.trusted() and len(known) == len(true) >= 3
    assert known == pytest.approx(list(true), abs=2)


def test_copies_learnt_one_by_one_are_merged_without_losing_the_clock():
    phases, cycle = on_a_beat()
    train = PulseTrain(5, SITE, 3 * cycle)
    times = heard(phases, cycle, 600)
    taught(times, train)
    assert train.trusted() and train.cycle_us == pytest.approx(cycle, abs=0.5)
    known, true = told(train, phases, cycle, times[-1] + 1e6)
    assert known == pytest.approx(list(true), abs=2)


def test_the_two_searches_take_turns_and_wait_longer_each_time(monkeypatch):
    calls = []
    monkeypatch.setattr(aircraft_pulses, "cycle_from_beat", lambda pulses: calls.append(("beat", pulses[-1])))
    monkeypatch.setattr(aircraft_pulses, "find_cycle", lambda pulses, refused: calls.append(("returns", pulses[-1])))
    train = PulseTrain(5, SITE)
    for us in heard(*sequence(), 1500):
        train.add(float(us))
        before = len(calls)
        train.study()
        assert len(calls) <= before + 1
    assert [name for name, _ in calls] == ["beat", "beat"] + ["returns", "beat"] * 3 + ["returns"]
    at = np.array([us for name, us in calls if name == "returns"])
    assert np.diff(at) / 60e6 == pytest.approx([2, 4, 8], abs=0.1)


def test_a_new_receiver_clock_calls_the_second_search_off():
    phases, cycle = sequence()
    train = PulseTrain(5, SITE)
    for us in heard(phases, cycle, 200):
        train.add(float(us))
        if train.study() and train.slow_next:
            break
    assert train.slow_next
    train.stop_clock()
    assert not train.slow_next and not train.study()


def test_a_saved_sequence_that_no_longer_fits_is_learnt_again_with_its_length():
    phases, cycle = on_a_beat()
    other, _ = on_a_beat(seed=9)
    copies = np.concatenate([other + k * cycle for k in range(4)])[::5]     # too few to be merged
    train = PulseTrain(5, SITE, 4 * cycle, [[float(p), 4] for p in copies])
    assert train.cycle_us == 4 * cycle
    taught(heard(phases, cycle, 150), train)
    assert train.trusted() and train.cycle_us == pytest.approx(cycle, abs=0.5)


def test_a_known_sequence_does_not_wait_for_searches(monkeypatch):
    """One step may study several radars. Those with a sequence come first, and the slow search only on its own."""
    phases, cycle = on_a_beat()
    saved = taught(heard(phases, cycle, 200)).record()
    sequences = PulseSequences(RX_XYZ)
    sequences.load([{"radar_id": 99, "lat": SITE[0], "lon": SITE[1], **saved}])
    order, clock, study = [], [0.0], PulseTrain.study
    monkeypatch.setattr(aircraft_pulses, "time", SimpleNamespace(perf_counter=lambda: clock[0]))

    def watched(train):
        slow, did = train.slow_next, study(train)
        if did:
            order.append((train.code, slow))
            clock[0] += 0.005
        return did
    monkeypatch.setattr(PulseTrain, "study", watched)
    rng = np.random.default_rng(5)
    drawn = [np.cumsum(rng.uniform(2500, 9000, 60_000)) for _ in range(30)]
    fed = sorted([(99, 5, SITE, float(us)) for us in heard(phases, cycle, 300, seed=6)] +
                 [(i, 6, SITE, float(START + us)) for i, sent in enumerate(drawn)
                  for us in sent[(rng.random(60_000) < 0.02) & (sent < 300e6)]], key=lambda p: p[3])
    in_step = None
    for end in np.arange(START, START + 300e6, 5e6):
        before = len(order)
        sequences.learn([p for p in fed if end <= p[3] < end + 5e6])
        assert len(order) - before <= 5 and not any(slow for _, slow in order[before + 1:])
        if in_step is None and sequences.status()["in_step"]:
            in_step = end - START
    assert in_step <= 90e6 and sum(slow for _, slow in order) >= 10


def test_a_saved_half_of_a_sequence_is_made_whole():
    """Its halves are nearly alike, so that it stays in step with one of them, and half the replies tell nothing."""
    cycle, half = 24 * 12_000.0, 12
    first = np.arange(half) * 12_000.0 + np.random.default_rng(5).uniform(0, 900, half)
    apart = np.array([2.0, 12.0, -4.0, 4.0, -21.0, 12.0, -11.0, 3.0, 20.0, -21.0, 4.0, 2.0])
    phases = np.concatenate([first, first + cycle / 2 + apart])
    saved = PulseTrain(5, SITE, cycle / 2, [[p, 50] for p in first])
    train = taught(heard(phases, cycle, 600), saved)
    assert train.trusted() and train.cycle_us == pytest.approx(cycle, abs=1)
    assert len([s for s in train._slots if s[1] > 10]) == 24


def test_the_check_is_made_again_when_the_beat_told_nothing(monkeypatch):
    asked = []
    monkeypatch.setattr(aircraft_pulses, "cycle_from_beat", lambda pulses: asked.append(pulses[-1]))
    phases, cycle = on_a_beat()
    train = taught(heard(phases, cycle, 1500), PulseTrain(5, SITE, cycle, [[p, 50] for p in phases]))
    assert train.trusted() and len(asked) == 3 and min(np.diff(asked)) >= aircraft_pulses.KEPT_US


def test_a_whole_saved_sequence_is_checked_once_and_kept(monkeypatch):
    asked = []
    real = aircraft_pulses.cycle_from_beat
    monkeypatch.setattr(aircraft_pulses, "cycle_from_beat", lambda pulses: asked.append(1) or real(pulses))
    phases, cycle = on_a_beat()
    train = taught(heard(phases, cycle, 900), PulseTrain(5, SITE, cycle, [[p, 50] for p in phases]))
    assert train.trusted() and train.cycle_us == pytest.approx(cycle, abs=1) and len(asked) == 1


def test_a_sequence_from_before_the_radar_moved_tells_nothing():
    sequences, phases, cycle, times = known_sequences()
    event = burst(phases, cycle, times, 321.0)
    now = beam(event["first_us"])
    for change in ({"code": 6}, {"lat": SITE[0] + 0.02}):
        assert sequences.path_lengths(event, 1, [SimpleNamespace(**{**vars(now), **change})], set()) == []


def test_the_limits_of_a_path_allow_for_the_air():
    sequences, phases, cycle, times = known_sequences()
    straight = math.dist(SITE_XYZ, RX_XYZ)
    for km, found in ((straight - 0.15, 0), (straight + 0.15, 1), (899.8, 1), (900.2, 0)):
        event = burst(phases, cycle, times, km * slowed(USUAL_HEIGHT_KM))
        event["gaps_us"] = []
        assert len(sequences.path_lengths(event, 1, [beam(event["first_us"])], set())) == found, km


def test_a_changed_pulse_replaces_the_old_one():
    phases, cycle = sequence()
    train = PulseTrain(5, SITE)
    taught(heard(phases, cycle, 700), train)
    moved = np.where(np.arange(len(phases)) % 4 == 0, phases + 400, phases)
    start = START + math.ceil(700e6 / cycle) * cycle
    for minutes, places in ((8, 80), (22, 64)):
        taught(heard(moved, cycle, minutes * 60, start=start), train)
        start += math.ceil(minutes * 60e6 / cycle) * cycle
        assert train.trusted() and len(train.record()["slots"]) == places


def test_a_stray_beside_a_pulse_goes_but_two_as_common_stay():
    train = PulseTrain(5, SITE, 1e6, [(100.0, 2000), (300.0, 2), (40e3, 900), (40.4e3, 800), (999_900.0, 3), (80e3, 2)])
    train._drop_rivals()
    assert [s[0] for s in train._slots] == [100.0, 40e3, 40.4e3, 80e3]
    train._drop_rivals()                     # not seen since: neither is the better one
    assert len(train._slots) == 4
