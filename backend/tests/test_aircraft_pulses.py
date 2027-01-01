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
    return SimpleNamespace(agreed_us=None, at_us=us, radar_id=1, code=5, lat=SITE[0], lon=SITE[1], azimuth=lambda _: 90.0)


def known_sequences():
    phases, cycle = sequence()
    times = heard(phases, cycle, 420)
    sequences = PulseSequences(RX_XYZ)
    for i in range(0, len(times), 20):
        sequences.learn([(1, 5, SITE, float(us)) for us in times[i:i + 20]])
        sequences.study()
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


def test_the_pulses_tell_which_radar_on_the_code_was_answered():
    sequences, phases, cycle, times = known_sequences()
    event = {**burst(phases, cycle, times, 321.0), "code": 5}
    us = event["first_us"]
    beams = {1: [beam(us)], 2: [beam(us)]}
    paths = sequences.guesses(event, beams, set())  # radar 2 has no known pulses
    assert [(p.radar_id, p.guess) for p in paths] == [(1, True)] * 2
    assert [p.km for p in paths] == pytest.approx([321.0, 321.0], abs=0.6)
    sequences._trains[2] = sequences._trains[1]     # two that explain it equally well say nothing
    assert sequences.guesses(event, beams, set()) == []
    assert sequences.guesses({**event, "code": 6}, beams, set()) == []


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
        sequences.study()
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


def test_a_clock_that_jumps_leaves_no_second_copy():
    """Some radars' clocks jump by 200 or 250 µs, a few times a day. A short sequence is learnt anew in a second."""
    phases, cycle = np.arange(16) * 6_430.0, 16 * 6_430.0
    times = heard(phases, cycle, 1200, share=.04)
    times[times > START + 400e6] += 200
    times[times > START + 800e6] += 250
    train = taught(times)
    assert train.trusted() and len([s for s in train.record()["slots"] if s[1] > 5]) == 16
    known, true = told(train, phases, cycle, times[-1])
    assert known and np.abs((np.array(known) - 450 - START) % 6_430 - 3_215).min() > 3_200


def test_places_that_no_longer_come_back_are_forgotten():
    """As saved before jumps were noticed: every pulse twice."""
    phases, cycle = np.arange(16) * 6_430.0, 16 * 6_430.0
    saved = PulseTrain(5, SITE, cycle, [[p, 500] for p in phases] + [[p + 1265, 200] for p in phases])
    train = taught(heard(phases, cycle, 900, share=.05), saved)
    assert train.trusted() and len(train.record()["slots"]) == 16


def test_a_radar_searched_in_vain_says_so():
    sent = np.cumsum(np.random.default_rng(4).uniform(6e3, 9e3, 80_000))
    train = taught(START + sent[np.random.default_rng(5).random(len(sent)) < .05][:1500])
    assert train.none_found and train.cycle_us is None and len(train.latest()) > 1000


def test_a_radar_seldom_heard_sorts_out_a_sequence_saved_in_several_copies():
    """It never has 300 pulses in the ten minutes that are kept."""
    phases, cycle = np.arange(16) * 6_430.0, 16 * 6_430.0
    copies = [[p + d, 300] for p in phases for d in (0, 302, 1014, 1265)]
    train = taught(heard(phases, cycle, 5400, share=.002), PulseTrain(5, SITE, cycle, copies))
    assert train.trusted() and len(train.record()["slots"]) == 16


def test_a_radar_seldom_heard_is_tried_again_and_keeps_its_sequence_meanwhile():
    """Few other pulses at first, in no order: they tell nothing about the sequence, which holds once it is heard."""
    phases, cycle = sequence()
    others = START + np.sort(np.random.default_rng(3).uniform(0, 7200e6, 1500))
    train = taught(others, PulseTrain(5, SITE, cycle, [[p, 50] for p in phases]))
    assert not train.trusted() and train.cycle_us == cycle
    train = taught(heard(phases, cycle, 1500, start=START + 7800e6, share=.003), train)
    assert train.trusted() and len(train.record()["slots"]) == 64


def on_a_loose_beat(seconds, share, spread_us=18, seed=7):
    """Each pulse up to spread_us early or late about an even beat of 13.7 ms, and never the same again."""
    rng = np.random.default_rng(seed)
    sent = np.arange(int(seconds * 1e6 / 13_700)) * 13_700.0
    sent += rng.integers(-spread_us // 2, spread_us // 2 + 1, len(sent)) * 2.0
    return START + sent[rng.random(len(sent)) < share]


@pytest.mark.parametrize("share", [.003, .01, .05])
def test_a_sequence_must_prove_itself_before_it_is_used(share):
    sequences = PulseSequences(RX_XYZ)
    sequences.load([{"radar_id": 1, "code": 5, "lat": SITE[0], "lon": SITE[1], "cycle_us": 31 * 13_700.0,
                     "slots": [[k * 13_700.0, 50] for k in range(31)]}])
    in_step, times = 0, on_a_loose_beat(10_800, share)
    for us in times:
        sequences.learn([(i, 5, SITE, float(us)) for i in (1, 2)])         # one saved before this was asked, and one new
        sequences.study()
        in_step += sequences.train(2).trusted()
    assert in_step == 0 and not sequences.train(1).trusted()
    if share > .003:                                                       # fewer do not tell that the saved one is wrong
        assert sequences.records() == [] and sequences.without() == [1, 2]


def test_a_radar_listed_far_off_proves_its_sequence_by_pulses_close_together():
    """Each aircraft then moves its pulses its own way, by some µs: all those of one burst alike."""
    phases, cycle = sequence()
    times = heard(phases, cycle, 1200, share=.3)
    burst = np.floor((times - START) / 60e3).astype(int)
    times = times[burst % 10 == 0] + np.random.default_rng(8).uniform(-14, 14, burst.max() + 1)[burst[burst % 10 == 0]]
    train = taught(np.sort(times))
    assert np.median(train._missed) > 5 and train.proven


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
    taught(heard(moved, cycle, 480, start=START + math.ceil(700e6 / cycle) * cycle), train)
    assert train.trusted() and len(train.record()["slots"]) == 64


def test_a_radar_is_asked_about_again_where_it_is_listed_then():
    train = PulseTrain(7, (51.0, 0.0))
    near, far = (51.001, 0.0), (51.01, 0.0)
    assert [train.of(7, at) for at in ((51.0, 0.0), near, far, far, near)] == [True, True, False, False, True]
    assert not train.of(8, near)


def test_the_nearest_pulse_is_found_across_the_end_of_the_sequence_and_past_strays():
    train = PulseTrain(7, (51.0, 0.0), 1e6, [(100.0, 9), (5000.0, 9), (5010.0, 1), (999_900.0, 9)])
    train._start, train._at, train._off, train._rate_now = 0.0, 0.0, 0.0, 0.0
    assert train.nearest(3e6 + 5009) == (5000.0, 9.0)        # one seen once does not count
    assert train.nearest(999_990.0) == (999_900.0, 90.0)
    assert train.nearest(3e6 - 1) == (999_900.0, 99.0) and train.nearest(3e6 + 1) == (100.0, -99.0)
