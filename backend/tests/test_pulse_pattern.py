"""A radar's pulse sequence made fit to show, and which radars share one (radar/pulse_pattern.py)."""
import asyncio
from types import SimpleNamespace

import numpy as np
import pytest
from fastapi import HTTPException

from radar import api as radar_api
from radar import pulse_pattern as pp

TABLE_A = np.random.default_rng(1).integers(-17, 18, 128) * .00074      # shares of the average wait
TABLE_B = np.random.default_rng(2).integers(-17, 18, 128) * .00074


def row(radar_id, shares, wait_us, *, copies=1, begin=0, missing=(), extra=(), seen=20):
    """As saved: each place in the repeat and how often it was seen, beginning at pulse ``begin``."""
    n = len(shares) * copies
    times = np.sort((np.arange(n) + np.tile(shares, copies) - begin) * wait_us % (n * wait_us))
    slots = [[float(t), seen] for k, t in enumerate(times) if k not in missing] + [list(e) for e in extra]
    return {"radar_id": radar_id, "code": 1, "lat": 0.0, "lon": 0.0, "cycle_us": float(n * wait_us), "slots": sorted(slots)}


def shared(pattern, part=0):
    return {s["id"]: s["every"] for s in pattern["parts"][part]["shared"]}


def mixes(pattern):
    return {m["id"]: m["every"] for m in pattern["mixes"]}


def steps(table, every, first=0):
    """The shifts of a radar that sends every so-many-th entry: larger against the time between two entries."""
    return table[(first + every * np.arange(len(table))) % len(table)] / every


def in_turn(a, b):
    both = np.empty(2 * len(a))
    both[0::2], both[1::2] = 2 * a, 2 * b      # the same shift, against a wait half as long
    return both


def test_irregular_pattern_gives_every_wait_in_order():
    got = pp.describe([row(1, TABLE_A, 6400)], 1)
    assert (got["state"], got["kind"], len(got["gaps_ms"])) == ("complete", "irregular", 128)
    assert got["cycle_ms"] == pytest.approx(819.2) and sum(got["gaps_ms"]) == pytest.approx(819.2, abs=.1)
    true = np.diff(np.append(np.arange(128) + TABLE_A, 128 + TABLE_A[0])) * 6.4
    got_waits = np.array(got["gaps_ms"])
    assert min(np.abs(np.roll(true, k) - got_waits).max() for k in range(128)) < .002


def test_steady_turns_and_two_waits():
    kind = lambda shares, wait: pp.describe([row(1, np.array(shares), wait)], 1)["kind"]  # noqa: E731
    assert kind([0.0] * 16, 6430) == "steady"
    assert kind([-.13, .13] * 32, 6000) == "turns"
    waits = np.full(64, 5600.0)
    waits[[3, 20, 21, 50]] = 6000                      # a longer one now and then, in no simple order
    slots = [[float(t), 9] for t in np.cumsum(waits) - waits[0]]
    assert pp.describe([{**row(1, TABLE_A, 1), "cycle_us": float(waits.sum()), "slots": slots}], 1)["kind"] == "two_waits"


def test_waits_that_only_take_turns_are_shown_once():
    waits = np.tile([12400.0, 9600, 17730], 9) + np.random.default_rng(6).uniform(-20, 20, 27)       # as at JFK
    slots = [[float(t), 9] for t in np.cumsum(waits) - waits[0]]
    got = pp.describe([{**row(1, TABLE_A, 1), "cycle_us": float(waits.sum()), "slots": slots}], 1)
    assert (got["kind"], got["pulses"]) == ("turns", 3) and got["cycle_ms"] == pytest.approx(39.73, abs=.02)
    assert got["gaps_ms"] == got["turns_ms"] == pytest.approx([9.6, 17.73, 12.4], abs=.02)


def test_copies_of_a_shorter_repeat_are_combined_and_fill_each_others_gaps():
    got = pp.describe([row(1, TABLE_A, 21000, copies=3, missing={5, 40, 41, 200, 300})], 1)
    assert (got["state"], len(got["gaps_ms"])) == ("complete", 128)
    assert got["cycle_ms"] == pytest.approx(128 * 21)


def test_copies_are_combined_when_a_quarter_of_the_places_can_be_compared():
    found = np.random.default_rng(7).choice(384, 190, replace=False)
    got = pp.describe([row(1, TABLE_A, 21000, copies=3, missing=set(range(384)) - set(found.tolist()))], 1)
    assert got["pulses"] == 128


def test_parts_that_differ_are_not_combined():
    got = pp.describe([row(1, np.concatenate([TABLE_A, TABLE_B]), 6400)], 1)
    assert len(got["gaps_ms"]) == 256


def test_a_missed_pulse_is_still_learning_and_draws_nothing():
    got = pp.describe([row(1, TABLE_A, 6400, missing={30})], 1)
    assert got["state"] == "learning" and got["gaps_ms"] == [] and got["pulses"] == 128 and got["cycle_ms"] == pytest.approx(819.2)


def test_strays_do_not_add_pulses():
    rare = row(1, TABLE_A, 6400, extra=[(3000.0, 1)])
    beside = row(1, TABLE_A, 6400)
    beside["slots"].append([beside["slots"][9][0] + 400, 5])
    split = row(1, TABLE_A, 6400)
    split["slots"] += [[t + 12, n] for t, n in split["slots"][:40]]      # one pulse saved as two places
    many = row(1, TABLE_A, 6400, seen=300)                                # strays that outnumber the pulses
    many["slots"] += [[t + d, 10] for t, _ in many["slots"] for d in (70, 270)]
    for r in (rare, beside, split, many):
        got = pp.describe([r], 1)
        assert (got["state"], len(got["gaps_ms"])) == ("complete", 128)


def test_false_starts_are_nothing():
    smeared = {**row(1, TABLE_A, 6400), "slots": [[k * 10.0, 5] for k in range(900)]}
    few = {**row(1, TABLE_A, 6400), "slots": [[k * 9000.0, 5] for k in range(5)]}
    scattered = {**row(1, TABLE_A, 6400), "cycle_us": 4.7e6,
                 "slots": [[float(t), 3] for t in np.sort(np.random.default_rng(3).uniform(0, 4.7e6, 26))]}
    empty = {**row(1, TABLE_A, 6400), "slots": []}
    for r in (smeared, few, scattered, empty):
        assert pp.describe([r], 1) == pp.NOTHING
    assert pp.describe([], 1) == pp.NOTHING


def test_radars_with_the_same_table_are_found_at_any_rate():
    some = set(np.random.default_rng(5).choice(384, 150, replace=False).tolist())
    rows = [row(1, TABLE_A, 12580), row(2, TABLE_A, 11561, begin=37), row(3, TABLE_A, 21277, copies=3, missing=some),
            row(4, TABLE_B, 17096), row(5, np.zeros(128), 6430)]
    assert shared(pp.describe(rows, 1)) == {2: 1, 3: 1}
    assert shared(pp.describe(rows, 3)) == {1: 1, 2: 1}
    assert shared(pp.describe(rows, 4)) == shared(pp.describe(rows, 5)) == {}


def test_radars_that_go_through_a_table_in_steps():
    rows = [row(1, TABLE_A, 5200), row(2, steps(TABLE_A, 3, 11), 11500, begin=9), row(3, steps(TABLE_A, 9), 14700)]
    assert shared(pp.describe(rows, 1)) == {2: -3, 3: -9}
    assert shared(pp.describe(rows, 2)) == {1: 3, 3: -3}
    assert shared(pp.describe(rows, 3)) == {1: 9, 2: 3}
    known = pp.KNOWN[0]
    rows = [row(1, known, 5200), row(4, known[1::2] / 2, 9000, begin=5)]    # every second entry: 64 pulses
    assert shared(pp.describe(rows, 4)) == {1: 2} and shared(pp.describe(rows, 1)) == {4: -2}


def test_radars_with_one_table_are_drawn_from_the_same_pulse():
    rows = [row(1, TABLE_A, 12580, begin=5), row(2, TABLE_A, 11561, begin=37), row(3, TABLE_A, 21277, copies=3, begin=90)]
    shares = [np.array(g) / np.mean(g) for g in (pp.describe(rows, i)["gaps_ms"] for i in (1, 2, 3))]
    assert np.abs(shares[0] - shares[1]).max() < .001 and np.abs(shares[0] - shares[2]).max() < .001
    assert np.ptp(shares[0]) > .02


def test_a_radar_that_takes_turns_between_two_tables():
    rows = [row(1, TABLE_A, 12580), row(2, TABLE_A, 11561), row(3, TABLE_B, 17096), row(4, in_turn(TABLE_A, TABLE_B), 6450, begin=10)]
    mixed = pp.describe(rows, 4)
    assert sorted((shared(mixed, k) for k in (0, 1)), key=len) == [{3: 1}, {1: 1, 2: 1}] and mixed["mixes"] == []
    assert mixes(pp.describe(rows, 1)) == {4: 1} and shared(pp.describe(rows, 1)) == {2: 1}
    assert mixes(pp.describe(rows, 3)) == {4: 1}
    # The squares of each part, begun where it says, are those of the radar that has it alone.
    for k, alone in ((0, 1), (1, 3)) if 1 in shared(mixed) else ((0, 3), (1, 1)):
        gaps, start = np.array(mixed["gaps_ms"]), mixed["parts"][k]["start"]
        own = np.array([gaps[(start + 2 * i) % 256] + gaps[(start + 2 * i + 1) % 256] for i in range(128)])
        theirs = np.array(pp.describe(rows, alone)["gaps_ms"])
        assert min(np.abs(own / own.mean() - np.roll(theirs, r) / theirs.mean()).max() for r in range(128)) < .001


def test_known_tables_split_a_mix_that_is_heard_alone():
    a, b = (steps(table, 3) for table in pp.KNOWN)
    lone = pp.describe([row(1, in_turn(b, a), 5557, begin=77)], 1)
    assert [p["shared"] for p in lone["parts"]] == [[], []] and lone["parts"][0]["start"] == 0
    # Begun alike wherever each was found: at the same pulse of the same table first.
    other = pp.describe([row(2, in_turn(a, b), 6450, begin=30)], 2)
    first = [np.array([g[2 * i] + g[2 * i + 1] for i in range(128)]) / np.mean(g) for g in (lone["gaps_ms"], other["gaps_ms"])]
    assert np.abs(first[0] - first[1]).max() < .001
    twice = [row(1, in_turn(b, a), 5557), row(2, in_turn(a, b), 6450, begin=30)]
    assert mixes(pp.describe(twice, 1)) == {2: 1} and len(pp.describe(twice, 2)["parts"]) == 2
    assert len(pp.describe([row(1, a, 11500)], 1)["parts"]) == 1


def test_a_mix_of_every_second_entry():
    a, b = pp.KNOWN
    third = lambda t: steps(t, 3)  # noqa: E731
    schiphol = in_turn(third(a)[0::2], third(b)[1::2])
    schiphol[0::2] -= .25                                                  # and its waits alternate
    schiphol[1::2] += .25
    rows = [row(1, third(a), 11500), row(2, schiphol, 13160)]
    got = pp.describe(rows, 2)
    assert (got["kind"], len(got["parts"])) == ("turns", 2) and got["pulses"] == 128
    assert [shared(got, 0), shared(got, 1)] == [{1: 2}, {}] and mixes(pp.describe(rows, 1)) == {2: -2}
    got = pp.describe([*rows, row(3, third(b), 17000, begin=40)], 2)       # the other is known by itself too
    assert [shared(got, 0), shared(got, 1)] == [{1: 2}, {3: 2}]


def test_alternating_radars_are_not_alike_for_alternating():
    rng = np.random.default_rng(4)
    a, b = (np.tile([-.25, .25], 32) + rng.normal(0, .006, 64) for _ in range(2))
    rows = [row(1, a, 6060), row(2, b, 21432), row(3, a, 9000, begin=6)]
    assert shared(pp.describe(rows, 1)) == {3: 1} and shared(pp.describe(rows, 2)) == {}


def test_too_few_places_to_compare():
    rows = [row(1, TABLE_A, 6400), row(2, TABLE_A, 7000, missing=set(range(95)))]
    assert shared(pp.describe(rows, 1)) == {}


def test_unrelated_tables_never_match():
    rng = np.random.default_rng(8)
    for size in (64, 96, 128, 256):
        tables = [pp._varying(rng.integers(-17, 18, size) * .00074) for _ in range(12)]
        assert not any(pp._match(a, b) for i, a in enumerate(tables) for b in tables[:i])
        assert not any(pp._known(t) for t in tables)


def test_endpoint(monkeypatch):
    import db
    monkeypatch.setattr(db, "stats_db", SimpleNamespace(pulse_sequences=lambda: [row(1, TABLE_A, 6400)]))
    monkeypatch.setattr(radar_api, "_tracks", SimpleNamespace(detail=lambda i: {"id": i} if i < 3 else None))
    assert asyncio.run(radar_api.get_track_pulses(1))["state"] == "complete"
    assert asyncio.run(radar_api.get_track_pulses(2)) == {**pp.NOTHING, "waits": None}      # no pulses are timed
    with pytest.raises(HTTPException) as failed:
        asyncio.run(radar_api.get_track_pulses(9))
    assert failed.value.status_code == 404


def test_a_known_table_with_many_pulses_missing_is_not_complete():
    table = pp.KNOWN[0]
    every_tenth, whole = (pp.describe([row(1, table, 10e3, missing=m)], 1) for m in (range(5, 128, 10), ()))
    assert (whole["state"], whole["pulses"]) == ("complete", 128)
    assert (every_tenth["state"], every_tenth["pulses"]) == ("learning", 128)
