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


def test_irregular_pattern_gives_every_wait_in_order():
    got = pp.describe([row(1, TABLE_A, 6400)], 1)
    assert (got["state"], got["kind"], len(got["gaps_ms"])) == ("complete", "irregular", 128)
    assert got["cycle_ms"] == pytest.approx(819.2) and sum(got["gaps_ms"]) == pytest.approx(819.2, abs=.1)
    true = np.diff(np.append(np.arange(128) + TABLE_A, 128 + TABLE_A[0])) * 6.4
    got_waits = np.array(got["gaps_ms"])
    assert min(np.abs(np.roll(true, k) - got_waits).max() for k in range(128)) < .002


def test_steady_alternating_and_two_waits():
    kind = lambda shares, wait: pp.describe([row(1, np.array(shares), wait)], 1)["kind"]  # noqa: E731
    assert kind([0.0] * 16, 6430) == "steady"
    assert kind([-.13, .13] * 32, 6000) == "alternating"
    waits = np.full(64, 5600.0)
    waits[[3, 20, 21, 50]] = 6000                      # a longer one now and then, in no simple order
    slots = [[float(t), 9] for t in np.cumsum(waits) - waits[0]]
    assert pp.describe([{**row(1, TABLE_A, 1), "cycle_us": float(waits.sum()), "slots": slots}], 1)["kind"] == "two_waits"


def test_copies_of_a_shorter_repeat_are_combined_and_fill_each_others_gaps():
    got = pp.describe([row(1, TABLE_A, 21000, copies=3, missing={5, 40, 41, 200, 300})], 1)
    assert (got["state"], len(got["gaps_ms"])) == ("complete", 128)
    assert got["cycle_ms"] == pytest.approx(128 * 21)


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
    for r in (rare, beside, split):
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
    assert pp.describe(rows, 1)["same"] == [2, 3]
    assert pp.describe(rows, 3)["same"] == [1, 2]
    assert pp.describe(rows, 4)["same"] == pp.describe(rows, 5)["same"] == []


def test_radars_with_one_table_are_drawn_from_the_same_pulse():
    rows = [row(1, TABLE_A, 12580, begin=5), row(2, TABLE_A, 11561, begin=37), row(3, TABLE_A, 21277, copies=3, begin=90)]
    shares = [np.array(g) / np.mean(g) for g in (pp.describe(rows, i)["gaps_ms"] for i in (1, 2, 3))]
    assert np.abs(shares[0] - shares[1]).max() < .001 and np.abs(shares[0] - shares[2]).max() < .001
    assert np.ptp(shares[0]) > .02


def test_a_radar_that_takes_turns_between_two_tables():
    both = np.empty(256)
    both[0::2], both[1::2] = 2 * TABLE_A, 2 * TABLE_B      # the same shift, against a wait half as long
    rows = [row(1, TABLE_A, 12580), row(2, TABLE_A, 11561), row(3, TABLE_B, 17096), row(4, both, 6450, begin=10)]
    mixed = pp.describe(rows, 4)
    assert sorted(mixed["mixes"]) == [[1, 2], [3]] and mixed["same"] == []
    assert pp.describe(rows, 1)["mixed_into"] == [4] and pp.describe(rows, 1)["same"] == [2]
    assert pp.describe(rows, 3)["mixed_into"] == [4]


def test_alternating_radars_are_not_alike_for_alternating():
    rng = np.random.default_rng(4)
    a, b = (np.tile([-.25, .25], 32) + rng.normal(0, .006, 64) for _ in range(2))
    rows = [row(1, a, 6060), row(2, b, 21432), row(3, a, 9000, begin=6)]
    assert pp.describe(rows, 1)["same"] == [3] and pp.describe(rows, 2)["same"] == []


def test_too_few_places_to_compare():
    rows = [row(1, TABLE_A, 6400), row(2, TABLE_A, 7000, missing=set(range(95)))]
    assert pp.describe(rows, 1)["same"] == []


def test_endpoint(monkeypatch):
    import db
    monkeypatch.setattr(db, "stats_db", SimpleNamespace(pulse_sequences=lambda: [row(1, TABLE_A, 6400)]))
    monkeypatch.setattr(radar_api, "_tracks", SimpleNamespace(detail=lambda i: {"id": i} if i < 3 else None))
    assert asyncio.run(radar_api.get_track_pulses(1))["state"] == "complete"
    assert asyncio.run(radar_api.get_track_pulses(2)) == pp.NOTHING
    with pytest.raises(HTTPException) as failed:
        asyncio.run(radar_api.get_track_pulses(9))
    assert failed.value.status_code == 404
