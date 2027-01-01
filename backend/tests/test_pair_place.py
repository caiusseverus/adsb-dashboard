"""Radars placed by aircraft that answer the same pulse: picking by the beam, blocks, putting them together, the record."""
import math

import numpy as np
import pytest

import config
from db import StatsDB
from radar import pair_place, pair_place_record
from radar.pair_place import PairBlocks, places
from radar.pulse_place import apart, moved
from tests.test_pulse_place import RX, SITE, TURN, listed, off_km, replies

CODE, HALF_HOUR = 5, 1900


def radar(site=SITE, radar_id=1, turn=TURN):
    return {"id": radar_id, "lat": site[0], "lon": site[1], "period_s": turn}


def heard(code=CODE, **changes):
    """As the locator hands them on, in order."""
    rows = replies(**{"aircraft": 220, **changes})
    rows = rows[np.argsort(rows[:, 1])]
    return np.column_stack([rows[:, 1:6], np.full(len(rows), code)])


def collect(rows, *radars, code=CODE, rx=RX, blocks=None):
    blocks = blocks or PairBlocks(rx, lambda: {code: list(radars)})
    for part in np.array_split(rows, 400):
        blocks.add(part.tolist())
        blocks.work(math.inf)
    return blocks


def solved(blocks, finish=True):
    if finish:
        blocks.finish()
    found = []
    blocks.take(found.extend)
    return found


@pytest.fixture(scope="module")
def rows():
    return heard(seconds=2 * HALF_HOUR)


@pytest.fixture(scope="module")
def two(rows):
    """Two whole blocks of a radar listed 10 km off."""
    return solved(collect(rows, radar(moved(SITE, 6.0, -8.0))), finish=False)


def test_a_radar_listed_10_km_off_is_found(two):
    assert len(two) == 2 and all(b["from_listed_km"] == pytest.approx(10, abs=0.3) and b["pairs"] > 4000 for b in two)
    answers, _ = places(two)
    assert off_km(SITE, (answers[1]["lat"], answers[1]["lon"])) < 0.1
    assert 0.2 <= answers[1]["error_km"] < 0.3 and answers[1]["alike"] is None
    assert abs(two[0]["turn_off"]) < 0.001 and two[0]["near_mine"] > 0.95 * two[0]["near"] > 500


def test_strays_do_not_move_it(rows):
    rng = np.random.default_rng(3)
    strays = rows[rng.random(len(rows)) < 0.2].copy()
    strays[:, 0] += rng.uniform(-2e6, 2e6, len(strays))
    both = np.concatenate([rows, strays])
    answers, _ = places(solved(collect(both[np.argsort(both[:, 0])], radar())))
    assert off_km(SITE, (answers[1]["lat"], answers[1]["lon"])) < 0.1


def test_each_of_two_radars_on_a_code_is_placed():
    other = moved(SITE, 90, 40)
    both = np.concatenate([heard(), heard(site=other, seed=2, turn=6.1)])
    listed_ = radar(moved(SITE, 1, 1)), radar(moved(other, 1, -2), 2, 6.1)
    found = solved(collect(both[np.argsort(both[:, 0])], *listed_))
    assert {b["radar_id"] for b in found} == {1, 2}
    for block in found:
        assert off_km((SITE, other)[block["radar_id"] - 1], (block["lat"], block["lon"])) < 0.4
    answers, _ = places(found)
    assert off_km(SITE, (answers[1]["lat"], answers[1]["lon"])) < 0.15 > off_km(other, (answers[2]["lat"], answers[2]["lon"]))


def test_a_radar_not_there_has_no_place(rows):
    assert not solved(collect(rows, radar(turn=7.3)))                                  # no such turn
    answers, _ = places(solved(collect(rows, radar(moved(SITE, 300, 0)))))             # nor place
    assert all("refused" in a for a in answers.values())


def test_the_wrong_one_of_two_alike_is_marked(rows):
    """Listed at the other's place it passes for it: all that tells is the mark."""
    here, elsewhere = radar(SITE, 1, TURN * 1.001), radar(moved(SITE, 200, 0), 2)
    found = solved(collect(rows, here, elsewhere))
    assert {b["alike"] for b in found if b["radar_id"] == 1} == {2}
    answers, _ = places(found)
    assert answers[1]["alike"] == 2 and "lat" in answers[1] and "refused" in answers[2]
    unlike = radar(moved(SITE, 200, 0), 2, TURN * 1.008)
    assert {b["alike"] for b in solved(collect(rows, here, unlike)) if b["radar_id"] == 1} == {None}


def test_one_aircraft_heard_twice_tells_nothing(rows):
    alone = rows[rows[:, 1] == rows[0, 1]]
    copies = np.repeat(alone, 30, axis=0)
    copies[:, 0] += np.tile(np.arange(30) * 0.05, len(alone))
    blocks = collect(copies, radar())
    assert blocks._open[1].visits and not blocks._open[1].pairs


def test_few_directions_give_no_place(rows, two):
    far = (np.abs(rows[:, 3] - SITE[1]) < 0.05) & (np.abs(rows[:, 2] - SITE[0]) > 0.5)
    (block,) = solved(collect(rows[far], radar(moved(SITE, 0, 5))))   # all north or south of it, none near
    assert places([{**block, "pairs": 5000, "aircraft": 50}])[0][1]["refused"] == "weak"
    flat = np.zeros_like(two[0]["equations"])
    bad = [{**two[0], "radar_id": n, "equations": flat} for n in range(3)]
    assert {a["refused"] for a in places(bad)[0].values()} == {"weak"}
    assert places(without(two, aircraft=19))[0][1]["refused"] == "weak"


def test_the_mark_goes_with_the_radar_it_names(two):
    assert places([{**two[0], "alike": 8}, two[1]])[0][1]["alike"] is None


def test_blocks_solved_while_others_are_saved_are_not_lost(two):
    blocks = PairBlocks(RX, dict)
    blocks._solved.extend({"n": n} for n in range(blocks._solved.maxlen))

    def save(rows):
        blocks._solved.append({"n": "new"})
    blocks.take(save)
    assert list(blocks._solved) == [{"n": "new"}]


def without(two, **changes):
    return [{**b, **changes} for b in two]


@pytest.mark.parametrize("changes, reason", [
    ({"pairs": 1999}, "too_little"), ({"from_listed_km": 16.0}, "far"), ({"left_km": 0.06}, "loose"),
    ({"turn_off": 0.006}, "turn"), ({"turn_off": None}, "turn"), ({"near": 9000, "near_mine": 7100}, "another")])
def test_doubtful_ones_are_refused(two, changes, reason):
    answer = places(without(two, **changes))[0][1]
    assert answer["refused"] == reason and "lat" not in answer


def test_blocks_that_disagree_are_refused(two):
    lat, lon = moved((two[1]["lat"], two[1]["lon"]), 1.5, 0)
    assert places([two[0], {**two[1], "lat": lat, "lon": lon}])[0][1]["refused"] == "unsure"


def test_blocks_that_scatter_make_it_less_sure_though_its_halves_agree(two):
    def shifted(north_km):
        lat, lon = moved((two[0]["lat"], two[0]["lon"]), 0, north_km)
        return {**two[0], "lat": lat, "lon": lon}
    steady = places([shifted(0)] * 4)[0][1]
    scattered = places([shifted(km) for km in (0.6, -0.6, 0.6, -0.6)])[0][1]
    assert steady["error_km"] < 0.25
    assert scattered["error_km"] == pytest.approx(0.6 / math.sqrt(3), rel=0.05)


def test_a_radar_that_moved_has_no_place(two):
    lat, lon = moved((two[1]["lat"], two[1]["lon"]), 0.9, 0)
    before = [{**two[0], "ts": n} for n in range(30)]
    assert "lat" in places(before)[0][1]
    assert places(before + [{**two[1], "lat": lat, "lon": lon}] * 4)[0][1]["refused"] == "moved"


def test_a_receiver_entered_wrongly_shows_in_three_radars_not_in_two():
    thought = moved(RX, 0.2, -0.15)
    found = []
    for n, (east, north) in enumerate(((90, 40), (-80, 60), (20, -110)), 1):
        site = moved(RX, east, north)
        found += solved(collect(heard(site=site, seed=n, seconds=2 * HALF_HOUR), radar(site, n), rx=thought), finish=False)
    assert places(found[:4])[1]["radars"] == 0
    answers, off = places(found)
    assert off["radars"] == 3
    assert (off["east_km"], off["north_km"]) == pytest.approx(apart(thought, RX), abs=0.05)
    for n, (east, north) in enumerate(((90, 40), (-80, 60), (20, -110)), 1):
        assert off_km(moved(RX, east, north), (answers[n]["lat"], answers[n]["lon"])) < 0.15


def test_a_receiver_half_a_km_off_is_found_though_all_seem_unsure_at_first():
    thought, found, sites = moved(RX, 0.4, -0.3), [], ((90, 40), (-80, 60), (20, -110))
    for n, place in enumerate(sites, 1):
        site = moved(RX, *place)
        found += solved(collect(heard(site=site, seed=n, seconds=2 * HALF_HOUR), radar(site, n), rx=thought), finish=False)
    answers, off = places(found)
    assert (off["east_km"], off["north_km"]) == pytest.approx(apart(thought, RX), abs=0.1)
    assert all(off_km(moved(RX, *sites[n - 1]), (a["lat"], a["lon"])) < 0.25 for n, a in answers.items())


def test_a_block_ends_when_the_radar_is_listed_elsewhere(rows):
    place = [radar()]
    blocks = PairBlocks(RX, lambda: {CODE: place})
    first, last = np.array_split(rows[: len(rows) // 3], 2)
    collect(first, blocks=blocks)
    place[0] = radar(moved(SITE, 2.5, 0))    # near enough: its place was taken from its pulses
    collect(last[: len(last) // 2], blocks=blocks)
    assert not solved(blocks, finish=False)
    place[0] = radar(moved(SITE, 3.5, 0))
    collect(last[len(last) // 2:], blocks=blocks)
    assert len(solved(blocks, finish=False)) == 1


def test_no_block_has_a_clock_restart_in_it_and_a_dropped_radar_has_none(rows):
    place = {CODE: [radar()]}
    blocks = PairBlocks(RX, lambda: place)
    collect(rows[: len(rows) // 4], blocks=blocks)
    assert blocks._open
    blocks.stop()
    assert not solved(blocks)
    collect(rows[: len(rows) // 4], blocks=blocks)
    place.clear()
    assert not solved(blocks)


def test_what_there_is_no_time_for_goes(rows):
    blocks = PairBlocks(RX, lambda: {CODE: [radar(), radar(SITE, 2)]})
    blocks.add(rows[rows[:, 0] < rows[0, 0] + 3.5 * pair_place.WINDOW_US].tolist())
    assert blocks.missed == 2 and len(blocks._windows) == 2
    blocks.work(0)                           # still one
    assert len(blocks._windows[0][2]) == 1


def test_only_so_many_pairs_are_kept(monkeypatch, rows, two):
    monkeypatch.setattr(pair_place, "PAIRS_KEPT", 1000)
    found = solved(collect(rows, radar(moved(SITE, 6.0, -8.0))), finish=False)
    assert [b["pairs"] for b in found] == [b["pairs"] for b in two] and all(1000 <= b["kept"] < 2000 for b in found)
    assert all(off_km(SITE, (b["lat"], b["lon"])) < 0.4 for b in found)


# -- the record

@pytest.fixture
def db(monkeypatch, tmp_path):
    monkeypatch.setattr(config, "DB_PATH", tmp_path / "s.db")
    db = StatsDB()
    with db._connect() as conn:
        listed(conn, 1, CODE)
    return db


def test_saved_blocks_give_the_same_place(monkeypatch, db, two):
    monkeypatch.setattr(pair_place, "RADARS", 1)
    assert db.radar_pair_places(RX) == {}
    db.save_radar_pair_blocks([*two, *without(two, rx_lat=50.0), *without(two, code=6), *without(two, radar_id=2)])
    answer = db.radar_pair_places(RX)[1]
    assert answer.pop("day_before") is answer.pop("day_since") is None and answer == pytest.approx(places(two)[0][1])


def test_too_few_radars_to_tell_the_receiver_give_no_places(db, two):
    assert "lat" in places(two)[0][1]
    db.save_radar_pair_blocks(two)
    assert db.radar_pair_places(RX) == {}


def test_what_the_blocks_of_a_day_ago_said_comes_with_the_place(monkeypatch, db, two):
    monkeypatch.setattr(pair_place, "RADARS", 1)
    now = two[-1]["ts"]
    db.save_radar_pair_blocks([*({**b, "ts": now - 90000 + n} for n, b in enumerate(two)), {**two[-1], "ts": now}])
    before = db.radar_pair_places(RX)[1]["day_before"]
    assert before == {k: pytest.approx(places(two)[0][1][k]) for k in ("lat", "lon", "error_km")}


def test_a_radar_silent_for_two_days_has_been_read_once(monkeypatch, db, two):
    monkeypatch.setattr(pair_place, "RADARS", 1)
    with db._connect() as conn:
        listed(conn, 2, CODE)
    now = two[-1]["ts"]
    db.save_radar_pair_blocks([*({**b, "ts": now - 200000 + n} for n, b in enumerate(two)),
                               *({**b, "radar_id": 2, "ts": now + n} for n, b in enumerate(two))])
    answers = db.radar_pair_places(RX)
    assert "lat" in answers[1] and answers[1]["day_before"] is None


def test_a_day_ago_counts_only_if_the_receiver_was_told_then(monkeypatch, db, two):
    monkeypatch.setattr(pair_place, "RADARS", 2)
    with db._connect() as conn:
        listed(conn, 2, CODE)
    now = two[-1]["ts"]
    old = [{**b, "ts": now - 90000 + n} for n, b in enumerate(two)]
    db.save_radar_pair_blocks([*old, *({**b, "radar_id": i, "ts": now + n} for i in (1, 2) for n, b in enumerate(two))])
    assert db.radar_pair_places(RX)[1]["day_before"] is None
    db.save_radar_pair_blocks([{**b, "radar_id": 2} for b in old])
    assert db.radar_pair_places(RX)[1]["day_before"] is not None


def test_the_newest_blocks_are_kept(monkeypatch, db, two):
    monkeypatch.setattr(pair_place_record, "KEPT", 3)
    now = two[0]["ts"]
    db.save_radar_pair_blocks([{**two[0], "ts": now - n} for n in range(5)] + [
        {**two[0], "ts": now - 91 * 86400}, {**two[0], "radar_id": 9}])
    with db._connect() as conn:
        pair_place_record.prune(conn)
        left = [tuple(r) for r in conn.execute("SELECT radar_id, ts FROM radar_pair_blocks ORDER BY ts")]
    assert left == [(1, now - 2), (1, now - 1), (1, now)]


def test_a_radar_that_may_be_another_does_not_tell_of_the_receiver(monkeypatch, two):
    monkeypatch.setattr(pair_place, "RADARS", 3)
    three = [b for i in (1, 2, 3) for b in without(two, radar_id=i)]
    assert places(three)[1]["radars"] == 3
    for wrong in {"turn_off": 0.02}, {"near_mine": 0}, {"from_listed_km": 30.0}:
        answers, off = places([{**b, **wrong} if b["radar_id"] == 3 else b for b in three])
        assert off["radars"] == 0 and "refused" in answers[3]


def test_radars_that_leave_a_direction_open_do_not_tell_where_the_receiver_is(two):
    def blind(block):
        equations = block["equations"].copy()
        equations[:, pair_place.RX_EAST] = equations[:, :, pair_place.RX_EAST] = 0
        return {**block, "equations": equations}
    three = [blind(b) for i in (1, 2, 3) for b in without(two, radar_id=i)]
    assert places(three)[1] == {"east_km": 0.0, "north_km": 0.0, "radars": 0}


def test_a_few_blocks_that_weigh_most_do_not_hide_what_the_others_say(two):
    lat, lon = moved((two[0]["lat"], two[0]["lon"]), 0, 1.0)
    heavy = {**two[0], "lat": lat, "lon": lon, "equations": two[0]["equations"] * 100}
    answer = places([heavy, *[two[0]] * 8, heavy])[0][1]
    assert answer.get("error_km", 9) > 0.5


def test_a_block_saved_twice_counts_once(db, two):
    db.save_radar_pair_blocks(two)
    db.save_radar_pair_blocks(two[-1:] * 2)
    with db._connect() as conn:
        assert len(pair_place_record.load(conn, RX)) == len(two)
        assert conn.execute("SELECT COUNT(*) FROM radar_pair_blocks").fetchone()[0] == len(two)


def test_only_radars_that_tell_something_and_are_trusted_count_for_the_receiver(monkeypatch, two):
    monkeypatch.setattr(pair_place, "RADARS", 3)
    three = [b for i in (1, 2, 3) for b in without(two, radar_id=i)]

    def mute(block):
        equations = block["equations"].copy()
        shared = pair_place.SHARED
        equations[:, shared, :] = equations[:, :, shared] = 0
        return {**block, "equations": equations}
    for spoilt in (lambda b: {**b, "left_km": 0.08}), mute:
        assert places([spoilt(b) if b["radar_id"] == 3 else b for b in three])[1]["radars"] == 0


def test_blocks_of_another_turn_are_left_out(two):
    old = {**two[0], "turn_s": two[0]["turn_s"] * 0.8, "alike": 9}
    answer = places([old, *two])[0][1]
    assert answer["blocks"] == 2 and answer["named"] == []
    assert places([{**two[0], "alike": 9}, two[1]])[0][1]["named"] == [9]


def test_heavy_blocks_on_both_sides_do_not_hide_each_other(two):
    def heavy(north_km):
        lat, lon = moved((two[0]["lat"], two[0]["lon"]), 0, north_km)
        return {**two[0], "lat": lat, "lon": lon, "equations": two[0]["equations"] * 1000}
    answer = places([heavy(1), heavy(-1), *[two[0]] * 56, heavy(-1), heavy(1)])[0][1]
    assert answer.get("error_km", 9) > 0.5


def test_blocks_that_may_be_of_a_radar_no_longer_listed_are_not_read(db, two):
    db.save_radar_pair_blocks([two[0], {**two[1], "alike": 99}])
    with db._connect() as conn:
        assert [b["ts"] for b in pair_place_record.load(conn, RX)] == [two[0]["ts"]]


def test_radars_that_never_agree_on_whom_to_trust_do_not_tell_of_the_receiver(monkeypatch, two):
    monkeypatch.setattr(pair_place, "RADARS", 3)
    three = [b for i in (1, 2, 3) for b in without(two, radar_id=i)]
    offs = iter([0.1, 0.0] * 9)
    monkeypatch.setattr(pair_place, "_receiver_off", lambda radars: (np.array([next(offs), 0.0]), 3))
    assert places(three)[1]["radars"] == 0


def test_replies_given_together_end_a_window_where_they_would_one_by_one():
    rows = [(float(us), 1, 51.0, 0.0, 9.0, 7) for us in range(0, int(3.5 * pair_place.WINDOW_US), 1_700_000)]
    alone, together = PairBlocks(RX, dict), PairBlocks(RX, dict)
    for row in rows:
        alone.add([row])
    for i in range(0, len(rows), 9):
        together.add(rows[i:i + 9])
    together.add([])
    assert together._since == alone._since and together._heard == alone._heard and len(alone._windows) == 2
    for (us, by_code, _), (us2, by_code2, _) in zip(alone._windows, together._windows):
        assert us == us2 and np.array_equal(by_code[7], by_code2[7])
