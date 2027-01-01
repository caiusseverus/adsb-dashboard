"""Radars placed by their pulses: collecting, solving, putting blocks together, and the record."""
import math

import numpy as np
import pytest

import config
from db import StatsDB
from radar import pulse_place, pulse_place_record
from radar.aircraft_pulses import PulseSequences
from radar.aircraft_ranging import C_KM_PER_US, azimuth, ecef
from radar.pulse_place import PlaceBlocks, apart, moved, places, solve

RX, SITE = (51.5, 0.2), (52.4, 0.6)
WAIT, PULSES, TURN = 9_000.0, 64, 5.0
SHIFTS = np.random.default_rng(4).uniform(-300, 300, PULSES)
CYCLE = WAIT * PULSES


def replies(seconds=1900, site=SITE, rx=RX, aircraft=130, seed=1, turn=TURN):
    """(sent, received, aircraft, lat, lon, height, pulse) of aircraft flying straight all around, as the beam passes."""
    rng = np.random.default_rng(seed)
    east, north = rng.uniform(-150, 150, (2, aircraft))
    course, heights = rng.uniform(0, 2 * np.pi, aircraft), rng.uniform(5, 12, aircraft)

    def where(us, who):
        along = 0.22 * (us / 1e6 - seconds / 2)
        return moved(site, east[who] + along * np.sin(course[who]), north[who] + along * np.cos(course[who]))

    turns = int(seconds / turn) - 1
    who, begun = np.tile(np.arange(aircraft), turns), np.repeat(np.arange(turns) * turn * 1e6, aircraft)
    met = begun + azimuth(*site, *where(begun, who)) % 360 / 360 * turn * 1e6
    number = (met // WAIT).astype(int)[:, None] + np.arange(-2, 3)
    answered = (rng.random(number.shape) < 0.6) & (number >= 0)
    who, number = np.broadcast_to(who[:, None], number.shape)[answered], number[answered]
    order = np.argsort(number, kind="stable")
    who, number = who[order], number[order]
    sent = number * WAIT + SHIFTS[number % PULSES]
    (la, lo), height = where(sent, who), heights[who]
    at = ecef(la, lo, height)
    km = np.linalg.norm(at - ecef(*site, 0.05), axis=1) + np.linalg.norm(at - ecef(*rx, 0.05), axis=1)
    received = sent + km / C_KM_PER_US + rng.normal(0, 0.2, len(sent))
    return np.column_stack([sent, received, who + 0x400000, la, lo, height, number % PULSES])


def table(heard, listed, rx=RX):
    """As a block would keep them: known pulses, and how late each seems from the listed place."""
    sent, received, who, la, lo, height, pulse = heard.T
    at = ecef(la, lo, height)
    km = np.linalg.norm(at - ecef(*listed, 0.05), axis=1) + np.linalg.norm(at - ecef(*rx, 0.05), axis=1)
    late = received - km / C_KM_PER_US - sent
    phase = pulse * WAIT + SHIFTS[pulse.astype(int)]
    return np.column_stack([received, who, la, lo, height, phase, late, received // 60e6])


def thinned(rows):
    return rows[::max(1, len(rows) // pulse_place.REPLIES)]


def off_km(a, b):
    return float(np.hypot(*apart(a, b)))


def test_a_radar_listed_3_km_off_is_found():
    heard = replies()
    listed = moved(SITE, 2.0, -2.2)
    found = solve(thinned(table(heard, listed)), listed, RX, TURN)
    assert off_km(SITE, (found["lat"], found["lon"])) < 0.05
    assert found["from_listed_km"] == pytest.approx(3.0, abs=0.1) and found["pulses"] == PULSES
    assert abs(found["turn_off"]) < 0.001 and found["directions_deg"] > 300


def test_strays_do_not_move_it():
    rows = thinned(table(replies(), SITE))
    rng = np.random.default_rng(3)
    wrong = rng.random(len(rows)) < 0.15
    rows[wrong, 6] += rng.uniform(-60, 60, wrong.sum())
    found = solve(rows, SITE, RX, TURN)
    assert off_km(SITE, (found["lat"], found["lon"])) < 0.05


def test_the_equations_are_those_of_a_full_fit():
    """With every pulse and every window's clock as unknowns of their own."""
    rng = np.random.default_rng(5)
    slot, window = rng.integers(0, 7, 400), rng.integers(0, 4, 400)
    x, weight, columns = rng.normal(size=400), rng.uniform(0.1, 1, 400), rng.normal(size=(400, 4))
    others = np.column_stack([slot[:, None] == np.arange(7), window[:, None] == np.arange(4),
                              (window[:, None] == np.arange(4)) * x[:, None]]).astype(float)
    root = np.sqrt(weight)[:, None]
    left = root * columns - root * others @ np.linalg.lstsq(root * others, root * columns, rcond=None)[0]
    assert np.allclose(pulse_place._reduced(slot, window, x, columns, weight), left.T @ left)


def block(radar_id=1, site=SITE, rx=RX, listed=None, seed=1, thought_rx=RX, heard=None, **changes):
    listed = listed or site
    heard = replies(site=site, rx=rx, seed=seed) if heard is None else heard
    found = solve(thinned(table(heard, listed, thought_rx)), listed, thought_rx, TURN)
    return {"radar_id": radar_id, "code": 5, "length_s": 1800, "in_step": 1.0, "aircraft": 130, "ts": 1000 + seed, **found,
            **changes}


@pytest.fixture(scope="module")
def four():
    return [block(seed=s) for s in range(4)]


def test_blocks_give_a_place_with_its_error(four):
    answers, _ = places(four)
    answer = answers[1]
    assert off_km(SITE, (answer["lat"], answer["lon"])) < answer["error_km"] < 0.3 and answer["blocks"] == 4


@pytest.mark.parametrize("changes, reason", [
    ({"in_step": 0.6}, "too_little"), ({"aircraft": 19}, "too_little"), ({"left_us": 400.0}, "too_little"),
    ({"directions_deg": 30}, "too_little"), ({"length_s": 700}, "too_little"), ({"turn_off": 0.013}, "turn"), ({"turn_off": None}, "turn"),
    ({"from_listed_km": 30.0}, "far")])
def test_weak_or_doubtful_ones_are_refused(four, changes, reason):
    assert places([{**b, **changes} for b in four])[0][1]["refused"] == reason
    assert places([{**b, **changes} for b in four[:2]])[0][1]["refused"] == reason


def test_two_good_blocks_are_enough_and_one_is_not(four):
    answer = places(four[:2])[0][1]
    assert answer["blocks"] == 2 and off_km(SITE, (answer["lat"], answer["lon"])) < answer["error_km"] < 0.3
    assert places(four[:1])[0][1]["refused"] == "too_little"
    assert places([{**b, "length_s": 1600} for b in four[:2]])[0][1]["refused"] == "too_little"


def test_few_aircraft_will_do_if_they_tell_enough():
    few = [block(seed=s, heard=replies(aircraft=25, seed=s), aircraft=25) for s in range(4)]
    answer = places(few)[0][1]
    assert answer["blocks"] == 4 and off_km(SITE, (answer["lat"], answer["lon"])) < answer["error_km"]


def test_a_half_that_tells_nothing_does_not_agree():
    """With only even addresses the odd half has no equations, and so puts the radar where the whole does."""
    blocks = []
    for s in range(4):
        heard = replies(aircraft=25, seed=s)
        heard[:, 2] *= 2
        blocks.append(block(seed=s, heard=heard, aircraft=25))
    assert not blocks[0]["equations"][2].any()
    assert places(blocks)[0][1]["refused"] == "too_little"


def test_the_limits_of_a_block_are_where_they_were_set(four):
    b = four[0]
    at = lambda km: {**b, "left_us": b["left_us"] * km / pulse_place._weak_km([b])[0, 0]}
    assert pulse_place._tells([at(0.149)])[0] and not pulse_place._tells([at(0.151)])[0]
    apart_km = lambda km: next(c for d in np.arange(0, 1, 0.001) if pulse_place._halves_km((c := halves_apart(b, d))["equations"][None])[0] >= km)
    assert pulse_place._tells([apart_km(0.397)])[0] and not pulse_place._tells([apart_km(0.402)])[0]
    assert pulse_place._tells([{**b, "aircraft": 20, "directions_deg": 40, "in_step": 0.9}])[0]


def halves_apart(b, km):
    """The odd aircraft put the radar km further east than they did."""
    equations = b["equations"].copy()
    equations[2, :, -1] += equations[2, :, pulse_place.EAST] * km
    return {**b, "equations": equations}


def test_halves_that_disagree_are_refused_or_told_in_the_error(four):
    assert places([halves_apart(b, 0.6) for b in four])[0][1]["refused"] == "too_little"
    told, before = (places(blocks)[0][1]["error_km"] for blocks in ([halves_apart(b, 0.3) for b in four], four))
    assert math.sqrt(told ** 2 - before ** 2) == pytest.approx(0.3, abs=0.05)


def test_blocks_that_disagree_are_refused(four):
    spread = [{**b, "lat": b["lat"] + i * 0.05} for i, b in enumerate(four)]
    assert places(spread)[0][1]["refused"] == "blocks_disagree"


def test_a_radar_that_moved_has_no_place_until_its_new_blocks_are_most(four):
    there = [{**b, "lat": b["lat"] + 0.006} for b in four]                # 0.67 km north
    assert places([*four, *four, *there])[0][1] == {"refused": "moved", "blocks": 12, "of": 12}
    answer = places([*four, *there, *there, *there])[0][1]
    assert off_km(answer_at(answer), (SITE[0] + 0.006, SITE[1])) < 0.1


def answer_at(answer):
    return answer["lat"], answer["lon"]


def test_a_receiver_entered_wrongly_shows_in_three_radars_not_in_two():
    true_rx = moved(RX, 0.4, -0.3)
    sites = {1: SITE, 2: (51.0, -1.0), 3: (50.9, 1.4)}
    blocks = [block(i, site, rx=true_rx, seed=10 * i + s) for i, site in sites.items() for s in range(4)]
    answers, receiver = places(blocks)
    assert receiver["radars"] == 3
    assert (receiver["east_km"], receiver["north_km"]) == pytest.approx((0.4, -0.3), abs=0.06)
    assert all(off_km(sites[i], (a["lat"], a["lon"])) < a["error_km"] for i, a in answers.items())
    answers, receiver = places([b for b in blocks if b["radar_id"] < 3])
    assert receiver == {"east_km": 0, "north_km": 0, "radars": 2} and all(a["error_km"] > 0.15 for a in answers.values())


# -- collecting

def collect(heard, listed=SITE, blocks=None, sequences=None, radar_id=1):
    """In steps of 5 s, as the locator does."""
    blocks, sequences = blocks or PlaceBlocks(RX), sequences or PulseSequences(None)
    rows = table(heard, listed)
    sent = heard[:, 0] + rows[:, 6]
    order = np.argsort(sent)
    steps = np.searchsorted(sent[order], np.arange(sent.min(), sent.max() + 5e6, 5e6))
    for a, b in zip(steps, steps[1:]):
        part = [(radar_id, 5, listed, float(sent[i]), int(heard[i, 2]), tuple(heard[i, 3:6]), float(heard[i, 1]), TURN)
                for i in order[a:b]]
        sequences.learn([p[:4] for p in part])
        sequences.study()
        blocks.add(part, sequences)
    return blocks, sequences


@pytest.fixture(scope="module")
def collected():
    blocks, sequences = collect(replies(2100))
    blocks.finish()
    return blocks, sequences


def test_from_replies_to_a_place(collected):
    blocks, _ = collected
    assert blocks.status()["to_solve"] == 1 and len(blocks._ready[0][1].rows) / 8 <= 2 * pulse_place.REPLIES
    while blocks.solve_next():
        pass
    saved = []
    with pytest.raises(OSError):
        blocks.take(lambda rows: (_ for _ in ()).throw(OSError()))
    blocks.take(saved.extend)
    row, = saved
    assert off_km(SITE, (row["lat"], row["lon"])) < 0.05 and row["in_step"] > 0.95 and row["aircraft"] > 100
    assert blocks.status()["to_save"] == 0 and not blocks.solve_next()


def test_a_block_is_never_of_two_learnings():
    heard = replies(1500, aircraft=60)
    blocks, sequences = collect(heard)
    assert blocks.status() == {"open": 1, "to_solve": 0, "to_save": 0}
    sequences.stop_clocks()                      # the receiver's clock began again
    collect(heard[:3000] + [5e9, 5e9, 0, 0, 0, 0, 0], blocks=blocks, sequences=sequences)
    assert blocks.status()["to_solve"] == 1
    assert len({b.learnt for b in (blocks._ready[0][1], blocks._open[1])}) == 2


@pytest.mark.parametrize("east_km, before_s", ((0.25, 0), (-0.25, 900), (0.35, 900)))
def test_a_radar_listed_elsewhere_is_placed_from_there(east_km, before_s):
    """A small move keeps the sequence, which was learnt from the old place: before the block, or half way through."""
    heard = replies(2700, aircraft=60)
    old = moved(SITE, east_km, 0.0)
    learnt = heard[:, 1] < 700e6
    blocks, sequences = collect(heard[learnt], old)
    blocks.finish()
    blocks = PlaceBlocks(RX)
    for listed, since, until in ((old, 700, 700 + before_s), (SITE, 700 + before_s, 2700)):
        part = heard[(heard[:, 1] >= since * 1e6) & (heard[:, 1] < until * 1e6)]
        if len(part):
            collect(part, listed, blocks, sequences)
    blocks.finish()
    while blocks.solve_next():
        pass
    saved = []
    blocks.take(saved.extend)
    assert saved and all(off_km(SITE, (b["lat"], b["lon"])) < 0.05 for b in saved)
    # Each is counted from where the radar was listed as it began, not from where the sequence was learnt.
    assert saved[0]["from_listed_km"] == pytest.approx(abs(east_km) if before_s else 0, abs=0.05)


def test_a_sequence_refused_before_its_block_is_solved_does_no_harm():
    blocks, sequences = collect(replies(700))
    blocks.finish()
    sequences.train(1)._refuse()
    assert blocks.solve_next()
    saved = []
    blocks.take(saved.extend)
    assert saved[0]["cycle_us"] == pytest.approx(CYCLE, abs=1)


def test_a_short_block_is_dropped():
    blocks, _ = collect(replies(400, aircraft=60))
    blocks.finish()
    assert blocks.status()["to_solve"] == 0


def test_pulses_at_random_give_no_block():
    heard = replies(1500, aircraft=60)
    jitter = np.random.default_rng(1).uniform(-4000, 4000, int(heard[:, 0].max() / 8000) + 2)
    late = jitter[(heard[:, 0] / 8000).astype(int)]
    heard[:, 0] += late
    heard[:, 1] += late
    blocks, _ = collect(heard)
    blocks.finish()
    assert blocks.status() == {"open": 0, "to_solve": 0, "to_save": 0}


# -- the record

@pytest.fixture
def db(monkeypatch, tmp_path):
    """With radar 1 on code 5."""
    monkeypatch.setattr(config, "DB_PATH", tmp_path / "s.db")
    db = StatsDB()
    with db._connect() as conn:
        listed(conn, 1, 5)
    return db


def listed(conn, radar_id, code):
    conn.execute("INSERT INTO radar_tracks (id, iid, period_s, lat, lon, fits, first_seen, last_seen, recent_fits) "
                 "VALUES (?, ?, 5, 52, 0, 3, 0, 0, '[]')", (radar_id, code))


def saved(block, **changes):
    return {**block, "ts": 2_000_000_000, "turn_s": TURN, "cycle_us": CYCLE, "replies": 900,
            "rx_lat": RX[0], "rx_lon": RX[1], **changes}


def test_blocks_are_kept_for_this_receiver_and_code(db, four):
    row = saved(four[0])
    db.save_radar_pulse_blocks([row, {**row, "ts": 5}, {**row, "rx_lat": 50.0}, {**row, "code": 6}, {**row, "radar_id": 2}])
    kept = db.radar_pulse_blocks(RX)
    assert [b["ts"] for b in kept] == [5, 2_000_000_000] and np.allclose(kept[0]["equations"], row["equations"])
    assert all(kept[0][c] == row[c] for c in pulse_place_record.COLUMNS if c != "ts")


def test_the_newest_blocks_of_each_radar_are_kept(monkeypatch, db, four):
    monkeypatch.setattr(pulse_place_record, "KEPT", 3)
    monkeypatch.setattr(pulse_place_record.time, "time", lambda: 2_000_000_100)
    row, week = saved(four[0]), 7 * 86400
    with db._connect() as conn:
        listed(conn, 2, 5)
    db.save_radar_pulse_blocks([{**row, "ts": row["ts"] - n} for n in range(5)] + [
        {**row, "radar_id": 2, "ts": row["ts"] - 10 * week}, {**row, "radar_id": 2, "ts": row["ts"] - 13 * week}, {**row, "radar_id": 9}])
    newest = [row["ts"] - n for n in (2, 1, 0)]
    assert [b["ts"] for b in db.radar_pulse_blocks(RX) if b["radar_id"] == 1] == newest      # before the pruning too
    with db._connect() as conn:
        pulse_place_record.prune(conn)
        left = conn.execute("SELECT radar_id, ts FROM radar_pulse_blocks ORDER BY radar_id, ts").fetchall()
    assert [tuple(r) for r in left] == [*((1, ts) for ts in newest), (2, row["ts"] - 10 * week)]


def test_the_places_are_worked_out_from_the_saved_blocks(db, four):
    assert db.radar_pulse_places(RX) == {}
    db.save_radar_pulse_blocks([saved(b, ts=1000 + n) for n, b in enumerate(four)])
    answer = db.radar_pulse_places(RX)[1]
    assert answer["ts"] == 1003 and off_km(SITE, answer_at(answer)) < answer["error_km"]
