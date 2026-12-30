"""Freshness counts: who is counted, when a value is up to date, and how minutes are kept."""
import json
import sqlite3
import time

import pytest

import aircraft_state as state
import config
import freshness
from db import StatsDB
from freshness import BANDS, LIMITS, VALUES, Sampler
from receiver_insights import _freshness_history, _reference, _timeline
from tests.test_live_values_expire import KEY, Receiver, _fly, all_call, identity_reply, squitter

NOW = 1_790_000_040.0  # on a whole minute
UNKNOWN = BANDS - 1


@pytest.fixture
def beast(monkeypatch):
    if not state._NATIVE_DECODE:
        pytest.skip("native library unavailable")
    return Receiver(monkeypatch, "beast")


@pytest.fixture
def db(tmp_path, monkeypatch):
    monkeypatch.setattr(config, "DB_PATH", tmp_path / "fresh.db")
    return StatsDB()


def values(receiver):
    return receiver.state.freshness_values(receiver.wall, receiver.mono)


def ages(receiver):
    (_, _, row), = values(receiver)
    return dict(zip(VALUES, row))


def everything(age=1.0, **other):
    return [other.get(name, age) for name in VALUES]


# ---- which aircraft, and how old each value is ----

def test_an_aircraft_is_followed_from_its_messages(beast):
    _fly(beast)
    beast.hear(identity_reply(0x0808))
    beast.wait(4)
    (adsb, distance, _), = values(beast)
    assert adsb and distance == pytest.approx(25.6, abs=1)
    heard = ages(beast)
    assert heard["squawk"] == pytest.approx(4) and heard["callsign"] is None and heard["selected_alt"] is None
    for name in ("position", "altitude", "gs", "track", "vertical_rate_fpm"):
        assert heard[name] == pytest.approx(4.5), name


def test_a_sender_whose_places_stop_still_counts_and_its_distance_is_then_unknown(beast):
    _fly(beast)
    for _ in range(14):
        beast.wait(5)
        beast.hear(all_call())
    (adsb, distance, row), = values(beast)
    assert adsb and distance is None and row[0] > 60


def test_gone_and_ground_aircraft_are_left_out(beast):
    _fly(beast)
    beast.wait(9)
    assert len(values(beast)) == 1
    beast.wait(2)
    assert values(beast) == []
    beast.hear(all_call())
    assert len(values(beast)) == 1
    beast.hear(squitter(7 << 51 | 20 << 44))  # a surface position
    assert beast.state._aircraft[KEY].on_ground and values(beast) == []


def test_an_aircraft_without_adsb_is_told_apart(beast):
    for _ in range(3):
        beast.hear(all_call())
        beast.hear(identity_reply(0x0808))
    (adsb, distance, row), = values(beast)
    assert not adsb and distance is None and row[0] is None and row[VALUES.index("squawk")] == 0


def test_an_mlat_place_is_not_the_aircrafts_own(beast):
    _fly(beast)
    ac = beast.state._aircraft[KEY]
    beast.wait(3)
    ac.last_pos_ts, ac._pos_source, ac.range_nm = beast.wall, "mlat", 170.0
    (_, distance, row), = values(beast)
    assert row[0] == pytest.approx(3.5) and distance is None
    ac._own_pos_ts = 0.0
    assert ages(beast)["position"] is None


def test_ages_do_not_mind_the_wall_clock(beast):
    _fly(beast)
    beast.wall += 3600
    assert ages(beast)["gs"] == pytest.approx(0.5) and ages(beast)["position"] == pytest.approx(0.5)
    beast.wall -= 7200
    assert ages(beast)["altitude"] == pytest.approx(0.5)


def test_values_from_readsb_are_not_counted_as_heard_here(monkeypatch):
    receiver = Receiver(monkeypatch, "hybrid")
    receiver.json(gs=400, track=90, alt_baro=30000, squawk="1234", lat=52.3, lon=4.5, seen_pos=1)
    row = ages(receiver)
    assert row["position"] == pytest.approx(1)
    assert all(row[name] is None for name in VALUES[1:])


# ---- counting ----

def count(rows, samples=1):
    sampler = Sampler()
    for i in range(samples):
        sampler.add(rows, NOW + 10 * i, 10.0 * i)
    sampler.close()
    return sampler


@pytest.mark.parametrize("name", VALUES)
def test_each_limit(name):
    limit = LIMITS[name]
    rows = [(True, 20.0, everything(**{name: age})) for age in (limit, limit + 0.1, None)]
    group = count(rows).recent(NOW + 60)["adsb"]
    assert group["values"][name]["fresh"][0] == 1
    assert all(group["values"][other]["fresh"][0] == 3 for other in VALUES if other != name)
    needed = name in ("position", "altitude", "gs", "track")
    assert group["n"][0] == 3 and group["complete"][0] == (1 if needed else 3)


def test_distance_groups_and_typical_age():
    rows = [(True, d, everything(4.5)) for d in (0.0, 50.0, 50.1, 100.1, 150.1, 400.0, None)] + [(False, None, everything(None))]
    recent = count(rows).recent(NOW + 60)
    assert recent["adsb"]["n"] == [2, 1, 1, 2, 1] and recent["other"]["n"] == [0, 0, 0, 0, 1]
    assert 4 < recent["adsb"]["values"]["gs"]["age_s"] <= 5
    assert recent["other"]["values"]["gs"] == {"fresh": [0] * BANDS, "age_s": None}
    assert recent["other"]["complete"] == [0] * BANDS


def test_recent_minutes_add_up_and_say_when_samples_are_missing():
    sampler = Sampler()
    assert sampler.recent(NOW) is None
    for i in range(0, 12):
        if i != 8:
            sampler.add([(True, 10.0, everything())], NOW + 10 * i, 10.0 * i)
    assert sampler.recent(NOW + 110)["minutes"] == 1  # the open minute is not shown
    sampler.close()
    recent = sampler.recent(NOW + 120)
    assert (recent["samples"], recent["expected"], recent["adsb"]["n"][0]) == (11, 12, 11)
    assert (recent["start"], recent["end"]) == (NOW, NOW + 120)
    assert sampler.recent(NOW + 3600) is None  # nothing lately


def test_a_step_of_the_clock_drops_the_open_minute_and_never_counts_one_twice():
    sampler, row = Sampler(), [(True, 10.0, everything())]
    sampler.add(row, NOW, 0.0)
    sampler.add(row, NOW + 60, 60.0)          # the first minute is over
    sampler.add(row, NOW + 40, 70.0)          # set back into the first
    sampler.add(row, NOW + 61, 91.0)
    sampler.close()
    saved = []
    sampler.save(saved.append)
    assert [(m.ts, m.samples) for m in saved] == [(NOW, 1), (NOW + 60, 1)]


def test_minutes_wait_for_a_database_that_fails():
    sampler, saved = Sampler(), []
    for i in range(7):
        sampler.add([], NOW + 60 * i, 60.0 * i)

    def busy(_):
        raise sqlite3.OperationalError("locked")
    with pytest.raises(sqlite3.OperationalError):
        sampler.save(busy)
    sampler.save(saved.append)
    assert [m.ts for m in saved] == [NOW + 60 * i for i in range(1, 6)]  # five at most, the newest
    sampler.save(saved.append)
    assert len(saved) == 5


# ---- database and pages ----

def write(db, ts, complete, stale, samples=6):
    minute = freshness.Minute(int(ts))
    minute.samples = samples
    for _ in range(complete):
        minute.groups[0].add(0, everything())
    for _ in range(stale):
        minute.groups[0].add(3, everything(None))
    minute.groups[1].add(UNKNOWN, everything(None))
    db.write_freshness(minute)


def test_history_adds_counts_before_dividing_and_keeps_gaps(db):
    end = int(NOW)
    write(db, end - 60, 1, 0)
    write(db, end - 120, 90, 9)
    with db._connect() as conn:
        conn.execute("INSERT INTO receiver_annotations (ts, label) VALUES (?, 'gain')", (end - 90,))
    points = _freshness_history(db, end, 24)["points"]
    assert points[-1]["minutes"] == 2 and points[-1]["n"] == [91, 0, 0, 9, 0] and points[-1]["complete"] == [91, 0, 0, 0, 0]
    assert points[-1]["events"][0]["label"] == "gain"
    assert "n" not in points[-2] and points[-2]["minutes"] == 0
    minutes = _freshness_history(db, end, 1)
    assert minutes["minutes"] == 2 and "n" not in minutes["points"][-3]
    json.dumps(minutes)


def test_the_usual_range_and_the_trend_use_the_totals(db):
    end = int(NOW)
    db.write_receiver_metrics([{"ts": end - d * 86400 - 60, "msgs": 1} for d in range(4)])
    for d in range(3):
        write(db, end - d * 86400 - 60, 3, 1)
    ref = _reference(db, end)
    assert ref["bands"]["complete"]["median"] == 75 and ref["bands"]["complete"]["n"] == 2
    assert _timeline(db, end, 1)["points"][-1]["complete"] == 75


def test_the_fuller_part_of_a_minute_split_by_a_restart_stays(db):
    write(db, NOW, 4, 0, samples=4)
    write(db, NOW, 2, 0, samples=2)
    with db._connect() as conn:
        assert tuple(conn.execute("SELECT samples, heard FROM freshness_minutes").fetchone()) == (4, 4)
    write(db, NOW, 5, 0, samples=5)
    with db._connect() as conn:
        assert tuple(conn.execute("SELECT samples, heard FROM freshness_minutes").fetchone()) == (5, 5)


def test_an_older_database_gets_the_table_and_old_counts_go_first(db):
    with db._connect() as conn:
        conn.execute("DROP TABLE freshness_minutes")
    db._init_schema()
    db._init_schema()
    now = int(time.time()) // 60 * 60
    for days in (1, 31, 366):
        write(db, now - days * 86400, 1, 0)
    with db._connect() as conn:
        freshness.prune(conn)
        rows = conn.execute("SELECT ts, heard, counts IS NULL FROM freshness_minutes ORDER BY ts").fetchall()
    assert [tuple(r) for r in rows] == [(now - 31 * 86400, 1, 1), (now - 86400, 1, 0)]
    assert _freshness_history(StatsDB(), now, 720)["minutes"] == 1


@pytest.mark.asyncio
async def test_the_answers_can_be_sent(db, monkeypatch):
    import main
    import receiver_insights

    monkeypatch.setattr(receiver_insights, "stats_db", db)
    sampler = Sampler()
    monkeypatch.setattr(freshness, "sampler", sampler)

    async def get(path, query=b""):
        sent = []

        async def send(message):
            sent.append(message)

        async def receive():
            return {"type": "http.request", "body": b"", "more_body": False}
        await main.app(dict(type="http", method="GET", path="/api/history/receiver/freshness" + path, root_path="",
                            query_string=query, headers=[]), receive, send)
        return sent[0]["status"], json.loads(sent[1]["body"])

    monkeypatch.setattr(config, "INGEST_MODE", "readsb")
    status, empty = await get("")
    assert status == 200 and empty["recent"] is None and empty["position_only"]
    monkeypatch.setattr(config, "INGEST_MODE", "beast")
    now = time.time()
    sampler.add([(True, 12.0, everything()), (False, None, everything(None))], now, 0.0)
    sampler.close()
    sampler.save(db.write_freshness)
    status, full = await get("")
    assert status == 200 and not full["position_only"] and full["recent"]["adsb"]["complete"][0] == 1
    assert list(full["limits_s"]) == list(VALUES)
    status, history = await get("/history", b"hours=1")
    assert status == 200 and len(history["points"]) == 60
    assert (await get("/history", b"hours=5"))[0] == 422


@pytest.mark.asyncio
async def test_nothing_is_saved_when_only_places_are_timed(db, monkeypatch):
    import main

    sampler = Sampler()
    monkeypatch.setattr(freshness, "sampler", sampler)
    monkeypatch.setattr(main, "stats_db", db)
    sampler.add([(True, 12.0, everything())], NOW, 0.0)
    sampler.close()
    for mode, rows in (("readsb", 0), ("beast", 1)):
        monkeypatch.setattr(config, "INGEST_MODE", mode)
        await main._save_freshness()
        with db._connect() as conn:
            assert conn.execute("SELECT COUNT(*) FROM freshness_minutes").fetchone()[0] == rows
