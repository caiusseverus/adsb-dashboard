"""Losing GPS: one aircraft is a fault, several near each other an event. Made-up traffic; no capture has one."""
import asyncio
import json
import sqlite3
import time

import pytest

import aircraft_state as state
import gps_api
import gps_record
import main
from gps_watch import Drop, Watch
from tests.test_live_values_expire import ICAO, KEY, Receiver, airborne, squitter, surface, velocity

T0 = 1_800_000_000 - 1_800_000_000 % 3600
SURE, POOR, SILENT, GROUND, FAINT = (100, 0, 0, 100), (2, 90, 0, 100), (0, 0, 0, 40), (0, 0, 20, 10), (0, 0, 0, 4)


def fly(watch, plan, start=0, spread=0.3):
    """plan: for each aircraft its state in each minute. They fly spread degrees of latitude apart."""
    for minute in range(max(map(len, plan))):
        watch.step(T0 + 60 * (start + minute), [
            (i, each[minute], *((50 + spread * i, 1.0) if each[minute] is SURE else (None, None)), 36000)
            for i, each in enumerate(plan) if minute < len(each) and each[minute]])
    return sorted(watch.changed.values(), key=lambda d: (d.ts, d.icao))


def test_one_faulty_aircraft_is_recorded_but_is_no_event():
    watch = Watch()
    (drop,) = fly(watch, [[SURE] * 5 + [POOR] * 4 + [SURE] * 3])
    assert (drop.ts - T0, drop.ts_last - T0, drop.kind) == (240, 480, "poor")
    assert (drop.lat, drop.lon, drop.altitude) == (50, 1, 36000)
    assert drop.recovered and drop.over and drop.event is None
    assert watch.hours == {T0: [8, 4, 0, T0]}


def test_three_near_each_other_are_one_event_and_later_ones_join():
    watch = Watch()
    drops = fly(watch, [[SURE] * (5 + 2 * i) + [POOR] * (14 - 2 * i) + [SURE] for i in range(3)]
                + [[SURE] * 15 + [POOR] * 3 + [SURE]])
    assert [d.icao for d in drops] == [0, 1, 2, 3] and {d.event for d in drops} == {T0 + 540}
    assert all(d.over and d.recovered for d in drops)


@pytest.mark.parametrize("plan, spread", [
    ([[SURE] * 5 + [POOR] * 5] * 2, 0.3),                                             # only two
    ([[SURE] * 5 + [POOR] * 5] * 3, 0.6),                                             # the outer two 72 nm apart
    ([[SURE] * (5 + 4 * i) + [POOR] * 3 + [SURE] * (12 - 4 * i) for i in range(3)], 0.3),  # over more than 5 min
    ([[POOR] * 20] * 5, 0.1),                                                         # never sure: their equipment
    ([[SURE] * 2 + [POOR] * 5] * 5, 0.1),                                             # not heard sure for long
    ([[SURE] * 5 + [GROUND] * 3 + [POOR] * 5 + [SILENT] * 5] * 5, 0.1),               # landed
    ([[SURE] * 5 + [FAINT] * 5 + [None] * 5] * 5, 0.1),                               # went out of range
    ([[SURE] * 5 + [SILENT] + [SURE] * 5] * 5, 0.1),                                  # a minute without a position
    ([[SURE] * 5 + [None] * 8 + [POOR] * 5] * 5, 0.1),                                # away for long in between
    ([[SURE, POOR] * 4] * 5, 0.1),                                                    # sure, but never for long
    ([[SURE] * 5 + [SILENT, None, SILENT]] * 5, 0.1),                                 # not heard in between
])
def test_no_event(plan, spread):
    assert all(d.event is None for d in fly(Watch(), plan, spread=spread))


def test_positions_that_stop_while_the_aircraft_is_still_heard():
    watch = Watch()
    drops = fly(watch, [[SURE] * 5 + [SILENT] * 4 + [FAINT] * 8] * 3)
    assert {(d.kind, d.event, d.ts - T0, d.recovered, d.over) for d in drops} == {("lost", T0 + 360, 240, False, True)}


def test_the_same_aircraft_twice_does_not_count_twice():
    drops = fly(Watch(), [[SURE] * 4 + [POOR] + [SURE] * 3 + [POOR] * 3] + [[SURE] * 8 + [POOR] * 3])
    assert len(drops) == 3 and all(d.event is None for d in drops)


def test_a_new_event_elsewhere_has_its_own_number():
    watch = Watch()
    plan = [[SURE] * 5 + [POOR] * 5] * 3
    fly(watch, plan)
    for minute in range(10):
        watch.step(T0 + 60 * minute, [(10 + i, plan[0][minute], 20.0, 1.0, 36000) for i in range(3)])
    assert {d.icao: d.event for d in watch.changed.values()} == {
        0: T0 + 300, 1: T0 + 300, 2: T0 + 300, 10: T0 + 301, 11: T0 + 301, 12: T0 + 301}


@pytest.fixture
def conn(monkeypatch):
    conn = sqlite3.connect(":memory:", check_same_thread=False)
    conn.execute("CREATE TABLE aircraft_registry (icao TEXT PRIMARY KEY, registration, type_code, operator)")
    conn.execute("INSERT INTO aircraft_registry VALUES ('000001', 'G-TEST', 'A320', 'TEST AIR')")
    gps_record.ensure_schema(conn)
    monkeypatch.setattr(main.stats_db, "_connect", lambda: conn)
    return conn


def _save(conn, watch):
    gps_record.save(conn, [gps_record.row(d) for d in watch.changed.values()],
                    [(ts, *n) for ts, n in watch.hours.items()])


def test_an_event_goes_on_through_a_restart(conn):
    watch = Watch()
    fly(watch, [[SURE] * 5 + [POOR] * 5] * 3)
    _save(conn, watch)
    again = Watch()
    now = T0 + 600
    again.resume(*gps_record.load(conn, now), now)
    assert again.last_event == T0 + 300 and len(again.recent) == 3
    fly(again, [[POOR, POOR, SURE]] * 2 + [[POOR, SURE, SURE]] + [[SURE] * 4 + [POOR]], start=10)
    _save(conn, again)
    rows = conn.execute("SELECT icao, ts, ts_last, recovered, event FROM gps_drops ORDER BY icao").fetchall()
    begun = T0 + 240
    assert rows[:3] == [(0, begun, T0 + 660, 1, begun + 60), (1, begun, T0 + 660, 1, begun + 60),
                        (2, begun, T0 + 600, 1, begun + 60)]
    assert conn.execute("SELECT * FROM gps_hours").fetchall() == [(T0, 23, 21, 0, T0)]  # both parts added


def test_what_the_page_gets(conn, monkeypatch):
    watch = Watch()
    fly(watch, [[SURE] * 5 + [POOR] * 5] * 3)
    _save(conn, watch)
    clock = [T0 + 600]
    monkeypatch.setattr(gps_api.time, "time", lambda: clock[0])
    monkeypatch.setattr(gps_api.config, "RECEIVER_LAT", 50.3)
    monkeypatch.setattr(gps_api.config, "RECEIVER_LON", 0.0)
    monkeypatch.setattr(gps_api.config, "INGEST_MODE", "beast")
    get = lambda **k: json.loads(json.dumps(asyncio.run(gps_api.gps_events(  # noqa: E731
        **{"days": 30, "start": None, "end": None, **k}))))
    answer = get()
    (event,) = answer["events"]
    assert answer["recording"] and answer["since"] == T0
    assert (event["aircraft"], event["active"], event["lat"], event["lon"]) == (3, True, 50.3, 1.0)
    assert (event["range_nm"], event["bearing_deg"]) == (38, 90)
    assert event["drops"][1]["icao"] == "000001" and event["drops"][1]["registration"] == "G-TEST"
    assert all(d["active"] for d in event["drops"])
    clock[0] += 3600
    (event,) = get()["events"]
    assert event["active"] is False and not any(d["active"] for d in event["drops"])
    assert get(start=T0 + 700)["events"] == [] and get(start=T0, end=T0 + 200)["events"] == []
    assert len(get(start=T0 + 400, end=T0 + 500)["events"]) == 1  # begun before, still on then


def test_a_failed_save_is_kept(monkeypatch):
    watch, saved, fail = Watch(), [], [True]
    fly(watch, [[SURE] * 5 + [POOR]])
    monkeypatch.setattr(main.gps_watch, "watch", watch)

    def save(drops, hours):
        if fail[0]:
            raise sqlite3.OperationalError("database is locked")
        saved.append((drops, hours))
    monkeypatch.setattr(main.stats_db, "save_gps", save)
    asyncio.run(main._save_gps())
    assert watch.changed and watch.hours
    fail[0] = False
    asyncio.run(main._save_gps())
    assert len(saved[0][0]) == 1 and saved[0][1] == [(T0, 5, 1, 0, T0)] and not watch.changed and not watch.hours


def test_a_save_that_fails_during_shutdown_is_kept_for_the_final_one(monkeypatch):
    watch, saved = Watch(), []
    fly(watch, [[SURE] * 5 + [POOR]])
    monkeypatch.setattr(main.gps_watch, "watch", watch)

    def save(drops, hours):
        time.sleep(.05)
        saved.append(hours)
        if len(saved) == 1:
            raise sqlite3.OperationalError("database is locked")
    monkeypatch.setattr(main.stats_db, "save_gps", save)

    async def stop():
        task = asyncio.create_task(main._save_gps())
        await asyncio.sleep(.01)
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)
        await main._save_gps()
    asyncio.run(stop())
    assert saved == [[(T0, 5, 1, 0, T0)]] * 2 and not watch.hours


@pytest.mark.parametrize("native", [True, False])
def test_the_messages_are_counted_by_kind(monkeypatch, native):
    if native and not state._NATIVE_DECODE:
        pytest.skip("native library unavailable")
    monkeypatch.setattr(state, "_NATIVE_DECODE", native)
    receiver = Receiver(monkeypatch, "beast")
    unsure = [tc << 51 | 1 << 40 for tc in (0, 13, 18, 22)]
    for raw in [airborne(52.1, 4.1, k % 2, 36000) for k in range(6)] + [squitter(me) for me in unsure] + [
            velocity(100, 100, 0), surface(52.1, 4.1, 0, 10)]:
        receiver.wall, receiver.mono = receiver.wall + 0.5, receiver.mono + 0.5
        receiver.hear(raw)
    ((icao, counts, *_),) = receiver.state.gps_values()
    assert icao == ICAO and counts == [6, 4, 1, 1]
    assert receiver.state.gps_values() == []
    assert receiver.state._aircraft[KEY]._gps_counts == [0, 0, 0, 0]


def test_a_loss_not_heard_of_for_long_is_not_taken_up_again():
    for then in (POOR, SURE):
        first = fly(Watch(), [[SURE] * 5 + [POOR] + [None] * 5 + [then] * 2])[0]
        assert (first.ts_last - T0, first.over, first.recovered) == (300, True, False)


def _losses(watch, places, minutes=None):
    """Aircraft that lose their GPS at these places, each in its minute."""
    minutes = minutes or [5] * len(places)
    for minute in range(max(minutes) + 1):
        watch.step(T0 + 60 * minute, [
            (i, SURE if minute < begin else POOR, lat, 0.0, 36000)
            for i, (lat, begin) in enumerate(zip(places, minutes)) if minute <= begin])
    return {d.icao: d.event for d in watch.changed.values()}


def test_three_are_found_whatever_else_is_near():
    events = _losses(Watch(), (-0.8, 0.7, 0.8, 0.0))
    assert events[0] is not None and len({events[i] for i in (1, 2, 3)}) == 1 and events[1]
    # The first is near the fourth, so it belongs to the event too.


def test_all_must_begin_within_five_minutes_of_each_other():
    watch = Watch()
    drops = [Drop(i, T0 + begin, T0 + 400, "poor", 50.0, 1.0, None) for i, begin in enumerate((0, 360, 300))]
    for drop in drops:
        watch.recent.append(drop)
        watch._join(drop, T0 + 420)
    assert all(d.event is None for d in drops)


def test_a_place_from_long_ago_is_not_used():
    watch = Watch()
    for minute in range(15):
        counts = SURE if minute < 14 else POOR
        watch.step(T0 + 60 * minute, [(1, counts, *((50.0, 1.0) if minute < 4 else (None, None)), None)])
    assert not watch.changed


def test_a_clock_set_back_starts_afresh():
    watch = Watch()
    fly(watch, [[SURE] * 5 + [POOR] * 3], start=30)
    fly(watch, [[POOR] * 3 + [SURE] * 4 + [POOR]], start=10)
    first, second = sorted(watch.changed.values(), key=lambda d: d.ts, reverse=True)
    assert first.over and not first.recovered and first.ts_last >= first.ts
    assert (second.ts - T0, second.over) == (60 * 16, False)


def test_a_late_round_does_not_make_an_aircraft_silent():
    watch = Watch()
    for minute in range(5):
        watch.step(T0 + 60 * minute, [(1, SURE, 50.0, 1.0, None)])
    few = (0, 0, 0, 12)  # in two minutes: too few to miss the positions
    watch.step(T0 + 360, [(1, few, None, None, None)])
    watch.step(T0 + 480, [(1, few, None, None, None)])
    assert not watch.changed


def test_a_restart_knows_every_aircraft_of_an_event_still_on(conn):
    watch = Watch()
    fly(watch, [[SURE] * 5 + [POOR] * (1 + 9 * (i > 0)) + [SURE] * (i == 0) for i in range(3)])
    _save(conn, watch)
    drops, _ = gps_record.load(conn, T0 + 900)
    assert {d.icao for d in drops} == {0, 1, 2}
    assert gps_record.load(conn, T0 + 3000)[0] == []


def test_an_event_is_deleted_whole(conn, monkeypatch):
    monkeypatch.setattr(gps_record.config, "EVENT_RETENTION_DAYS", 1)
    now = [T0 + 86400 + 400]
    monkeypatch.setattr(gps_record.time, "time", lambda: now[0])
    rows = [(1, 0, 100, 7), (2, 0, 100, 7), (3, 0, 900, 7), (4, 0, 100, None), (5, 0, 900, None)]
    gps_record.save(conn, [(i, T0 + a, T0 + b, "poor", 50.0, 1.0, None, 1, 1, e) for i, a, b, e in rows],
                    [(T0, 1, 0, 0, T0 + 60)])
    left = lambda: [r[0] for r in conn.execute("SELECT icao FROM gps_drops ORDER BY icao")]  # noqa: E731
    gps_record.prune(conn)
    assert left() == [1, 2, 3, 5] and conn.execute("SELECT COUNT(*) FROM gps_hours").fetchone() == (1,)
    now[0] += 3600
    gps_record.prune(conn)
    assert left() == [] and conn.execute("SELECT COUNT(*) FROM gps_hours").fetchone() == (0,)


def test_watching_since_the_first_minute_also_in_a_table_of_the_first_build():
    conn = sqlite3.connect(":memory:")
    conn.execute("CREATE TABLE aircraft_registry (icao TEXT PRIMARY KEY, registration, type_code, operator)")
    conn.execute("CREATE TABLE gps_hours (ts INTEGER PRIMARY KEY, sure INTEGER NOT NULL, unsure INTEGER NOT NULL, "
                 "lost INTEGER NOT NULL)")
    gps_record.ensure_schema(conn)
    gps_record.ensure_schema(conn)
    for begun in (T0 + 3300, T0 + 3500):
        gps_record.save(conn, [], [(T0, 1, 0, 0, begun)])
    assert gps_record.events(conn, 0, 1)[0] == T0 + 3300
