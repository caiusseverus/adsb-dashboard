"""Losing GPS: one aircraft is a fault, several near each other an event. Made-up traffic; no capture has one."""
import asyncio
import json
import sqlite3

import pytest

import aircraft_state as state
import gps_api
import gps_record
import main
from gps_watch import Watch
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
    assert watch.hours == {T0: [8, 4, 0]}


def test_three_near_each_other_are_one_event_and_later_ones_join():
    watch = Watch()
    drops = fly(watch, [[SURE] * (5 + 2 * i) + [POOR] * (14 - 2 * i) + [SURE] for i in range(3)]
                + [[SURE] * 15 + [POOR] * 3 + [SURE]])
    assert [d.icao for d in drops] == [0, 1, 2, 3] and {d.event for d in drops} == {1}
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
])
def test_no_event(plan, spread):
    assert all(d.event is None for d in fly(Watch(), plan, spread=spread))


def test_positions_that_stop_while_the_aircraft_is_still_heard():
    watch = Watch()
    drops = fly(watch, [[SURE] * 5 + [SILENT] * 4 + [FAINT] * 8] * 3)
    assert {(d.kind, d.event, d.ts - T0, d.recovered, d.over) for d in drops} == {("lost", 1, 240, False, True)}


def test_the_same_aircraft_twice_does_not_count_twice():
    drops = fly(Watch(), [[SURE] * 4 + [POOR] + [SURE] * 3 + [POOR] * 3] + [[SURE] * 8 + [POOR] * 3])
    assert len(drops) == 3 and all(d.event is None for d in drops)


def test_a_new_event_elsewhere_has_its_own_number():
    watch = Watch()
    plan = [[SURE] * 5 + [POOR] * 5] * 3
    fly(watch, plan)
    for minute in range(10):
        watch.step(T0 + 60 * minute, [(10 + i, plan[0][minute], 20.0, 1.0, 36000) for i in range(3)])
    assert {d.icao: d.event for d in watch.changed.values()} == {0: 1, 1: 1, 2: 1, 10: 2, 11: 2, 12: 2}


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
    assert again.last_event == 1 and len(again.recent) == 3
    fly(again, [[POOR, POOR, SURE]] * 2 + [[POOR, SURE, SURE]] + [[SURE] * 4 + [POOR]], start=10)
    _save(conn, again)
    rows = conn.execute("SELECT icao, ts, ts_last, recovered, event FROM gps_drops ORDER BY icao").fetchall()
    begun = T0 + 240
    assert rows[:3] == [(0, begun, T0 + 660, 1, 1), (1, begun, T0 + 660, 1, 1), (2, begun, T0 + 600, 1, 1)]
    assert conn.execute("SELECT * FROM gps_hours").fetchall() == [(T0, 23, 21, 0)]  # both parts added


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
    assert get(start=T0 + 300)["events"] == [] and len(get(start=T0, end=T0 + 300)["events"]) == 1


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
    assert len(saved[0][0]) == 1 and saved[0][1] == [(T0, 5, 1, 0)] and not watch.changed and not watch.hours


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
    ((icao, counts, *_),) = receiver.state.gps_values(receiver.wall)
    assert icao == ICAO and counts == [6, 4, 1, 1]
    assert receiver.state.gps_values(receiver.wall) == []
    assert receiver.state._aircraft[KEY]._gps_counts == [0, 0, 0, 0]
