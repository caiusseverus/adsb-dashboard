"""A power cut must lose no more than the last minutes, and a clean stop nothing."""
import asyncio
import time
from collections import deque
from types import SimpleNamespace

import pytest

import db as db_module
import main

NOW = 1_800_000_000


@pytest.fixture
def db(tmp_path, monkeypatch):
    monkeypatch.setattr(db_module.config, "DB_PATH", tmp_path / "test.db")
    db = db_module.StatsDB()
    monkeypatch.setattr(main, "stats_db", db)
    monkeypatch.setattr(main, "_route_queue", deque(maxlen=2000))
    monkeypatch.setattr(main, "_unsaved_visits", [])
    monkeypatch.setattr(main, "_credible_aircraft", lambda ac: ac.icao != "GHOST")
    return db


def row(icao, start, end, callsign="TEST1"):
    return icao, NOW + start, NOW + end, callsign, "1000", 30000, 10


def rows(db, table="visits"):
    return [(r[0], r[1] - NOW, r[2] - NOW) for r in db._connect().execute(
        f"SELECT icao, start_ts, end_ts FROM {table} ORDER BY icao, start_ts")]


def test_visits_under_way_become_ordinary_ones_after_a_cut_once(db):
    db.save_open_visits([row("AAAAAA", 0, 100), row("BBBBBB", 0, 100)])
    db.save_open_visits([row("AAAAAA", 0, 400), row("CCCCCC", 300, 400)])
    assert db.recover_open_visits() == 2
    assert rows(db) == [("AAAAAA", 0, 400), ("CCCCCC", 300, 400)]
    assert tuple(db._connect().execute("SELECT callsign, squawk, max_altitude, msg_count FROM visits").fetchone()) == (
        "TEST1", "1000", 30000, 10)
    assert db.recover_open_visits() == 0 and len(rows(db)) == 2


def test_a_finished_visit_is_no_longer_under_way(db):
    db.save_open_visits([row("AAAAAA", 0, 100), row("BBBBBB", 0, 100)])
    db.write_visits([row("AAAAAA", 0, 160)])
    assert rows(db, "open_visits") == [("BBBBBB", 0, 100)]


def test_a_visit_finished_while_the_others_were_saved_is_not_doubled(db):
    db.write_visits([row("AAAAAA", 0, 160)])
    db.save_open_visits([row("AAAAAA", 0, 100), row("BBBBBB", 0, 100)])   # read before it finished
    assert db.recover_open_visits() == 1
    assert rows(db) == [("AAAAAA", 0, 160), ("BBBBBB", 0, 100)]


def test_a_visit_goes_on_after_a_cut_and_a_quick_restart(db):
    db.save_open_visits([row("AAAAAA", 0, 400)])
    db.recover_open_visits()
    db.write_visits([row("AAAAAA", 460, 900)])
    db.merge_short_visits()
    assert rows(db) == [("AAAAAA", 0, 900)]


def aircraft(icao, seen):
    return SimpleNamespace(icao=icao, first_seen=seen - 60, last_seen=seen, callsign="TEST1", squawk=None,
                           max_altitude=30000, msg_count=10, uat_msg_count=0)


def test_those_saved_are_the_credible_ones_and_any_still_unsaved(db, monkeypatch):
    monkeypatch.setattr(main, "state", SimpleNamespace(tracked=lambda: [aircraft("AAAAAA", NOW), aircraft("GHOST", NOW)]))
    main._unsaved_visits.append(row("BBBBBB", -900, -600))
    assert asyncio.run(main._save_open_visits())
    assert rows(db, "open_visits") == [("AAAAAA", -60, 0), ("BBBBBB", -900, -600)]


def snapshot(*icaos):
    return {"rate_history": [], "aircraft": [{"icao": i, "age": 0, "tracked_s": 30, "msg_count": 9} for i in icaos]}


def registry(db):
    return {r[0]: (r[1], r[2]) for r in db._connect().execute("SELECT icao, last_seen, sighting_count FROM aircraft_registry")}


def test_an_aircraft_that_appears_is_saved_with_its_first_minute(db, monkeypatch):
    clock = [float(NOW)]
    monkeypatch.setattr(db_module.time, "time", lambda: clock[0])
    db.write_minute(snapshot("AAAAAA"))
    clock[0] += 60
    db.write_minute(snapshot("AAAAAA", "BBBBBB"))
    assert registry(db) == {"AAAAAA": (NOW, 1), "BBBBBB": (NOW + 60, 1)}, "A waits for the next full save, B does not"
    assert set(db._registry_dirty) == {"AAAAAA"}
    clock[0] += 60
    db.write_minute(snapshot("AAAAAA", "BBBBBB"))
    assert registry(db)["BBBBBB"] == (NOW + 60, 1)
    clock[0] += 300
    db.write_minute(snapshot("AAAAAA", "BBBBBB"))
    assert registry(db) == {"AAAAAA": (NOW + 420, 1), "BBBBBB": (NOW + 420, 1)}


def test_an_aircraft_that_could_not_be_saved_is_tried_again(db, monkeypatch):
    db.write_minute(snapshot("AAAAAA"))
    upsert = db._upsert_aircraft

    def fails(*args):
        raise db_module.sqlite3.OperationalError("database is locked")
    monkeypatch.setattr(db, "_upsert_aircraft", fails)
    with pytest.raises(db_module.sqlite3.OperationalError):
        db.write_minute(snapshot("AAAAAA", "BBBBBB"))
    monkeypatch.setattr(db, "_upsert_aircraft", upsert)
    db.write_minute(snapshot("AAAAAA", "BBBBBB"))
    assert set(registry(db)) == {"AAAAAA", "BBBBBB"}


def test_a_cancelled_save_is_waited_for():
    ended = []

    async def stop_during_a_save():
        task = asyncio.ensure_future(main._db_step("minute", lambda: time.sleep(.1) or ended.append(True)))
        await asyncio.sleep(.02)
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)
        return list(ended)
    assert asyncio.run(stop_during_a_save()) == [True]
