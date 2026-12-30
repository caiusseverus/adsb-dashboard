"""A locked database must not lose finished visits or end the route lookups."""
import asyncio
import sqlite3
import time
from collections import deque
from types import SimpleNamespace

import pytest

import db as db_module
import main

LOCKED = sqlite3.OperationalError("database is locked")


@pytest.fixture
def db(tmp_path, monkeypatch):
    monkeypatch.setattr(db_module.config, "DB_PATH", tmp_path / "test.db")
    monkeypatch.setattr(db_module, "_LOCK_RETRY_BASE_DELAY_S", 0)
    db = db_module.StatsDB()
    monkeypatch.setattr(main, "stats_db", db)
    monkeypatch.setattr(main, "_route_queue", deque(maxlen=2000))
    monkeypatch.setattr(main, "_unsaved_visits", [])
    monkeypatch.setattr(main, "_credible_aircraft", lambda ac: ac.icao != "GHOST")
    return db


def aircraft(icao, callsign="TEST1", seen=None):
    seen = seen or time.time()
    return SimpleNamespace(icao=icao, first_seen=seen - 60, last_seen=seen, callsign=callsign,
                           squawk=None, max_altitude=30000, msg_count=10, uat_msg_count=0)


def visits(db):
    return [tuple(r) for r in db._connect().execute("SELECT icao, origin_icao, dest_icao FROM visits ORDER BY id")]


def failing(fn, times):
    left = [times]

    def call(*args):
        if left[0]:
            left[0] -= 1
            raise LOCKED
        return fn(*args)
    return call


def test_visits_that_could_not_be_saved_are_saved_once_with_the_next(db, monkeypatch):
    monkeypatch.setattr(db, "write_visits", failing(db.write_visits, 2))

    async def cycles():
        await main._close_expired_visits([aircraft("AAAAAA"), aircraft("GHOST")])
        await main._close_expired_visits([aircraft("BBBBBB", callsign=None)])
        assert visits(db) == [] and len(main._unsaved_visits) == 2
        await main._close_expired_visits([])
        await main._close_expired_visits([])
    asyncio.run(cycles())
    assert [v[0] for v in visits(db)] == ["AAAAAA", "BBBBBB"]
    assert list(main._route_queue) == [(1, "TEST1")] and not main._unsaved_visits


def test_a_shutdown_during_the_write_does_not_save_visits_twice(db, monkeypatch):
    write = db.write_visits
    monkeypatch.setattr(db, "write_visits", lambda rows: time.sleep(.05) or write(rows))

    async def stop():
        task = asyncio.create_task(main._close_expired_visits([aircraft("AAAAAA")]))
        await asyncio.sleep(.01)
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)
        await main._close_expired_visits([aircraft("BBBBBB")])
    asyncio.run(stop())
    assert sorted(v[0] for v in visits(db)) == ["AAAAAA", "BBBBBB"]


def test_visits_of_a_write_that_fails_during_shutdown_are_saved_by_the_final_call(db, monkeypatch):
    write = failing(db.write_visits, 1)
    monkeypatch.setattr(db, "write_visits", lambda rows: time.sleep(.05) or write(rows))

    async def stop():
        task = asyncio.create_task(main._close_expired_visits([aircraft("AAAAAA")]))
        await asyncio.sleep(.01)
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)
        assert task.cancelled()
        await main._close_expired_visits([aircraft("BBBBBB")])
    asyncio.run(stop())
    assert [v[0] for v in visits(db)] == ["AAAAAA", "BBBBBB"]


def run_lookups(monkeypatch, until, lookup=lambda callsign: ("EGLL", "LFPG")):
    real = asyncio.sleep

    async def go():
        monkeypatch.setattr(main, "_lookup_route", lookup)
        monkeypatch.setattr(main.asyncio, "sleep", lambda s: real(.001))
        task = asyncio.create_task(main._route_enricher())
        for _ in range(2000):
            if until() or task.done():
                break
            await real(.002)
        monkeypatch.setattr(main.asyncio, "sleep", real)
        assert until() and not task.done()
        task.cancel()
    asyncio.run(go())


def test_route_lookups_outlive_a_locked_database(db, monkeypatch):
    main._route_queue.extend((i, "TEST1") for i in db.write_visits(
        [("AAAAAA", 1, 2, "TEST1", None, 0, 5), ("BBBBBB", 1, 2, "TEST1", None, 0, 5)]))
    monkeypatch.setattr(db, "update_visit_route", failing(db.update_visit_route, 3))
    run_lookups(monkeypatch, lambda: all(v[1:] == ("EGLL", "LFPG") for v in visits(db)))


def test_a_short_lock_is_ridden_out_while_saving_a_route(db, monkeypatch):
    [visit] = db.write_visits([("AAAAAA", 1, 2, "TEST1", None, 0, 5)])
    monkeypatch.setattr(db, "_connect", failing(db._connect, 1))
    db.update_visit_route(visit, "EGLL", "LFPG")
    assert visits(db) == [("AAAAAA", "EGLL", "LFPG")]


def test_a_start_catches_up_on_the_last_day_only_newest_first(db, monkeypatch):
    now = int(time.time())
    db.write_visits([("OLD000", now - 90000, now, "OLD", None, 0, 5),
                     ("FIRST0", now - 7200, now, "ONE", None, 0, 5),
                     ("NOCALL", now - 7000, now, None, None, 0, 5),
                     ("KNOWN0", now - 6000, now, "TWO", None, 0, 5),
                     ("LAST00", now - 60, now, "THREE", None, 0, 5)])
    db.update_visit_route(4, "KJFK", None)
    asked = []
    run_lookups(monkeypatch, lambda: len(asked) == 2,
                lookup=lambda callsign: asked.append(callsign) or (None, None))
    assert asked == ["THREE", "ONE"]
