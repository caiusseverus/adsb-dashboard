"""Database review 3.1, 5.1, 6.3 to 6.6 and 6.8: days are whole UTC days, and times are when things were heard."""

import asyncio
import sqlite3
import time as time_module
from datetime import date, datetime, timedelta, timezone
from unittest.mock import Mock

import pytest

import config
import db as db_module
import main
from aircraft_state import AircraftState
from db import StatsDB

DAY = 86400


def _ts(day: date) -> int:
    return int(datetime(day.year, day.month, day.day, tzinfo=timezone.utc).timestamp())


TODAY = datetime.now(timezone.utc).date()
MIDNIGHT = _ts(TODAY)
YESTERDAY = (TODAY - timedelta(days=1)).isoformat()


@pytest.fixture
def db(monkeypatch, tmp_path):
    monkeypatch.setattr(config, "DB_PATH", tmp_path / "days.db")
    return StatsDB()


@pytest.fixture
def clock(monkeypatch):
    """Set the wall clock seen by db.py, main.py and the live state."""
    now = [float(MIDNIGHT)]

    class Clock(datetime):
        @classmethod
        def now(cls, tz=None):
            return cls.fromtimestamp(now[0], tz)

    import utils
    monkeypatch.setattr(utils, "datetime", Clock)
    monkeypatch.setattr(db_module, "datetime", Clock)
    monkeypatch.setattr(time_module, "time", lambda: now[0])
    return now


@pytest.fixture
def local_zone(monkeypatch):
    """A host two hours ahead of UTC: its date changes at 22:00 UTC."""
    monkeypatch.setenv("TZ", "XXX-2")
    time_module.tzset()
    yield
    monkeypatch.undo()
    time_module.tzset()


def _add_minutes(db, *rows):
    with db._connect() as conn:
        conn.executemany(
            "INSERT INTO minute_stats (ts,msg_min,msg_max,msg_mean,ac_total,ac_civil,ac_military)"
            " VALUES (?,0,?,?,4,3,1)", [(ts, mean, mean) for ts, mean in rows])


def _entry(ts: int, mean: float = 2.0) -> dict:
    return {"minute": ts // 60, "min": 1, "max": 3, "mean": mean,
            "ac_total": 4, "ac_civil": 3, "ac_military": 1}


def _snapshot(*starts, aircraft=()):
    return {"rate_history": [_entry(ts) for ts in starts],
            "df_history": [{"minute": ts // 60, "counts": {"11": 7, "17": 5}} for ts in starts],
            "aircraft": list(aircraft)}


def _rows(db, sql, *args):
    with db._connect() as conn:
        return [tuple(r) for r in conn.execute(sql, args)]


# --- 6.3 empty and sparse days ---------------------------------------------

def test_days_without_measurements_get_no_row(db):
    _add_minutes(db, (MIDNIGHT - 4 * DAY, 10.0), (MIDNIGHT - DAY, 20.0))
    db.rollup_missed_days()
    assert [r[0] for r in _rows(db, "SELECT date FROM day_stats ORDER BY date")] == [
        (TODAY - timedelta(days=4)).isoformat(), YESTERDAY]


def test_day_with_one_minute_keeps_its_rate(db):
    _add_minutes(db, (MIDNIGHT - DAY, 20.0))
    db.rollup_missed_days()
    assert _rows(db, "SELECT msg_total, msg_max, ac_peak FROM day_stats") == [(1200, 20.0, 4)]


def test_one_failing_day_does_not_stop_the_others_and_is_tried_again(db, monkeypatch):
    bad = (TODAY - timedelta(days=3)).isoformat()
    _add_minutes(db, *((MIDNIGHT - n * DAY, 10.0) for n in (4, 3, 2, 1)))
    real = db._rollup_day

    def rollup(conn, day):
        if day == bad:
            raise sqlite3.OperationalError("disk I/O error")
        real(conn, day)

    monkeypatch.setattr(db, "_rollup_day", rollup)
    with pytest.raises(sqlite3.OperationalError):
        db.rollup_missed_days()
    assert len(_rows(db, "SELECT date FROM day_stats")) == 3
    monkeypatch.setattr(db, "_rollup_day", real)
    db.rollup_missed_days()
    assert (bad,) in _rows(db, "SELECT date FROM day_stats")


def test_rollup_counts_exactly_the_utc_day(db):
    _add_minutes(db, (MIDNIGHT - DAY - 60, 1.0), (MIDNIGHT - DAY, 2.0),
                 (MIDNIGHT - 60, 3.0), (MIDNIGHT, 50.0))
    with db._connect() as conn:
        conn.executemany("INSERT INTO minute_type_counts VALUES (?,?,?)", [
            (MIDNIGHT - DAY - 60, "OLD", 9), (MIDNIGHT - DAY, "B738", 2),
            (MIDNIGHT - 60, "B738", 5), (MIDNIGHT, "B738", 8)])
        conn.executemany(
            "INSERT INTO coverage_samples (ts, icao, bearing_deg, range_nm) VALUES (?, 'ABC123', 5, 10)",
            [(MIDNIGHT - DAY - 1,), (MIDNIGHT - DAY,), (MIDNIGHT - 1,), (MIDNIGHT,)])
    db.rollup_missed_days()
    assert _rows(db, "SELECT msg_total FROM day_stats WHERE date=?", YESTERDAY) == [(300,)]
    assert _rows(db, "SELECT type_code, count FROM day_type_counts WHERE date=?", YESTERDAY) == [("B738", 5)]
    assert _rows(db, "SELECT SUM(count) FROM coverage_daily_polar WHERE date=?", YESTERDAY) == [(2,)]
    assert _rows(db, "SELECT SUM(count) FROM coverage_daily_range_hist WHERE date=?", YESTERDAY) == [(2,)]


# --- 6.4 and 6.8 the change of day -----------------------------------------

@pytest.fixture
def cycle(db, clock, monkeypatch):
    """Run one minute-writer cycle at a given time with a given snapshot."""
    receiver = Mock()
    receiver.tracked.return_value = []
    receiver.receiver.commb.peek.return_value = None
    monkeypatch.setattr(main, "stats_db", db)
    monkeypatch.setattr(main, "state", receiver)
    monkeypatch.setattr(main, "_write_receiver_minutes", Mock())
    monkeypatch.setattr(main, "_locate_service", None)
    monkeypatch.setattr(main, "_db_writer_health", main._DbWriterHealth())
    monkeypatch.setattr(main.notifications, "reset_daily", Mock())
    monkeypatch.setattr(config, "GHOST_FILTER_MSGS", 0)

    def run(now, snapshot, last_day):
        clock[0] = float(now)
        receiver.get_snapshot.return_value = snapshot
        return asyncio.run(main._db_writer_cycle(last_day))
    return run


def test_last_minute_of_the_day_is_in_the_daily_total(db, cycle):
    starts = [MIDNIGHT - 120, MIDNIGHT - 60, MIDNIGHT]
    assert cycle(MIDNIGHT - 30, _snapshot(*starts[:2]), YESTERDAY) == YESTERDAY
    assert cycle(MIDNIGHT + 30, _snapshot(*starts), YESTERDAY) == TODAY.isoformat()
    assert _rows(db, "SELECT date, msg_total FROM day_stats") == [(YESTERDAY, 240)]


def test_day_is_not_closed_until_its_last_minute_is_saved(db, cycle, monkeypatch):
    snapshot = _snapshot(MIDNIGHT - 60, MIDNIGHT)
    write = db.write_minute
    monkeypatch.setattr(db, "write_minute", Mock(side_effect=sqlite3.OperationalError("locked")))
    assert cycle(MIDNIGHT + 30, snapshot, YESTERDAY) == YESTERDAY
    monkeypatch.setattr(db, "write_minute", write)
    assert cycle(MIDNIGHT + 90, snapshot, YESTERDAY) == TODAY.isoformat()
    assert _rows(db, "SELECT date, msg_total FROM day_stats") == [(YESTERDAY, 120)]


def test_day_closes_at_utc_midnight_whatever_the_host_zone(db, cycle, local_zone):
    # 23:00 UTC is already tomorrow on this host.
    assert cycle(MIDNIGHT - 3600, _snapshot(MIDNIGHT - 3660, MIDNIGHT - 3600), YESTERDAY) == YESTERDAY
    assert _rows(db, "SELECT date FROM day_stats") == []


def test_aircraft_are_listed_under_the_utc_day_they_were_heard(db, clock, local_zone):
    clock[0] = MIDNIGHT + 20.0
    db.write_minute(_snapshot(MIDNIGHT, aircraft=[
        {"icao": "BEFORE", "age": 30, "tracked_s": 40}, {"icao": "AFTER", "age": 5, "tracked_s": 10}]))
    clock[0] = MIDNIGHT + 23 * 3600.0
    db.write_minute(_snapshot(MIDNIGHT, aircraft=[{"icao": "LATE", "age": 0, "tracked_s": 0}]))
    assert _rows(db, "SELECT date, icao FROM daily_aircraft_seen ORDER BY icao") == [
        (TODAY.isoformat(), "AFTER"), (YESTERDAY, "BEFORE"), (TODAY.isoformat(), "LATE")]


def test_live_unique_count_starts_again_at_utc_midnight(clock, local_zone):
    clock[0] = MIDNIGHT - 3 * 3600.0
    state = AircraftState()
    state.init_today({"A", "B"}, {"A"})
    clock[0] = MIDNIGHT - 3600.0  # the host's date has changed, the UTC day has not
    state._roll_today()
    assert (len(state._today_icaos), len(state._today_mil_icaos)) == (2, 1)
    clock[0] = MIDNIGHT + 1.0
    state._roll_today()
    assert (len(state._today_icaos), len(state._today_mil_icaos)) == (0, 0)


# --- 3.1 message-type counts -----------------------------------------------

def test_saved_message_type_minutes_are_not_written_again(db):
    starts = [MIDNIGHT - 180, MIDNIGHT - 120, MIDNIGHT - 60]
    db.write_minute(_snapshot(*starts))
    with db._connect() as conn:
        conn.execute("UPDATE minute_df_counts SET count = -1")
    db.write_minute(_snapshot(*starts, MIDNIGHT))
    assert _rows(db, "SELECT ts, SUM(count) FROM minute_df_counts GROUP BY ts ORDER BY ts") == [
        (starts[0], -2), (starts[1], -2), (starts[2], 12)]


# --- 6.6 when an aircraft was heard ----------------------------------------

def _registry(db, icao="ABC123"):
    return _rows(db, "SELECT first_seen, last_seen, sighting_count FROM aircraft_registry WHERE icao=?", icao)[0]


def _hear(db, clock, now, *, age=0, tracked=0):
    clock[0] = float(now)
    db.write_minute(_snapshot(aircraft=[{"icao": "ABC123", "age": age, "tracked_s": tracked}]))


def test_registry_keeps_the_times_of_hearing_not_of_saving(db, clock):
    noon = MIDNIGHT - DAY // 2
    db._last_registry_flush = noon
    _hear(db, clock, noon + 60, age=5, tracked=50)
    _hear(db, clock, noon + 120, age=40, tracked=110)
    clock[0] = noon + 300.0
    db.flush_registry_now()
    assert _registry(db) == (noon + 10, noon + 80, 1)


def test_gap_between_sightings_uses_times_of_hearing(db, clock):
    noon = MIDNIGHT - DAY // 2
    _hear(db, clock, noon)
    db.flush_registry_now()
    # Heard again after 58 minutes; the save comes 65 minutes after the first one.
    db._last_registry_flush = noon + 3500
    _hear(db, clock, noon + 3480)
    clock[0] = noon + 3900.0
    db.flush_registry_now()
    assert _registry(db) == (noon, noon + 3480, 1)
    # Then silent for over an hour.
    _hear(db, clock, noon + 3480 + 3700, tracked=30)
    db.flush_registry_now()
    assert _registry(db)[2] == 2


def test_older_hearing_does_not_move_last_seen_back(db):
    with db._connect() as conn:
        db._upsert_aircraft(conn, {"icao": "ABC123"}, 5000)
        db._upsert_aircraft(conn, {"icao": "ABC123"}, 4000)
    assert _registry(db) == (5000, 5000, 1)


# --- 6.5 late coverage ------------------------------------------------------

def test_late_coverage_updates_the_saved_daily_summaries(db):
    sample = lambda second, rng: (MIDNIGHT - DAY + second, "ABC123", 5, rng, None, None, 0)
    db.write_coverage_tuples([sample(1, 10)])
    db.backfill_daily_coverage()
    db.write_coverage_tuples([sample(2, 60)])
    assert _rows(db, "SELECT band, count FROM coverage_daily_polar ORDER BY band") == [(0, 1), (2, 1)]
    assert _rows(db, "SELECT bucket, count FROM coverage_daily_range_hist ORDER BY bucket") == [(2, 1), (12, 1)]


def test_late_coverage_leaves_a_partly_pruned_day_alone(db):
    day = TODAY - timedelta(days=91)
    with db._connect() as conn:
        conn.execute("INSERT INTO coverage_daily_polar (date, sector, band, count) VALUES (?,0,0,500)", (day.isoformat(),))
    db.write_coverage_tuples([(_ts(day) + 5, "ABC123", 5, 10, None, None, 0)])
    assert _rows(db, "SELECT count FROM coverage_daily_polar") == [(500,)]


def test_daily_queries_use_the_time_index(db):
    with db._connect() as conn:
        seen = []
        conn.set_trace_callback(seen.append)
        db._rollup_day(conn, YESTERDAY)
        conn.set_trace_callback(None)
        plans = [r[3] for sql in seen if "SELECT" in sql and "_samples" in sql or "minute_" in sql
                 for r in conn.execute("EXPLAIN QUERY PLAN " + sql)]
    assert plans
    assert not [p for p in plans if p.startswith("SCAN") and ("minute_" in p or "coverage_samples" in p)]
