"""Finished days of coverage are summarised once, and the answers stay those of the samples."""
import random
import time

import pytest

import config
import coverage_days
from db import StatsDB
from receiver_insights import _directions

DAY = 86400
NOW = int(time.time()) // DAY * DAY + 50_000
TODAY = NOW // DAY * DAY


@pytest.fixture
def db(monkeypatch, tmp_path):
    monkeypatch.setattr(config, "DB_PATH", tmp_path / "days.db")
    monkeypatch.setattr(config, "RECEIVER_LAT", 51.5)
    monkeypatch.setattr(config, "RECEIVER_LON", -0.1)
    monkeypatch.setattr(config, "MAX_RANGE_NM", 300)
    db = StatsDB()
    rng = random.Random(4)
    db.write_coverage_tuples([
        (TODAY - d * DAY + rng.randrange(DAY if d else 50_000), f"{i:06X}", rng.uniform(0, 360),
         rng.uniform(0, 320), rng.choice([None, 5000, 35000]), 20, int(i % 9 == 0))
        for d in range(33) if d != 6 for i in range(1200)])
    return db


def _answers(db):
    with db._connect() as conn:
        flows = [tuple(part.tolist() for part in coverage_days.flow_cells(conn, NOW - days * DAY, NOW, grid))
                 for days, grid in ((1, .05), (7, .05), (30, .05), (30, .5))]
    _directions.cache_clear()
    return flows, [_directions(db, NOW, band) for band in coverage_days.BANDS]


def _from_samples(db):
    with db._connect() as conn:
        kept = conn.execute("SELECT * FROM coverage_day_summaries").fetchall()
        conn.execute("DELETE FROM coverage_day_summaries")
    answers = _answers(db)
    with db._connect() as conn:
        conn.executemany("INSERT INTO coverage_day_summaries VALUES (?,?,?,?,?,?,?)", kept)
    return answers


def _prepare(db):
    made = 0
    while db.prepare_coverage_day():
        made += 1
    return made


def _reads(db, days):
    """How many days' worth of samples the flow map read."""
    seen = []
    with db._connect() as conn:
        conn.set_trace_callback(lambda sql: seen.append(sql) if "SELECT bearing_deg" in sql else None)
        coverage_days.flow_cells(conn, NOW - days * DAY, NOW, .05)
        conn.set_trace_callback(None)
    return len(seen)


def test_answers_are_the_same_with_none_some_and_all_days_summarised(db):
    expected = _answers(db)
    assert len(expected[0][2][0]) > 1000 and any(s["change"] is not None for s in expected[1][0])
    for _ in range(4):
        assert db.prepare_coverage_day()
    assert _answers(db) == expected
    assert _prepare(db) == 28     # a day without samples too
    assert _answers(db) == expected
    assert _reads(db, 30) == 2    # the first part of a day, and today


def test_late_samples_count_at_once_and_only_their_day_is_made_again(db):
    _prepare(db)
    before = _answers(db)
    db.write_coverage_tuples([(TODAY - 3 * DAY + 100 + i, "LATE01", 45, 290, 35000, 20, 0) for i in range(90)])
    assert _answers(db) != before
    assert _answers(db) == _from_samples(db)
    assert _reads(db, 30) == 3
    assert _prepare(db) == 1
    assert _answers(db) == _from_samples(db)


@pytest.mark.parametrize("name,value", [("RECEIVER_LAT", 52.5), ("RECEIVER_LON", None), ("MAX_RANGE_NM", 150)])
def test_other_settings_leave_the_summaries_unused_until_made_again(db, monkeypatch, name, value):
    _prepare(db)
    monkeypatch.setattr(config, name, value)
    if value is None:
        assert _prepare(db) == 32
        assert db.query_coverage_flow(30)["cells"] == []
        return
    expected = _from_samples(db)
    assert _answers(db) == expected
    assert _prepare(db) == 32
    assert _answers(db) == expected


def test_settings_changed_while_a_day_is_read_store_nothing(db, monkeypatch):
    read = coverage_days.read_directions

    def moved(*args):
        config.RECEIVER_LAT = 40.0
        return read(*args)

    monkeypatch.setattr(coverage_days, "read_directions", moved)
    assert db.prepare_coverage_day()
    with db._connect() as conn:
        assert conn.execute("SELECT COUNT(*) FROM coverage_day_summaries").fetchone()[0] == 0


def test_old_summaries_go_and_an_empty_database_needs_none(db, monkeypatch, tmp_path):
    _prepare(db)
    with db._connect() as conn:
        conn.execute("UPDATE coverage_day_summaries SET day = day - ? WHERE day = ?", (40 * DAY, TODAY - DAY))
    db.prune()
    with db._connect() as conn:
        assert conn.execute("SELECT COUNT(*) FROM coverage_day_summaries").fetchone()[0] == 31
    monkeypatch.setattr(config, "DB_PATH", tmp_path / "empty.db")
    assert not StatsDB().prepare_coverage_day()
