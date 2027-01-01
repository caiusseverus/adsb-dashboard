"""Signal warnings: each limit, what must stay quiet, and what a receiver note changes."""
import pytest

import config
import signal_warnings
from db import StatsDB

DAY = 86400
NOW = 20700 * DAY + 15 * 3600


@pytest.fixture
def db(tmp_path, monkeypatch):
    monkeypatch.setattr(config, "DB_PATH", tmp_path / "rx.db")
    return StatsDB()


def minutes(start, end, **changed):
    usual = dict(msgs=2000, aircraft=200, signal=-19.0, range=185, strong_pct=5, signal_measured=120_000,
                 signal_missing=0, signal_zero=0, signal_max=100, signal_levels=250, signal_dominant=4000)
    return [{"ts": ts, **usual, **changed} for ts in range(start, end, 60)]


def history(db, days=5, **changed):
    for d in range(1, days + 1):
        db.write_receiver_metrics(minutes(NOW - d * DAY - 5 * 3600, NOW - d * DAY + 2 * 3600, **changed))


def kinds(db, now=NOW):
    return [w["kind"] for w in signal_warnings.find(db, now)["warnings"]]


def test_an_ordinary_day_has_no_warnings(db):
    history(db)
    db.write_receiver_metrics(minutes(NOW - 4 * 3600, NOW, signal=-22.5, msgs=1600, range=165, strong_pct=9))
    assert signal_warnings.find(db, NOW) == {"warnings": [], "usual_days": 5}


@pytest.mark.parametrize("kind, changed, value, usual", [
    ("signal", {"signal": -23.5}, -23.5, -19.0),
    ("per_aircraft", {"msgs": 1400}, 7.0, 10.0),
    ("range", {"range": 150}, 150.0, 185.0),
])
def test_a_figure_far_below_usual_is_told_after_three_hours(db, kind, changed, value, usual):
    history(db)
    db.write_receiver_metrics(minutes(NOW - 4 * 3600, NOW - 2 * 3600 - 1800))
    db.write_receiver_metrics(minutes(NOW - 2 * 3600 - 1800, NOW, **changed))
    assert kinds(db) == []
    db.write_receiver_metrics(minutes(NOW, NOW + 1800, **changed))
    assert signal_warnings.find(db, NOW + 1800)["warnings"] == [{"kind": kind, "value": value, "usual": usual}]


def test_a_broken_antenna_is_told_though_hardly_any_aircraft_are_left(db):
    history(db)
    db.write_receiver_metrics(minutes(NOW - 3 * 3600, NOW, aircraft=2, msgs=4, range=20, signal=-30))
    assert kinds(db) == ["signal", "per_aircraft", "range"]


def test_range_and_messages_are_not_compared_when_few_aircraft_are_usual(db):
    history(db, aircraft=20, msgs=200)
    db.write_receiver_metrics(minutes(NOW - 3 * 3600, NOW, aircraft=5, msgs=20, range=110))
    assert kinds(db) == []


def test_few_aircraft_at_this_time_are_not_compared(db):
    history(db, aircraft=8, msgs=80)
    db.write_receiver_metrics(minutes(NOW - 3 * 3600, NOW, aircraft=8, msgs=20, range=20, signal=-30))
    assert kinds(db) == []


def test_a_note_starts_the_comparison_afresh(db):
    history(db)
    db.write_receiver_metrics(minutes(NOW - 3 * 3600, NOW, signal=-25))
    assert kinds(db) == ["signal"]
    with db._connect() as conn:
        conn.execute("INSERT INTO receiver_annotations (ts, label) VALUES (?, 'new antenna')", (NOW - 2 * DAY,))
    assert signal_warnings.find(db, NOW) == {"warnings": [], "usual_days": 1}


def test_levels_that_cannot_be_right(db):
    db.write_receiver_metrics(minutes(NOW - 600, NOW, signal_dominant=80_000))
    assert signal_warnings.find(db, NOW)["warnings"] == [{"kind": "same", "value": 66.7}]
    db.write_receiver_metrics(minutes(NOW - 600, NOW, signal_measured=0, signal_missing=120_000, signal_dominant=0,
                                      signal=None, strong_pct=None))
    assert kinds(db) == ["missing"]


def test_one_good_minute_or_few_readings_keep_the_levels_quiet(db):
    db.write_receiver_metrics(minutes(NOW - 600, NOW, signal_dominant=80_000))
    db.write_receiver_metrics(minutes(NOW - 300, NOW - 240))
    assert kinds(db) == []
    db.write_receiver_metrics(minutes(NOW - 600, NOW, signal_measured=500, signal_dominant=400))
    assert kinds(db) == []


def test_too_strong_needs_an_hour_and_aircraft(db):
    db.write_receiver_metrics(minutes(NOW - 3600, NOW, strong_pct=18))
    assert signal_warnings.find(db, NOW)["warnings"] == [{"kind": "strong", "value": 18.0}]
    db.write_receiver_metrics(minutes(NOW - 3600, NOW - 1800))
    assert kinds(db) == []
    db.write_receiver_metrics(minutes(NOW - 3600, NOW, strong_pct=18, aircraft=3))
    assert kinds(db) == []


def test_old_and_missing_minutes_say_nothing(db):
    assert signal_warnings.find(db, NOW) == {"warnings": [], "usual_days": None}
    history(db)
    db.write_receiver_metrics(minutes(NOW - 3 * 3600, NOW, signal=-30))
    assert kinds(db, NOW + 700) == []
    # readsb hands over aircraft only: no messages, so nothing to judge.
    db.write_receiver_metrics(minutes(NOW - 3 * 3600, NOW, msgs=None, signal=-30))
    assert kinds(db) == []


def test_the_page_can_ask(db, monkeypatch):
    import asyncio

    from fastapi import Response

    import receiver_insights
    monkeypatch.setattr(receiver_insights, "stats_db", db)
    assert asyncio.run(receiver_insights.warnings(Response())) == {"warnings": [], "usual_days": None}
