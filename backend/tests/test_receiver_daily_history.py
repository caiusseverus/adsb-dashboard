from datetime import date, datetime, time, timedelta, timezone

import pytest

import config
import db as db_module
from db import StatsDB


@pytest.fixture
def db(tmp_path, monkeypatch):
    monkeypatch.setattr(config, "DB_PATH", tmp_path / "receiver.sqlite")
    return StatsDB()


def _day(ago):
    return datetime.now(timezone.utc).date() - timedelta(days=ago)


def _sample(day, icao, range_nm, *, second=1, mlat=0):
    ts = int(datetime.combine(day, time(), timezone.utc).timestamp()) + second
    return (ts, icao, 5, range_nm, None, None, mlat)


def _seen(db, day, *icaos):
    with db._connect() as conn:
        conn.executemany(
            "INSERT INTO daily_aircraft_seen (date, icao) VALUES (?, ?)",
            [(day.isoformat(), icao) for icao in icaos],
        )


def test_backfill_resumes_and_leaves_current_day_live(db, monkeypatch):
    newest, older, oldest, today = (_day(ago) for ago in (1, 3, 5, 0))
    db.write_coverage_tuples([
        *[_sample(newest, "MIXED", n, second=n, mlat=n % 2) for n in range(1, 20)],
        _sample(newest, "MLAT", 100, mlat=1),
        _sample(newest, "INVALID", -1),
        _sample(older, "OLD", 30),
        _sample(oldest, "OLDER", 40),
        _sample(today, "LIVE", 50),
    ])
    _seen(db, newest, "MIXED", "MLAT", "ABSENT")
    _seen(db, older, "OLD")
    _seen(db, oldest, "OLDER")
    _seen(db, today, "LIVE")

    ranges, warming = db.query_coverage_range_trend(7, include_warming=True)
    assert warming
    assert ranges == [
        {"date": newest.isoformat(), "max_nm": 19, "avg_nm": 14.5},
        {"date": today.isoformat(), "max_nm": 50, "avg_nm": 50},
    ]
    assert db.query_position_decode_rate(7, include_warming=True)[1]

    assert db.backfill_receiver_history_day()
    resumed = StatsDB()
    assert resumed.backfill_receiver_history_day()
    assert resumed.backfill_receiver_history_day()
    assert not resumed.backfill_receiver_history_day()

    range_calls = []
    position_calls = []
    original_range = resumed._receiver_range_for_day
    original_positions = resumed._receiver_positions_for_day

    def ranges_for_day(conn, day):
        range_calls.append(day)
        return original_range(conn, day)

    def positions_for_day(conn, day):
        position_calls.append(day)
        return original_positions(conn, day)

    monkeypatch.setattr(resumed, "_receiver_range_for_day", ranges_for_day)
    monkeypatch.setattr(resumed, "_receiver_positions_for_day", positions_for_day)
    ranges, warming = resumed.query_coverage_range_trend(7, include_warming=True)
    assert not warming
    assert [row["date"] for row in ranges] == [d.isoformat() for d in (oldest, older, newest, today)]
    assert ranges[-2] == {"date": newest.isoformat(), "max_nm": 19, "avg_nm": 14.5}
    # Check persisted values without adding a read to the live-day spy.
    with resumed._connect() as conn:
        assert tuple(conn.execute(
            "SELECT range_count, p99_nm FROM receiver_daily_history WHERE date = ?",
            (newest.isoformat(),),
        ).fetchone()) == (20, 100)
    positions, warming = resumed.query_position_decode_rate(7, include_warming=True)
    assert not warming
    assert positions[-2] == {
        "date": newest.isoformat(), "adsb_pct": 33.4, "mlat_pct": 33.3, "no_pos_pct": 33.3,
    }
    assert range_calls == position_calls == [today.isoformat()]


def test_late_sample_and_ghost_purge_invalidate_existing_rows(db):
    day = _day(1)
    _seen(db, day, "KEPT", "GHOST")
    db.write_coverage_tuples([_sample(day, "KEPT", 10, mlat=1)])
    with db._connect() as conn:
        conn.execute("INSERT INTO aircraft_registry (icao, first_seen, last_seen, registration) VALUES ('KEPT', 1, 1, 'N123')")
        conn.execute("INSERT INTO aircraft_registry (icao, first_seen, last_seen) VALUES ('GHOST', 1, 1)")
    assert db.backfill_receiver_history_day()
    assert db.query_position_decode_rate(7)[0]["mlat_pct"] == 50

    db.write_coverage_tuples(iter([_sample(day, "KEPT", 40, second=2)]))
    assert db.query_position_decode_rate(7)[0]["adsb_pct"] == 50
    assert db.query_coverage_range_trend(7)[0]["avg_nm"] == 25
    assert db.backfill_receiver_history_day()

    assert db.purge_ghost_aircraft() == 1
    assert db.query_position_decode_rate(7)[0]["adsb_pct"] == 100
    assert db.backfill_receiver_history_day()
    assert not db.backfill_receiver_history_day()


def test_prune_keeps_only_retained_samples_and_sightings(db, monkeypatch):
    today = date.today()
    boundary = today - timedelta(days=90)
    expired = boundary - timedelta(days=1)

    class Noon(datetime):
        @classmethod
        def now(cls, tz=None):
            return cls.combine(today, time(12), tz)

    monkeypatch.setattr(db_module, "datetime", Noon)
    monkeypatch.setattr(config, "MINUTE_STATS_RETENTION_DAYS", 95)
    monkeypatch.setattr(config, "DAILY_AIRCRAFT_SEEN_RETENTION_DAYS", 95)
    db.write_coverage_tuples([
        _sample(boundary, "OLD", 100),
        _sample(boundary, "KEPT", 30, second=13 * 3600),
        _sample(expired, "OLDER", 80),
    ])
    _seen(db, boundary, "OLD", "KEPT")
    _seen(db, expired, "OLDER")
    assert db.backfill_receiver_history_day()
    assert db.backfill_receiver_history_day()

    db.prune()
    assert db.query_coverage_range_trend(100) == [
        {"date": boundary.isoformat(), "max_nm": 30, "avg_nm": 30},
    ]
    assert [row["no_pos_pct"] for row in db.query_position_decode_rate(100)] == [100, 50]
    assert db.backfill_receiver_history_day()
    assert not db.backfill_receiver_history_day()
    monkeypatch.setattr(config, "MINUTE_STATS_RETENTION_DAYS", 30)
    monkeypatch.setattr(config, "DAILY_AIRCRAFT_SEEN_RETENTION_DAYS", 30)
    db.prune()
    assert not db.query_position_decode_rate(100)


def test_prune_keeps_daily_aircraft_seen_past_the_minute_stats_window(db, monkeypatch):
    old, older = _day(100), _day(400)
    _seen(db, old, "KEEP")
    _seen(db, older, "DROP")
    monkeypatch.setattr(config, "MINUTE_STATS_RETENTION_DAYS", 30)
    monkeypatch.setattr(config, "DAILY_AIRCRAFT_SEEN_RETENTION_DAYS", 365)

    db.prune()

    with db._connect() as conn:
        dates = [r[0] for r in conn.execute("SELECT date FROM daily_aircraft_seen")]
    assert dates == [old.isoformat()]

    monkeypatch.setattr(config, "DAILY_AIRCRAFT_SEEN_RETENTION_DAYS", 30)
    # With a 30-day window the 100-day-old row is dropped.
    db.prune()
    with db._connect() as conn:
        assert not conn.execute("SELECT 1 FROM daily_aircraft_seen").fetchall()


@pytest.mark.parametrize("late_write", [False, True])
def test_backfill_commit_tolerates_unrelated_writes_only(db, monkeypatch, late_write):
    day = _day(2)
    db.write_coverage_tuples([_sample(day, "AC", 20)])
    writer = StatsDB()
    original = db._receiver_range_for_day

    def write_after_range_read(conn, day_str):
        result = original(conn, day_str)
        writer.write_coverage_tuples([
            _sample(day if late_write else _day(0), "AC", 40, second=2),
        ])
        return result

    with monkeypatch.context() as patch:
        patch.setattr(db, "_receiver_range_for_day", write_after_range_read)
        assert db.backfill_receiver_history_day()

    with db._connect() as conn:
        row = conn.execute("SELECT avg_nm FROM receiver_daily_history").fetchone()
    if late_write:
        assert row is None
        assert db.backfill_receiver_history_day()
        assert db.query_coverage_range_trend(7)[0]["avg_nm"] == 30
    else:
        assert row["avg_nm"] == 20
        assert not db.backfill_receiver_history_day()
