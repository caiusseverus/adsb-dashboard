"""Database review 6.1 and 6.2: the minute writer survives failures and loses no minute."""

import asyncio
import sqlite3
from unittest.mock import Mock

import pytest

import config
import main
from db import StatsDB
from utils import utc_today


def _minute(m: int) -> dict:
    return {"minute": m, "min": 1, "max": 3, "mean": 2.0,
            "ac_total": 4, "ac_civil": 3, "ac_military": 1}


def _snapshot(minutes, df_counts=None) -> dict:
    return {
        "rate_history": [_minute(m) for m in minutes],
        "df_history": [{"minute": m, "counts": df_counts or {"17": 5}} for m in minutes],
        "aircraft": [],
    }


def _stored(db: StatsDB) -> list[int]:
    with db._connect() as conn:
        return [r[0] for r in conn.execute("SELECT ts FROM minute_stats ORDER BY ts")]


@pytest.fixture
def db(monkeypatch, tmp_path):
    monkeypatch.setattr(config, "DB_PATH", tmp_path / "minutes.db")
    return StatsDB()


def test_failed_statement_keeps_watermark_so_retry_writes_the_minute(db):
    # The minute row is inserted, then a later statement in the same transaction fails.
    with pytest.raises(ValueError):
        db.write_minute(_snapshot([100, 101, 102], df_counts={"not-a-df": 1}))
    assert _stored(db) == []
    assert db._last_written_ts == 0

    db.write_minute(_snapshot([100, 101, 102]))
    assert _stored(db) == [6000, 6060]
    assert db._last_written_ts == 6060


class _FailingCommit:
    """A connection whose commit fails, as on a lock timeout or full disk."""

    def __init__(self, conn: sqlite3.Connection):
        self._conn = conn

    def __getattr__(self, name):
        return getattr(self._conn, name)

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, tb):
        self._conn.rollback()
        if exc_type is None:
            raise sqlite3.OperationalError("database is locked")
        return False


def test_failed_commit_keeps_watermark_so_retry_writes_the_minute(db, monkeypatch):
    real_connect = db._connect
    monkeypatch.setattr(db, "_connect", lambda: _FailingCommit(real_connect()))
    with pytest.raises(sqlite3.OperationalError):
        db.write_minute(_snapshot([100, 101]))
    assert db._last_written_ts == 0

    monkeypatch.setattr(db, "_connect", real_connect)
    assert _stored(db) == []
    db.write_minute(_snapshot([100, 101]))
    assert _stored(db) == [6000]


@pytest.fixture
def writer(monkeypatch):
    store = Mock()
    store.query_sighting_counts_for_icaos.return_value = {}
    receiver = Mock()
    receiver.tracked.return_value = []
    receiver.get_snapshot.return_value = {"aircraft": [], "rate_history": []}
    monkeypatch.setattr(main, "stats_db", store)
    monkeypatch.setattr(main, "state", receiver)
    monkeypatch.setattr(main, "_write_receiver_minutes", Mock())
    monkeypatch.setattr(main, "_db_writer_health", main._DbWriterHealth())
    monkeypatch.setattr(config, "GHOST_FILTER_MSGS", 0)
    monkeypatch.setattr(config, "RECEIVER_LAT", 51.0)
    monkeypatch.setattr(config, "RECEIVER_LON", 0.0)
    return store


def test_failed_minute_write_does_not_stop_the_rest_of_the_cycle(writer):
    today = utc_today().isoformat()
    writer.write_minute.side_effect = sqlite3.OperationalError("database is locked")

    assert asyncio.run(main._db_writer_cycle(today)) == today
    writer.write_coverage_tuples.assert_called_once()
    main._write_receiver_minutes.assert_called_once()
    health = main._db_writer_health.as_dict(running=True)
    assert health["failing_steps"] == ["minute"]
    assert health["last_error"] == "OperationalError: database is locked"
    assert health["last_minute_write_ts"] is None

    writer.write_minute.side_effect = None
    asyncio.run(main._db_writer_cycle(today))
    health = main._db_writer_health.as_dict(running=True)
    assert health["failing_steps"] == []
    assert health["failures_total"] == 1
    assert health["last_minute_write_ts"] is not None


def test_location_checks_survive_a_failed_minute_and_do_not_stop_the_cycle(writer, monkeypatch):
    today = utc_today().isoformat()
    checks = Mock()
    monkeypatch.setattr(main, "_locate_service", Mock(locator=None, checks=checks))
    writer.write_minute.side_effect = sqlite3.OperationalError("database is locked")
    asyncio.run(main._db_writer_cycle(today))
    checks.save.assert_called_once_with(writer.save_locate_checks)

    writer.write_minute.side_effect = None
    writer.write_coverage_tuples.reset_mock()
    checks.save.side_effect = sqlite3.OperationalError("database is locked")
    asyncio.run(main._db_writer_cycle(today))
    writer.write_coverage_tuples.assert_called_once()
    assert main._db_writer_health.as_dict(running=True)["failing_steps"] == ["locate_checks"]


def test_failed_rollup_is_retried_next_cycle(writer):
    yesterday = "2000-01-01"
    writer.rollup_missed_days.side_effect = sqlite3.OperationalError("disk I/O error")

    assert asyncio.run(main._db_writer_cycle(yesterday)) == yesterday
    writer.prune.assert_not_called()
    writer.write_minute.assert_called_once()

    writer.rollup_missed_days.side_effect = None
    assert asyncio.run(main._db_writer_cycle(yesterday)) == utc_today().isoformat()
    writer.prune.assert_called_once()


def test_writer_loop_survives_an_unexpected_cycle_failure(monkeypatch):
    monkeypatch.setattr(main, "_db_writer_health", main._DbWriterHealth())
    calls = []

    async def cycle(last_day):
        calls.append(last_day)
        if len(calls) == 1:
            raise RuntimeError("snapshot failed")
        if len(calls) == 3:
            raise asyncio.CancelledError
        return last_day

    async def no_sleep(_s):
        return None

    monkeypatch.setattr(main, "_db_writer_cycle", cycle)
    monkeypatch.setattr(main.asyncio, "sleep", no_sleep)
    with pytest.raises(asyncio.CancelledError):
        asyncio.run(main._db_writer())
    assert len(calls) == 3
    health = main._db_writer_health.as_dict(running=False)
    assert health["cycles"] == 2
    assert health["last_error_step"] == "cycle"
