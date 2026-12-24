"""A disk kept busy by another program must not freeze the dashboard or lose data."""
import logging
import sqlite3
import threading
import time

import background_logging
import db as db_module
import pytest


@pytest.fixture
def db(tmp_path, monkeypatch):
    monkeypatch.setattr(db_module.config, "DB_PATH", tmp_path / "test.db")
    return db_module.StatsDB()


def test_a_writer_waits_a_minute_for_another(db):
    assert db._connect().execute("PRAGMA busy_timeout").fetchone()[0] == 60_000


def test_looking_for_unfinished_history_needs_no_lock(db):
    other = sqlite3.connect(db_module.config.DB_PATH, isolation_level=None)
    other.execute("BEGIN IMMEDIATE")
    db._connect().execute("PRAGMA busy_timeout=0")
    assert db.backfill_receiver_history_day() is False
    other.execute("ROLLBACK")


class SlowDisk(logging.Handler):
    def __init__(self):
        super().__init__(logging.INFO)
        self.free, self.lines = threading.Event(), []

    def emit(self, record):
        self.free.wait(5)
        self.lines.append(self.format(record))


def test_a_log_line_does_not_wait_for_the_disk_and_none_is_lost():
    logger, disk = logging.Logger("test"), SlowDisk()
    logger.addHandler(disk)
    stop = background_logging.start(logger)
    began = time.monotonic()
    logger.debug("below the handler's level")
    for n in range(50):
        logger.info("line %d", n)
    try:
        raise ValueError("why")
    except ValueError:
        logger.exception("failed")
    assert time.monotonic() - began < 1 and not disk.lines
    disk.free.set()
    stop()
    assert disk.lines[:50] == [f"line {n}" for n in range(50)]
    assert len(disk.lines) == 51 and disk.lines[50].count("ValueError: why") == 1
    assert logger.handlers == [disk]
