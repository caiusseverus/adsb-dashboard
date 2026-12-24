import asyncio
import os
from datetime import timedelta

import pytest

import config
import db
import notify_settings
import status
from db import StatsDB


@pytest.fixture
def storage(tmp_path, monkeypatch):
    monkeypatch.setattr(config, "DB_PATH", tmp_path / "status.db")
    monkeypatch.setattr(config, "BACKUP_PATH", None)
    return StatsDB()


def test_storage_is_measured_by_kind_and_leaves_nothing_out(storage):
    with storage._connect() as conn:
        conn.execute("CREATE TABLE something_new (x)")
        conn.execute("CREATE INDEX test_status_minute_stats ON minute_stats (ts)")
        kinds = storage.query_status_storage()["kinds"]
        assert sum(kinds.values()) == conn.execute("SELECT SUM(pgsize) FROM dbstat").fetchone()[0]
        minutes = [r[0] for r in conn.execute(
            "SELECT name FROM sqlite_schema WHERE tbl_name GLOB 'minute_*' AND type IN ('table', 'index')")]
        assert "test_status_minute_stats" in minutes
        used = conn.execute(f"SELECT SUM(pgsize) FROM dbstat WHERE name IN ({','.join('?' * len(minutes))})",
                            minutes).fetchone()[0]
    assert set(kinds) == {"aircraft", "visits", "receiver", "coverage", "events", "radar", "other"}
    assert kinds["receiver"] > used and all(kinds.values())


def test_growth_needs_an_earlier_day_to_compare_with(storage):
    storage.prune()  # what the server does at its start: notes today's size
    fresh = storage.query_status_database()
    assert fresh["growth"] is None
    assert fresh["aircraft"] == 0 and fresh["size_bytes"] > 0

    today = db.utc_today()
    with storage._connect() as conn:
        used, _ = storage._file_bytes(conn)
        conn.executemany("INSERT INTO database_sizes VALUES (?, ?)", [
            ((today - timedelta(days=days)).isoformat(), size) for days, size in ((40, 1), (7, used - 4096), (1, used))])
    grown = storage.query_status_database()["growth"]
    assert grown["days"] == 7
    assert grown["bytes"] >= 4096


def test_room_left_by_deleted_rows_is_not_growth(storage):
    with storage._connect() as conn:
        conn.executemany("INSERT INTO visits (icao, start_ts, end_ts) VALUES (?, ?, ?)",
                         [(f"{n:06X}", n, n) for n in range(5000)])
        used, free = storage._file_bytes(conn)
        conn.execute("DELETE FROM visits")
        assert storage._file_bytes(conn)[0] < used
    assert storage.query_status_database()["free_bytes"] > free


def test_backup_route_reads_files_without_measuring_the_tables(storage, tmp_path, monkeypatch):
    monkeypatch.setattr(status, "stats_db", storage)
    assert asyncio.run(status.get_backup_status()) == {
        "enabled": False, "path": None, "retain": config.BACKUP_RETAIN, "files": [], "last_error": None}

    folder = tmp_path / "backups"
    folder.mkdir()
    (folder / "adsb_backup_2026-12-08.db").write_bytes(b"old")
    (folder / "adsb_backup_2026-12-09.db").write_bytes(b"newer")
    for file in folder.iterdir():
        os.utime(file, (1766000000, 1766000000))
    (folder / "unrelated.db").touch()
    storage.set_notify_pref("backup_path", str(folder))
    storage.set_notify_pref("backup_retain", "2")

    monkeypatch.setattr(storage, "query_status_storage", lambda: pytest.fail("Measured the tables"))
    assert asyncio.run(status.get_backup_status()) == {
        "enabled": True,
        "path": str(folder),
        "retain": 2,
        "last_error": None,
        "files": [
            {"name": "adsb_backup_2026-12-09.db", "size_bytes": 5, "date": "2026-12-09", "ts": 1766000000},
            {"name": "adsb_backup_2026-12-08.db", "size_bytes": 3, "date": "2026-12-08", "ts": 1766000000},
        ],
    }


@pytest.mark.parametrize("retain, kept", [("2", 2), ("30", 9), ("0", 9)])
def test_a_backup_keeps_the_number_saved_in_settings(storage, tmp_path, monkeypatch, retain, kept):
    monkeypatch.setattr(notify_settings, "stats_db", storage)
    monkeypatch.setattr(config, "BACKUP_RETAIN", 7)
    folder = tmp_path / "backups"
    folder.mkdir()
    for day in range(1, 9):
        (folder / f"adsb_backup_2020-01-0{day}.db").touch()
    storage.set_notify_pref("backup_path", str(folder))
    storage.set_notify_pref("backup_retain", retain)
    written = asyncio.run(notify_settings.trigger_backup())["path"]
    names = sorted(p.name for p in folder.iterdir())
    assert len(names) == kept
    assert str(folder / names[-1]) == written
