"""Settings must not call alerts or backups on when they are not."""
import asyncio
import json
import smtplib
import sqlite3
import threading
import time

import pytest
from fastapi import HTTPException

import cast_api
import config
import db
import notifications
import notify_settings
from db import BackupError, StatsDB


@pytest.fixture
def storage(tmp_path, monkeypatch):
    monkeypatch.setattr(config, "DB_PATH", tmp_path / "s.db")
    monkeypatch.setattr(config, "BACKUP_PATH", None)
    monkeypatch.setattr(config, "BACKUP_RETAIN", 7)
    monkeypatch.setattr(config, "NTFY_URL", "")
    monkeypatch.setattr(config, "NOTIFY_EMAIL_TO", "")
    stats = StatsDB()
    monkeypatch.setattr(notify_settings, "stats_db", stats)
    return stats


def _refused(coro, status=400):
    with pytest.raises(HTTPException) as err:
        asyncio.run(coro)
    assert err.value.status_code == status
    return err.value.detail


def test_switches_follow_the_settings_file_until_saved(storage, monkeypatch):
    monkeypatch.setattr(config, "NOTIFY_EMERGENCY", False)
    monkeypatch.setattr(config, "NOTIFY_MILITARY", True)
    prefs = asyncio.run(notify_settings.get_prefs())
    assert (prefs["notify_emergency"], prefs["notify_military"]) == ("false", "true")
    assert prefs["channels"] == {"ntfy": False, "email": False}
    asyncio.run(notify_settings.set_pref(notify_settings.PrefUpdate(key="notify_military", value="false")))
    assert storage.get_notify_prefs()["notify_military"] == "false"


@pytest.mark.parametrize("key, value", [
    ("military_max_range_nm", "-5"), ("acas_max_range_nm", "0"), ("acas_max_range_nm", "nan"),
    ("acas_max_range_nm", "x"), ("notify_acas", "maybe"), ("backup_path", "/tmp"),
])
def test_values_that_could_never_work_are_refused(storage, key, value):
    _refused(notify_settings.set_pref(notify_settings.PrefUpdate(key=key, value=value)))


def test_watchlist_and_rules_need_a_whole_address(storage):
    _refused(notify_settings.add_watch("ABC"))
    _refused(notify_settings.add_watch("ABC123", notify_settings.WatchBody(max_range_nm=-1)))
    assert storage.get_notify_watchlist() == []
    _refused(cast_api.add_cast_rule(cast_api.CastRulePayload(match_type="icao", match_value="ABC")), 422)


def test_a_test_alert_reports_each_channel_without_its_address(storage, monkeypatch):
    _refused(notify_settings.send_test(notify_settings.TestRequest()))
    monkeypatch.setattr(config, "NTFY_URL", "http://127.0.0.1:1/secret-topic")
    monkeypatch.setattr(config, "NOTIFY_EMAIL_TO", "owner@example.com")
    monkeypatch.setattr(notifications, "_post_email", lambda *a: None)
    results = asyncio.run(notify_settings.send_test(notify_settings.TestRequest()))["results"]
    assert results == [{"channel": "ntfy", "error": "its server could not be reached"}, {"channel": "email", "error": None}]

    def refuse(*_):
        raise smtplib.SMTPRecipientsRefused({"owner@example.com": (550, b"no")})
    monkeypatch.setattr(notifications, "_post_email", refuse)
    monkeypatch.setattr(config, "NTFY_URL", "secret-topic")
    results = asyncio.run(notify_settings.send_test(notify_settings.TestRequest()))["results"]
    assert all(r["error"] for r in results)
    assert "secret-topic" not in json.dumps(results) and "example.com" not in json.dumps(results)


def test_a_folder_that_cannot_be_written_is_refused_and_nothing_saved(storage, tmp_path):
    blocked = tmp_path / "file"
    blocked.touch()
    for path in ("backups", str(blocked), str(blocked / "in")):
        _refused(notify_settings.set_backup(notify_settings.BackupSettings(path=path, retain=3)))
    assert storage.get_effective_backup_config() == (None, 7)


def test_a_saved_blank_folder_turns_backups_off(storage, tmp_path, monkeypatch):
    monkeypatch.setattr(config, "BACKUP_PATH", tmp_path / "env")
    assert storage.query_backup_status()["enabled"]
    storage.set_backup_config(" ", 7)
    assert not storage.query_backup_status()["enabled"]
    assert storage.run_backup() is None
    _refused(notify_settings.trigger_backup())


def test_a_failed_backup_is_kept_on_view_until_one_works(storage, tmp_path, monkeypatch):
    folder = tmp_path / "backups"
    storage.set_backup_config(str(folder), 3)
    good = storage.run_backup()
    size = good.stat().st_size
    real = config.DB_PATH
    monkeypatch.setattr(config, "DB_PATH", tmp_path)  # a folder: SQLite cannot open it
    with pytest.raises(BackupError):
        storage.run_backup()
    monkeypatch.setattr(config, "DB_PATH", real)
    status = storage.query_backup_status()
    assert str(folder) in status["last_error"]["reason"]
    # The good backup of today is still there, and nothing half-written.
    assert [f["name"] for f in status["files"]] == [good.name] and good.stat().st_size == size
    assert [p.name for p in folder.iterdir()] == [good.name]
    storage.run_backup()
    assert storage.query_backup_status()["last_error"] is None
    with sqlite3.connect(good) as copy:
        assert copy.execute("PRAGMA integrity_check").fetchone()[0] == "ok"


def test_a_backup_keeps_to_its_speed_and_finishes_while_the_database_is_written(storage, tmp_path, monkeypatch):
    monkeypatch.setattr(db, "_BACKUP_BYTES_PER_S", 4_000_000)
    monkeypatch.setattr(db, "_BACKUP_STEP_BYTES", 200_000)
    storage.set_backup_config(str(tmp_path / "backups"), 3)
    with sqlite3.connect(config.DB_PATH) as conn:
        conn.execute("CREATE TABLE filler (n INTEGER, data BLOB)")
        conn.executemany("INSERT INTO filler VALUES (?, randomblob(100000))", [(n,) for n in range(40)])
    stop, written = threading.Event(), []

    def write():
        conn = sqlite3.connect(config.DB_PATH, timeout=10)
        while not stop.wait(0.02):
            with conn:
                conn.execute("INSERT INTO filler VALUES (-1, NULL)")
            written.append(1)
        conn.close()

    writer = threading.Thread(target=write)
    writer.start()
    began = time.monotonic()
    try:
        copy = storage.run_backup()
    finally:
        took = time.monotonic() - began
        stop.set()
        writer.join()
    assert took >= 0.8 * 4_000_000 / 4_000_000
    assert len(written) > 10
    with sqlite3.connect(copy) as conn:
        assert conn.execute("PRAGMA integrity_check").fetchone()[0] == "ok"
        assert conn.execute("SELECT COUNT(*) FROM filler WHERE n >= 0").fetchone()[0] == 40
