"""A restore needs just the one dated database, with no WAL or separate JSON."""
import json
import logging
import shutil
import sqlite3
import time

import pytest

import config
import db as db_module
from db import StatsDB
from mode_ac.catalog import Catalog


@pytest.fixture
def storage(tmp_path, monkeypatch):
    monkeypatch.setattr(config, "DATA_DIR", tmp_path)
    monkeypatch.setattr(config, "DB_PATH", tmp_path / "test.db")
    db = StatsDB()
    db.set_backup_config(str(tmp_path / "backups"), 2)
    catalog = Catalog(tmp_path)
    catalog.merge([dict(lat=51, lon=1, period_s=4.8, aircraft=120, last_seen=time.time())], (51, 0))
    catalog.pin("ac-1", 51.001, 1.001, "Owner's pin")
    yield db, catalog
    db._connect().close()


@pytest.mark.parametrize("conflict", [False, True])
def test_pin_round_trip_in_single_db_file(storage, tmp_path, conflict):
    db, catalog = storage
    before = catalog.tracks()
    backup = db.run_backup()
    assert list(backup.parent.iterdir()) == [backup]
    assert not db._connect().execute("SELECT 1 FROM sqlite_master WHERE name='mode_ac_restore'").fetchone()
    db._connect().close()
    if conflict:
        catalog.pin("ac-1", 50, 2, "Newer pin")
    else:
        catalog.path.unlink()
    shutil.copyfile(backup, config.DB_PATH)
    restored = StatsDB()
    assert catalog.tracks() == before
    saved = list(tmp_path.glob("mode-ac-sites.before-restore-*.json"))
    if conflict:
        assert json.loads(saved[0].read_bytes())["tracks"][0]["pin_note"] == "Newer pin"
    else:
        assert not saved
    assert restored._connect().execute("PRAGMA integrity_check").fetchone()[0] == "ok"
    restored._connect().close()
    catalog.pin("ac-1", 50.5, 1, "Edited after restore")
    StatsDB()._connect().close()
    assert catalog.tracks()[0]["pin_note"] == "Edited after restore"


def test_missing_catalogue_does_not_replace_current_pins(storage):
    db, catalog = storage
    before = catalog.path.read_bytes()
    catalog.path.unlink()
    backup = db.run_backup()
    db._connect().close()
    catalog.path.write_bytes(before)
    shutil.copyfile(backup, config.DB_PATH)
    StatsDB()._connect().close()
    assert catalog.path.read_bytes() == before


def test_bad_catalogue_keeps_last_good_backup(storage):
    db, catalog = storage
    backup = db.run_backup()
    before = backup.read_bytes()
    catalog.path.write_bytes(b"{}")
    # Other database tests reload db, replacing its exception class.
    with pytest.raises(db_module.BackupError, match="Invalid Mode A/C catalogue"):
        db.run_backup()
    assert backup.read_bytes() == before
    assert list(backup.parent.iterdir()) == [backup]


def test_bad_embedded_catalogue_keeps_current_pins(storage, caplog):
    db, catalog = storage
    before = catalog.path.read_bytes()
    backup = db.run_backup()
    db._connect().close()
    with sqlite3.connect(backup) as copy:
        copy.execute("UPDATE mode_ac_restore SET catalogue = ?", (b'{"tracks":[]}',))
    copy.close()
    shutil.copyfile(backup, config.DB_PATH)
    with caplog.at_level(logging.ERROR):
        restored = StatsDB()
    assert "snapshot retained" in caplog.text
    assert catalog.path.read_bytes() == before
    assert restored._connect().execute("SELECT COUNT(*) FROM mode_ac_restore").fetchone()[0] == 1
    restored._connect().close()


def test_inspecting_another_database_does_not_restore_sites(storage, tmp_path):
    from mode_ac.backup import restore_catalog
    db, catalog = storage
    backup = db.run_backup()
    catalog.pin("ac-1", 50, 2, "Newer pin")
    with sqlite3.connect(backup) as copy:
        restore_catalog(copy, config.DB_PATH, tmp_path)
        restore_catalog(copy, backup, tmp_path)
        assert copy.execute("SELECT COUNT(*) FROM mode_ac_restore").fetchone()[0] == 1
    copy.close()
    assert catalog.tracks()[0]["pin_note"] == "Newer pin"


def test_out_of_range_number_in_embedded_catalogue_keeps_current_pins(storage):
    db, catalog = storage
    data = json.loads(catalog.path.read_bytes())
    data["tracks"][0]["lat"] = 10**600
    backup = db.run_backup()
    db._connect().close()
    with sqlite3.connect(backup) as copy:
        copy.execute("UPDATE mode_ac_restore SET catalogue = ?", (json.dumps(data),))
    copy.close()
    shutil.copyfile(backup, config.DB_PATH)
    StatsDB()._connect().close()
    assert catalog.tracks()[0]["lat"] == 51
