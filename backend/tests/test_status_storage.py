import asyncio

import pytest

import config
import status
from db import StatsDB


@pytest.fixture
def storage(tmp_path, monkeypatch):
    monkeypatch.setattr(config, "DB_PATH", tmp_path / "status.db")
    monkeypatch.setattr(config, "BACKUP_PATH", None)
    return StatsDB()


def test_status_consolidates_dbstat_with_table_and_index_sizes(storage):
    with storage._connect() as conn:
        conn.executemany(
            "INSERT INTO minute_stats (ts, msg_min, msg_max, msg_mean, ac_total, ac_civil, ac_military) "
            "VALUES (?, 0, 0, 0, 0, 0, 0)",
            [(60,), (180,)],
        )
        conn.execute("CREATE INDEX test_status_minute_stats ON minute_stats (ts)")
        statements = []
        conn.set_trace_callback(statements.append)
        try:
            tables = storage.query_status_tables()["tables"]
        finally:
            conn.set_trace_callback(None)

        assert sum("FROM dbstat" in statement for statement in statements) == 1
        for table in tables:
            name = table["table"]
            expected = conn.execute(
                """
                SELECT SUM(pgsize) FROM dbstat
                WHERE name = ? OR name IN (
                    SELECT name FROM sqlite_schema WHERE tbl_name = ? AND type = 'index'
                )
                """,
                (name, name),
            ).fetchone()[0]
            assert table["size_bytes"] == expected

    minutes = next(table for table in tables if table["table"] == "minute_stats")
    assert (minutes["rows"], minutes["oldest"], minutes["newest"]) == (2, 60, 180)


def test_backup_route_reads_files_without_table_statistics(storage, tmp_path, monkeypatch):
    monkeypatch.setattr(status, "stats_db", storage)
    assert asyncio.run(status.get_backup_status()) == {"enabled": False, "path": None, "files": []}

    folder = tmp_path / "backups"
    folder.mkdir()
    (folder / "adsb_backup_2026-12-08.db").write_bytes(b"old")
    (folder / "adsb_backup_2026-12-09.db").write_bytes(b"newer")
    (folder / "unrelated.db").touch()
    storage.set_notify_pref("backup_path", str(folder))
    storage.set_notify_pref("backup_retain", "2")

    tables_response = asyncio.run(status.get_status_tables())

    def unexpected_table_read():
        pytest.fail("The backup route queried table statistics")

    monkeypatch.setattr(storage, "query_status_tables", unexpected_table_read)
    assert asyncio.run(status.get_backup_status()) == tables_response["backup"] == {
        "enabled": True,
        "path": str(folder),
        "retain": 2,
        "files": [
            {"name": "adsb_backup_2026-12-09.db", "size_bytes": 5, "date": "2026-12-09"},
            {"name": "adsb_backup_2026-12-08.db", "size_bytes": 3, "date": "2026-12-08"},
        ],
    }
