"""The one-off storage upgrade, and radar fit history that keeps its filter state on the newest row only."""
import json
import re
import sqlite3
from pathlib import Path

import pytest

import db as db_module
from radar import fit_comparison
from tests.test_quality_kalman import diagnostics

STATE = ("site_m", "kalman_p", "quality_state", "info_rule")
OLD_TABLES = """
    CREATE TABLE minute_df_counts (ts INTEGER NOT NULL, df INTEGER NOT NULL, count INTEGER NOT NULL, PRIMARY KEY (ts, df));
    CREATE TABLE minute_type_counts (ts INTEGER NOT NULL, type_code TEXT NOT NULL, count INTEGER NOT NULL, PRIMARY KEY (ts, type_code));
    CREATE TABLE minute_operator_counts (ts INTEGER NOT NULL, operator TEXT NOT NULL, count INTEGER NOT NULL, PRIMARY KEY (ts, operator));
    CREATE TABLE coverage_samples (ts INTEGER NOT NULL, icao TEXT NOT NULL, bearing_deg REAL NOT NULL, range_nm REAL NOT NULL,
        altitude INTEGER, signal INTEGER, PRIMARY KEY (ts, icao));
    CREATE INDEX coverage_samples_ts ON coverage_samples(ts);
    CREATE TABLE daily_aircraft_seen (date TEXT NOT NULL, icao TEXT NOT NULL, PRIMARY KEY (date, icao));
    INSERT INTO minute_df_counts VALUES (120, 17, 5), (60, 11, 3);
    INSERT INTO minute_type_counts VALUES (120, 'A320', 2), (60, 'B738', 1);
    INSERT INTO minute_operator_counts VALUES (60, 'Some Air, Ltd', 4);
    INSERT INTO coverage_samples VALUES (120, 'BBB', 1.5, 20.25, NULL, 7), (60, 'AAA', 3, 4, 5000, NULL);
    INSERT INTO daily_aircraft_seen VALUES ('1970-01-01', 'AAA'), ('1970-01-01', 'CCC');
"""


def samples(count, first=0):
    return [(i + 1, 2, i * 900., 50 + (i % 7) * .001, 1 + (i % 5) * .001, 50., 1., diagnostics(5 + i % 21))
            for i in range(first, count)]


def rows(conn, sql):
    return [tuple(r) for r in conn.execute(sql)]


@pytest.fixture
def path(tmp_path, monkeypatch):
    monkeypatch.setattr(db_module.config, "DB_PATH", tmp_path / "test.db")
    return tmp_path / "test.db"


def test_upgrade_keeps_the_data_and_runs_once(path):
    old = sqlite3.connect(path)
    old.executescript(OLD_TABLES)
    old.close()
    conn = db_module.StatsDB()._connect()
    assert rows(conn, "SELECT * FROM minute_df_counts") == [(60, 11, 3), (120, 17, 5)]
    assert rows(conn, "SELECT * FROM minute_type_counts") == [(60, "B738", 1), (120, "A320", 2)]
    assert rows(conn, "SELECT * FROM minute_operator_counts") == [(60, "Some Air, Ltd", 4)]
    assert rows(conn, "SELECT * FROM coverage_samples") == [(60, "AAA", 3, 4, 5000, None, 0), (120, "BBB", 1.5, 20.25, None, 7, 0)]
    # Days recorded before the column existed.
    assert rows(conn, "SELECT icao, had_pos FROM daily_aircraft_seen ORDER BY icao") == [("AAA", 1), ("CCC", 0)]
    assert {r[0] for r in rows(conn, "SELECT name FROM sqlite_master WHERE type='index' AND tbl_name='coverage_samples' AND sql NOT NULL")} \
        == {"coverage_samples_icao_ts"}
    conn.execute("UPDATE daily_aircraft_seen SET had_pos = 0")
    conn.commit()
    assert rows(db_module.StatsDB()._connect(), "SELECT DISTINCT had_pos FROM daily_aircraft_seen") == [(0,)]


def test_upgraded_and_new_databases_have_the_same_tables(path, tmp_path, monkeypatch):
    old = sqlite3.connect(path)
    old.executescript(OLD_TABLES)
    old.close()
    upgraded = db_module.StatsDB()._connect()
    monkeypatch.setattr(db_module.config, "DB_PATH", tmp_path / "new.db")
    new = db_module.StatsDB()._connect()
    for table in ("minute_df_counts", "minute_type_counts", "minute_operator_counts", "coverage_samples", "radar_fit_comparison"):
        for pragma in ("table_info", "index_list"):
            assert rows(upgraded, f"PRAGMA {pragma}({table})") == rows(new, f"PRAGMA {pragma}({table})"), table
        for conn in (upgraded, new):
            sql = conn.execute("SELECT sql FROM sqlite_master WHERE name = ?", (table,)).fetchone()[0]
            assert ("WITHOUT ROWID" in sql) == (table != "radar_fit_comparison")


def test_failed_upgrade_changes_nothing(path, monkeypatch):
    old = sqlite3.connect(path)
    old.executescript(OLD_TABLES)
    old.close()
    monkeypatch.setattr(db_module.fit_comparison, "compact", lambda conn: 1 / 0)
    with pytest.raises(ZeroDivisionError):
        db_module.StatsDB()
    check = sqlite3.connect(path)
    assert check.execute("PRAGMA user_version").fetchone()[0] == 0
    assert "WITHOUT ROWID" not in check.execute("SELECT sql FROM sqlite_master WHERE name='coverage_samples'").fetchone()[0]
    assert check.execute("SELECT COUNT(*) FROM coverage_samples").fetchone()[0] == 2


def test_no_query_reads_a_row_number_these_tables_no_longer_have():
    source = Path(db_module.__file__).read_text()
    assert not re.findall(r"(?<![_a-z])rowid(?![_a-z])", source)


def results(conn):
    return [json.loads(r[0]) if r[0] else None
            for r in conn.execute("SELECT result FROM radar_fit_comparison ORDER BY seq")]


def test_only_the_newest_row_keeps_filter_state():
    conn = sqlite3.connect(":memory:")
    fit_comparison.ensure_schema(conn)
    running = {}
    for i in range(6):
        fit_comparison.record(conn, 1, samples(i * 2 + 2, i * 2))
        fit_comparison.advance(conn, running)
    kept = [set(STATE) & r.keys() for r in results(conn)]
    assert kept[:-1] == [set()] * 11 and kept[-1] == set(STATE)


def test_kept_series_and_reading_back_agree(monkeypatch):
    kept, fresh = sqlite3.connect(":memory:"), sqlite3.connect(":memory:")
    running, loads = {}, []
    init = fit_comparison._Series.__init__
    monkeypatch.setattr(fit_comparison._Series, "__init__", lambda self, conn, *a: (loads.append(conn), init(self, conn, *a))[1])
    everything = samples(60)
    everything[50] = (51, 2, -200000., *everything[50][3:])  # the clock steps back past the quality history
    for conn in (kept, fresh):
        fit_comparison.ensure_schema(conn)
    for sample in everything:
        for conn in (kept, fresh):
            fit_comparison.record(conn, 1, [sample])
        fit_comparison.advance(kept, running)
        fit_comparison.advance(fresh)
    assert results(kept) == results(fresh)
    assert loads.count(kept) == 2 and loads.count(fresh) == 60


def test_series_is_read_again_after_a_failed_save(monkeypatch):
    conn = sqlite3.connect(":memory:")
    fit_comparison.ensure_schema(conn)
    running = {}
    fit_comparison.record(conn, 1, samples(5))
    fit_comparison.advance(conn, running)
    fit_comparison.record(conn, 1, samples(6, 5))
    conn.commit()
    monkeypatch.setattr(fit_comparison, "_dumps", lambda value: 1 / 0)
    fit_comparison.advance(conn, running)
    assert not running and results(conn)[-1] is None
    monkeypatch.undo()
    fit_comparison.advance(conn, running)
    whole = sqlite3.connect(":memory:")
    fit_comparison.ensure_schema(whole)
    fit_comparison.record(whole, 1, samples(6))
    fit_comparison.advance(whole)
    assert results(conn) == results(whole)


def test_compact_leaves_estimates_and_the_next_fit_unchanged():
    old, new = sqlite3.connect(":memory:"), sqlite3.connect(":memory:")
    for conn in (old, new):
        fit_comparison.ensure_schema(conn)
        fit_comparison.record(conn, 1, samples(9))
        fit_comparison.advance(conn)
        fit_comparison.record(conn, 1, samples(10, 9))
    fit_comparison.compact(new)
    assert results(new) == results(old)
    for conn in (old, new):
        fit_comparison.advance(conn)
    assert results(new) == results(old)
