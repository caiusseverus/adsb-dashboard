"""Work that is done once, in the background or only when somebody looks."""
import asyncio
import gc
import json
import logging
import threading
import weakref
from types import SimpleNamespace

import pytest

import aircraft_state
import coverage
import db as db_module
import enrichment
import hires_buffer
import position_quality
from signal_utils import average_raw_signals_to_dbfs


def test_map_outlines_are_projected_once_for_each_place(monkeypatch):
    calls = []
    monkeypatch.setattr(coverage, "_project_coastline", lambda r: calls.append(r) or {"segments": [[1, 2, 3, r]]})
    monkeypatch.setattr(coverage, "_project_airports", lambda r, t: calls.append((r, t)) or {"airports": [t]})
    coverage._coastline_body.cache_clear()
    coverage._airports_body.cache_clear()
    monkeypatch.setattr(coverage.config, "RECEIVER_LAT", 50.)
    monkeypatch.setattr(coverage.config, "RECEIVER_LON", 1.)
    try:
        for _ in range(3):
            assert asyncio.run(coverage.coverage_coastline(400)).body == b'{"segments":[[1,2,3,400]]}'
            assert asyncio.run(coverage.coverage_airports(400, "large_airport")).body == b'{"airports":["large_airport"]}'
        assert calls == [400, (400, "large_airport")]
        monkeypatch.setattr(coverage.config, "RECEIVER_LAT", 51.)
        asyncio.run(coverage.coverage_coastline(400))
        assert calls[2:] == [400]
    finally:
        coverage._coastline_body.cache_clear()
        coverage._airports_body.cache_clear()


def test_the_whole_worlds_coastline_is_not_kept(tmp_path, monkeypatch):
    class World(list):
        """A list that can be watched."""

    path, read = tmp_path / "coastline.json", []
    path.write_text("[[[50.0, 1.0], [50.5, 1.0]], [[-40.0, 170.0], [-41.0, 170.0]]]")

    def load(f):
        world = World(World(line) for line in json.loads(f.read()))
        read.extend(weakref.ref(part) for part in (world, *world))
        return world

    monkeypatch.setattr(coverage, "_COASTLINE_PATH", path)
    monkeypatch.setattr(coverage.json, "load", load)
    monkeypatch.setattr(coverage.config, "RECEIVER_LAT", 50.)
    monkeypatch.setattr(coverage.config, "RECEIVER_LON", 1.)
    coverage._coastline_body.cache_clear()
    try:
        for _ in range(2):
            body = json.loads(asyncio.run(coverage.coverage_coastline(400)).body)
            assert body == {"segments": [[0.0, 0.0, 0.0, 30.0]]}
        gc.collect()
        assert [part() for part in read] == [None] * 3   # read once, and nothing of it left
    finally:
        coverage._coastline_body.cache_clear()


def test_a_missing_coastline_is_looked_for_again(tmp_path, monkeypatch):
    path = tmp_path / "coastline.json"
    monkeypatch.setattr(coverage, "_COASTLINE_PATH", path)
    monkeypatch.setattr(coverage.config, "RECEIVER_LAT", 50.)
    monkeypatch.setattr(coverage.config, "RECEIVER_LON", 1.)
    coverage._coastline_body.cache_clear()
    try:
        assert json.loads(asyncio.run(coverage.coverage_coastline(400)).body) == {"segments": []}
        path.write_text("[[[50.0, 1.0], [50.5, 1.0]]]")
        assert json.loads(asyncio.run(coverage.coverage_coastline(400)).body) == {"segments": [[0.0, 0.0, 0.0, 30.0]]}
    finally:
        coverage._coastline_body.cache_clear()


def test_heatmap_lists_are_read_once_and_refreshed_behind_the_page(tmp_path, monkeypatch):
    monkeypatch.setattr(db_module.config, "DB_PATH", tmp_path / "test.db")
    db = db_module.StatsDB()
    clock, reads, refreshed = [1000.], [], threading.Event()
    monkeypatch.setattr(db_module.time, "monotonic", lambda: clock[0])

    def read():
        reads.append(1)
        if len(reads) > 1:
            refreshed.set()
        return {"types": [len(reads)], "operators": []}
    monkeypatch.setattr(db, "query_heatmap_options", read)
    assert db.heatmap_options() == db.heatmap_options() == {"types": [1], "operators": []}
    assert len(reads) == 1
    clock[0] += 3700
    assert db.heatmap_options()["types"] == [1]  # at once, while the new lists are read
    assert refreshed.wait(5)
    with db._heatmap_options_lock:
        pass
    assert db.heatmap_options()["types"] == [2] and len(reads) == 2


def test_heatmap_lists_add_up_all_days_with_the_most_seen_first(tmp_path, monkeypatch):
    monkeypatch.setattr(db_module.config, "DB_PATH", tmp_path / "test.db")
    db = db_module.StatsDB()
    assert db.query_heatmap_options() == {"types": [], "operators": []}
    with db._connect() as conn:
        conn.executemany("INSERT INTO minute_type_counts VALUES (?, ?, ?)", [
            (60, "B738", 3), (60, "A320", 2), (86_460, "A320", 2), (300_000, "C172", 3)])
        conn.execute("INSERT INTO minute_operator_counts VALUES (86400, 'Fleet', 1)")
    assert db.query_heatmap_options() == {"types": ["A320", "B738", "C172"], "operators": ["Fleet"]}


def test_failed_heatmap_refresh_keeps_the_old_lists_and_tries_again(tmp_path, monkeypatch):
    monkeypatch.setattr(db_module.config, "DB_PATH", tmp_path / "test.db")
    db = db_module.StatsDB()
    old = {"types": ["A320"], "operators": []}
    db._heatmap_options = -1e9, old
    monkeypatch.setattr(db, "query_heatmap_options", lambda: 1 / 0)
    assert db._heatmap_options_lock.acquire()
    db._refresh_heatmap_options()
    assert db._heatmap_options == (-1e9, old) and not db._heatmap_options_lock.locked()


def test_position_check_runs_only_while_its_page_is_open(monkeypatch):
    clock = [0.]
    monkeypatch.setattr(position_quality, "time", SimpleNamespace(monotonic=lambda: clock[0], time=lambda: clock[0]))
    checker = position_quality.PositionQualityChecker(None)
    monkeypatch.setattr(position_quality, "_checker", checker)
    ticks = []

    def tick():
        ticks.append(clock[0])
        checker._rows = {"ABC123": {"icao": "ABC123"}}
    monkeypatch.setattr(checker, "tick", tick)

    async def sleep(_):
        clock[0] += 1
        if clock[0] == 10:
            await position_quality.list_position_quality()
        if clock[0] == 400:
            raise asyncio.CancelledError
    monkeypatch.setattr(position_quality, "asyncio", SimpleNamespace(sleep=sleep, to_thread=asyncio.to_thread))
    with pytest.raises(asyncio.CancelledError):
        asyncio.run(position_quality.run_position_quality_checker(checker))
    assert (ticks[0], ticks[-1]) == (10, 309)
    assert checker.list_rows()["aircraft"] == []


@pytest.fixture
def empty_store(tmp_path, monkeypatch):
    monkeypatch.setattr(enrichment.config, "DATA_DIR", tmp_path)
    fetched = []

    def fetch(url, timeout=30):
        fetched.append(url)
        raise OSError("no network")
    monkeypatch.setattr(enrichment, "_fetch", fetch)
    return fetched


def test_start_without_enrichment_files_downloads_nothing(empty_store):
    store = enrichment.EnrichmentDB()
    store.load_or_download()
    assert empty_store == []
    assert store.get_adsbx("ABC123") is None
    assert store.check_for_updates() is False
    assert enrichment._ADSBX_URL in empty_store
    assert {url for _, url in enrichment._AUX_FILES} <= set(empty_store)


def test_first_database_download_asks_for_another_look(empty_store, monkeypatch):
    store = enrichment.EnrichmentDB()
    store.load_or_download()
    assert store.get_adsbx("ABC123") is None
    import gzip
    record = b'{"icao":"abc123","reg":"G-TEST","icaotype":"A320"}\n'
    monkeypatch.setattr(enrichment, "_fetch", lambda url, timeout=30: gzip.compress(record) if url == enrichment._ADSBX_URL else 1 / 0)
    assert store.check_for_updates() is True
    assert store.get_adsbx("ABC123")["reg"] == "G-TEST"
    assert store.check_for_updates() is False  # already there


def test_signal_is_averaged_when_asked_for(monkeypatch):
    ac = aircraft_state.Aircraft(icao="ABC123")
    assert aircraft_state._signal_dbfs(ac) is None
    ac.signal = -12.5  # readsb's own figure
    assert aircraft_state._signal_dbfs(ac) == -12.5
    ac.signal_recent_raws.extend(range(100, 112))
    assert aircraft_state._signal_dbfs(ac) == average_raw_signals_to_dbfs(range(104, 112))


def test_cap_drops_the_oldest_points_and_warns_once(monkeypatch, caplog):
    for name in ("_tracks", "_meta", "_last_ts"):
        monkeypatch.setattr(hires_buffer, name, {})
    monkeypatch.setattr(hires_buffer, "_total_points", 0)
    monkeypatch.setattr(hires_buffer, "_cap_logged", False)
    monkeypatch.setattr(hires_buffer, "HIRES_MAX_POINTS", 25)
    monkeypatch.setattr(hires_buffer, "HIRES_MAX_AGE_S", 10_000)
    monkeypatch.setattr(hires_buffer, "time", SimpleNamespace(time=lambda: 1000))
    everything = []
    with caplog.at_level(logging.WARNING, hires_buffer.__name__):
        for step in range(30):
            ts = 100 + step * 10
            batch = [(ts, f"AC{n}", 90, 10, 5000, False, False, None, None, None, False) for n in range(step % 7)]
            hires_buffer.record(batch)
            everything += [(ts, sample[1]) for sample in batch]
            left = sorted((ts, icao) for icao, track in hires_buffer._tracks.items() for ts in track[::hires_buffer.WORDS])
            assert len(left) == hires_buffer._total_points == min(25, len(everything))
            assert [ts for ts, _ in left] == [ts for ts, _ in everything[-25:]]
        hires_buffer.record([(900, f"X{n}", 90, 10, 5000, False, False, None, None, None, False) for n in range(40)])
    assert hires_buffer._total_points == 25 and set(hires_buffer._tracks) == {f"X{n}" for n in range(15, 40)}
    assert len(caplog.records) == 1


def test_the_position_check_says_why_readsb_could_not_be_read(monkeypatch, tmp_path):
    source = tmp_path / "aircraft.json"
    monkeypatch.setattr(position_quality.config, "READSB_AIRCRAFT_JSON_PATH", str(source))
    monkeypatch.setattr(position_quality.config, "_AIRCRAFT_JSON_URL", (tmp_path / "none.json").as_uri())
    checker = position_quality.PositionQualityChecker(SimpleNamespace(get_snapshot=lambda: {"aircraft": []}))
    checker._rows = {"ABC123": {"icao": "ABC123"}}
    checker.tick()
    answer = checker.list_rows()
    assert "none.json" in answer["error"] and answer["aircraft"] == []
    source.write_text('{"aircraft": []}')
    checker.tick()
    assert checker.list_rows()["error"] is None
    source.write_text("[")
    checker.tick()
    assert "not aircraft data" in checker.list_rows()["error"]
