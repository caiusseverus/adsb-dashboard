"""Database review 3.2, 3.5, 4.1, 5.3 and 5.6: less work for the same answers."""

import math
import random
import time
from collections import Counter
from unittest.mock import Mock

import pytest

import config
import db as db_module
import main
from db import StatsDB
from utils_geo import destination_point

NOW = int(time.time())


@pytest.fixture
def db(monkeypatch, tmp_path):
    monkeypatch.setattr(config, "DB_PATH", tmp_path / "speed.db")
    return StatsDB()


def _rows(db, sql, *args):
    with db._connect() as conn:
        return [tuple(r) for r in conn.execute(sql, args)]


# --- 5.6 visits --------------------------------------------------------------

def _visits(db, *visits):
    """Each visit: (icao, start, end, callsign)."""
    return db.write_visits([(i, s, e, c, None, 1000, 5) for i, s, e, c in visits])


def _stored(db):
    return _rows(db, "SELECT icao, start_ts, end_ts, callsign, msg_count FROM visits ORDER BY icao, start_ts")


def test_split_visits_are_merged_however_old_they_are(db):
    _visits(db, ("OLD", 1000, 2000, "BAW1"), ("OLD", 2100, 3000, None), ("OLD", 3100, 4000, "BAW1"),
            ("FAR", 1000, 2000, "BAW2"), ("FAR", 9000, 9500, "BAW2"),
            ("TWO", 1000, 2000, "BAW3"), ("TWO", 2100, 3000, "EZY4"))
    assert db.merge_short_visits() == 2
    assert _stored(db) == [
        ("FAR", 1000, 2000, "BAW2", 5), ("FAR", 9000, 9500, "BAW2", 5),
        ("OLD", 1000, 4000, "BAW1", 15),
        ("TWO", 1000, 2000, "BAW3", 5), ("TWO", 2100, 3000, "EZY4", 5)]
    assert db.merge_short_visits() == 0


def test_visit_inside_another_does_not_shorten_it(db):
    _visits(db, ("ABC", 1000, 5000, "BAW1"), ("ABC", 2000, 3000, "BAW1"), ("ABC", 5100, 6000, "BAW1"))
    assert db.merge_short_visits() == 2
    assert _stored(db) == [("ABC", 1000, 6000, "BAW1", 15)]


def test_route_saved_while_merging_is_kept(db, monkeypatch):
    first, _ = _visits(db, ("ABC", 1000, 2000, "BAW1"), ("ABC", 2100, 3000, "BAW1"))
    connect, calls = db._connect, []

    def connect_with_route_between():
        calls.append(1)
        if len(calls) == 2:  # after the search, before the merge
            with connect() as conn:
                conn.execute("UPDATE visits SET origin_icao='EGLL', dest_icao='KJFK' WHERE id=?", (first,))
        return connect()

    monkeypatch.setattr(db, "_connect", connect_with_route_between)
    assert db.merge_short_visits() == 1
    assert _rows(db, "SELECT origin_icao, dest_icao FROM visits") == [("EGLL", "KJFK")]


# --- 5.3 flow map ------------------------------------------------------------

@pytest.mark.parametrize("place", [(51.5, -0.1), (-33.9, 151.2), (40.0, -179.99)])
@pytest.mark.parametrize("grid", [0.01, 0.05, 0.5])
def test_flow_counts_every_sample_once_in_its_cell(db, monkeypatch, place, grid):
    lat0, lon0 = place
    monkeypatch.setattr(config, "RECEIVER_LAT", lat0)
    monkeypatch.setattr(config, "RECEIVER_LON", lon0)
    monkeypatch.setattr(db_module, "_FLOW_BLOCK_ROWS", 70)
    rng = random.Random(1)
    samples = [(NOW - 60 - i, "ABC123", rng.uniform(0, 360), rng.choice([3, 40, 250]) * rng.random() + 0.1,
                None, None, 0) for i in range(300)]
    db.write_coverage_tuples(samples + [(NOW - 5, "ZERO", 10, 0, None, None, 0),
                                        (NOW - 9 * 86400, "OLD", 10, 10, None, None, 0)])
    expected = Counter()
    for _, _, bearing, r, *_ in samples:
        lat, lon = destination_point(lat0, lon0, bearing, r)
        expected[(round(math.floor(lat / grid) * grid, 5), round(math.floor(lon / grid) * grid, 5))] += 1
    result = db.query_coverage_flow(7, grid)
    assert {(lat, lon): n for lat, lon, n in result["cells"]} == expected
    assert result["max_count"] == max(expected.values())
    assert all(type(n) is int for _, _, n in result["cells"])


def test_flow_places_distant_traffic_on_the_globe(db, monkeypatch):
    # On the equator a quarter turn east stays on it; from 60 N, 90 degrees of arc due east
    # ends on the equator, 90 degrees round: both by hand.
    quarter = math.pi / 2 * 3440.065
    db.write_coverage_tuples([(NOW - 60, "ABC123", 90, quarter - 1, None, None, 0)])
    for lat0 in (0.0, 60.0):
        monkeypatch.setattr(config, "RECEIVER_LAT", lat0)
        monkeypatch.setattr(config, "RECEIVER_LON", 0.0)
        (lat, lon, _), = db.query_coverage_flow(7, 0.5)["cells"]
        assert (lat, lon) == (0.0, 89.5)


def test_flow_without_samples_is_empty(db, monkeypatch):
    monkeypatch.setattr(config, "RECEIVER_LAT", 51.5)
    monkeypatch.setattr(config, "RECEIVER_LON", 0.0)
    assert db.query_coverage_flow() == {"cells": [], "max_count": 0, "grid_deg": 0.05,
                                        "receiver_lat": 51.5, "receiver_lon": 0.0}


# --- 4.1 one aircraft --------------------------------------------------------

def test_visit_track_looks_up_the_aircraft_by_index(db):
    seen = []
    with db._connect() as conn:
        conn.set_trace_callback(seen.append)
        db.query_visit_track("ABC123", 0, NOW, 51.5, 0.0)
        conn.set_trace_callback(None)
        plan = [r[3] for r in conn.execute("EXPLAIN QUERY PLAN " + seen[-1])]
    assert any("coverage_samples_icao_ts" in p for p in plan), plan


# --- 3.2 and 3.5 repeated writes ---------------------------------------------

def test_unchanged_daily_aircraft_rows_are_not_rewritten(db):
    def write(**ac):
        db.write_minute({"rate_history": [], "df_history": [], "aircraft": [{"icao": "ABC123", **ac}]})

    db._last_registry_flush = db._last_rarity_recalc = time.time()  # only the daily list is written
    write()
    with db._connect() as conn:
        before = conn.total_changes
    write()
    with db._connect() as conn:
        assert conn.total_changes == before
    write(mlat=True, lat=51.0)
    write()
    assert _rows(db, "SELECT mlat, had_pos FROM daily_aircraft_seen") == [(1, 1)]


def test_readsb_window_is_saved_once_and_again_only_when_it_changes(db, monkeypatch):
    ts = NOW // 60 * 60 - 60
    windows = {ts: {"noise_dbfs": -30}}
    state = Mock()
    state.receiver_minutes.return_value = []
    monkeypatch.setattr(main, "stats_db", db)
    monkeypatch.setattr(main, "state", state)
    monkeypatch.setattr(main, "_receiver_written_ts", ts)
    monkeypatch.setattr(main, "_readsb_saved", {})
    monkeypatch.setattr(main.readsb_stats, "completed_windows", lambda: dict(windows))
    write = Mock(side_effect=db.write_readsb_stats)
    monkeypatch.setattr(db, "write_readsb_stats", write)

    main._write_receiver_minutes()  # no traffic row yet, so it has to try again
    with db._connect() as conn:
        conn.execute("INSERT INTO minute_stats (ts,msg_min,msg_max,msg_mean,ac_total,ac_civil,ac_military)"
                     " VALUES (?,0,0,0,0,0,0)", (ts,))
    main._write_receiver_minutes()
    main._write_receiver_minutes()
    assert write.call_count == 2
    windows[ts] = {"noise_dbfs": -31}
    main._write_receiver_minutes()
    assert write.call_count == 3
    assert _rows(db, "SELECT noise_dbfs FROM minute_stats") == [(-31.0,)]
    windows.clear()
    main._write_receiver_minutes()
    assert main._readsb_saved == {}
