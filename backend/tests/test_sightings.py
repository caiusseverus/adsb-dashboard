"""Registry classification and Sightings / Fleet filter parity."""

import json
import time

import pytest

import config
from db import StatsDB
import history


@pytest.fixture
def registry(tmp_path, monkeypatch):
    monkeypatch.setattr(config, "DB_PATH", tmp_path / "registry.db")
    monkeypatch.setattr(config, "HOME_COUNTRY", "United Kingdom")
    monkeypatch.setattr(config, "RARE_THRESHOLD", 2)
    db = StatsDB()
    now = int(time.time())
    with db._connect() as conn:
        db._upsert_aircraft(conn, dict(icao="AAA001", type_code="B738", registration="G-ONE",
                                       operator="Zen Air", year="2021", type_category="L2J"), now - 200000)
        db._upsert_aircraft(conn, dict(icao="AAA001", type_code="B738"), now - 100)
        db._upsert_aircraft(conn, dict(icao="AAA002", type_code="B738", operator="AIR TWO",
                                       year="2014", registration="G-TWO"), now - 100)
        db._upsert_aircraft(conn, dict(icao="AAA003", type_code="SPIT", military=True,
                                       country="United Kingdom"), now - 90)
        db._upsert_aircraft(conn, dict(icao="AAA004", military=True, country="France"), now - 80)
        db._upsert_aircraft(conn, dict(icao="AAA005", military=True), now - 70)
        conn.executemany("""
            INSERT INTO visits (icao, start_ts, end_ts, origin_icao, dest_icao)
            VALUES (?, ?, ?, ?, ?)
        """, [
            ("AAA001", now - 90000, now - 89900, "EGKK", "EGCC"),
            ("AAA001", now - 120, now - 100, "EGCC", "EGLL"),
            ("AAA002", now - 200, now - 150, "EGKK", "EGLL"),
        ])
    return db


def aircraft(db, flag="all_aircraft", **filters):
    return [row["icao"] for row in db.query_notable(flag, **filters)[0]]


def test_live_flags_override_cached_values(registry):
    # Both B738 records still have rare=1 in storage. The first has returned.
    assert aircraft(registry, "rare") == ["AAA003"]
    assert "AAA001" not in aircraft(registry, "unique_sighting")
    assert "AAA001" not in aircraft(registry, "all")
    first = registry.query_notable("all_aircraft", search="g-one")[0][0]
    assert first["first_seen_flag"] == first["rare"] == 0
    assert first["sighting_count"] == first["type_count"] == 2
    assert first["type_flights_count"] == 3
    with registry._connect() as conn:
        conn.execute("UPDATE aircraft_registry SET type_code='A320' WHERE icao='AAA002'")
    assert set(aircraft(registry, "rare")) == {"AAA001", "AAA002", "AAA003"}
    assert registry.query_notable_options()["types"] == ["A320", "B738", "SPIT"]


def test_military_unknown_and_fallback_operator(registry, monkeypatch):
    assert aircraft(registry, "home_military") == ["AAA003"]
    assert aircraft(registry, "foreign_military") == ["AAA004"]
    assert aircraft(registry, "unknown_military") == ["AAA005"]
    for row in registry.query_fleet_operators(military=1):
        assert len(aircraft(registry, military=1, operator=row["operator"])) == row["count"]
    monkeypatch.setattr(config, "HOME_COUNTRY", "")
    assert len(aircraft(registry, "unknown_military")) == 3
    assert aircraft(registry, "home_military") == []
    assert registry.query_fleet_summary()["foreign_military"] is None


def test_summary_drilldowns_and_periods(registry):
    summary = registry.query_fleet_summary(int(time.time()) - 86400)
    for key, flag in [
        ("total", "all_aircraft"), ("with_registration", "registered"),
        ("military", "military"), ("foreign_military", "foreign_military"),
        ("rare", "rare"), ("interesting", "interesting"), ("first_seen", "unique_sighting"),
        ("new_aircraft", "new"), ("visited_aircraft", "visited"),
    ]:
        assert summary[key] == len(aircraft(registry, flag, days=1))
    assert summary["previous"] == {"visits": 1, "visited_aircraft": 1}
    assert summary["visits"] == 2
    assert registry.query_fleet_summary()["previous"] is None
    assert aircraft(registry, origin="EGKK", dest="EGLL", days=1) == ["AAA002"]
    assert aircraft(registry, origin="EGKK", dest="EGCC", days=1) == []
    assert aircraft(registry, year="2021", type_category="L2J") == ["AAA001"]
    assert aircraft(registry, type_code="B738", military=0, operator="AIR TWO") == ["AAA002"]


def test_return_gap_sort_timeline_and_watchlist(registry):
    rows, count = registry.query_notable("returning", days=1)
    assert count == 1
    assert rows[0]["absence_seconds"] == 89900 - 120
    assert aircraft(registry, sort_col="absence_seconds", limit=1) == ["AAA001"]
    older = registry.query_notable_visits("aaa001", 1, 1)
    assert older["total"] == 2
    assert older["items"][0]["origin_icao"] == "EGKK"
    registry.add_to_watchlist("AAA002", None, None)
    assert aircraft(registry, "watchlist") == ["AAA002"]


def test_search_and_stable_paging(registry):
    assert aircraft(registry, search="aaa001") == ["AAA001"]
    assert aircraft(registry, search="g-tWo") == ["AAA002"]
    assert aircraft(registry, search="zen") == ["AAA001"]
    assert aircraft(registry, search="%") == []
    for sort in ("operator", "year"):
        assert aircraft(registry, sort_col=sort, sort_dir="asc", limit=1) == ["AAA002"]
    assert aircraft(registry, sort_col="last_seen", type_code="B738", offset=1) == ["AAA002"]
    assert registry.query_notable("all_aircraft", offset=5) == ([], 5)


@pytest.mark.asyncio
async def test_full_filtered_export(registry, monkeypatch):
    monkeypatch.setattr(history, "stats_db", registry)
    result = await history.notable(
        flag="all_aircraft", days=None, type_code="B738", sort_col="year", sort_dir="asc",
        search=None, operator=None, year=None, country=None, type_category=None, military=None,
        origin=None, dest=None, export=True, limit=1, offset=1,
    )
    exported = json.loads(result.body)
    assert exported["total"] == 2
    assert [r["icao"] for r in exported["items"]] == ["AAA002", "AAA001"]


def test_short_gaps_visible_but_excluded_from_returning(registry):
    with registry._connect() as conn:
        conn.execute("""
            INSERT INTO visits (icao, start_ts, end_ts)
            SELECT icao, end_ts + 5, end_ts + 30 FROM visits WHERE icao = 'AAA002'
        """)
    assert aircraft(registry, "returning") == ["AAA001"]
    assert registry.query_notable("all_aircraft", search="AAA002")[0][0]["absence_seconds"] == 5


def test_operator_and_country_trim_before_grouping_and_drilling(registry):
    with registry._connect() as conn:
        conn.execute("UPDATE aircraft_registry SET country=' France ', operator=' AIR TWO ' WHERE icao='AAA001'")
    assert registry.query_fleet_operators()[0]["operator"] == "AIR TWO"
    assert registry.query_fleet_countries()[0]["country"] == "France"
    assert len(aircraft(registry, country="France")) == 2
    assert len(aircraft(registry, operator="AIR TWO")) == 2
