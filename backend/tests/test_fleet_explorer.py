"""Fleet aggregates, airframe pages and visit rankings must describe the same window."""
import pytest

from db import StatsDB
import config


@pytest.fixture
def fleet_db(tmp_path, monkeypatch):
    monkeypatch.setattr(config, "DB_PATH", tmp_path / "fleet.db")
    db = StatsDB()
    with db._connect() as conn:
        conn.executemany("""
            INSERT INTO aircraft_registry
                (icao, type_code, manufacturer, military, first_seen, last_seen, sighting_count)
            VALUES (?, ?, ?, ?, 1, ?, ?)
        """, [
            ("AAAAAA", "B738", "Boeing", 0, 300, 99),
            ("BBBBBB", "B738", None, 0, 300, 1),
            ("CCCCCC", "A320", "Airbus", 1, 300, 2),
            ("DDDDDD", "B738", "Boeing", 0, 50, 40),
        ])
        conn.executemany("""
            INSERT INTO visits (icao, start_ts, end_ts, max_altitude, msg_count, origin_icao, dest_icao)
            VALUES (?, ?, 300, ?, 10, ?, 'EGLL')
        """, [
            ("AAAAAA", 99, 40000, "OLD"), ("AAAAAA", 100, 12000, "EGCC"),
            ("BBBBBB", 101, 10000, "EGKK"), ("BBBBBB", 190, 15000, "EGKK"),
            ("CCCCCC", 145, 20000, "EGCC"),
        ])
    return db


def test_filtered_expansion_and_pages(fleet_db):
    rows = fleet_db.query_fleet_type_airframes(["B738"], 100)
    assert [r["icao"] for r in rows] == ["BBBBBB", "AAAAAA"]
    assert rows[1]["visit_count"] == 1
    assert rows[1]["total_messages"] == 10
    assert rows[1]["max_altitude"] == 12000
    assert rows[1]["top_routes"] == ["EGCC → EGLL (1)"]
    assert fleet_db.query_fleet_type_airframes(["B738"], 100, limit=1, offset=1) == rows[1:]
    assert len(fleet_db.query_fleet_type_airframes(["B738"])) == 3
    both = ["B738", "A320"]
    assert len(fleet_db.query_fleet_type_airframes(both, 100)) == 3
    assert [r["icao"] for r in fleet_db.query_fleet_type_airframes(both, 100, 1)] == ["CCCCCC"]


def test_manufacturer_search_includes_whole_type(fleet_db):
    rows, total = fleet_db.query_fleet_types_table(since_ts=100, search="boeing")
    assert total == 1
    assert rows[0]["airframes"] == 2
    assert rows[0]["flights"] == 3
    assert fleet_db.query_fleet_all_type_codes(100, search="boeing")[0]["airframes"] == 2


def test_rank_by_visits_in_window(fleet_db):
    rows = fleet_db.query_top_aircraft(since_ts=100)
    assert [(r["icao"], r["visit_count"]) for r in rows] == [
        ("BBBBBB", 2), ("AAAAAA", 1), ("CCCCCC", 1),
    ]
    assert rows[1]["sighting_count"] == 99
    assert fleet_db.query_top_aircraft(military=1)[0]["icao"] == "CCCCCC"


def test_detail_and_fleet_use_current_classification(fleet_db, monkeypatch):
    monkeypatch.setattr(config, 'RARE_THRESHOLD', 2)
    detail = fleet_db.get_aircraft('AAAAAA')
    assert detail['rare'] == detail['first_seen_flag'] == 0
    assert detail['icao'] == 'AAAAAA'
    assert 'lat' in detail
    assert fleet_db.get_aircraft('BBBBBB')['first_seen_flag'] == 1
    assert fleet_db.get_aircraft('CCCCCC')['rare'] == 1
