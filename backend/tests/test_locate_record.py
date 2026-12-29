"""The accuracy record: what is kept, for how long, and the figures made from it."""
import threading
import asyncio
import json
import math
import re
import sqlite3
import time
from pathlib import Path

import pytest

from radar import locate_record
from radar.locate_record import METHOD_FILES, RECORD_DAYS, accuracy, ensure_schema, method_version, prune, save

NOW = int(time.time())


@pytest.fixture
def conn():
    conn = sqlite3.connect(":memory:")
    conn.row_factory = sqlite3.Row
    ensure_schema(conn)
    ensure_schema(conn)
    return conn


def check(error=None, *, ago=60, source="adsb", lat=51.0, lon=0.1, feet=30000, grade="good", ranges=3, expected=0.5,
          version="a", reason="", own=None):
    known = source != "none"
    return {"ts": NOW - ago, "source": source, "lat": lat if known else None, "lon": lon if known else None,
            "altitude_ft": feet, "grade": grade, "reason": reason, "range_radars": ranges, "bearing_radars": 4,
            "error_km": error, "expected_km": expected, "version": version, "known_error_km": own}


def test_an_empty_record_has_no_figures(conn):
    found = accuracy(conn, "adsb", 24)
    assert found["all"] == {"tried": 0, "placed": 0, "compared": 0, "median_km": None, "p90_km": None, "within_expected": 0}
    assert found["cells"] == [] and found["first"] is None and found["unknown"] == []


def test_figures(conn):
    save(conn, [check(e / 10) for e in range(1, 12)]          # 0.1 to 1.1 km, expected 0.5
         + [check(grade="none", ranges=0), check(grade="rough", expected=5.0)]  # not placed; placed but not compared
         + [check(9.0, source="mlat")])
    found = accuracy(conn, "adsb", 24)["all"]
    assert found == {"tried": 13, "placed": 12, "compared": 11, "median_km": 0.6, "p90_km": 1.0, "within_expected": 5}
    assert accuracy(conn, "mlat", 24)["all"]["median_km"] == 9.0


def test_what_the_known_position_may_be_out_counts_too(conn):
    save(conn, [check(0.25, source="mlat", expected=0.1), check(0.25, source="mlat", expected=0.1, own=0.27)])
    assert accuracy(conn, "mlat", 24)["all"]["within_expected"] == 1


def test_a_record_from_before_that_was_kept_is_read_on():
    old = sqlite3.connect(":memory:")
    old.execute("""CREATE TABLE locate_checks (ts INTEGER NOT NULL, source TEXT NOT NULL, lat REAL, lon REAL, altitude_ft INTEGER,
        grade TEXT NOT NULL, reason TEXT, range_radars INTEGER NOT NULL, bearing_radars INTEGER NOT NULL,
        error_km REAL, expected_km REAL, version TEXT NOT NULL)""")
    old.execute("INSERT INTO locate_checks VALUES (?, 'mlat', 51, 0, 30000, 'good', '', 3, 4, 0.2, 0.5, 'a')", (NOW - 60,))
    ensure_schema(old)
    save(old, [check(0.6, source="mlat", own=0.4)])
    assert accuracy(old, "mlat", 24)["all"]["within_expected"] == 2


def test_groups_and_filters(conn):
    hours_ago = lambda h: h * 3600
    save(conn, [check(0.1, feet=5000, ranges=1), check(0.2, feet=10000, ranges=4), check(0.3, feet=25000, ranges=7),
                check(0.4, feet=None, ranges=0), check(0.5, ago=hours_ago(5)), check(0.6, ago=hours_ago(30))])
    found = accuracy(conn, "adsb", 24)
    by = lambda rows, name: {r[name]: r["median_km"] for r in rows if r["tried"]}
    assert by(found["heights"], "height") == {"low": 0.1, "middle": 0.2, "high": 0.4, "unknown": 0.4}
    assert by(found["ranges"], "radars") == {"0": 0.4, "1": 0.1, "3-4": 0.35, "5+": 0.3}
    assert by(found["hours"], "hour")[(NOW - hours_ago(5)) // 3600 % 24] == 0.5
    assert len(found["hours"]) == 24 and found["all"]["tried"] == 5
    assert accuracy(conn, "adsb", 48)["all"]["tried"] == 6
    assert accuracy(conn, "adsb", 24, "low")["all"]["tried"] == 1


def test_what_a_place_rests_on(conn):
    save(conn, [check(0.1), check(0.2, reason="followed"), check(0.4, reason="followed"), check(2.0, reason="carried"),
                check(3.0, reason="clusters"), check(1.5, reason="combined"),
                check(grade="none", reason="no_measurement")])
    found = {r["basis"]: (r["tried"], r["median_km"]) for r in accuracy(conn, "adsb", 24)["bases"]}
    assert found == {"measured": (1, 0.1), "followed": (2, 0.3), "carried": (1, 2.0), "clusters": (1, 3.0),
                     "combined": (1, 1.5)}


def test_cells_are_squares_that_hold_their_checks(conn):
    places = [(51.02, 0.12), (51.03, 0.13), (56.0, -4.2), (56.01, 9.3)]
    save(conn, [check(0.1, lat=lat, lon=lon) for lat, lon in places])
    cells = accuracy(conn, "adsb", 24)["cells"]
    assert sorted(c["tried"] for c in cells) == [1, 1, 2]
    for lat, lon in places:
        (cell,) = [c for c in cells if c["south"] <= lat < c["north"] and c["west"] <= lon < c["east"]]
    for c in cells:
        width = (c["east"] - c["west"]) * math.cos(math.radians((c["south"] + c["north"]) / 2))
        assert width == pytest.approx(c["north"] - c["south"], abs=1e-3)


def test_aircraft_nothing_else_can_place_count_by_hour_only(conn):
    save(conn, [check(source="none"), check(source="none", grade="none"), check(0.2)])
    found = accuracy(conn, "adsb", 24)
    assert found["all"]["tried"] == 1
    assert [(r["tried"], r["placed"]) for r in found["unknown"]] == [(2, 1)]


def test_since_the_last_change(conn):
    save(conn, [check(3.0, ago=9000, version="old"), check(0.1, version="new")])
    found = accuracy(conn, "adsb", 720, latest_version=True)
    assert found["all"]["median_km"] == 0.1 and found["first"] == NOW - 60
    save(conn, [check(0.7, ago=0, version="old")])  # back on the old release
    assert accuracy(conn, "adsb", 720, latest_version=True)["all"]["tried"] == 2


def test_old_checks_go(conn):
    save(conn, [check(0.1), check(0.2, ago=RECORD_DAYS * 86400 + 60)])
    prune(conn)
    assert conn.execute("SELECT COUNT(*) FROM locate_checks").fetchone()[0] == 1


def test_the_version_is_steady():
    assert method_version() == method_version() and len(method_version()) == 8


def test_the_version_covers_every_file_places_are_found_with():
    here = Path(locate_record.__file__).parent
    used = {name for file in METHOD_FILES
            for name in re.findall(r"^\s*from \.(\w+) import", (here / f"{file}.py").read_text(), re.M)}
    # These only keep the record, pass on what the radar worker found, and listen for the live map.
    assert used - {"locate_record", "localise_observations", "contacts"} <= set(METHOD_FILES)


def test_route_reads_what_the_dashboard_saved():
    from radar.locate_api import get_accuracy, stats_db

    stats_db.save_locate_checks([check(0.2), check(0.4), check(source="none")])
    found = asyncio.run(get_accuracy("adsb", 24, "high", False))
    assert found["all"]["median_km"] == 0.3 and found["unknown"][0]["tried"] == 1
    assert asyncio.run(get_accuracy("mlat", 24, None, True))["all"]["tried"] == 0
    json.dumps(found, allow_nan=False)


def test_two_saves_at_once_write_each_check_once():
    checks, wrote, writing, go = locate_record.WaitingChecks(), [], threading.Event(), threading.Event()

    def slowly(rows):
        writing.set()
        assert go.wait(5)
        wrote.extend(rows)
    checks.append(1)
    first = threading.Thread(target=checks.save, args=(slowly,))
    first.start()
    assert writing.wait(5)
    second = threading.Thread(target=checks.save, args=(wrote.extend,))
    second.start()
    checks.append(2)
    go.set()
    first.join(5), second.join(5)
    checks.save(wrote.extend)
    assert wrote == [1, 2]


def test_checks_that_could_not_be_written_wait_and_the_oldest_go_first(monkeypatch):
    monkeypatch.setattr(locate_record, "WAITING", 3)
    checks, wrote = locate_record.WaitingChecks(), []

    def fail(rows):
        checks.append(4)                     # made during the write
        raise OSError("locked")
    for n in (1, 2, 3):
        checks.append(n)
    with pytest.raises(OSError):
        checks.save(fail)
    checks.save(wrote.extend)
    assert wrote == [2, 3, 4]
