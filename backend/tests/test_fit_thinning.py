"""Radar fits past 90 days: the charts keep one an hour, and the averages still count every one."""
import json
import sqlite3
import time

import pytest

from radar import fit_comparison, info_centre
from tests.test_quality_kalman import diagnostics

DAY = 86400
STEP = 900  # four fits an hour


def evidence(i):
    if i % 17 == 3:
        return {}
    return diagnostics(5 + i % 21) | dict(v=2 if i % 19 == 4 else 1, weak_bearing_deg=(i * 37 % 180) + 1 / 3,
                                          weak_us_m=.1 + (i % 9) / 70, median_residual_s=.004 + (i % 5) / 3000)


def samples(count, first=0, start=0., model=2):
    return [(i + 1, model, start + i * STEP, 50 + (i * 7 % 11) * .001 / 3, 1 + (i * 3 % 13) * .001 / 7, 50., 1., evidence(i))
            for i in range(first, count)]


def stored(conn, table="radar_fit_comparison", track=1):
    return [r[0] for r in conn.execute(f"SELECT seq FROM {table} WHERE track_id=? ORDER BY seq", (track,))]


def newest(conn, track=1):
    return json.loads(conn.execute("SELECT result FROM radar_fit_comparison WHERE track_id=? ORDER BY seq DESC LIMIT 1",
                                   (track,)).fetchone()[0])


def database(fits, track=1):
    conn = sqlite3.connect(":memory:")
    fit_comparison.ensure_schema(conn)
    fit_comparison.record(conn, track, fits)
    fit_comparison.advance(conn)
    return conn


@pytest.fixture
def start():
    """Fits from here: the first 200 are over 90 days old."""
    return (time.time() // 3600 - 90 * 24) * 3600 - 200 * STEP


def test_old_fits_are_thinned_to_the_last_of_each_hour_and_only_once(start):
    conn = database(samples(400, start=start))
    before = conn.execute("SELECT * FROM radar_fit_comparison ORDER BY seq").fetchall()
    fit_comparison.thin(conn)
    assert stored(conn, "radar_fit_old") == [i for i in range(1, 201) if i % 4]
    left = set(stored(conn))
    assert left == {i for i in range(1, 401) if i > 200 or i % 4 == 0}
    assert conn.execute("SELECT * FROM radar_fit_comparison ORDER BY seq").fetchall() == [r for r in before if r[2] in left]
    changes = conn.total_changes
    fit_comparison.thin(conn)
    assert conn.total_changes == changes


def test_no_average_moves_after_a_restart_a_new_fit_or_a_new_rule(start, monkeypatch):
    whole, thinned = (database(samples(400, start=start)) for _ in range(2))
    fit_comparison.thin(thinned)
    running = {}
    for i in range(400, 404):  # the first one reads the series back, as after a restart
        for conn, kept in ((whole, None), (thinned, running)):
            fit_comparison.record(conn, 1, samples(i + 1, i, start))
            fit_comparison.advance(conn, kept)
        assert newest(whole) == newest(thinned)
    monkeypatch.setattr(info_centre, "_LIMIT", 1.5)
    monkeypatch.setattr(fit_comparison, "RULE", info_centre.RULE + 1)
    earlier = newest(whole)
    for conn in (whole, thinned):
        fit_comparison.ensure_schema(conn)
    assert newest(whole) == newest(thinned) and newest(whole)["infoWeighted"] != earlier["infoWeighted"]
    left = stored(thinned)
    results = "SELECT seq, n, result FROM radar_fit_comparison ORDER BY seq"
    assert [r for r in whole.execute(results) if r[0] in left] == thinned.execute(results).fetchall()
    # The charts show the fits that are left, and still count all of them.
    a, b = (fit_comparison.history(conn, 1, 0, None) for conn in (whole, thinned))
    assert a["total"] == b["total"] == 404 and [p for p in a["points"] if p["n"] in left] == b["points"]


def test_thinning_goes_on_night_after_night(start, monkeypatch):
    once, nightly = (database(samples(900, start=start)) for _ in range(2))
    now = time.time()
    for day in range(6):
        monkeypatch.setattr(fit_comparison.time, "time", lambda: now + day * DAY)
        fit_comparison.thin(nightly)
    fit_comparison.thin(once)
    assert stored(once) == stored(nightly) and stored(once, "radar_fit_old") == stored(nightly, "radar_fit_old")
    assert len(stored(once, "radar_fit_old")) > 400


def test_the_newest_fits_pending_ones_and_wrong_clocks_stay_whole(start):
    quiet = database(samples(150, start=start - 400 * DAY))
    fit_comparison.record(quiet, 1, samples(152, 150, start - 400 * DAY))  # not worked out yet
    fit_comparison.thin(quiet)
    assert set(range(50, 153)) <= set(stored(quiet)) and stored(quiet, "radar_fit_old")
    ahead = samples(400, start=start)
    ahead[10] = (11, 2, time.time() + 400 * DAY, *ahead[10][3:])
    conn = database(ahead)
    fit_comparison.thin(conn)
    assert 11 in stored(conn) and 197 in stored(conn, "radar_fit_old")


def test_series_are_separate_and_a_dropped_radar_leaves_nothing(start):
    conn = database(samples(400, start=start))
    fit_comparison.record(conn, 2, samples(400, start=start))
    fit_comparison.record(conn, 1, samples(400, start=start, model=3))
    fit_comparison.advance(conn)
    fit_comparison.thin(conn)
    assert len(stored(conn, "radar_fit_old")) == 300 and len(stored(conn, "radar_fit_old", 2)) == 150
    fit_comparison.drop(conn, [1])
    assert not stored(conn) and not stored(conn, "radar_fit_old")
    assert len(stored(conn, "radar_fit_old", 2)) == 150 and len(stored(conn, track=2)) == 250
