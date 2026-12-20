import csv
import json
import sqlite3
import sys
from dataclasses import replace
from datetime import datetime
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from radar.survey_accounting import (
    Stratum, SurveyCounts, SurveyRun, ensure_survey_schema, import_phase2, rollup, save_run,
)


RUN = SurveyRun("catalogue-A", "v1", "one-at-a-time", "blind")


@pytest.fixture
def conn():
    db = sqlite3.connect(":memory:")
    db.execute("PRAGMA foreign_keys = ON")
    ensure_survey_schema(db)
    yield db
    db.close()


def test_migration_preserves_existing_rows(tmp_path, monkeypatch):
    import config
    from db import StatsDB

    path = tmp_path / "migration.db"
    monkeypatch.setattr(config, "DB_PATH", path)
    with sqlite3.connect(path) as old:
        old.execute("CREATE TABLE legacy (v INTEGER)")
        old.execute("INSERT INTO legacy VALUES (123)")
    db = StatsDB()
    database = db._connect()
    ensure_survey_schema(database)
    assert database.execute("SELECT v FROM legacy").fetchone()[0] == 123
    assert database.execute("SELECT count(*) FROM localise_cells").fetchone()[0] == 0
    database.close()


def observed():
    sample = SurveyCounts()
    sample.observation(6, {"used": 3, "no_spacing": 1}, 2, 5)
    return sample


def test_exposure_gaps_and_partial_edges(conn):
    sample = observed()
    sample.outcome(fixed=False)
    run = save_run(conn, RUN, 10, 299, 1, {(240, Stratum()): sample}, {120: 40, 180: 25, 240: 9},
                   skipped={180: 2}, offline={60})
    assert conn.execute("""SELECT duration_s,status,skipped FROM localise_exposure
                           ORDER BY minute_utc""").fetchall() == [
        (50, "no_input", 0), (60, "offline", 0), (60, "no_targets", 0),
        (60, "budget_skip", 2), (59, "sampled", 0)]
    summary = next(iter(rollup(conn, [run]).values()))
    assert summary.rates(1)["fix_rate"] == 0
    assert summary.rates(1)["error_bins"] is None
    with pytest.raises(ValueError, match="offline"):
        save_run(conn, RUN, 0, 60, 0, {}, {0: 1}, offline={0})


@pytest.mark.parametrize("origin,hours", [
    ("2026-10-25T00:00:00+00:00", [(1, 3600), (1, 0)]),
    ("2026-03-29T00:00:00+00:00", [(0, 0), (2, 3600)]),
])
def test_london_clock_change(conn, origin, hours):
    t = int(datetime.fromisoformat(origin).timestamp())
    cells = {(m, Stratum()): observed() for m in (t, t + 3600)}
    run = save_run(conn, RUN, t, t + 3660, 1, cells, {t: 6, t + 3600: 6})
    assert sorted((h, o) for h, o, _ in rollup(conn, [run])) == sorted(hours)


def test_sparse_cells_and_compatible_histograms(conn):
    cell = Stratum(region=17, altitude_band=2, range_band=1, traffic_band=4)
    a = observed()
    a.outcome(fixed=True, error_m=100)
    b = observed()
    b.outcome(fixed=True, error_m=70_000)
    b.merge(observed())
    b.outcome(fixed=True)
    first = save_run(conn, RUN, 0, 60, 1, {(0, cell): a}, {0: 8})
    second = save_run(conn, RUN, 60, 120, 2, {(60, cell): b}, {60: 12})
    cells = rollup(conn, [first, second, first])
    assert len(cells) == 1
    total = next(iter(cells.values()))
    assert total.counts["unscorable"] == 1
    assert total.counts["3_sites_5s"] == 3
    assert total.counts["3_sites_2s"] == 0
    assert total.rates(3)["bearing_rate"] == 1
    assert total.rates(4)["bearing_rate"] is None
    assert total.rates(3)["error_bins"] is None
    assert total.rates(2)["error_bins"] == [1] + [0] * 8 + [1]
    for label in ("catalogue", "algorithm", "policy", "population"):
        incompatible = save_run(conn, replace(RUN, **{label: "other"}), 0, 60, 0, {}, {})
        with pytest.raises(ValueError, match="incompatible"):
            rollup(conn, [first, incompatible])
    conn.execute("UPDATE localise_runs SET error_bounds_m='[500]' WHERE id=?", (first,))
    with pytest.raises(ValueError, match="incompatible"):
        rollup(conn, [first])


def test_import_only_persists_aggregates(conn, tmp_path):
    address = "14007535"
    replay = tmp_path / "replay.csv"
    replay.write_text(f"p,1,1,,{address},,51.8842,0.223\nr,2,2,7,{address},-27,,\nr,63,3,7,2,-28,,\n")
    report = tmp_path / "native.json"
    meta = {"start_utc": "1970-01-01T00:00:02+00:00", "last_reply_utc": "1970-01-01T00:01:03+00:00",
            "session": {"windows": {"heard": 1, "one_site": 0}, "aircraft": {"heard": 1},
                        "replies": 1, "bursts": 1, "attributed_bursts": 0, "used_bursts": 0,
                        "rejections": {"no_spacing": 1}}}
    report.write_text(json.dumps(meta))
    with report.with_suffix(".windows.csv").open("w") as stream:
        writer = csv.writer(stream)
        writer.writerow(["icao", "utc_minute", "median_positioned", "replies", "reasons",
                         "min_2_site_span_s", "min_3_site_span_s"])
        writer.writerow([address, "1970-01-01T00:00:00+00:00", 45, 1, '{"no_spacing":1}', "", ""])
    run = import_phase2(conn, RUN, report, replay)
    assert next(iter(rollup(conn, [run]).values())).rates(1)["fix_rate"] is None
    dumped = " ".join(conn.iterdump())
    for forbidden in (address, "icao", "51.8842", "0.223"):
        assert forbidden not in dumped
    meta["session"]["windows"]["heard"] = 2
    report.write_text(json.dumps(meta))
    with pytest.raises(ValueError, match="disagree"):
        import_phase2(conn, RUN, report, replay)
    assert conn.execute("SELECT count(*) FROM localise_runs").fetchone()[0] == 1


def test_measured_zero_distinct_from_missing_telemetry_and_atomic_rollback(conn):
    from radar.survey_accounting import Conditions

    save_run(conn, RUN, 0, 120, 0, {}, {60: 0}, conditions={60: Conditions(synced_radars=0)})
    assert conn.execute("""SELECT status,synced_radars FROM localise_exposure
                           ORDER BY minute_utc""").fetchall() == [
        ("no_input", None), ("no_targets", 0)]
    with pytest.raises(ValueError, match="telemetry"):
        save_run(conn, RUN, 0, 120, 0, {}, {}, conditions={60: Conditions(dropped=-1)})
    assert conn.execute("SELECT count(*) FROM localise_runs").fetchone()[0] == 1
    assert conn.execute("SELECT count(*) FROM localise_exposure").fetchone()[0] == 2


def test_phase3_window_uses_explicit_attribution_including_unknown_sync_reason(conn):
    counts = SurveyCounts()
    counts.decision_window(replies=12, attributed=3, used=0,
                           rejections={"holdover": 1, "no_sync": 1, "new_reason_14007535": 1,
                                       "rotation_conflict": 2, "tentative_competitor": 1})
    counts.decision_window(replies=7, attributed=3, used=2, span2=1.5,
                           rejections={"strict_gate_failed": 1, "unfamiliar": 2})
    key = save_run(conn, RUN, 0, 60, 2, {(0, Stratum()): counts}, {0: 19})
    saved = next(iter(rollup(conn, [key]).values())).counts
    assert (saved["bursts"], saved["attributed_bursts"], saved["used_bursts"]) == (11, 6, 2)
    assert (saved["heard"], saved["attributed"], saved["one_site"]) == (2, 2, 1)
    assert saved["2_sites_2s"] == saved["strict_gate_failed"] == saved["no_sync"] == 1
    assert saved["other_rejection"] == 3
    assert saved["rotation_conflict"] == 2
    assert "14007535" not in " ".join(conn.iterdump())
    for attributed, used in [(2, 3), (4, 1), (-1, 0)]:
        with pytest.raises(ValueError, match="counters"):
            counts.decision_window(replies=7, attributed=attributed, used=used,
                                   rejections={"rotation_conflict": 1})
    assert counts.counts["heard"] == 2
