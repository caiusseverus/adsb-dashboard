"""Calendar alignment, receiver source boundaries and raster HTTP contract."""
import asyncio
from datetime import datetime, timezone
import gzip
import json
import time

from fastapi import FastAPI
import pytest

import config
import db as db_module
import history
import receiver_raster as raster

DAY = 86400
TODAY = int(datetime(2026, 10, 25, tzinfo=timezone.utc).timestamp())


@pytest.fixture
def db(tmp_path, monkeypatch):
    monkeypatch.setattr(config, "DB_PATH", tmp_path / "raster.sqlite")
    store = db_module.StatsDB()
    monkeypatch.setattr(raster, "stats_db", store)
    return store


def legacy(db, ts):
    with db._connect() as conn:
        conn.execute("""
            INSERT INTO minute_stats (ts, msg_min, msg_max, msg_mean, ac_total, ac_civil, ac_military, signal_avg)
            VALUES (?, 10, 100, 30, 3, 2, 1, 255)
        """, (ts,))
        conn.execute("INSERT INTO minute_df_counts VALUES (?, 17, 120)", (ts,))


def test_legacy_only_before_local_transition(db):
    for minute in (0, 1, 2, 3):
        legacy(db, TODAY + minute * 60)
    db.write_receiver_metrics([{"ts": TODAY + 120, "msgs": 0, "df17": 0, "weak": -30}])

    def values(metric):
        data = raster.build_raster(db, 1, metric, 1, TODAY + 300)
        assert data["local_from_ts"] == TODAY + 120
        return data["rows"][0][:4]

    assert values("msgs") == [30, 30, 0, None]
    assert values("signal") == [0, 0, None, None]
    assert values("per_aircraft") == [10, 10, None, None]
    assert values("df17") == [2, 2, 0, None]
    assert values("df11") == [0, 0, None, None]
    assert values("weak") == [None, None, -30, None]
    assert values("rejected") == [None] * 4
    assert raster.build_raster(db, 1, "msgs", 5, TODAY + 300)["rows"][0][0] == 0


@pytest.mark.parametrize("bucket", [1, 2, 5, 10, 15])
def test_calendar_and_baseline(db, bucket):
    db.write_receiver_metrics([
        {"ts": TODAY - DAY * 3, "msgs": 0},
        {"ts": TODAY - DAY, "msgs": 10},
        {"ts": TODAY - DAY + 60, "msgs": 20},
        {"ts": TODAY - 60, "msgs": 33},
        {"ts": TODAY, "msgs": 5},
        {"ts": TODAY + 60, "msgs": 7},
    ])
    db.write_receiver_metrics([{"ts": TODAY, "msgs": 90}])
    data = raster.build_raster(db, 4, "msgs", bucket, TODAY + 90)
    assert data["dates"] == ["2026-10-25", "2026-10-24", "2026-10-23", "2026-10-22"]
    assert all(len(row) == 1440 // bucket for row in data["rows"])
    assert data["rows"][0][0:2] == [90, None]
    assert data["rows"][1][-1] == 33
    assert all(v is None for v in data["rows"][2])
    assert data["baseline_days"] == 2
    assert data["baseline"][0] == (5 if bucket == 1 else 7.5)
    assert data["baseline"][-1] == 33
    assert data["baseline"][3] is None


def test_completeness_preserves_missing_days_and_elapsed_minutes(db, monkeypatch):
    class Clock(datetime):
        @classmethod
        def now(cls, tz=None):
            return cls.fromtimestamp(TODAY + 180, tz)

    monkeypatch.setattr(db_module, "datetime", Clock)
    legacy(db, TODAY - 2 * DAY)
    legacy(db, TODAY + 60)
    db.write_receiver_metrics([{"ts": TODAY, "msgs": 3}, {"ts": TODAY + 60, "msgs": 0}])
    unknown, first, gap, today = db.query_completeness(4)
    assert unknown["pct"] is None
    assert first["active"] == 1 and first["elapsed"] == 1440
    assert gap["pct"] == 0 and gap["recorded"] == 0
    assert today == {"date": "2026-10-25", "pct": 33.3, "active": 1, "recorded": 2, "elapsed": 3}


def test_polar_clips_outliers_and_range_samples_match(db):
    ts = int(time.time()) // DAY * DAY + 1
    db.write_coverage_tuples([(ts, str(i), 3, nm, None, None, 0)
                              for i, nm in enumerate([30] * 99 + [810])])
    for sectors in (32, 36):
        assert db.query_polar_bins(1, sectors)["bins"] == [{"b": 0, "r": 1, "count": 99}]
    result, = db.query_coverage_range_trend(7, include_counts=True)
    assert result["count"] == 100
    assert result["p95_nm"] == result["p99_nm"] == 30


def test_upgrade_rebuilds_cached_daily_percentiles(db):
    ts = int(time.time()) // DAY * DAY - DAY
    day = datetime.fromtimestamp(ts, timezone.utc).date().isoformat()
    db.write_coverage_tuples([(ts, "A", 3, 80, None, None, 0)])
    with db._connect() as conn:
        conn.execute("INSERT INTO receiver_daily_history (date, max_nm, avg_nm) VALUES (?, 0, 80)", (day,))
    assert db.backfill_receiver_history_day()
    assert not db.backfill_receiver_history_day()
    row, = db.query_coverage_range_trend(7, include_counts=True)
    assert row["count"] == 1 and row["p95_nm"] == 80


def test_raster_and_annotation_routes(db):
    app = FastAPI()
    app.include_router(history.router)

    def request(path, method="GET", body=None, status=200):
        sent = []
        path, _, query = path.partition("?")

        async def receive():
            return {"type": "http.request", "body": json.dumps(body).encode()}

        async def send(message):
            sent.append(message)

        asyncio.run(app({
            "type": "http", "http_version": "1.1", "method": method,
            "scheme": "http", "path": "/api/history/receiver/" + path,
            "query_string": query.encode(), "headers": [
                (b"content-type", b"application/json"), (b"accept-encoding", b"gzip"),
            ],
        }, receive, send))
        assert sent[0]["status"] == status
        data = sent[1]["body"]
        if path == "raster" and status == 200:
            assert dict(sent[0]["headers"])[b"content-encoding"] == b"gzip"
            data = gzip.decompress(data)
        return json.loads(data)

    ts = int(time.time()) - 60
    event = request("annotations", "POST", {"ts": ts, "label": "  Changed gain  "}, 201)
    assert event["label"] == "Changed gain"
    assert request("annotations") == [event]
    data = request("raster")
    assert data["events"] == [event] and len(data["dates"]) == 90
    assert data["local_from_ts"] is None
    request("annotations", "POST", {"ts": ts, "label": " "}, 422)
    request("annotations", "POST", {"ts": ts + DAY, "label": "Future"}, 422)
    request("annotations", "POST", {"ts": ts, "label": "x" * 121}, 422)
    for query in ("days=0", "days=366", "metric=not_a_column", "bucket=3"):
        request("raster?" + query, status=422)
    path = f"annotations/{event['id']}"
    request(path, "DELETE")
    request(path, "DELETE", status=404)
    assert request("raster")["events"] == []


def test_compare_with_prior_days_of_same_source_only(db):
    legacy(db, TODAY - 3 * DAY)
    legacy(db, TODAY - 2 * DAY)
    db.write_receiver_metrics([{"ts": TODAY - DAY, "msgs": 15}, {"ts": TODAY, "msgs": 7}])
    data = raster.build_raster(db, 4, "msgs", 1, TODAY + 120)
    assert data["local_baseline"][0] == 15
    assert data["legacy_baseline"][0] == 30
    assert data["local_baseline_days"] == 1 and data["legacy_baseline_days"] == 2


def test_incremental_raster_tracks_saved_minutes_and_replaces_partial_bins(db):
    db.write_receiver_metrics([{"ts": TODAY, "msgs": 20}])
    first = raster.build_raster(db, 90, "msgs", 5, TODAY + 240)
    assert first["cursor"] == TODAY + 60
    args = (db, 90, "msgs", 5, TODAY + 300, first["cursor"], first["event_version"])
    quiet = raster.build_raster(*args)
    assert quiet["changes"] == []
    assert not {"events", "rows", "baseline", "dates"} & quiet.keys()
    db.write_receiver_metrics([{"ts": TODAY + 120, "msgs": 40}])
    with db._connect() as conn:
        conn.execute("INSERT INTO receiver_annotations (ts, label) VALUES (?, 'gain')", (TODAY,))
    update = raster.build_raster(*args)
    assert update["changes"] == [[TODAY, 30]]
    assert update["events"][0]["label"] == "gain"
    reset = raster.build_raster(*args[:5], TODAY + DAY, update["event_version"])
    assert reset["events"] == update["events"]
    assert reset["rows"][0][0] == 30


def test_incremental_noise_rechecks_previous_day(db):
    db.write_receiver_metrics([{"ts": TODAY - 60, "msgs": 10}])
    db.write_readsb_stats(TODAY - 60, {"noise_dbfs": -35})
    result = raster.build_raster(db, 90, "noise", 1, TODAY + 60, TODAY)
    assert result["changes"] == [[TODAY - 60, -35]]
