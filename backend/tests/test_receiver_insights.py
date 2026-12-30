"""Receiver reference and history must match on timestamps, units and source."""
import pytest

import config
from db import StatsDB
from receiver_insights import _directions, _reference, _timeline

DAY = 86400
NOW = 20700 * DAY + 1800


@pytest.fixture
def db(tmp_path, monkeypatch):
    monkeypatch.setattr(config, "DB_PATH", tmp_path / "rx.db")
    return StatsDB()


def test_timeline_keeps_silence_distinct_from_missing_and_legacy(db):
    with db._connect() as conn:
        conn.executemany("""
            INSERT INTO minute_stats (ts, msg_mean, msg_min, msg_max, ac_total, ac_civil, ac_military)
            VALUES (?, 7, 3, 9, 4, 3, 1)
        """, [(NOW - 240,), (NOW - 120,)])
    db.write_receiver_metrics([{"ts": NOW - 120, "msgs": 0, "aircraft": 3}, {"ts": NOW, "msgs": 99}])
    history = _timeline(db, NOW, 1)
    assert history['minutes'] == 2
    legacy, missing, silent, last = history["points"][-4:]
    assert legacy["combined"] == 7 and "msgs" not in legacy
    assert missing["n"] == last["n"] == 0
    assert silent["msgs"] == 0 and "combined" not in silent and silent["aircraft"] == 3
    assert _timeline(db, NOW, 24)["points"][-1]["n"] == 2


def test_reference_weights_days_equally_and_excludes_today_and_other_hours(db):
    db.write_receiver_metrics([
        {"ts": NOW, "msgs": 90}, {"ts": NOW - DAY, "msgs": 2},
        {"ts": NOW - DAY - 60, "msgs": 4}, {"ts": NOW - DAY * 2, "msgs": 7},
        {"ts": NOW - DAY * 3 + 3600, "msgs": 42},
    ])
    ref = _reference(db, NOW)
    assert ref["hour"] == 0 and ref["days"] == 2
    assert ref["bands"]["msgs"]["median"] == 5
    assert "range" not in ref["bands"]


def test_direction_reference_excludes_mlat_and_sparse_sectors(db, monkeypatch):
    monkeypatch.setattr(config, "MAX_RANGE_NM", 300)
    db.write_coverage_tuples([
        (NOW - d * DAY - 120, f'{i:06X}', 1, 180 if i >= 20 else (90 if d else 70),
         30000, 20, int(i >= 20))
        for d in (0, 2, 3, 4) for i in range(40)
    ])
    result = _directions(db, NOW, 'high')
    assert len(result) == 36
    assert result[0]['count'] == 20 and result[0]['change'] == -20
    assert result[1]['p95'] is None
    assert _directions(db, NOW, 'low')[0]['change'] is None


def test_directions_compare_a_whole_day_however_early_it_is(db, monkeypatch):
    monkeypatch.setattr(config, "MAX_RANGE_NM", 300)
    # Half an hour into the day, nearly all of the last 24 hours was yesterday.
    db.write_coverage_tuples([
        (NOW - d * DAY - 7200 - i, f'{i:06X}', 95, 200, 30000, 20, 0) for d in range(5) for i in range(30)
    ])
    east = _directions(db, NOW, 'all')[9]
    assert (east['bearing'], east['count'], east['days'], east['change']) == (90, 30, 4, 0)


def test_screened_maximum_excludes_external_and_out_of_range_samples(db, monkeypatch):
    monkeypatch.setattr(config, "MAX_RANGE_NM", 250)
    db.write_coverage_tuples([
        (NOW, "ABC123", 150, 210, 35000, 10, 0),
        (NOW, "ABC124", 150, 240, 35000, 10, 1),
        (NOW, "ABC125", 150, 990, 35000, 10, 0),
    ])
    with db._connect() as conn:
        from datetime import datetime, timezone
        day = datetime.fromtimestamp(NOW, timezone.utc).date().isoformat()
        row = db._receiver_range_for_day(conn, day)
        assert row["local_max_nm"] == 210 and row["range_count"] == 3


def test_upgraded_summaries_get_local_maximum(tmp_path, monkeypatch):
    import time
    monkeypatch.setattr(config, "DB_PATH", tmp_path / "upgrade.db")
    store = StatsDB()
    yesterday = int(time.time()) - DAY
    store.write_coverage_tuples([(yesterday, "ABC123", 30, 55, 8000, 20, 0)])
    assert store.backfill_receiver_history_day()
    with store._connect() as conn:
        conn.execute("ALTER TABLE receiver_daily_history DROP COLUMN local_max_nm")
    upgraded = StatsDB()
    assert upgraded.backfill_receiver_history_day()
    entry, = upgraded.query_coverage_range_trend(7, include_counts=True)
    assert entry['local_max_nm'] == 55
    assert not upgraded.backfill_receiver_history_day()


def test_quality_upgrade_restart_and_weighted_history(db):
    from db import QUALITY_METRICS, RECEIVER_METRICS

    with db._connect() as conn:
        conn.execute("DROP TABLE receiver_minutes")
        old = ", ".join(f"{k} REAL" for k in RECEIVER_METRICS)
        conn.execute(f"CREATE TABLE receiver_minutes (ts INTEGER PRIMARY KEY, {old})")
        conn.execute("INSERT INTO receiver_minutes(ts, msgs) VALUES (?, 1)", (NOW - 360,))
    db._init_schema()
    db._init_schema()
    db.write_receiver_metrics([
        dict(ts=NOW-240, signal_measured=10, signal_zero=1, signal_max=2, signal_levels=4,
             signal_missing=2, signal_dominant=4, alt25=9, alt100=1),
        dict(ts=NOW-180, signal_measured=990, signal_zero=0, signal_max=20, signal_levels=100,
             signal_missing=0, signal_dominant=200, alt25=99990, alt100=0),
        dict(ts=NOW-120, signal_measured=0, signal_missing=5, signal_levels=0),
    ])
    restarted = StatsDB()
    with restarted._connect() as conn:
        row = conn.execute("SELECT * FROM receiver_minutes ORDER BY ts LIMIT 1").fetchone()
        assert row["msgs"] == 1 and all(row[k] is None for k in QUALITY_METRICS)
    legacy, point = _timeline(restarted, NOW, 24, quality=True)["points"][-2:]
    assert "signal_measured" not in legacy and "alt100" not in legacy
    assert point["signal_levels"] == 52 and point["signal_measured"] == 1000
    assert point["signal_missing"] == 7 and point["signal_max"] == 22 and point["signal_zero"] == 1
    assert point["alt25"] == 99999 and point["alt100"] == 1
    assert point["signal_minutes"] == 3 and point["alt_minutes"] == 2
    missing = _timeline(restarted, NOW, 1, quality=True)["points"][-2]
    assert "signal_levels" not in missing and "alt100" not in missing


@pytest.mark.asyncio
async def test_quality_route_serves_only_last_close(monkeypatch):
    import json
    import main
    from receiver_metrics import ReceiverMetrics

    monkeypatch.setattr(config, "INGEST_MODE", "hybrid")
    metrics = ReceiverMetrics(native=True)
    monkeypatch.setattr(main.app.state, "receiver_metrics", metrics)
    url = "/api/history/receiver/quality"

    async def get():
        sent = []

        async def send(message):
            sent.append(message)

        async def receive():
            return {"type": "http.request", "body": b"", "more_body": False}

        scope = dict(type="http", method="GET", path=url, root_path="", query_string=b"", headers=[])
        await main.app(scope, receive, send)
        assert sent[0]["status"] == 200
        assert dict(sent[0]["headers"])[b"cache-control"] == b"no-store"
        return json.loads(sent[1]["body"])

    assert (await get())["ts"] is None
    metrics.quality.bins[0] = 7
    metrics.quality.formats[4][1] = 1
    metrics.close_second()
    metrics.close_minute(NOW, 1, [])
    metrics.quality.bins[0] = 20
    q = await get()
    assert q["ts"] == NOW and q["bins"][0] == q["signal_zero"] == 7
    assert q["formats"]["4"] == [0, 1] and q["alt100"] == 1
