from datetime import datetime, timezone

import db as db_module


def test_distribution_heatmaps_reuse_group_order(tmp_path, monkeypatch):
    monkeypatch.setattr(db_module.config, "DB_PATH", tmp_path / "test.db")
    db = db_module.StatsDB()
    conn = db._connect()
    minute = int(datetime.now(timezone.utc).timestamp()) // 60 * 60 - 60
    with conn:
        conn.executemany(
            """
            INSERT INTO coverage_samples (ts, icao, bearing_deg, range_nm, altitude)
            VALUES (?, ?, 0, ?, ?)
            """,
            [
                (minute, "AAA001", 30.2, 3025),
                (minute + 1, "AAA002", 10.3, 1010),
                (minute + 2, "AAA001", 30.3, 3040),
                (minute + 3, "AAA002", 30.6, 3060),
                (minute + 60, "AAA001", 20.7, 2050),
            ],
        )

    statements = []
    conn.set_trace_callback(statements.append)
    try:
        altitude = db.query_alt_heatmap()
        distance = db.query_range_heatmap()
    finally:
        conn.set_trace_callback(None)

    for result, bins, max_key in (
        (altitude, [1000, 3000, 2000], "max_alt_observed"),
        (distance, [10, 30, 20], "max_range_observed"),
    ):
        first = (minute - result["min_ts"]) // 60
        assert result["cells"] == [[first, bins[0], 1], [first, bins[1], 2], [first + 1, bins[2], 1]]
        assert result["minutes"] == first + 2
        assert result[max_key] == bins[1]

    queries = [sql for sql in statements if "FROM coverage_samples" in sql]
    assert len(queries) == 2
    for sql in queries:
        plan = conn.execute("EXPLAIN QUERY PLAN " + sql).fetchall()
        assert all("ORDER BY" not in row[3] for row in plan)


def test_heatmap_reuses_finished_hours_and_refreshes_late_writes(tmp_path, monkeypatch):
    monkeypatch.setattr(db_module.config, "DB_PATH", tmp_path / "test.db")
    db = db_module.StatsDB()
    writer = db_module.StatsDB()
    hour = int(datetime.now(timezone.utc).timestamp()) // 3600 * 3600
    sample_ts = hour - 2 * 3600
    writer.write_coverage_tuples([(sample_ts, "AAA001", 0, 10.1, 1000, 80, 0)])

    queries = (db.query_alt_heatmap, db.query_range_heatmap, db.query_signal_heatmap)
    initial = [query() for query in queries]
    statements = []
    conn = db._connect()
    conn.set_trace_callback(statements.append)
    try:
        assert [query() for query in queries] == initial
    finally:
        conn.set_trace_callback(None)

    # The second read queries only the partial oldest and newest hours.
    reads = [sql for sql in statements if "FROM coverage_samples" in sql]
    assert reads
    for sql in reads:
        assert f"ts < {hour - 23 * 3600}" in sql or f"ts >= {hour}" in sql

    # A separate connection replaces an old sample and then adds another to
    # the same minute. Distinct ICAO counting survives both cache refreshes.
    writer.write_coverage([{
        "ts": sample_ts, "icao": "AAA001", "bearing_deg": 0, "range_nm": 20.1,
        "altitude": 2000, "signal": 100, "mlat": 0,
    }])
    writer.write_coverage_tuples([(sample_ts + 1, "AAA001", 0, 20.2, 2000, 100, 0)])
    updated = [query() for query in queries]
    assert all(len(result["cells"]) == 1 and result["cells"][0][2] == 1 for result in updated)
    assert [result["cells"][0][1] for result in updated] == [
        2000, 20, db_module._raw_signal_to_dbfs_bucket(100),
    ]
    assert [query() for query in queries] == updated


def test_receiver_distribution_endpoint_keeps_window_percentiles(tmp_path, monkeypatch):
    import asyncio
    from fastapi import Response
    import history

    monkeypatch.setattr(db_module.config, "DB_PATH", tmp_path / "test.db")
    db = db_module.StatsDB()
    monkeypatch.setattr(history, "stats_db", db)
    now = int(datetime.now(timezone.utc).timestamp())
    with db._connect() as conn:
        conn.executemany("""
            INSERT INTO minute_stats (
                ts, msg_min, msg_max, msg_mean, ac_total, ac_civil, ac_military, signal_avg
            ) VALUES (?, 0, 0, ?, ?, ?, 0, ?)
        """, [
            (now - 2 * 86400, 20, 2, 2, 50),
            (now - 3 * 60, 90, 9, 9, None),
            (now - 2 * 60, 40, 4, 4, 100),
            (now - 60, 60, 6, 6, 180),
        ])

    response = Response()
    result = asyncio.run(history.receiver_distributions(response))

    assert response.headers["Cache-Control"] == "private, max-age=15"
    assert result["msgs"]["1d"] == {
        "n": 3, "mean": 63.33, "p5": 40, "p25": 40, "p50": 60, "p75": 90, "p95": 90,
    }
    assert result["msgs"]["7d"]["p50"] == 40
    assert result["aircraft"]["365d"]["n"] == 4
    assert result["signal"]["1d"]["n"] == 2
    assert result["signal"]["1d"]["p50"] == db_module._raw_signal_to_dbfs(100)


def test_traffic_profile_endpoint_uses_utc_midnight(monkeypatch):
    import asyncio
    import history

    day = datetime(2026, 3, 30, tzinfo=timezone.utc)
    monkeypatch.setattr(history.stats_db, "query_traffic_profile", lambda start: [{"start": start}])
    assert asyncio.run(history.traffic_profile(day.date())) == [{"start": int(day.timestamp())}]
