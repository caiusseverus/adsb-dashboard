from datetime import datetime, timezone

import db as db_module


def test_receiver_coverage_queries_use_indexed_utc_day_bounds(tmp_path, monkeypatch):
    class FixedDate(datetime):
        @classmethod
        def now(cls, tz=None):
            return cls(2026, 3, 29, tzinfo=tz)

    monkeypatch.setattr(db_module, "datetime", FixedDate)
    monkeypatch.setattr(db_module.config, "DB_PATH", tmp_path / "test.db")
    db = db_module.StatsDB()
    conn = db._connect()
    midnight = int(datetime(2026, 3, 29, tzinfo=timezone.utc).timestamp())
    with conn:
        conn.executemany(
            "INSERT INTO coverage_samples (ts, icao, bearing_deg, range_nm) VALUES (?, 'ABC123', 0, ?)",
            [(midnight - 1, 100), (midnight, 10), (midnight + 86399, 20), (midnight + 86400, 200)],
        )
        conn.execute("INSERT INTO coverage_daily_polar VALUES ('2026-03-28', 0, 0, 3)")
        conn.execute("INSERT INTO coverage_daily_range_hist VALUES ('2026-03-28', 0, 2, 3)")

    statements = []
    conn.set_trace_callback(statements.append)
    try:
        polar = db.query_polar_bins(days=2)
        percentiles = db.query_range_percentiles(days=2)
    finally:
        conn.set_trace_callback(None)

    assert polar["bins"] == [{"b": 0, "r": 0, "count": 5}]
    sector = {"bearing": 0.0, "p50": 12.5, "p90": 22.5, "p95": 22.5, "count": 5}
    assert len(percentiles) == 37
    assert percentiles[0] == sector
    assert percentiles[-1] == {**sector, "bearing": 360.0}
    assert percentiles[1] == {"bearing": 10.0, "p50": None, "p90": None, "p95": None, "count": 0}

    raw_queries = [sql for sql in statements if "FROM coverage_samples" in sql]
    assert len(raw_queries) == 2
    for sql in raw_queries:
        plan = conn.execute("EXPLAIN QUERY PLAN " + sql).fetchall()
        assert any("SEARCH coverage_samples" in row[3] and "(ts>? AND ts<?)" in row[3] for row in plan)
