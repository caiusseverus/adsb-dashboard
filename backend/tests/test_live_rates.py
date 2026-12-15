import asyncio

import pytest
from fastapi import HTTPException

import db
import history


def test_live_rates_returns_two_bounded_windows_and_preserves_gaps(tmp_path, monkeypatch):
    monkeypatch.setattr(db.config, "DB_PATH", tmp_path / "live.db")
    store = db.StatsDB()
    monkeypatch.setattr(history, "stats_db", store)
    end = 3000
    with store._connect() as conn:
        conn.executemany("""
            INSERT INTO minute_stats (ts, msg_min, msg_max, msg_mean, ac_total, ac_civil, ac_military)
            VALUES (?, 0, 120, 55.5, 12, 10, 2)
        """, [((end - offset - gap) * 60,) for offset in (0, 1440) for gap in (0, 1, 15, 16)])
    rows = asyncio.run(history.live_rates(end, 15))
    assert [row["minute"] for row in rows] == [1545, 1559, 2985, 2999]
    assert rows[-1] == dict(minute=2999, min=0, max=120, mean=55.5, ac_total=12, ac_military=2)
    assert len(asyncio.run(history.live_rates(end, 1440))) == 7
    with pytest.raises(HTTPException) as error:
        asyncio.run(history.live_rates(end, 1441))
    assert error.value.status_code == 422
