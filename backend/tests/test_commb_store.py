"""Comm-B persistence, restart boundaries and aggregate-only HTTP responses."""
import asyncio
import json
import sqlite3
import time
from datetime import datetime, timezone

import pytest
from fastapi import FastAPI

import commb_api
import commb_store
import config
from commb_metrics import CommBMetrics, Minute
from commb_store import DAY
from db import StatsDB

TODAY = 20700 * DAY
DATE = datetime.fromtimestamp(TODAY, timezone.utc).date().isoformat()
BDS20 = 1 << 17
BDS60 = 1


@pytest.fixture
def db(monkeypatch, tmp_path):
    monkeypatch.setattr(config, "DB_PATH", tmp_path / "commb.db")
    monkeypatch.setattr(config, "COMMB_DIAGNOSTICS", True)
    monkeypatch.setattr(config, "INGEST_MODE", "beast")
    monkeypatch.setattr(time, "time", lambda: TODAY + 3600)
    return StatsDB()


def save(store, *minutes):
    collector = CommBMetrics(True)
    for minute in minutes:
        collector.current = minute
        collector.close(minute.ts, minute.elapsed)
    store.flush(collector)
    assert collector.peek() is None


def test_census_heard_first_then_changed_and_repeated_across_restart(db):
    store = db.commb
    first = Minute(TODAY, 60, addresses={
        1: [0, 0, 0, BDS20], 2: [1, BDS60, BDS60, 0], 3: [0, 0, 0, BDS60],
    })
    save(store, first)
    before = store.census(TODAY, store.revision)
    assert before["rows"][6]["heard_without_report"] == 1
    second = Minute(TODAY + 60, 60, addresses={
        1: [1, BDS20, BDS20, 0], 2: [1, 0, 0, BDS60], 3: [0, 0, 0, BDS60],
    })
    save(store, second)
    census = store.census(TODAY, store.revision)
    assert before["rows"][6]["heard_without_report"] == 1  # earlier cache entry is unchanged
    assert census["addresses"] == 3 and census["with_report"] == 2
    assert census["reports"] == 3 and census["repeated"] == 1 and census["changed"] == 1
    assert census["rows"][6]["both"] == 1 and census["rows"][6]["heard_without_report"] == 0
    assert census["rows"][23] == dict(bit=24, comparable=True, advertised=1, changed=1,
                                      heard=1, both=1, heard_without_report=1)
    assert census["rows"][0]["heard"] is None
    reopened = StatsDB().commb
    assert reopened.census(TODAY, reopened.revision) == census
    save(reopened, Minute(TODAY + 120, 60, addresses={1: [0, 0, 0, BDS60]}))
    row = reopened.census(TODAY, reopened.revision)["rows"][23]
    assert row["heard"] == 2 and row["both"] == 1


def test_every_bit_and_address_limit(db, monkeypatch):
    monkeypatch.setattr(commb_store, "MAX_ADDRESSES", 24)
    addresses = {i: [1, 1 << i, 1 << i, 0] for i in range(24)}
    save(db.commb, Minute(TODAY, 60, addresses=addresses),
         Minute(TODAY + 60, 60, addresses={88: [0]*4, 1: [1, 0, 0, 0]}))
    data = db.commb.census(TODAY, db.commb.revision)
    assert data["overflow"] and data["addresses"] == 24
    assert data["reports"] == 25 and data["changed"] == 1
    assert [r["advertised"] for r in data["rows"]] == [1]*24
    assert [r["bit"] for r in data["rows"] if r["changed"]] == [23]
    assert {r["bit"] for r in data["rows"] if r["comparable"]} == {7, 9, 13, 16, 24}


def test_rollback_retry_after_commit_and_restart_partial_minutes(db):
    conn = db._connect()
    conn.execute("""CREATE TRIGGER fail BEFORE INSERT ON commb_days BEGIN
                    SELECT RAISE(ABORT, 'failed write'); END""")
    collector = CommBMetrics(True)
    minute = Minute(TODAY, 18, addresses={1: [1, 1, 1, 1]})
    minute.by_df[20].outcomes[3] = 2
    minute.by_df[20].pairs[(2, 4)] = [2, 2]
    collector.current = minute
    collector.close(TODAY, 18)
    with pytest.raises(sqlite3.IntegrityError):
        db.commb.flush(collector)
    assert collector.peek() is minute
    for table in ("commb_minutes", "commb_current", "commb_days"):
        assert conn.execute(f"SELECT COUNT(*) FROM {table}").fetchone()[0] == 0
    conn.execute("DROP TRIGGER fail")
    db.commb.flush(collector)
    save(db.commb, minute)  # commit succeeded, acknowledgement was lost
    assert db.commb.census(TODAY, db.commb.revision)["reports"] == 1
    restarted = StatsDB().commb
    minute.elapsed = 30
    save(restarted, minute)
    result = restarted.history(TODAY, TODAY + 60, 60, None, restarted.revision)
    assert result["elapsed"] == 48
    assert result["bins"][0]["pairs"] == [[2, 4, 4, 4]]
    assert result["bins"][0]["outcomes"][3] == 4
    assert restarted.census(TODAY, restarted.revision)["reports"] == 2


def test_rollover_pruning_and_shutdown(db):
    save(db.commb, Minute(TODAY - 30*DAY, 60), Minute(TODAY - 60, 60, addresses={1: [0]*4}),
         Minute(TODAY, 60, addresses={2: [0]*4}))
    conn = db._connect()
    assert [tuple(r) for r in conn.execute("SELECT day, addr FROM commb_current")] == [(TODAY, 2)]
    assert db.commb.census(TODAY - DAY, db.commb.revision)["addresses"] == 1
    with conn:
        commb_store.prune(conn)
    assert [r[0] for r in conn.execute("SELECT day FROM commb_days ORDER BY day")] == [TODAY - DAY, TODAY]
    assert conn.execute("SELECT COUNT(*) FROM commb_minutes").fetchone()[0] == 4
    collector = CommBMetrics(True)
    for i in range(1, 6):
        collector.close(TODAY + 60 * i, 60)
    collector.reset(TODAY + 3590)
    db.commb.flush(collector, shutdown=True)
    assert collector.lost_minutes == 0
    assert db.commb.census(TODAY, db.commb.revision)["elapsed"] == 371


def get(app, url, status=200):
    path, _, query = url.partition("?")
    sent = []

    async def send(message):
        sent.append(message)

    async def receive():
        return {"type": "http.request", "body": b"", "more_body": False}

    scope = dict(type="http", method="GET", path=path, root_path="", query_string=query.encode(), headers=[])
    asyncio.run(app(scope, receive, send))
    assert sent[0]["status"] == status
    return json.loads(sent[1]["body"])


def test_http_gaps_weighted_counts_cached_history_and_disabled_collection(db, monkeypatch):
    app = FastAPI()
    collector = CommBMetrics(True)
    app.include_router(commb_api.make_router(db.commb, collector))
    assert get(app, "/api/commb")["through"] is None
    minute = Minute(TODAY, 40, addresses={0xABCDEF: [1, 1, 1, 1]})
    minute.by_df[20].missing = 1
    minute.by_df[20].outcomes[5] = 10
    minute.by_df[20].wins[1] = 10
    minute.by_df[21].outcomes[4] = 4
    minute.by_df[21].wins[3] = 4
    minute.by_df[21].pairs[(2, 4)] = [4, 0]
    save(db.commb, minute, Minute(TODAY + 120, 60))
    data = get(app, "/api/commb?df=all")
    assert len(data["bins"]) == 60 and data["step"] == 60 and data["partial"]
    assert data["elapsed"] == 100 and data["through"] == TODAY + 180
    assert data["df_totals"] == {"20": 11, "21": 4}
    assert [b["elapsed"] for b in data["bins"][:3]] == [40, 0, 60]
    assert data["bins"][0]["outcomes"] == [0, 0, 0, 0, 4, 10]
    only = get(app, "/api/commb?df=21&range=6h")
    assert only["missing"] == 0 and len(only["bins"]) == 72
    assert only["bins"][-12]["pairs"] == [[2, 4, 4, 0]]
    assert only["bins"][-12]["elapsed"] == 100
    assert len(get(app, "/api/commb?range=24h")["bins"]) == 96
    assert len(get(app, f"/api/commb?day={DATE}")["bins"]) == 4
    monkeypatch.setattr(config, "INGEST_MODE", "readsb")
    census = get(app, f"/api/commb/capabilities?day={DATE}")
    assert census["status"] == "summary_only" and not census["available"]
    assert census["addresses"] == 1 and census["missing"] == 1 and census["partial"]
    assert str(0xABCDEF) not in json.dumps(census)
    monkeypatch.setattr(config, "INGEST_MODE", "beast")
    monkeypatch.setattr(config, "COMMB_DIAGNOSTICS", False)
    assert get(app, "/api/commb")["status"] == "disabled"
    for query in ("day=bad", "day=2100-01-01", "day=2020-01-01", "range=7d",
                  f"day={DATE}&range=1h", "df=17"):
        get(app, "/api/commb?" + query, 422)


def test_disabled_collection_releases_working_addresses_without_a_new_minute(db, monkeypatch):
    save(db.commb, Minute(TODAY, 60, addresses={1: [1, 1, 1, 0]}))
    monkeypatch.setattr(config, "COMMB_DIAGNOSTICS", False)
    monkeypatch.setattr(time, "time", lambda: TODAY + DAY)
    with db._connect() as conn:
        commb_store.prune(conn)
        assert conn.execute("SELECT COUNT(*) FROM commb_current").fetchone()[0] == 0
    assert db.commb.census(TODAY, db.commb.revision)["addresses"] == 1
