"""Frame, lifecycle, migration and failure tests, always using disposable SQLite files."""
import asyncio
import sqlite3
import sys
import time
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).parents[1]))
import config


@pytest.fixture
def recorder(tmp_path, monkeypatch):
    monkeypatch.setattr(config, "DB_PATH", tmp_path / "test.sqlite")
    monkeypatch.setattr(config, "INGEST_MODE", "beast")
    import notifications
    from aircraft_state import AircraftState
    from db import StatsDB
    from event_recorder import EventRecorder
    monkeypatch.setattr(notifications, "_any_channel", lambda: False)
    return EventRecorder(AircraftState(), StatsDB())


def frame(state, payload, ts, df=17):
    import pyModeS as pms
    header = {17: "8DABCDEF", 18: "90ABCDEF", 16: "80A00000", 20: "A0000000", 21: "A8000000"}[df]
    msg = header + payload
    parity = pms.crc(msg + "000000") ^ (0 if df in (17, 18) else 0xABCDEF)
    state._decode(bytes.fromhex(msg + f"{parity:06X}"), 100, ts, int(ts * 12000000))


@pytest.mark.parametrize("native", [True, False])
def test_emergency_frames(recorder, native, monkeypatch):
    import aircraft_state
    if native and not aircraft_state._NATIVE_DECODE:
        pytest.skip("Native decoder not installed")
    monkeypatch.setattr(aircraft_state, "_NATIVE_DECODE", native)
    s = recorder.state
    frame(s, "E12AAA00000000", 100)
    candidate, = s.drain_event_updates(100)
    assert (candidate["squawk"], candidate["status"]) == ("7700", "pending")
    assert not s.drain_event_updates(104)
    frame(s, "E12AAA00000000", 105)
    active, = s.drain_event_updates(105)
    assert active["notify"] and active["observations"] == 2
    assert active["event_key"] == candidate["event_key"]
    frame(s, "E1008000000000", 111)
    closed, = s.drain_event_updates(111)
    assert closed["status"] == "cleared" and closed["ts_last"] == 105
    assert closed["next_squawk"] and not closed.get("notify")


def test_stale_observation_never_confirms(recorder):
    s = recorder.state
    frame(s, "E12AAA00000000", 100)
    row, = s.drain_event_updates(165)
    assert row["status"] == "unconfirmed" and row["observations"] == 1
    assert not row.get("notify")


def test_decoders(recorder):
    import acas
    assert acas.decode_df0_sensitivity("00a00000000000") == 5
    assert acas.decode_df16_mv("80a0000030c20000000000000000")["sensitivity_level"] == 5
    for invalid in ("8100000030c20000000000000000", "80a0000031c20000000000000000",
                    "80a0000030c20000000001000000", "bad"):
        assert acas.decode_df16_mv(invalid) is None
    assert acas.decode_bds30("a000000030c20000000000000000")["ra_description"] == "Climb"
    assert acas.decode_ra_payload("e2000020000000")["rat"]


@pytest.mark.parametrize("df", [16, 17, 18, 20, 21])
def test_advisory_channels(recorder, df):
    s = recorder.state
    frame(s, "E1008000000000", 99)
    prefix = "E2" if df in (17, 18) else "30"
    for t in (100, 103, 135):
        frame(s, prefix + "C20000000000", t, df)
    row, = [e for e in s.drain_event_updates(135) if e["kind"] == "acas"]
    assert row["status"] == "active" and row["observations"] == 3
    frame(s, "E2E20000000000", 139)
    frame(s, "E2000020000000", 142)
    closed, = s.drain_event_updates(142)
    assert closed["event_key"] == row["event_key"]
    assert closed["status"] == "cleared" and closed["rat"]
    assert [x["ra_description"] for x in closed["stages"]] == ["Climb", "Descend", "Clear of conflict"]


@pytest.mark.asyncio
async def test_retry_restart_and_tracks(recorder, monkeypatch):
    from aircraft_state import AircraftState
    from event_recorder import EventRecorder
    now = time.time()
    frame(recorder.state, "E12AAA00000000", now - 4)
    fixes = []
    monkeypatch.setattr(recorder.state, "get_positions_snapshot", lambda: fixes)
    for offset in range(-6, 1):
        fixes[:] = [dict(icao=icao, last_pos_ts=now + offset, pos_confident=True,
                        lat=51, lon=-1, altitude=10000) for icao in ("ABCDEF", "123456")]
        recorder._sample_positions()
    db = recorder.db
    original = db.upsert_events
    def uncertain_write(rows):
        original(rows)
        raise sqlite3.OperationalError("busy")
    monkeypatch.setattr(db, "upsert_events", uncertain_write)
    assert not await recorder.flush()
    assert (await recorder.health())["pending_writes"] == 1
    assert db.query_event_summary(1)["squawks"]["7700"] == 0
    frame(recorder.state, "E12AAA00000000", now - 1)
    monkeypatch.setattr(db, "upsert_events", original)
    await recorder.shutdown()
    row, = db.query_squawk_events(1)
    assert row["status"] == "active"
    tracks = db.query_squawk_context(row["id"])["tracks"]
    assert [(p["icao"], p["ts"], p["altitude"]) for p in tracks] == [
        ("ABCDEF", now + offset, 10000) for offset in range(-6, 1)
    ]
    restarted = EventRecorder(AircraftState(), db)
    await restarted.restore()
    frame(restarted.state, "E1008000000000", now)
    restarted.tracks["ABCDEF"] = [(now + 120, 51, -1, 9000), (now + 121, 51, -1, 8975)]
    await restarted.shutdown()
    final, = db.query_squawk_events(1, filter="7700", search="abc")
    assert final["id"] == row["id"] and final["status"] == "cleared"
    assert final["code_change_ts"] == now and final["ts_last"] == now - 1
    assert db.query_squawk_context(final["id"])["tracks"][-1]["ts"] == now + 120
    assert not db.open_events()


@pytest.mark.asyncio
async def test_acas_persistence(recorder):
    now = time.time()
    for ts in (now - 3, now - 2):
        frame(recorder.state, "E2C20000000000", ts)
        assert await recorder.flush()
    db = recorder.db
    assert db.query_acas_stats(1)["corrective"] == 1
    row, = db.query_acas_events(1, 10, filter="corrective")
    assert row["stages"][0]["ra_description"] == "Climb"
    assert db.query_acas_context(row["id"])["event"]["status"] == "active"
    assert db.query_acas_events(1, 10, offset=1) == []


def test_readsb_cache(recorder, monkeypatch):
    monkeypatch.setattr(config, "INGEST_MODE", "readsb")
    now = time.time()
    data = {"hex": "abcdef", "squawk": "7600", "seen": 1, "messages": 8}
    for i in range(5):
        recorder.state.update_from_json([data], now - 5 + i, 20 + i)
    row, = recorder.state.drain_event_updates(now)
    assert row["status"] == "pending" and row["observations"] == 1
    recorder.state.update_from_json([{**data, "emergency": "nordo"}], now, 30)
    row, = recorder.state.drain_event_updates(now)
    assert row["status"] == "active"


def test_distinct_threats_and_expiry(recorder):
    s = recorder.state
    for start, threat in [(100, 0x4076E0), (106, 0x3C648C)]:
        payload = "E2C200" + f"{(1 << 26) | (threat << 2):08X}"
        frame(s, payload, start)
        frame(s, payload, start + 2)
    first, second = s.drain_event_updates(110)
    assert first["status"] == "lost" and second["status"] == "active"
    assert first["event_key"] != second["event_key"]
    expired, = s.drain_event_updates(170)
    assert expired["status"] == "lost" and expired["ts_last"] == 108


def test_code_change_and_lost_signal(recorder):
    from aircraft_state import Aircraft
    ac = Aircraft(icao="ABCDEF", squawk="7000")
    events = recorder.state._events
    for ts, code in [(100, "7500"), (104, "7500"), (112, "7600"), (116, "7600")]:
        events.squawk(ac, code, ts, "DF5")
    old, current = events.drain(120)
    assert old["previous_squawk"] == "7000" and old["next_squawk"] == "7600"
    assert old["ts_last"] == 104 and old["status"] == "cleared"
    assert current["previous_squawk"] == "7500" and current["status"] == "active"
    lost, = events.drain(180)
    assert lost["status"] == "lost" and lost["ts_last"] == 116


def test_migrate_legacy_and_independent_retention(recorder, monkeypatch, tmp_path):
    from db import StatsDB
    path = tmp_path / "legacy.sqlite"
    monkeypatch.setattr(config, "DB_PATH", path)
    monkeypatch.setattr(config, "EVENT_RETENTION_DAYS", 365)
    then = int(time.time()) - 100 * 86400
    with sqlite3.connect(path) as conn:
        conn.execute("""CREATE TABLE squawk_events (id INTEGER PRIMARY KEY, ts INTEGER,
                     ts_last INTEGER, icao TEXT, squawk TEXT, callsign TEXT, altitude INTEGER)""")
        conn.execute("INSERT INTO squawk_events VALUES (12, ?, ?, 'ABCDEF', '7700', NULL, 1000)", (then, then))
    StatsDB()
    db = StatsDB()
    db.prune()
    row, = db.query_squawk_events(365)
    assert row["id"] == 12 and row["status"] == "legacy"
    assert db.query_squawk_events(90) == []
    monkeypatch.setattr(config, "EVENT_RETENTION_DAYS", 90)
    db.prune()
    assert not db.query_squawk_events(365)


@pytest.mark.asyncio
async def test_notifications_sent_once_after_commit(recorder, monkeypatch):
    import notifications
    sent = []
    monkeypatch.setattr(notifications, "notify_emergency_squawk",
                        lambda *args, **kwargs: sent.append(kwargs["event_key"]))
    now = time.time()
    for ts in (now - 5, now - 2, now):
        frame(recorder.state, "E12AAA00000000", ts)
        assert await recorder.flush()
    await recorder.shutdown()
    row, = recorder.db.query_squawk_events(1)
    assert sent == [row["event_key"]]


def test_ra_snippet_uses_fix_times_and_late_threat(recorder, monkeypatch):
    now = time.time()
    fixes = []
    monkeypatch.setattr(recorder.state, "get_positions_snapshot", lambda: fixes)
    for offset in (-121, -120, -2, -1, 0, 1, 120, 121):
        fixes[:] = [
            dict(icao=icao, lat=51, lon=-1, altitude=10000 + offset,
                 last_pos_ts=now + offset, pos_confident=icao != "BAD")
            for icao in ("ABCDEF", "123456", "OTHER", "BAD")
        ]
        recorder._sample_positions()
        recorder._sample_positions()
    assert "BAD" not in recorder.tracks
    row = dict(kind="acas", icao="ABCDEF", ts=now, ts_last=now)
    recorder.windows["test"] = row
    recorder._save_tracks(now)
    row["threat_icao"] = "123456"
    recorder._save_tracks(now + 121)
    assert not recorder.windows and not recorder.cursor
    with sqlite3.connect(config.DB_PATH) as conn:
        points = conn.execute("SELECT icao, ts, altitude FROM event_track_points ORDER BY icao, ts").fetchall()
    assert points == [(icao, now + offset, 10000 + offset)
                      for icao in ("123456", "ABCDEF") for offset in (-120, -2, -1, 0, 1, 120)]
    monkeypatch.setattr(time, "time", lambda: now + 422)
    recorder._sample_positions()
    assert not recorder.tracks


@pytest.mark.asyncio
async def test_ra_sampler_without_clients(recorder, monkeypatch):
    now = time.time()
    calls = []
    def snapshot(*, lock_timeout=None):
        calls.append(now + len(calls))
        return [dict(icao="ABCDEF", last_pos_ts=calls[-1], pos_confident=True,
                     lat=51, lon=-1, altitude=5000)]

    monkeypatch.setattr(recorder.state, "get_positions_snapshot", snapshot)
    recorder.start()
    try:
        async with asyncio.timeout(4):
            while len(recorder.tracks.get("ABCDEF", ())) < 2:
                await asyncio.sleep(.05)
    finally:
        await recorder.shutdown()
    assert recorder.sampler.done()
    assert [p[0] for p in recorder.tracks["ABCDEF"]] == calls


def test_readsb_omitted_emergency_clears_live_state(recorder, monkeypatch):
    monkeypatch.setattr(config, "INGEST_MODE", "readsb")
    state = recorder.state
    now = time.time()
    data = {"hex": "abcdef", "seen": 1, "messages": 8}
    state.update_from_json([{**data, "squawk": "7700", "emergency": "general"}], now - 1, 20)
    assert state.get_aircraft_live("ABCDEF")["emergency"] == "general"
    state.update_from_json([{**data, "squawk": "1200", "messages": 9}], now, 21)
    live = state.get_aircraft_live("ABCDEF")
    assert live["squawk"] == "1200"
    assert live["emergency"] is None



def clock_frame(state, payload, wall, receiver_second, *, epoch=0, df=17):
    """Use real Mode-S bytes while controlling the receiver and wall clocks separately."""
    import pyModeS as pms
    from beast_clock import TICKS_PER_S
    header = {17: "8DABCDEF", 21: "A8000000"}[df]
    msg = header + payload
    crc = pms.crc(msg + "000000") ^ (0 if df == 17 else 0xABCDEF)
    state._decode(bytes.fromhex(msg + f"{crc:06X}"), 100, wall, receiver_second * TICKS_PER_S,
                  timing_ref=(epoch, receiver_second * 1_000_000, receiver_second * TICKS_PER_S))


@pytest.mark.parametrize("native", [True, False])
def test_squawk_receiver_order_drives_confirmation_and_protects_live_event(recorder, monkeypatch, native):
    import aircraft_state
    if native and not aircraft_state._NATIVE_DECODE:
        pytest.skip("Native decoder not installed")
    monkeypatch.setattr(aircraft_state, "_NATIVE_DECODE", native)
    monkeypatch.setattr(aircraft_state.time, "time", lambda: 104)
    s = recorder.state
    emergency = "E12AAA00000000"
    other_code = "E1008000000000"
    clock_frame(s, emergency, 100, 10)
    clock_frame(s, emergency, 99, 11)
    row, = s.drain_event_updates(100)
    assert (row["status"], row["observations"]) == ("pending", 2)
    clock_frame(s, emergency, 99, 13)
    for wall, tick in [(102, 9), (103, 13)]:
        clock_frame(s, other_code, wall, tick)  # a late report, then an exact tick conflict
    row, = s.drain_event_updates(103)
    assert (row["status"], row["observations"], row["ts_last"]) == ("active", 3, 100)
    assert s.get_aircraft_live("ABCDEF")["squawk"] == "7700"
    clock_frame(s, other_code, 98, 14)
    row, = s.drain_event_updates(104)
    assert (row["status"], row["code_change_ts"]) == ("cleared", 100)
    assert s.get_aircraft_live("ABCDEF")["squawk"] != "7700"


def test_acas_late_termination_and_stage_change_cannot_replace_newer_advisory(recorder):
    s = recorder.state
    clock_frame(s, "E2C20000000000", 100, 10)
    clock_frame(s, "E2C20000000000", 99, 12)
    clock_frame(s, "E2E20000000000", 98, 13)
    clock_frame(s, "E2000020000000", 102, 11)
    clock_frame(s, "E2C20000000000", 103, 13)  # conflict at the same receiver tick
    row, = s.drain_event_updates(104)
    assert (row["status"], row["observations"]) == ("active", 3)
    assert [stage["ra_description"] for stage in row["stages"]] == ["Climb", "Descend"]
    clock_frame(s, "E2000020000000", 97, 14)
    row, = s.drain_event_updates(104)
    assert (row["status"], row["rat"], row["observations"]) == ("cleared", True, 4)
    assert all(stage["ts"] == 100 for stage in row["stages"])


def test_ap_advisory_reply_survives_remapping_after_confirmed_address(recorder):
    s = recorder.state
    clock_frame(s, "E1008000000000", 100, 10)
    clock_frame(s, "30C20000000000", 98, 11, df=21)
    clock_frame(s, "30C20000000000", 99, 12, df=21)
    row, = s.drain_event_updates(100)
    assert (row["status"], row["observations"], row["source"]) == ("active", 2, "BDS 3,0")



def test_event_tracks_keep_distinct_receiver_fixes_through_wall_remap(recorder, monkeypatch):
    import aircraft_state as state
    from beast_clock import TICKS_PER_S

    monkeypatch.setattr(time, "time", lambda: 1010)
    receiver = recorder.state
    ac = state.Aircraft("ABCDEF", pos_reliable_even=3, pos_reliable_odd=3)
    receiver._aircraft[ac.icao] = ac
    recorder.windows["remap"] = dict(kind="acas", icao=ac.icao, ts=1000, ts_last=1009)
    for wall, tick, lat in [(1001, 10, 52.0), (998, 13, 52.001), (1001, 18, 52.002)]:
        ref = (0, tick * 1_000_000, tick * TICKS_PER_S)
        assert state._accept_adsb_position(ac, lat, 4, True, True, wall, ref[1], timing_ref=ref)
        # Repeated recorder polls of the same selected fix must not result in
        # additional rows. Persist immediately to exercise the per-event cursor.
        recorder._sample_positions()
        recorder._sample_positions()
        recorder._save_tracks(1010)
    assert [(t, lat) for t, lat, *_ in recorder.tracks[ac.icao]] == [
        (1001, 52.0), (1004, 52.001), (1009, 52.002)
    ]
    with sqlite3.connect(config.DB_PATH) as conn:
        rows = conn.execute("SELECT ts, lat FROM event_track_points ORDER BY ts").fetchall()
    assert rows == [(1001, 52.0), (1004, 52.001), (1009, 52.002)]


def test_hybrid_cached_squawk_does_not_replace_live_beast_code(recorder, monkeypatch):
    import aircraft_state
    monkeypatch.setattr(config, "INGEST_MODE", "hybrid")
    monkeypatch.setattr(aircraft_state.time, "time", lambda: 105)
    s = recorder.state
    clock_frame(s, "E12AAA00000000", 100, 10)
    clock_frame(s, "E12AAA00000000", 99, 13)
    s.update_from_json([{"hex": "ABCDEF", "squawk": "7000", "seen": 0}], 101, 1)
    assert s.get_aircraft_live("ABCDEF")["squawk"] == "7700"
    row, = s.drain_event_updates(101)
    assert row["status"] == "active"
    s.update_from_json([{"hex": "ABCDEF", "squawk": "7000", "seen": 0}], 161, 2)
    assert s.get_aircraft_live("ABCDEF")["squawk"] == "7000"  # display fallback after live expiry


def plain(state, code, ts):
    """One squawk reply without a checksum of its own."""
    from aircraft_state import Aircraft
    ac = state._aircraft.setdefault("ABCDEF", Aircraft(icao="ABCDEF"))
    state._events.squawk(ac, code, ts, "DF5")
    return ac


def test_a_stray_code_changes_nothing(recorder):
    state = recorder.state
    for ts, code in [(100, "7700"), (103, "7700"), (110, "4273"), (111, "7700"), (120, "0106"), (130, "6705")]:
        ac = plain(state, code, ts)
        assert ac.squawk == "7700"
    row, = state._events.drain(131)
    assert row["status"] == "active" and row["observations"] == 3
    assert state._events.counters["stray_squawks"] == 2


def test_a_stray_emergency_code_is_not_even_a_candidate(recorder):
    ac = plain(recorder.state, "2000", 100)
    plain(recorder.state, "7700", 101)
    assert ac.squawk == "2000" and not recorder.state._events.drain(102)


def test_a_repeated_change_counts_from_its_first_report(recorder):
    state = recorder.state
    for ts, code in [(100, "2000"), (110, "7700"), (113, "7700")]:
        ac = plain(state, code, ts)
    row, = state._events.drain(114)
    assert ac.squawk == "7700"
    assert (row["ts"], row["status"], row["previous_squawk"]) == (110, "active", "2000")


def test_a_checked_message_changes_the_code_at_once(recorder):
    now = time.time()
    ac = plain(recorder.state, "2000", now - 5)
    frame(recorder.state, "E12AAA00000000", now)  # TC28/1
    assert ac.squawk != "2000"


def test_a_stray_code_after_a_restart_does_not_end_the_emergency(recorder):
    events = recorder.state._events
    events.restore([dict(kind="squawk", icao="ABCDEF", squawk="7700", status="active", event_key="k", ts=100,
                         ts_last=110, observations=5, source="DF5")], 111)
    ac = plain(recorder.state, "4273", 112)
    assert ac.squawk is None
    plain(recorder.state, "7700", 113)
    row, = events.drain(114)
    assert (row["event_key"], row["status"], row["observations"]) == ("k", "active", 6)


@pytest.mark.parametrize("gap, events", [(61, 1), (1700, 1), (1900, 2)])
def test_the_same_emergency_goes_on_after_a_gap(recorder, gap, events):
    state = recorder.state
    seen = {}
    alerts = 0
    for ts in (100, 103, 103 + gap, 106 + gap):
        plain(state, "7700", ts)
        for row in state._events.drain(ts):
            seen[row["event_key"]] = row
            alerts += bool(row.get("notify"))
    assert len(seen) == alerts == events
    last = list(seen.values())[-1]
    assert last["status"] == "active" and last["ts_last"] == 106 + gap
    assert last.get("next_squawk") is None


def test_an_unconfirmed_code_is_not_continued(recorder):
    state = recorder.state
    plain(state, "7700", 100)
    plain(state, "7700", 200)
    first, second = state._events.drain(201)
    assert first["status"] == "unconfirmed" and second["status"] == "pending"


@pytest.mark.asyncio
async def test_an_emergency_goes_on_across_a_restart(recorder):
    from aircraft_state import AircraftState
    from event_recorder import EventRecorder
    now = time.time()
    for age, code in [(300, "7700"), (297, "7700"), (290, "2000"), (289, "2000")]:
        plain(recorder.state, code, now - age)
    assert await recorder.flush()
    before, = recorder.db.query_squawk_events(1)
    assert before["status"] == "cleared"
    restarted = EventRecorder(AircraftState(), recorder.db)
    await restarted.restore()
    assert not restarted.windows
    plain(restarted.state, "7700", now)
    assert await restarted.flush()
    after, = recorder.db.query_squawk_events(1)
    assert (after["id"], after["status"], after["ts"]) == (before["id"], "active", before["ts"])
    assert after["next_squawk"] is None


def test_stored_repeats_are_joined_once(recorder):
    from db import StatsDB
    db = recorder.db
    now = int(time.time()) - 9000

    def event(key, start, end, status="cleared", **more):
        return dict(dict(kind="squawk", event_key=key, icao="ABCDEF", squawk="7700", ts=now + start, ts_last=now + end,
                         status=status, source="DF5", observations=3), **more)

    db.upsert_events([
        event("a", 0, 50, previous_squawk="2000", next_squawk="4273", callsign="TEST1", code_change_ts=now + 51),
        event("b", 52, 90, source="TC28/1, DF5", next_squawk="0106", altitude=900),
        event("c", 95, 96, status="unconfirmed"),
        event("d", 100, 140, status="lost", altitude=700),
        event("e", 100, 140, icao="123456"),
        event("f", 150, 160, squawk="7600"),
        event("g", 140 + 1801, 2000),
    ])
    db.write_event_tracks([(key, "ABCDEF", now + ts, 1, 2, 3) for key, ts in (("a", 1), ("a", 60), ("b", 60), ("d", 120))])
    db = StatsDB()
    StatsDB()
    rows = {row["event_key"]: row for row in db.query_squawk_events(1)}
    assert set(rows) == {"a", "c", "e", "f", "g"}
    one = rows["a"]
    assert (one["ts"], one["ts_last"], one["status"], one["observations"]) == (now, now + 140, "lost", 9)
    assert (one["previous_squawk"], one["next_squawk"], one["code_change_ts"]) == ("2000", None, None)
    assert (one["source"], one["callsign"], one["altitude"]) == ("DF5, TC28/1", "TEST1", 700)
    assert [t["ts"] - now for t in db.query_squawk_context(one["id"])["tracks"]] == [1, 60, 120]


def test_the_page_can_ask_for_a_time_and_for_changes(recorder, monkeypatch):
    import db as database
    db = recorder.db
    clock = time.time()
    row = dict(kind="squawk", icao="ABCDEF", squawk="7700", status="lost", source="DF5", observations=2)
    monkeypatch.setattr(database.time, "time", lambda: clock)
    db.upsert_events([row | dict(event_key=k, ts=clock - age, ts_last=clock - age) for k, age in (("old", 900), ("new", 100))])
    assert [r["event_key"] for r in db.query_squawk_events(1, start=clock - 1000, end=clock - 500)] == ["old"]
    stamp = max(r["updated_ts"] for r in db.query_squawk_events(1))
    clock += 20
    db.upsert_events([row | dict(event_key="old", ts=clock - 920, ts_last=clock - 900, status="cleared")])
    changed, = db.query_squawk_events(1, since=stamp + 1)
    assert changed["event_key"] == "old" and changed["updated_ts"] == clock
