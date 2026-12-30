"""Receiver telemetry must preserve source, missing-data and wall-clock boundaries."""
import json
import time

import pytest

import aircraft_state as state
import config
import readsb_stats
from signal_utils import raw_signal_to_dbfs


@pytest.fixture
def clock(monkeypatch):
    wall = [1200.0]
    monkeypatch.setattr(time, "time", lambda: wall[0])
    monkeypatch.setattr(config, "INGEST_MODE", "beast")
    monkeypatch.setattr(config, "POS_FRESH_S", 15)
    return wall


def frame(signal=25, timestamp=12000):
    return {"raw": bytes.fromhex("5D40621D4F94D0"), "signal": signal, "timestamp": timestamp}


@pytest.mark.parametrize("native", [True, False])
def test_local_receiver_window_excludes_forwarded_and_synthetic_frames(clock, monkeypatch, native):
    if native and not state._NATIVE_DECODE:
        pytest.skip("native decoder unavailable")
    monkeypatch.setattr(state, "_NATIVE_DECODE", native)
    receiver = state.AircraftState()
    invalid = {"raw": b"bad"}
    receiver.process_messages_batch([
        (frame(), None), (frame(255), None), (frame(0), None), (invalid, None),
        (frame(200, state._MLAT_TS_MARKER), None),
        (frame(200, state._MLAT_TS_MARKER), "network"),
        (frame(200), "network"), (invalid, "network"),
    ])
    clock[0] += 1
    snapshot = receiver.get_snapshot(mode="thin")
    live = snapshot["receiver"]
    assert snapshot["msg_per_sec"] == 8
    assert live["window_s"] == 1
    assert live["local_input"] == 4
    assert live["synthetic_input"] == live["forwarded_input"] == 2
    assert live["accepted"] == 3 and live["df_counts"] == {"11": 3}
    assert live["rejected"] == 1 and live["rejected_reasons"] == {"invalid_length": 1}
    assert live["signal_samples"] == 2
    assert live["signal_p10_dbfs"] == live["signal_p50_dbfs"] == raw_signal_to_dbfs(25)
    assert live["signal_p90_dbfs"] == 0
    assert live["strong_pct"] == 50
    assert live["last_message_age_s"] == 1
    clock[0] = 1260
    live = receiver.get_snapshot()["receiver"]
    assert live["window_s"] == 60 and live["df_counts"] == {"11": 3}
    clock[0] += 1
    receiver.process_message(frame(timestamp=state._MLAT_TS_MARKER), "network")
    live = receiver.get_snapshot()["receiver"]
    assert live["df_counts"] == {} and live["last_message_age_s"] == 61
    assert live["signal_p50_dbfs"] is None
    sample, = receiver.receiver_minutes(0)
    assert sample["msgs"] == 4 / 60 and sample["df11"] == 3 / 60
    assert sample["mlat"] == 2 / 60 and sample["rejected"] == 25


def test_silent_seconds_decay_rates_and_do_not_replay_counts(clock):
    receiver = state.AircraftState()
    receiver.receiver.drops = 2
    receiver.process_messages_batch([(frame(), None)] * 60)
    clock[0] += 10
    assert receiver.get_snapshot()["msg_per_sec"] == 6
    clock[0] += 1
    assert receiver.get_snapshot()["msg_per_sec"] == 0
    clock[0] = 1320
    receiver.process_message(frame())
    history = receiver.get_snapshot()["rate_history"]
    assert [(r["minute"], r["mean"]) for r in history] == [(20, 1), (21, 0), (22, 0)]
    assert [r["drops"] for r in receiver.receiver_minutes(0)] == [2, 0]
    assert [r["msgs"] for r in receiver.receiver_minutes(1200)] == [0]
    clock[0] += 1
    assert receiver.get_snapshot()["receiver"]["local_input"] == 1


def test_readsb_does_not_invent_beast_counts_or_count_cached_fixes(clock, monkeypatch):
    monkeypatch.setattr(config, "INGEST_MODE", "readsb")
    receiver = state.AircraftState()
    ac = dict(hex="40621D", type="adsb_icao", lat=52, lon=1)
    receiver.update_from_json([ac], clock[0], 500)
    clock[0] += 1
    receiver.update_from_json([{**ac, "seen_pos": 1}], clock[0], 560)
    clock[0] += 1
    live = receiver.get_snapshot()["receiver"]
    assert live["local_input"] is None and live["df_counts"] is None
    assert live["fresh_adsb"] == 1 and live["position_age_p95_s"] == 2
    assert live["last_message_age_s"] == 1
    assert live["gaps"] == 0 and live["first_fix_p50_s"] == 0
    clock[0] += 15
    assert receiver.get_snapshot()["receiver"]["stale_positions"] == 1
    receiver.update_from_json([{**ac, "type": "mlat"}], clock[0], 570)
    clock[0] += 1
    live = receiver.get_snapshot()["receiver"]
    assert live["gaps"] == live["fallbacks"] == live["fresh_mlat"] == 1
    assert live["fresh_adsb"] == 0 and live["range_p95_nm"] is None


def test_health_uses_stats_timestamp_and_distinguishes_unknowns(clock, monkeypatch, tmp_path):
    stats = tmp_path / "stats.json"
    stats.write_text(json.dumps({"last1min": {"end": 1000, "local": {
        "noise": -28, "gain_db": 20, "samples_dropped": 5, "accepted": [200, 5]},
        "cpr": {"global_ok": 170, "global_bad": 3}}}))
    result = readsb_stats._collect(str(stats), str(tmp_path / "missing"))
    monkeypatch.setattr(readsb_stats, "_latest", result)
    assert readsb_stats.get_latest()["age_s"] == 200
    assert result["noise_dbfs"] == -28 and result["gain_db"] == 20
    assert result["total_accepted"] == 205 and result["samples_dropped"] == 5
    assert result["cpr_global_bad"] == 3 and result["cpr_global_ok"] == 170
    assert readsb_stats._parse_readsb_stats({})["total_accepted"] is None


def test_receiver_minute_written_with_matching_sdr_data(clock, monkeypatch, tmp_path):
    import main
    from db import StatsDB
    monkeypatch.setattr(config, "DB_PATH", tmp_path / "metrics.db")
    db = StatsDB()
    receiver = state.AircraftState()
    monkeypatch.setattr(main, "state", receiver)
    monkeypatch.setattr(main, "stats_db", db)
    monkeypatch.setattr(main, "_receiver_written_ts", -1)
    monkeypatch.setattr(main, "_readsb_saved", {})
    monkeypatch.setattr(readsb_stats, "_windows", [(1200, {"noise_dbfs": -32})])
    receiver.process_message(frame())
    clock[0] += 120
    db.write_minute(receiver.get_snapshot())
    main._write_receiver_minutes()
    main._write_receiver_minutes()
    with db._connect() as conn:
        rows = conn.execute("SELECT ts, noise, df11 FROM receiver_minutes ORDER BY ts").fetchall()
        assert [tuple(r) for r in rows] == [(1200, -32, 1/60), (1260, None, 0)]
        assert conn.execute("SELECT noise_dbfs FROM minute_stats WHERE ts=1200").fetchone()[0] == -32


def test_late_hardware_and_airspy_counts_are_safe_for_websocket(clock, monkeypatch, tmp_path):
    import main
    from db import StatsDB
    monkeypatch.setattr(config, "DB_PATH", tmp_path / "late.db")
    monkeypatch.setattr(config, "READSB_STATS_ENABLED", True)
    store = StatsDB()
    receiver = state.AircraftState()
    monkeypatch.setattr(main, "state", receiver)
    monkeypatch.setattr(main, "stats_db", store)
    monkeypatch.setattr(main, "_receiver_written_ts", -1)
    monkeypatch.setattr(main, "_readsb_saved", {})
    monkeypatch.setattr(readsb_stats, "_windows", [])
    receiver.process_message(frame())
    clock[0] += 60
    store.write_minute(receiver.get_snapshot())
    main._write_receiver_minutes()
    readsb_stats._windows.append((1200, {"noise_dbfs": -34}))
    main._write_receiver_minutes()
    with store._connect() as conn:
        assert conn.execute("SELECT noise FROM receiver_minutes WHERE ts=1200").fetchone()[0] == -34
    monkeypatch.setattr(readsb_stats, "_latest", {"ts": 1240, "airspy_df_counts": {17: 27}})
    receiver.receiver_runtime = main._receiver_runtime
    payload = json.loads(main._json_dumps(receiver.get_snapshot()))
    assert payload["receiver"]["stats"]["age_s"] == 20
    assert readsb_stats.get_latest()["airspy_df_counts"][17] == 27


def test_quality_partial_minute_and_source_boundaries(clock, monkeypatch):
    clock[0] += 40
    receiver = state.AircraftState()
    assert receiver.receiver.completed_quality is None
    receiver.process_messages_batch([
        (frame(), None), (frame(255), None), (frame(0), None), ({"raw": b"bad"}, None),
        (frame(200, state._MLAT_TS_MARKER), None), (frame(200, state._UAT_TS_MARKER), None),
        (frame(200), "network"),
    ])
    clock[0] = 1260
    snapshot = receiver.get_snapshot()
    assert snapshot["receiver"]["signal_samples"] == 2
    assert "bins" not in snapshot["receiver"]
    q = receiver.receiver.completed_quality
    assert q["elapsed"] == 20 and q["ts"] == 1200
    assert q["signal_measured"] == q["signal_levels"] == sum(q["bins"]) == 3
    assert q["signal_missing"] == q["signal_zero"] == q["signal_max"] == 1
    receiver.process_message(frame(25))
    assert q["bins"][25] == 1
    receiver._align_chart_wall(1260, 1, 1260)
    receiver._align_chart_wall(1201, 2, 1201)
    assert receiver.receiver.completed_quality is None
    assert not any(receiver.receiver.quality.bins)
    clock[0] = 1260
    receiver.get_snapshot()
    assert receiver.receiver.completed_quality is None  # repeated minute
    monkeypatch.setattr(config, "INGEST_MODE", "readsb")
    clock[0] += 60
    receiver.get_snapshot()
    assert not receiver.receiver.completed_quality["available"]
    assert "signal_measured" not in receiver.receiver_minutes(1200)[0]


@pytest.mark.parametrize("values, measured, levels, peak", [
    ([None, -1, 256, True, "3", 2.5], 0, 0, 0),
    ([0]*4, 4, 1, 4), ([255]*4, 4, 1, 4), ([7]*4, 4, 1, 4),
    ([2, 6, 10, 14, 14], 5, 4, 2),
])
def test_quality_counts_rejections(clock, values, measured, levels, peak):
    receiver = state.AircraftState()
    receiver.process_messages_batch([({"raw": b"bad", "signal": v}, None) for v in values])
    clock[0] += 60
    receiver.get_snapshot()
    q = receiver.receiver.completed_quality
    assert q["signal_missing"] == len(values) - measured
    assert (q["signal_measured"], q["signal_levels"], q["signal_dominant"]) == (measured, levels, peak)


def test_quality_suspension_gap_and_native_unavailable(clock, monkeypatch):
    monkeypatch.setattr(state, "_NATIVE_DECODE", False)
    monkeypatch.setattr(config, "INGEST_MODE", "hybrid")
    receiver = state.AircraftState()
    receiver.process_message(frame())
    clock[0] = 5000
    receiver.process_message(frame(0))
    assert receiver.receiver.completed_quality is None
    assert all("signal_measured" not in m for m in receiver.receiver_minutes(0))
    clock[0] = 5040
    receiver.get_snapshot()
    q = receiver.receiver.completed_quality
    assert q["elapsed"] == 40 and q["signal_measured"] == q["signal_zero"] == 1
    assert not q["altitude_available"] and q["alt100"] is None and q["formats"] is None
