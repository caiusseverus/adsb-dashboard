import os
import sys

import config

sys.path.insert(0, os.path.dirname(os.path.dirname(__file__)))

import aircraft_state as state_module
from aircraft_state import AircraftState


def test_hybrid_mode_uses_beast_messages_for_live_totals(monkeypatch):
    monkeypatch.setattr(config, "INGEST_MODE", "hybrid")

    state = AircraftState()
    monkeypatch.setattr(state, "_decode", lambda *args, **kwargs: None)

    state.process_message({"raw": b"\x8d", "signal": 0, "timestamp": 123})
    snapshot = state.get_snapshot()
    assert snapshot["total_messages"] == 1

    state.update_from_json([], now=1_000.0, total_messages=10_000)
    snapshot = state.get_snapshot()
    assert snapshot["total_messages"] == 1

    state.process_message({"raw": b"\x8d", "signal": 0, "timestamp": 124})
    snapshot = state.get_snapshot()
    assert snapshot["total_messages"] == 2


def test_readsb_mode_still_uses_aircraft_json_message_deltas(monkeypatch):
    monkeypatch.setattr(config, "INGEST_MODE", "readsb")

    state = AircraftState()

    state.update_from_json([], now=1_000.0, total_messages=10_000)
    snapshot = state.get_snapshot()
    assert snapshot["total_messages"] == 0

    state.update_from_json([], now=1_001.0, total_messages=10_280)
    snapshot = state.get_snapshot()
    assert snapshot["total_messages"] == 280


def test_process_messages_batch_records_phase_timing(monkeypatch):
    monkeypatch.setattr(config, "INGEST_MODE", "beast")

    state_module.decoder_phase_timings.clear()
    state = AircraftState()
    monkeypatch.setattr(
        state,
        "_predecode_native_batch",
        lambda messages: [{"df": 17, "addr": 0xABC123, "correctedbits": 0} for _ in messages],
    )
    monkeypatch.setattr(state, "_decode", lambda *args, **kwargs: None)

    state.process_messages_batch([
        ({"raw": b"\x8d" + b"\x00" * 13, "signal": 11, "timestamp": 123}, None),
        ({"raw": b"\x8d" + b"\x00" * 13, "signal": 12, "timestamp": 124}, None),
    ])

    sample = state_module.decoder_phase_timings[-1]
    assert sample["batch_size"] == 2
    assert sample["predecode_wall_ms"] >= 0
    assert sample["predecode_cpu_ms"] >= 0
    assert sample["lock_wait_ms"] >= 0
    assert sample["apply_wall_ms"] >= 0
    assert sample["apply_cpu_ms"] >= 0
    assert sample["total_wall_ms"] >= sample["apply_wall_ms"]


def test_delayed_beast_batch_repairs_closed_minute(monkeypatch):
    monkeypatch.setattr(config, "INGEST_MODE", "hybrid")
    clock = [1258.0]
    monkeypatch.setattr(state_module.time, "time", lambda: clock[0])
    state = AircraftState()

    def batch(start, end):
        state.process_messages_batch([
            ({"raw": b"\x8d", "timestamp": 1 + i * 4000}, None)
            for i in range(start, end)
        ])

    batch(0, 1)
    clock[0] = 1258.9999
    batch(1, 3000)
    clock[0] = 1260.9999
    state.get_snapshot()
    batch(3000, 9000)
    clock[0] = 1261.0
    snapshot = state.get_snapshot()
    assert snapshot["total_messages"] == 9000
    assert snapshot["msg_per_sec"] == 3000
    for row in snapshot["rate_history"]:
        assert row["min"] == row["max"] == row["mean"] == 3000


def test_readsb_skipped_snapshot_and_reset(monkeypatch):
    monkeypatch.setattr(config, "INGEST_MODE", "readsb")
    clock = [1259.0]
    monkeypatch.setattr(state_module.time, "time", lambda: clock[0])
    state = AircraftState()
    state.update_from_json([], clock[0], 10000)
    clock[0] += 2
    state.get_snapshot()
    state.update_from_json([], clock[0], 16000)
    snapshot = state.get_snapshot()
    assert snapshot["msg_per_sec"] == 3000
    assert [row["mean"] for row in snapshot["rate_history"]] == [3000, 3000]
    state.update_from_json([], clock[0], 10)
    clock[0] += 1
    state.update_from_json([], clock[0], 3010)
    assert state.get_snapshot()["total_messages"] == 9000


def test_readsb_fractional_polls_and_silence(monkeypatch):
    monkeypatch.setattr(config, "INGEST_MODE", "readsb")
    clock = [1200.0]
    monkeypatch.setattr(state_module.time, "time", lambda: clock[0])
    state = AircraftState()
    state.update_from_json([], clock[0], 100)
    clock[0] += 10.25
    state.update_from_json([], clock[0], 30850)
    clock[0] += 2
    assert state.get_snapshot()["msg_per_sec"] == 3000
    state.update_from_json([], clock[0], 36850)
    assert state.get_snapshot()["msg_per_sec"] == 3000
    assert sum(state._sec_counts.values()) == 36750
    clock[0] += 11
    assert state.get_snapshot()["msg_per_sec"] == 0
