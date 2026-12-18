"""Receiver intervals, subscriber wall time and process uptime are separate."""
import pytest

import aircraft_state as state
from beast_clock import TICKS_PER_S

IDENT = bytes.fromhex("8D4840D6202CC371C32CE0576098")


@pytest.mark.parametrize("native", [False, True], ids=["python", "native"])
@pytest.mark.parametrize("wall_step", [120, -120], ids=["forward", "backward"])
def test_live_beast_survives_wall_step_without_reordering_chart(monkeypatch, native, wall_step):
    if native and not state._NATIVE_DECODE:
        pytest.skip("native decoder unavailable")
    monkeypatch.setattr(state, "_NATIVE_DECODE", native)
    monkeypatch.setattr(state.config, "INGEST_MODE", "beast")
    clocks = [1000.0, 100.0]
    monkeypatch.setattr(state.time, "time", lambda: clocks[0])
    monkeypatch.setattr(state.time, "monotonic", lambda: clocks[1])
    receiver = state.AircraftState(aircraft_timeout=60)

    def ingest(second):
        ticks = (second + 1) * TICKS_PER_S
        frame = dict(timestamp=ticks, signal=50, raw=IDENT, read_end_ticks=ticks,
                     received_mono=clocks[1], received_wall=clocks[0])
        receiver.process_messages_batch([(frame, None)])

    for second in range(80):
        clocks[:] = [1000.0 + second, 100.0 + second]
        ingest(second)
    assert receiver.get_snapshot()["msg_per_sec"] == 1
    completed_minutes = {r["ts"]: r for r in receiver.receiver_minutes(0)}

    for second in range(80, 100):
        clocks[:] = [1000.0 + second + wall_step, 100.0 + second]
        ingest(second)
    current = receiver.get_snapshot()
    assert receiver.get_beast_decode_stats()["accepted"] == 100
    assert receiver.radar_clock_generation()[1] == 0
    assert current["msg_per_sec"] == 1
    assert current["receiver"]["last_message_age_s"] <= 1
    assert abs(current["aircraft"][0]["age"]) <= 1
    assert current["rate_history"][-1]["minute"] == int(clocks[0] // 60)
    minute_labels = [r["minute"] for r in current["rate_history"]]
    assert minute_labels == sorted(set(minute_labels))
    assert all(row in receiver.receiver_minutes(0) for row in completed_minutes.values())
    assert not receiver.expire_aircraft()

    # A quiet receiver really does go stale, independent of another wall step.
    clocks[:] = [clocks[0] - 120, clocks[1] + 61]
    assert receiver.get_snapshot()["receiver"]["last_message_age_s"] >= 61
    assert [a.icao for a in receiver.expire_aircraft()] == ["4840D6"]


@pytest.mark.parametrize("wall_step", [120, -120])
def test_receipt_silence_expires_aircraft_and_icao_on_process_clock(monkeypatch, wall_step):
    monkeypatch.setattr(state.config, "INGEST_MODE", "beast")
    clocks = [1000.0, 100.0]
    monkeypatch.setattr(state.time, "time", lambda: clocks[0])
    monkeypatch.setattr(state.time, "monotonic", lambda: clocks[1])
    receiver = state.AircraftState(aircraft_timeout=60)
    receiver.process_message(dict(timestamp=TICKS_PER_S, signal=50, raw=IDENT,
                                  received_mono=clocks[1], received_wall=clocks[0]))

    clocks[:] = [1059 + wall_step, 159]
    assert not receiver.expire_aircraft()
    assert receiver.get_aircraft_live("4840D6")["age"] == 59
    assert receiver.get_snapshot()["receiver"]["last_message_age_s"] == 59
    assert "4840D6" in receiver._confirmed_icaos
    clocks[:] = [1061 + wall_step, 161]
    assert [a.icao for a in receiver.expire_aircraft()] == ["4840D6"]
    assert "4840D6" not in receiver._confirmed_icaos
