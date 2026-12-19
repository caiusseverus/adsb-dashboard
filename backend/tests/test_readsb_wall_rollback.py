"""Clock rollback regressions through readsb intake and public live readouts."""

import pytest

import aircraft_state
from beast_clock import TICKS_PER_S
from event_recorder import EventRecorder


# Fixed synthetic/example reply used in the existing receiver clock tests.
IDENT = bytes.fromhex("8D4840D6202CC371C32CE0576098")
ICAO = "4840D6"


@pytest.fixture
def clocks(monkeypatch):
    clock = [1000.0, 40.0]
    monkeypatch.setattr(aircraft_state.time, "time", lambda: clock[0])
    monkeypatch.setattr(aircraft_state.time, "monotonic", lambda: clock[1])
    return clock


@pytest.mark.asyncio
async def test_readsb_fresh_positive_delta_reanchors_events_heartbeat(monkeypatch, clocks):
    monkeypatch.setattr(aircraft_state.config, "INGEST_MODE", "readsb")
    receiver = aircraft_state.AircraftState()
    events = EventRecorder(receiver, None)

    receiver.update_from_json([], 1000, 100)
    assert (await events.health())["last_message_ts"] is None  # initial baseline, not traffic
    clocks[:] = [1001, 41]
    receiver.update_from_json([], 1001, 101)
    assert (await events.health())["last_message_ts"] == 1001

    clocks[:] = [931, 42]
    receiver.update_from_json([], 931, 102)
    assert receiver.get_snapshot()["receiver"]["last_message_age_s"] == 0
    assert (await events.health())["last_message_ts"] == 931

    clocks[:] = [955, 66]
    receiver.update_from_json([], 941, 103)  # positive delta, stale producer timestamp
    assert (await events.health())["last_message_ts"] == 931

    clocks[:] = [992, 103]
    receiver.update_from_json([], 992, 103)  # new poll, still no new receptions
    heartbeat = (await events.health())["last_message_ts"]
    assert heartbeat == 931
    # EventsPage's existing silence check consumes this wall-clock stamp, so
    # a future pre-correction stamp would hide an actual 61-second silence.
    assert clocks[0] - heartbeat > 60


def _json(seen, count):
    return {"hex": ICAO.lower(), "type": "adsb_icao", "seen": seen, "messages": count}


def test_hybrid_json_only_recency_reanchors_and_expires(monkeypatch, clocks):
    monkeypatch.setattr(aircraft_state.config, "INGEST_MODE", "hybrid")
    receiver = aircraft_state.AircraftState(aircraft_timeout=60)
    receiver.update_from_json([_json(2, 10)], 1000, 100)
    clocks[:] = [1001, 41]
    receiver.update_from_json([_json(0, 11)], 1001, 101)
    aircraft = receiver._aircraft[ICAO]
    assert aircraft.last_seen == 1001 and aircraft._last_receipt_mono is None

    clocks[:] = [931, 42]
    receiver.update_from_json([_json(3, 12)], 931, 102)
    assert aircraft.last_seen == aircraft._readsb_seen_ts == 928
    assert receiver.get_aircraft_live(ICAO)["age"] == 3
    assert receiver.get_snapshot()["aircraft"][0]["age"] == 3

    clocks[:] = [932, 43]
    receiver.update_from_json([_json(2, 13)], 932, 103)
    assert receiver.get_aircraft_live(ICAO)["age"] == 2
    assert receiver.event_diagnostics()["last_message_ts"] is None
    assert receiver._total == aircraft.msg_count == 0
    assert aircraft.readsb_msg_count == 3

    clocks[:] = [991, 102]
    assert receiver.expire_aircraft() == [aircraft]


@pytest.mark.parametrize("with_receipt", [False, True], ids=["legacy-frame", "elapsed-receipt"])
def test_hybrid_rollback_json_cannot_rebase_a_separately_observed_track(monkeypatch, clocks, with_receipt):
    monkeypatch.setattr(aircraft_state.config, "INGEST_MODE", "hybrid")
    receiver = aircraft_state.AircraftState(aircraft_timeout=60)
    receiver.update_from_json([_json(1, 10)], 1000, 100)
    clocks[:] = [1001, 41]
    frame = {"timestamp": TICKS_PER_S, "signal": 50, "raw": IDENT}
    if with_receipt:
        frame.update(received_wall=1001.0, received_mono=41.0)
    receiver.process_message(frame)
    receiver.update_from_json([_json(0, 11)], 1001, 101)
    aircraft = receiver._aircraft[ICAO]
    original_seen = aircraft.last_seen
    heartbeat = receiver.event_diagnostics()["last_message_ts"]
    assert heartbeat is not None and receiver._total == aircraft.msg_count == 1

    clocks[:] = [931, 43]
    receiver.update_from_json([_json(5, 12)], 931, 102)
    assert aircraft.last_seen == original_seen
    assert aircraft._readsb_seen_ts == 926
    assert receiver.event_diagnostics()["last_message_ts"] == heartbeat
    assert receiver._total == aircraft.msg_count == 1
    if with_receipt:
        assert aircraft._last_receipt_mono == 41
        assert receiver.get_aircraft_live(ICAO)["age"] == 2
        clocks[:] = [994, 104]
        assert receiver.expire_aircraft() == [aircraft]  # elapsed expiry, not old future wall
