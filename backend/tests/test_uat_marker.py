"""readsb marks aircraft relayed from 978 MHz with a fixed value in place of the receiver time.

They are real aircraft, shown and recorded, but say nothing about this receiver's clock or 1090 MHz reception.
"""
import pytest

import aircraft_state as state
import main
from beast_client import BeastClient
from beast_clock import MLAT_TS_MARKER, TICKS_PER_S, UAT_TS_MARKER

ICAO = "40621D"
IDENT = bytes.fromhex("5D40621D4F94D0")
ODD = bytes.fromhex("8D40621D58C386435CC412692AD6")
EVEN = bytes.fromhex("8D40621D58C382D690C8AC2863A7")


@pytest.fixture
def receiver(monkeypatch):
    monkeypatch.setattr(state.config, "INGEST_MODE", "beast")
    monkeypatch.setattr(state.config, "RECEIVER_LAT", 52)
    monkeypatch.setattr(state.config, "RECEIVER_LON", 4)
    monkeypatch.setattr(state.config, "MAX_RANGE_NM", 300)
    monkeypatch.setattr(state.config, "GHOST_FILTER_MSGS", 2)
    for lookup in ("get_adsbx", "get_hexdb_cached", "get_tar1090_cached"):
        monkeypatch.setattr(main.enrichment.db, lookup, lambda icao: None)
    return state.AircraftState()


def df18(raw, cf):
    body = bytes([18 << 3 | cf]) + raw[1:-3]
    return body + state.pms.crc(body.hex() + "000000").to_bytes(3, "big")


def frame(raw, ticks, t=100):
    return dict(raw=raw, timestamp=ticks, signal=60, received_wall=1000 + t, received_mono=t)


def test_marker_does_not_restart_the_receiver_clock(receiver):
    for i in range(20):
        receiver.process_message(frame(IDENT, (100 + i) * TICKS_PER_S, 100 + i))
        receiver.process_message(frame(df18(ODD, 6), UAT_TS_MARKER, 100 + i))
    assert receiver._timing_epoch == 0
    assert [event[1] for event in receiver.get_timing_events(0)] == [i * 1_000_000 for i in range(20)]


@pytest.mark.parametrize("cf", [2, 6])
def test_978_only_aircraft_is_shown_and_recorded(receiver, monkeypatch, cf):
    monkeypatch.setattr(state.time, "time", lambda: 1124)
    monkeypatch.setattr(state.time, "monotonic", lambda: 124)
    for i, raw in enumerate((ODD, EVEN, ODD, EVEN)):
        receiver.process_message(frame(df18(raw, cf), UAT_TS_MARKER, 100 + 8 * i))
    row, = receiver.get_snapshot()["aircraft"]
    assert row["lat"] == pytest.approx(52.26, abs=.05) and row["altitude"] == 38000
    assert row["pos_confident"] and row["position_origin"] == "rebroadcast"
    assert row["uat_msg_count"] == receiver.get_aircraft_live(ICAO)["uat_msg_count"] == 4
    assert main._ghost_credible(row) and main._credible_aircraft(receiver._aircraft[ICAO])


def test_978_messages_stay_out_of_1090_reception_figures(receiver):
    receiver.process_message(frame(df18(ODD, 6), UAT_TS_MARKER))
    second = receiver.receiver.current
    assert (second.local, second.forwarded, second.synthetic) == (0, 1, 0)
    row = receiver.get_aircraft_live(ICAO)
    assert row["msg_count"] == 0 and row["signal"] is None and not row["mlat"]


def test_single_978_message_and_other_forwarded_aircraft_stay_filtered(receiver):
    receiver.process_message(frame(df18(ODD, 6), UAT_TS_MARKER))
    assert not main._credible_aircraft(receiver._aircraft[ICAO])
    for i in range(5):
        receiver.process_message(frame(IDENT, (100 + i) * TICKS_PER_S, 100 + i), "aux")
    assert receiver._aircraft[ICAO].uat_msg_count == 1
    assert not main._credible_aircraft(receiver._aircraft[ICAO])


def test_marker_is_never_the_end_of_a_read():
    batches = []
    client = BeastClient("localhost", 0, on_batch=batches.append)
    frames = [{"timestamp": t} for t in (120, 132, UAT_TS_MARKER, MLAT_TS_MARKER, 0)]
    client._dispatch_frames(frames, {})
    assert batches[0][0]["read_end_ticks"] == 132
