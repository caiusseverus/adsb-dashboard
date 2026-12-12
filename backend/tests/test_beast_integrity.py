"""Receiver address trust must be established before an address-parity reply."""
import pytest

import aircraft_state as state


@pytest.fixture(params=["native", "fallback"])
def receiver(request, monkeypatch):
    if request.param == "native" and not state._NATIVE_DECODE:
        pytest.skip("native decoder unavailable")
    monkeypatch.setattr(state, "_NATIVE_DECODE", request.param == "native")
    return state.AircraftState()


def frame(hex_message):
    return {"raw": bytes.fromhex(hex_message), "signal": 120}


ACQUISITION = frame("5D40621D4F94D0")
ALTITUDE = frame("20000510F6DF1A")
ADSB = frame("8D40621D58C382D690C8AC2863A7")


@pytest.mark.parametrize("confirmation", [ACQUISITION, ADSB])
def test_only_subsequent_replies_are_trusted(receiver, confirmation):
    receiver.process_messages_batch([(msg, None) for msg in (ALTITUDE, confirmation, ALTITUDE)])
    assert receiver._cur_min_df_counts[4] == 1
    assert receiver._aircraft["40621D"].msg_count == 2


def test_interrogated_df11_does_not_confirm(receiver):
    receiver.process_message(frame("5D40621D4F94D7"))  # IID 7
    receiver.process_message(ALTITUDE)
    assert receiver._aircraft["40621D"].msg_count == 1
    assert not receiver._confirmed_icaos


def test_reply_cannot_extend_own_trust(receiver, monkeypatch):
    monkeypatch.setattr(state.time, "time", lambda: 1000)
    receiver.process_message(ADSB)
    monkeypatch.setattr(state.time, "time", lambda: 1059)
    receiver.process_message(ALTITUDE)
    monkeypatch.setattr(state.time, "time", lambda: 1061)
    receiver.process_message(ALTITUDE)
    assert receiver._cur_min_df_counts[4] == 1


@pytest.mark.parametrize("bad", ["8D43621D58C382D690C8AC2863A7", "5D40621D4F95D0", "9040621D58C382D690C8AC2863A7"])
def test_fallback_rejects_bad_parity_before_state_changes(monkeypatch, bad):
    monkeypatch.setattr(state, "_NATIVE_DECODE", False)
    receiver = state.AircraftState()
    receiver.process_message(frame(bad))
    assert not receiver._confirmed_icaos
    assert not receiver._aircraft


def test_df18_does_not_establish_transponder_trust(receiver):
    receiver.process_message(frame("9040621D58C382D690C8AC556F52"))
    receiver.process_message(ALTITUDE)
    assert receiver._aircraft["40621D"].msg_count == 1
    assert not receiver._confirmed_icaos


@pytest.mark.skipif(not state._NATIVE_DECODE, reason="native decoder unavailable")
def test_corrected_df17_does_not_confirm_address():
    receiver = state.AircraftState()
    receiver.process_message(frame("8D40621D58C382D690C8AC2863A6"))
    assert "40621D" in receiver._aircraft
    assert not receiver._confirmed_icaos
