"""Surface CPR ambiguity, parity order and isolation across Beast sources."""
import pyModeS as pms
import pytest

import aircraft_state as state

EVEN = "8C4841753AAB238733C8CD4020B1"
ODD = "8C4841753A8A35323FAEBDAC702D"


def same_aircraft(prefix):
    msg = prefix + "48417558C382D690C8AC"
    return msg + f"{pms.crc(msg + '000000'):06X}"


@pytest.fixture(params=["native", "fallback"])
def receiver(request, monkeypatch):
    if request.param == "native" and not state._NATIVE_DECODE:
        pytest.skip("native library unavailable")
    monkeypatch.setattr(state, "_NATIVE_DECODE", request.param == "native")
    monkeypatch.setattr(state.config, "INGEST_MODE", "beast")
    monkeypatch.setattr(state.config, "RECEIVER_LAT", 52)
    monkeypatch.setattr(state.config, "RECEIVER_LON", 4)
    monkeypatch.setattr(state.config, "MAX_RANGE_NM", 300)
    return state.AircraftState()


def feed(receiver, *messages, network=None):
    timestamp = state._MLAT_TS_MARKER if network else 12000000
    receiver.process_messages_batch([
        ({"raw": bytes.fromhex(msg), "signal": 40, "timestamp": timestamp}, network)
        for msg in messages
    ])
    return receiver._aircraft["484175"]


@pytest.mark.parametrize("order", [(EVEN, ODD), (ODD, EVEN)])
def test_pair_uses_last_arrival_with_equal_batch_times(receiver, order):
    ac = feed(receiver, *order)
    expected = pms.adsb.surface_position(EVEN, ODD, order.index(EVEN), order.index(ODD), 52, 4)
    assert (ac.lat, ac.lon) == pytest.approx(expected, abs=1e-5)
    assert ac.pos_global


def test_surface_local_requires_nearby_reference(receiver, monkeypatch):
    assert feed(receiver, EVEN).lat is None
    monkeypatch.setattr(state.config, "MAX_RANGE_NM", 44)
    ac = feed(state.AircraftState(), EVEN)
    assert ac.pos_by_ref and not ac.pos_global
    assert (ac.lat, ac.lon) == pytest.approx(pms.adsb.position_with_ref(EVEN, 52, 4), abs=1e-5)


def test_no_surface_quadrant_without_reference(receiver, monkeypatch):
    monkeypatch.setattr(state.config, "RECEIVER_LAT", None)
    assert feed(receiver, EVEN, ODD).lat is None


def test_transition_drops_obsolete_parity(receiver):
    assert feed(receiver, EVEN, same_aircraft("8D"), ODD).lat is None
    assert feed(receiver, EVEN).pos_global


def test_duplicate_and_pairing_are_per_network(receiver):
    feed(receiver, EVEN, network="a")
    feed(receiver, EVEN, network="b")
    assert feed(receiver, ODD).lat is None
    ac = feed(receiver, ODD, network="a")
    assert ac.mlat_fix_counts == {"a": 1}
    feed(receiver, ODD, network="b")
    assert ac.mlat_fix_counts == {"a": 1, "b": 1}


def test_hybrid_keeps_readsb_position(receiver, monkeypatch):
    monkeypatch.setattr(state.config, "INGEST_MODE", "hybrid")
    assert feed(receiver, EVEN, ODD).lat is None


def test_airborne_pair_with_different_height_sources(receiver):
    # GNSS height and barometric altitude use the same airborne CPR grid.
    prefix = "8D484175A0C386435CC412"
    odd = prefix + f"{pms.crc(prefix + '000000'):06X}"
    ac = feed(receiver, odd, same_aircraft("8D"))
    assert (ac.lat, ac.lon) == pytest.approx((52.2572, 3.91937), abs=1e-5)


def test_df18_cannot_complete_df17_pair(receiver):
    prefix = "9048417558C386435CC412"
    odd = prefix + f"{pms.crc(prefix + '000000'):06X}"
    assert feed(receiver, odd, same_aircraft("8D")).lat is None
