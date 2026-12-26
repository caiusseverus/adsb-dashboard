"""Positions from readsb's aircraft.json that may go to the radar."""
import time

import pytest

import aircraft_state as a

ROW = dict(hex="4ca123", type="adsb_icao", lat=1.0, lon=1.0, seen_pos=0, seen=0, messages=1)


@pytest.fixture
def state(monkeypatch):
    monkeypatch.setattr(a.config, "INGEST_MODE", "readsb")
    return a.AircraftState()


def _to_radar(state):
    return [r["icao"] for r in state.get_positions_snapshot(for_radar=True) if r["radar_position"]]


@pytest.mark.parametrize("anonymous_first", [False, True])
def test_an_anonymous_track_does_not_take_over_a_real_aircraft(state, anonymous_first):
    anonymous = dict(hex="~4ca123", type="tisb_trackfile", seen=0, messages=1, lat=5.0, lon=5.0)
    rows = [anonymous, ROW] if anonymous_first else [ROW, anonymous]
    state.update_from_json(rows, time.time(), 10)
    assert _to_radar(state) == ["4CA123"]
    assert state._aircraft["4CA123"].lat == 1.0


def test_an_old_position_does_not_come_back_when_the_clock_is_put_back(state):
    now = time.time()
    state.update_from_json([ROW], now - 21, 100)
    assert _to_radar(state) == ["4CA123"]
    state.update_from_json([], now - 1, 101)
    state.update_from_json([], now - 19, 102)
    assert _to_radar(state) == []
    state.update_from_json([ROW], now - 18, 103)
    assert _to_radar(state) == ["4CA123"]
