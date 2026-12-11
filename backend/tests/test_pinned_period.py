"""The operator's pin decides which radar on a shared code is followed."""

import random

import pytest

from radar.models import PinnedPeriod, RadarIID
from radar.pinned_period import _bearing_turns, _distance_km, pinned_period
from radar.rotation_analysis import _analyse_iid_events
from radar.sweep import RadarState

RECEIVER = (52.0, 0.0)
PIN = (49.25, -2.10)      # 4.994 s
OTHER = (51.17, 5.47)     # 3.932 s, heard by more aircraft
START_US = 1_000e6


def _bursts(site, period_s, aircraft, rng, first_icao):
    """(arrival_us, icao, lat, lon) of one radar turning clockwise, for two minutes."""
    found = []
    for index in range(aircraft):
        lat0, lon0 = rng.uniform(49, 53), rng.uniform(-4, 5)
        vlat, vlon = rng.uniform(-0.002, 0.002), rng.uniform(-0.003, 0.003)
        for turn in range(int(120 / period_s)):
            if rng.random() > 0.8:
                continue
            at = turn * period_s
            lat, lon = lat0 + vlat * at, lon0 + vlon * at
            sent = (turn + float(_bearing_turns(*site, lat, lon)) % 1) * period_s
            travel_km = _distance_km(lat, lon, *site) + _distance_km(lat, lon, *RECEIVER)
            arrival_us = START_US + (sent + travel_km / 299_792.458 + rng.gauss(0, 0.003)) * 1e6
            found.append((float(arrival_us), f"{first_icao + index:06X}", float(lat), float(lon)))
    return found


def _shared_code(seed=1):
    rng = random.Random(seed)
    return sorted(_bursts(PIN, 4.994, 20, rng, 0xA00000) + _bursts(OTHER, 3.932, 25, rng, 0xB00000))


def _replies(bursts):
    return [(int(at + gap), 74, icao, -20.0) for at, icao, _, _ in bursts for gap in (-4000, 0, 4000)]


def _placed(bursts):
    return [(at, lat, lon) for at, _, lat, lon in bursts]


@pytest.mark.parametrize("seed", range(4))
def test_finds_the_pinned_radar_among_stronger_ones(seed):
    bursts = _shared_code(seed)
    model = _analyse_iid_events(_replies(bursts))
    assert model.dominant_period_s == pytest.approx(3.932, rel=0.005)
    for pin, period_s in ((PIN, 4.994), (OTHER, 3.932)):
        found = pinned_period(_placed(bursts), model, 3.932, pin, RECEIVER)
        assert found.period_s == pytest.approx(period_s, rel=0.005)
        assert found.pin == pin


def test_no_answer_when_the_pin_fits_no_radar_heard():
    bursts = _shared_code()
    model = _analyse_iid_events(_replies(bursts))
    assert pinned_period(_placed(bursts), model, 3.932, (56.0, -6.0), RECEIVER) is None


def test_no_answer_without_placed_bursts():
    model = _analyse_iid_events(_replies(_shared_code()))
    assert pinned_period([], model, 3.932, PIN, RECEIVER) is None


def _state(*, pin, worker=True):
    """The state as it is with radar-core running: raw replies here, bursts from the worker."""
    state = RadarState(receiver_lat=RECEIVER[0], receiver_lon=RECEIVER[1])
    state._models[74] = RadarIID(iid=74, period_s=3.932, primary_support_count=12)
    if pin is not None:
        state.set_manual_position(74, *pin)
    bursts = _shared_code()
    if worker:
        for at, icao, lat, lon in bursts:
            state.update_go_burst_fired({"i": 74, "c": int(icao, 16), "cu": at, "n": 3, "s": -20.0, "la": lat, "lo": lon})
    state._iid_events.extend(sorted(_replies(bursts)))
    state._iid_latest_arrival_us[74] = int(bursts[-1][0])
    state._dirty_iids.add(74)
    return state


@pytest.mark.parametrize("pin, worker, followed", [
    (PIN, True, 4.994), (OTHER, True, 3.932), (None, True, 3.932), (PIN, False, 3.932),
])
def test_analysis_follows_the_radar_at_the_pin(pin, worker, followed):
    state = _state(pin=pin, worker=worker)
    sent = {}
    state.radar_core_config_sink = lambda key, value: sent.__setitem__(key, value)
    state.update_rotation_models()
    assert state._models[74].period_s == pytest.approx(followed, rel=0.005)
    assert sent["IID_BASE_PERIOD_S:74"] == state._models[74].period_s


def test_only_recent_bursts_are_used():
    state = _state(pin=PIN)
    later_us = START_US + 200e6
    _, _, bursts = state._pinned_bursts([74], later_us)[74]
    assert bursts and min(at for at, _, _ in bursts) >= later_us - 120e6


def test_pin_cleared_during_the_analysis_is_not_used(monkeypatch):
    state = _state(pin=PIN)

    def clear_then_answer(*_args):
        state.clear_manual_position(74)
        return PinnedPeriod(4.994, 0.6, PIN)

    monkeypatch.setattr("radar.sweep.pinned_period", clear_then_answer)
    state.update_rotation_models()
    assert state._models[74].period_s == pytest.approx(3.932, rel=0.005)
