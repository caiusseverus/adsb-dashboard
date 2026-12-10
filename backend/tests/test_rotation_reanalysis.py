"""A radar with a known site must keep having its rotation period analysed."""

import time
from collections import deque

import pytest

from radar.models import RadarIID, RotationModel
from radar.sweep import STABLE_REANALYZE_INTERVAL_S, RadarState

OLD_PERIOD_S, NEW_PERIOD_S = 4.8, 4.9


class _Clock:
    def __init__(self, monkeypatch):
        self.now = 1_000_000.0
        monkeypatch.setattr(time, "time", lambda: self.now)


def _replies(iid, period_s, now_s, span_s=120.0, aircraft=8):
    """DF11 replies of the last ``span_s`` seconds, two per beam pass."""
    replies = []
    for index in range(aircraft):
        offset_s = index * period_s / aircraft
        for sweep in range(int((now_s - span_s) / period_s), int(now_s / period_s)):
            at_us = (sweep * period_s + offset_s) * 1e6
            replies += [(at_us, iid, f"{index + 1:06X}", None), (at_us + 20_000, iid, f"{index + 1:06X}", None)]
    return deque(sorted(replies))


def _site_report(iid, now_s):
    return {
        "i": iid, "ca": True, "v": True, "la": 52.4, "lo": 0.57, "cep": 60.0, "ci": 40, "iw": 900.0,
        "va": now_s, "ce": 1, "se": 1, "q": "good", "ts": now_s,
    }


def test_period_follows_the_radar_while_site_reports_arrive(monkeypatch):
    clock = _Clock(monkeypatch)
    state = RadarState()

    def run(period_s, minutes):
        for _ in range(minutes * 2):
            clock.now += 30
            state._iid_events = _replies(1, period_s, clock.now)
            state._iid_latest_arrival_us[1] = state._iid_events[-1][0]
            state._dirty_iids.add(1)
            state.update_forward_model_from_go(_site_report(1, clock.now))
            state.update_rotation_models()

    run(OLD_PERIOD_S, 30)
    model = state._models[1]
    assert model.fm_valid and model.status in ("SINGLE_RADAR", "LIKELY_SINGLE")
    assert model.period_s == pytest.approx(OLD_PERIOD_S, abs=1e-6)
    run(NEW_PERIOD_S, 120)
    assert clock.now - model.rotation_model.last_updated <= STABLE_REANALYZE_INTERVAL_S
    assert model.period_s == pytest.approx(NEW_PERIOD_S, rel=0.005)


def test_iid_waiting_longest_for_analysis_goes_first(monkeypatch):
    clock = _Clock(monkeypatch)
    state = RadarState()
    state._iid_events = deque(sorted([*_replies(1, 4.8, clock.now), *_replies(2, 4.8, clock.now)]))
    state._iid_latest_arrival_us[1] = state._iid_events[-1][0]
    state._dirty_iids = {1, 2}
    # IID 2 was analysed long ago but has just had a site report.
    for iid, analysed_ago, updated_ago in ((1, 400, 400), (2, 4000, 1)):
        state._models[iid] = RadarIID(
            iid=iid, status="SINGLE_RADAR", period_s=4.8, last_updated=clock.now - updated_ago,
            rotation_model=RotationModel(dominant_period_s=4.8, last_updated=clock.now - analysed_ago),
        )
    state.update_rotation_models(max_runtime_ms=1e-6)
    assert state._models[2].rotation_model.last_updated == clock.now
    assert 1 in state._dirty_iids
