"""How a radar whose pulses never repeat spaces them (radar/pulse_waits.py)."""
import asyncio
from types import SimpleNamespace

import numpy as np
import pytest

from radar import api as radar_api
from radar import pulse_pattern
from radar.pulse_waits import describe


def heard(order_ms, up_to_us=0.0, *, adds_up=True, seconds=300, seed=1, others=0):
    """When the pulses left that aircraft answered: half of those of 60 ms in every second, for two aircraft."""
    rng = np.random.default_rng(seed)
    waits = np.tile(np.array(order_ms) * 1e3, int(seconds * 1e3 / sum(order_ms)))
    amounts = rng.uniform(-up_to_us, up_to_us, len(waits))
    sent = np.cumsum(waits + amounts) if adds_up else np.cumsum(waits) + amounts
    in_beam = (sent % 1e6 < 60e3) | ((sent - 400e3) % 1e6 < 60e3)
    sent = sent[in_beam & (rng.random(len(sent)) < .6)]
    return np.sort(np.concatenate([sent, rng.uniform(0, seconds * 1e6, others)])) + rng.normal(0, 1)


@pytest.mark.parametrize("order", [(8.33,), (3.78, 9.12), (2.73, 7.96, 7.96, 7.96), (2.2, 6.1, 6.1, 6.1), (9.6, 17.7, 12.4)])
@pytest.mark.parametrize("adds_up, up_to_us", [(True, 33), (True, 15), (False, 40)])
def test_the_order_and_what_is_random_in_it(order, adds_up, up_to_us):
    found = describe(heard(order, up_to_us, adds_up=adds_up, others=100))
    assert found["order_ms"] == pytest.approx(order, abs=.02) or len(order) == 3 and sorted(found["order_ms"]) == pytest.approx(sorted(order), abs=.02)
    assert found["adds_up"] in (adds_up, None) and (found["up_to_us"] is None or found["up_to_us"] == pytest.approx(up_to_us, rel=.25))
    if len(order) == 1:
        assert found["adds_up"] is adds_up


def test_waits_drawn_freely_have_no_order():
    rng = np.random.default_rng(3)
    sent = np.cumsum(rng.uniform(5e3, 14e3, 60_000))
    found = describe(sent[sent % 1e6 < 60e3][:2500])
    assert found["order_ms"] == [] and found["adds_up"] is None and sum(found["later"]) > 1000


def test_too_few_pulses_tell_nothing():
    assert describe(heard((8.33,), 30)[:200]) is None
    assert describe(np.arange(400) * 1e6)["order_ms"] == []        # never two in one beam


def test_the_page_is_told_what_is_known(monkeypatch):
    import db
    trains = {1: SimpleNamespace(cycle_us=None, none_found=True, latest=lambda: heard((8.33,), 33)),
              2: SimpleNamespace(cycle_us=None, none_found=False, latest=lambda: heard((8.33,), 33)),
              3: SimpleNamespace(cycle_us=None, none_found=True, latest=lambda: np.empty(0)),
              4: SimpleNamespace(cycle_us=5e5, none_found=False)}
    monkeypatch.setattr(db, "stats_db", SimpleNamespace(pulse_sequences=lambda: []))
    monkeypatch.setattr(radar_api, "_tracks", SimpleNamespace(detail=lambda i: {"id": i}))
    service = SimpleNamespace(locator=SimpleNamespace(core=SimpleNamespace(pulses=SimpleNamespace(train=trains.get))))
    monkeypatch.setattr(radar_api, "_locate_service", service)
    told = {i: asyncio.run(radar_api.get_track_pulses(i)) for i in range(1, 6)}
    assert [told[i]["waits"]["state"] for i in told] == ["none", "looking", "few", "looking", "few"]
    assert told[1]["waits"]["order_ms"] == pytest.approx([8.33], abs=.02) and told[1]["state"] == pulse_pattern.NOTHING["state"]
    service.locator = None
    assert asyncio.run(radar_api.get_track_pulses(1))["waits"] is None
