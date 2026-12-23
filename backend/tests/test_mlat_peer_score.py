"""Each MLAT network is compared with the others, leaving itself out."""
import statistics

import pytest

import aircraft_state as state

SPEED = 450 / 3600 / 60  # degrees of latitude per second at 450 kt


@pytest.fixture(autouse=True)
def no_fusion(monkeypatch):
    monkeypatch.setattr(state.config, "MLAT_FUSION", "none")


def fly(east_nm, delay_s=None, seconds=40, lon=1.0, speed=SPEED):
    """Networks report one northbound aircraft in turn, each with its own eastward error and lag."""
    ac = state.Aircraft("4D228B")
    for t in range(0, seconds, 2):
        for i, (name, east) in enumerate(east_nm.items()):
            when = 1000 + t + i * 0.5
            seen = when - 1000 - (delay_s or {}).get(name, 0)
            fix_lon = (lon + east / 60 + 180) % 360 - 180
            state._record_mlat_fix(ac, name, seen * speed, fix_lon, when)
    return ac


def scores(ac):
    """{network: (delay_s, distance_nm)} as published."""
    entry, _, _ = state._aircraft_to_dict(ac, 1040)
    return {k: (v["delay_s"], v["median_residual"]) for k, v in entry["mlat_sources"].items()}


@pytest.mark.parametrize("lon", [1.0, 180.0])
def test_bad_network_alone_is_charged_when_three_others_agree(lon):
    got = scores(fly({"a": 0, "b": 0, "c": 0, "bad": 0.6}, lon=lon))
    assert got["bad"] == pytest.approx((0, 0.6), abs=0.01)
    assert max(got[n][1] for n in "abc") < 0.01


def test_late_network_shows_delay_and_keeps_its_quality():
    got = scores(fly({"a": 0, "b": 0, "c": 0, "late": 0}, {"late": 5}))
    assert got["late"] == pytest.approx((5, 0), abs=0.01)
    assert all(got[n] == pytest.approx((0, 0), abs=0.01) for n in "abc")


def test_delay_does_not_hide_a_position_error():
    got = scores(fly({"a": 0, "b": 0, "c": 0, "both": 0.6}, {"both": 5}))
    assert got["both"] == pytest.approx((5, 0.6), abs=0.01)


def test_hovering_aircraft_is_not_scored():
    assert scores(fly({"a": 0, "b": 0, "c": 0}, speed=0))["a"] == (None, None)


def test_aircraft_movement_between_fixes_is_not_an_error():
    ac = fly({"a": 0, "b": 0, "c": 0})
    assert max(distance for _, distance in scores(ac).values()) < 0.01
    # The raw pair distances do contain the movement between fixes.
    assert statistics.median(ac.mlat_residuals["a"]) > 0.05


def test_two_networks_cannot_say_which_is_wrong():
    ac = fly({"a": 0, "bad": 0.6})
    assert ac.mlat_peer_offsets == {}
    assert scores(ac)["a"] == (None, None)


def test_silent_network_is_forgotten_and_not_used():
    ac = fly({"a": 0, "b": 0, "c": 0})
    before = len(ac.mlat_peer_offsets["a"])
    when = 1000 + 40 + state._MLAT_STALE_EVICT_S + 5
    state._record_mlat_fix(ac, "a", (when - 1000) * SPEED, 1.0, when)
    assert len(ac.mlat_peer_offsets["a"]) == before
    assert set(ac.mlat_peer_offsets) == {"a"}
