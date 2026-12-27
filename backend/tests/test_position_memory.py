"""A position is a reference for later single CPR halves, also after the aircraft was off the list for a while."""
import pytest

import aircraft_state as state
from tests.test_live_values_expire import KEY, airborne, all_call, beast, _fly  # noqa: F401 (a fixture)


def _silent(beast, seconds):
    """Nothing is heard; the list is cleared as main.py does it."""
    for _ in range(int(seconds // 10)):
        beast.wait(10)
        beast.state.expire_aircraft()


def _back(beast, lat, lon, odd=1):
    beast.hear(all_call())
    beast.hear(airborne(lat, lon, odd, 30000))
    return beast.state.get_aircraft_live(KEY)


@pytest.mark.parametrize("odd", (0, 1))
def test_one_half_is_enough_after_a_short_silence(beast, odd):
    _fly(beast)
    _silent(beast, 120)
    assert beast.state.get_aircraft_live(KEY) is None
    live = _back(beast, 52.3, 4.9, odd)
    assert (live["lat"], live["lon"]) == pytest.approx((52.3, 4.9), abs=1e-3) and live["pos_confident"]


def test_the_old_position_is_not_shown_as_a_new_one(beast):
    _fly(beast)
    _silent(beast, 120)
    beast.hear(all_call())
    live = beast.state.get_aircraft_live(KEY)
    assert live["lat"] is None and not live["pos_confident"]
    assert 115 < live["adsb_age_s"] < 130  # but it is known to send positions


def test_a_long_silence_needs_a_pair_again(beast):
    _fly(beast)
    _silent(beast, state._POSITION_MEMORY_S + 20)
    assert not beast.state._kept_positions
    live = _back(beast, 52.3, 4.9)
    assert live["lat"] is None and live["adsb_age_s"] is None and live["adsb_position_heard"]


def test_a_place_out_of_reach_is_refused(beast):
    """Another aircraft with the same address: 1.6 degrees north in five minutes is over 1100 kt."""
    _fly(beast)
    _silent(beast, 300)
    assert _back(beast, 53.9, 4.5)["lat"] is None
    beast.wait(11)  # or the two halves would pair
    assert _back(beast, 52.5, 4.5, 0)["lat"] == pytest.approx(52.5, abs=1e-3)


def test_reach_grows_with_the_time_since(beast):
    _fly(beast)
    _silent(beast, 560)
    assert _back(beast, 53.9, 4.5)["lat"] == pytest.approx(53.9, abs=1e-3)


def test_halves_from_before_and_after_the_silence_do_not_pair(beast):
    _fly(beast)
    beast.state.expire_aircraft()
    _silent(beast, 70)
    _, kept = beast.state._kept_positions[KEY]
    assert all(pair.frames == [None, None] and pair.anchor for pair in kept["_cpr_pairs"].values())


def test_an_untrusted_position_is_not_kept(beast):
    beast.hear(all_call())
    beast.hear(airborne(52.3, 4.5, 0, 30000))
    beast.hear(airborne(52.3, 4.5, 1, 30000))  # one pair: not yet confirmed
    assert not beast.state.get_aircraft_live(KEY)["pos_confident"]
    _silent(beast, 70)
    assert not beast.state._kept_positions


def test_a_receiver_restart_forgets_them(beast):
    _fly(beast)
    _silent(beast, 70)
    assert beast.state._kept_positions
    beast.wait(1)
    beast.state.process_message(dict(raw=all_call(), signal=60, timestamp=12_000, received_wall=beast.wall,
                                     received_mono=beast.mono))
    for _ in range(5):
        beast.wait(1)
        beast.state.process_message(dict(raw=all_call(), signal=60, timestamp=int((beast.mono - 5000) * 12e6) % 10**9 + 12_000,
                                         received_wall=beast.wall, received_mono=beast.mono))
    assert not beast.state._kept_positions


def test_a_clock_put_back_does_not_keep_new_positions_out(beast):
    _fly(beast)
    _silent(beast, 70)
    beast.wall -= 3600
    for i in range(6):
        live = _back(beast, 52.3 + i * 1e-4, 4.7, i % 2)
        beast.wait(0.5)
    assert live["lat"] == pytest.approx(52.3, abs=2e-3)
