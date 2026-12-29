"""A position is a reference for later single CPR halves, also after the aircraft was off the list for a while."""
import pytest

import aircraft_state as state
from tests.test_live_values_expire import KEY, Receiver, _crc, airborne, all_call, beast, velocity, _fly  # noqa: F401 (a fixture)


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
    assert live["lat"] is None and live["adsb_age_s"] is None and live["adsb_sent_s"] == 0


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


def _sent(beast):
    live = beast.state.get_aircraft_live(KEY)
    return live and live["adsb_sent_s"]


def test_a_sender_is_remembered_for_hours_after_it_left_the_list(beast):
    beast.hear(all_call())
    beast.hear(velocity(400, 0, 0))
    assert _sent(beast) is None  # it may send ADS-B without knowing where it is
    beast.hear(airborne(52.3, 4.5, 0, 30000))
    assert _sent(beast) == 0  # one half will do
    beast.wait(state._ADSB_SENT_S - 100)
    beast.state.expire_aircraft()
    beast.hear(all_call())
    assert _sent(beast) == state._ADSB_SENT_S - 100
    beast.wait(200)
    beast.state.expire_aircraft()
    beast.hear(all_call())
    assert _sent(beast) is None and not beast.state._adsb_sent


@pytest.mark.parametrize("control, sender", [(0, True), (2, False), (6, False)])
def test_what_a_ground_station_sends_on_does_not_make_a_sender(beast, control, sender):
    beast.hear(all_call())
    head = bytes([18 << 3 | control]) + airborne(52.3, 4.5, 0, 30000)[1:11]
    beast.hear(head + _crc(head).to_bytes(3, "big"))
    assert (_sent(beast) == 0) is sender


@pytest.mark.parametrize("kind, sender", [("adsb_icao", True), ("tisb_icao", False), ("mlat", False)])
def test_senders_that_readsb_tells_of(monkeypatch, kind, sender):
    receiver = Receiver(monkeypatch, "readsb")
    receiver.json(type=kind, lat=52.3, lon=4.5, seen_pos=3)
    assert _sent(receiver) == (3 if sender else None)


def test_an_old_readsb_file_read_again_makes_no_sender(monkeypatch):
    receiver = Receiver(monkeypatch, "hybrid")
    row, then = dict(hex=KEY.lower(), type="adsb_icao", seen=0, seen_pos=0, lat=52.3, lon=4.5, messages=9), receiver.wall
    receiver.state.update_from_json([row], then, 100)
    assert _sent(receiver) == 0
    receiver.wait(state._ADSB_SENT_S + 100)
    receiver.state.expire_aircraft()
    for messages in (100, 200):
        receiver.state.update_from_json([row], then, messages)
    receiver.state.expire_aircraft()
    receiver.hear(all_call())
    receiver.hear(all_call())
    assert _sent(receiver) is None and not receiver.state._adsb_sent


def test_a_late_message_does_not_make_the_memory_older(beast):
    beast.hear(all_call())
    beast.hear(airborne(52.3, 4.5, 0, 30000))
    late = dict(raw=airborne(52.3, 4.5, 1, 30000), signal=60, timestamp=int(beast.mono * state.TICKS_PER_S) + 9,
                received_wall=beast.wall - 5, received_mono=beast.mono - 5)
    beast.state.process_message(late)
    assert _sent(beast) == 0


def test_an_old_readsb_file_soon_after_the_machine_started_makes_no_sender(monkeypatch):
    receiver = Receiver(monkeypatch, "hybrid")  # up for less time than the file is old
    row = dict(hex=KEY.lower(), type="adsb_icao", seen=0, seen_pos=0, lat=52.3, lon=4.5, messages=9)
    receiver.state.update_from_json([row], receiver.wall - state._ADSB_SENT_S - 100, 100)
    receiver.state.expire_aircraft()
    receiver.hear(all_call())
    assert _sent(receiver) is None
