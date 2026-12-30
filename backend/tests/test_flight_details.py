"""Values the native decoder finds and the aircraft panel shows: roll, settings, accuracy, GPS altitude."""
from types import SimpleNamespace

import pytest

import aircraft_state as state
import decode_cffi as decoder
from tests.test_live_values_expire import ICAO, KEY, Receiver, _crc, _fly, all_call, squitter

pytestmark = pytest.mark.skipif(not state._NATIVE_DECODE, reason="native library unavailable")


# ---- frames built from the DO-260B / Doc 9871 layouts, bit 1 first ----

def _bits(*parts):
    """56 bits from (first bit, last bit, value)."""
    out = 0
    for first, last, value in parts:
        assert 0 <= value < 1 << (last - first + 1)
        out |= value << (56 - last)
    return out


def comm_b(mb):
    head = bytes([20 << 3, 0, 0, 0]) + mb.to_bytes(7, "big")  # no altitude
    return head + (_crc(head) ^ ICAO).to_bytes(3, "big")


def target_state(feet=38016, qnh=1012.8, heading=270, modes=0b1100011, nacp=10, fms=False):
    return squitter(_bits((1, 5, 29), (6, 7, 1), (9, 9, fms), (10, 20, feet // 32 + 1),
                          (21, 29, round((qnh - 800) / 0.8) + 1), (30, 30, 1), (31, 39, round(heading * 256 / 180)),
                          (40, 43, nacp), (45, 46, 3), (47, 47, 1), (48, 50, modes >> 4), (52, 54, modes & 7)))


def vertical_intent(mcp=20000, fms=12000, qnh=1013.2, modes=0b010):
    return comm_b(_bits((1, 1, 1), (2, 13, mcp // 16), (14, 14, 1), (15, 26, fms // 16),
                        (27, 27, 1), (28, 39, round((qnh - 800) * 10)), (48, 48, 1), (49, 51, modes)))


def track_and_turn(roll=-24.96, rate=-1.25):
    # 400 kt, for which that roll gives that rate of turn
    return comm_b(_bits((1, 1, 1), (2, 11, round(roll * 256 / 45) % 1024), (12, 12, 1), (13, 23, 512),
                        (24, 24, 1), (25, 34, 200), (35, 35, 1), (36, 45, round(rate * 32) % 1024),
                        (46, 46, 1), (47, 56, 200)))


def status(version=2, nacp=9):
    return squitter(_bits((1, 5, 31), (41, 43, version), (45, 48, nacp), (51, 52, 3)))


def category(code):
    return squitter(_bits((1, 5, 4), (6, 8, code), *((9 + 6 * i, 14 + 6 * i, 1) for i in range(8))))  # callsign AAAAAAAA


def height_difference(feet):
    return squitter(_bits((1, 5, 19), (6, 8, 1), (15, 24, 401), (26, 35, 1),
                          (49, 49, feet < 0), (50, 56, abs(feet) // 25 + 1)))


@pytest.fixture
def beast(monkeypatch):
    receiver = Receiver(monkeypatch, "beast")
    receiver.hear(all_call())
    return receiver


def test_target_state(beast):
    beast.hear(target_state())
    live = beast.shown()
    assert (live["selected_alt"], live["nav_altitude_fms"], live["nav_heading"]) == (38016, None, 270)
    assert live["nav_qnh"] == 1012.8 and (live["nac_p"], live["sil"]) == (10, 3)
    assert live["nav_modes"] == ["autopilot", "vnav", "lnav", "tcas"]
    beast.hear(target_state(feet=12000, fms=True))
    assert beast.shown()["nav_altitude_fms"] == 12000


def test_comm_b(beast):
    beast.hear(vertical_intent())
    beast.hear(track_and_turn())
    live = beast.shown()
    assert (live["selected_alt"], live["nav_altitude_fms"], live["nav_qnh"]) == (20000, 12000, 1013.2)
    assert live["nav_modes"] == ["althold"]
    assert live["roll"] == pytest.approx(-24.96, abs=0.1) and live["track_rate"] == -1.25


def test_adsb_settings_stay_until_they_are_a_minute_old(beast):
    beast.hear(target_state())
    modes = beast.shown()["nav_modes"]
    beast.wait(1)
    beast.hear(vertical_intent())
    live = beast.shown()
    assert (live["nav_qnh"], live["nav_modes"]) == (1012.8, modes)
    assert live["nav_altitude_fms"] == 12000  # ADS-B gave none
    beast.wait(61)
    beast.hear(all_call())
    assert beast.shown()["nav_modes"] is None
    beast.hear(vertical_intent())
    assert (beast.shown()["nav_qnh"], beast.shown()["nav_modes"]) == (1013.2, ["althold"])


def test_status_and_category(beast):
    beast.hear(status())
    beast.hear(category(3))
    live = beast.shown()
    assert (live["adsb_version"], live["nac_p"], live["emitter_category"]) == (2, 9, "A3")
    beast.wait(61)
    beast.hear(all_call())
    live = beast.shown()
    assert (live["adsb_version"], live["nac_p"], live["emitter_category"]) == (None, None, "A3")


@pytest.mark.parametrize("difference", [-325, 0, 450])
def test_gps_altitude_needs_a_recent_pressure_altitude(beast, difference):
    beast.hear(height_difference(difference))
    assert beast.shown()["alt_geom"] is None
    _fly(beast)
    beast.hear(height_difference(difference))
    assert beast.shown()["alt_geom"] == 30000 + difference
    beast.wait(62)
    beast.hear(all_call())
    beast.hear(height_difference(difference))
    assert beast.shown()["alt_geom"] is None


def test_other_sources_are_left_alone(monkeypatch):
    hybrid = Receiver(monkeypatch, "hybrid")
    hybrid.hear(all_call())
    for raw in (target_state(), vertical_intent(), track_and_turn(), status(), category(3)):
        hybrid.hear(raw)
    ac = hybrid.state._aircraft[KEY]
    assert (ac.nav_qnh, ac.nav_modes, ac.roll, ac.nac_p, ac.adsb_version, ac.emitter_category) == (None,) * 6

    beast = Receiver(monkeypatch, "beast")
    beast.hear(all_call())
    ac = beast.state._aircraft[KEY]
    raw = target_state()
    state._decode_df17_18(ac, 17, raw, 14, decoder.decode_message(raw), True, state.MsgSource.ADSB, True, "mlat", beast.wall)
    assert (ac.nav_qnh, ac.nav_modes, ac.nac_p) == (None, None, None)


def test_batch_matches_single_and_older_libraries_still_work(monkeypatch):
    frames = [(raw, 0, 0) for raw in (all_call(), target_state(), vertical_intent(), track_and_turn(), status(),
                                      height_difference(-325), category(3), all_call())]
    batch = decoder.DecodeBatcher(max_messages=1).decode_batch(frames)
    assert batch == [decoder.decode_message(*frame) for frame in frames]
    assert batch[5]["geom_delta"] == -325 and "geom_delta" not in batch[6] and "nav_qnh" not in batch[7]

    lib = decoder._get_lib()
    monkeypatch.setattr(decoder, "_lib", SimpleNamespace(**{name: getattr(lib, name) for name in (
        "decode_message", "decode_messages_batch", "decode_message_with_velocity", "decode_messages_batch_with_velocity")}))
    older = decoder.DecodeBatcher().decode_batch(frames)
    new = {"roll", "track_rate", "nav_qnh", "nac_p", "sil", "adsb_version", "geom_delta", "commb"}
    assert older == [{k: v for k, v in row.items() if k not in new} for row in batch]
