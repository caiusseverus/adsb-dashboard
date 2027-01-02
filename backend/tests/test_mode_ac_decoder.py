"""Replay native Beast frames through the same path used by the side worker."""
import numpy as np
import pytest

import decode_cffi
from mode_ac.decoder import Decoder, _associate, _BURST, _POSITION, _REPORT


@pytest.fixture
def decoder():
    if not decode_cffi.has_beast_parser():
        pytest.skip("requires backend/native/libdecode.so")
    return Decoder((52, 4))


def _frame(t, payload="0000"):
    msg = bytes.fromhex(payload)
    prefix = {2: b"\x1a1", 7: b"\x1a2", 14: b"\x1a3"}[len(msg)]
    body = round((1 + t) * 12_000_000).to_bytes(6, "big") + b"\x1a" + msg
    return prefix + body.replace(b"\x1a", b"\x1a\x1a")


def test_native_delayed_match_crosses_window_once(decoder):
    # A DF17 CPR pair for 40621D and a later address-parity DF5 squawk.
    stream = b"".join(_frame(t) for t in range(0, 39, 5))
    stream += _frame(38, "8D40621D58C382D690C8AC2863A7")
    stream += _frame(39, "8D40621D58C386435CC412692AD6")
    stream += b"".join(_frame(t, "1250") for t in (39.99, 40, 40.012))
    stream += _frame(45, "28001908fed33f")
    stream += b"".join(_frame(t) for t in range(50, 71, 5))
    for i in range(0, len(stream), 7):
        decoder.feed(stream[i:i + 7])
    assert decoder.snapshot()["t"].size == 0
    decoder.feed(_frame(75) + _frame(81) + _frame(90) + _frame(92))
    data = decoder.snapshot()
    assert data["a"].tolist() == [0x40621D]
    assert data["t"].tolist() == pytest.approx([40.001])
    assert data["dt"].tolist() == pytest.approx([.01])
    assert data["dt2"].tolist() == pytest.approx([.012])
    assert abs(data["ilat"][0] - 52) < 1
    assert decoder.mode_s == 3
    assert decoder.mode_ac == 20
    assert decoder.malformed == decoder.resets == decoder.dropped == 0
    decoder.feed(_frame(0))
    assert decoder.resets == 1
    assert not decoder.snapshot()["t"].size


def test_squawk_must_be_unambiguous_even_if_another_aircraft_lacks_position():
    replies = np.array([(t, c, 10) for t in (31, 31.01, 31.02)
                        for c in (0x7000, 0x1312)], _BURST)
    reports = np.array([(32, 0x7000, 1), (33, 0x1312, 1), (60, 0x1312, 2),
                        (61, 0x1312, 1)], _REPORT)
    positions = np.array([(30.01, 1, 50, 2), (32.01, 1, 52, 4)], _POSITION)
    assert not len(_associate(replies, reports, positions, 30))
    result = _associate(replies, reports[:2], positions, 30)
    assert len(result) == 1
    assert (result[0]["ilat"], result[0]["ilon"]) == pytest.approx((51, 3))


def test_busy_receiver_still_matures_windows(decoder):
    # 6,000 replies/s. Daytime feeds reach 4,600, which overran 256,000 rows.
    for s in range(95):
        decoder.feed(b"".join(_frame(s + i / 6000, "1111") for i in range(6000)))
    assert decoder.dropped == 0
    assert not decoder.overloaded
    assert len(decoder._history) == 3


def test_bounded_overrun_and_discontinuity(decoder):
    decoder.feed(_frame(1, "1111") * 520_000)
    assert decoder.dropped > 500_000
    assert decoder.mode_ac == 520_000
    assert decoder.overloaded
    decoder.feed(_frame(40) + _frame(41) + _frame(42, "1111"))
    assert decoder.resets == 1
    assert not decoder.overloaded
    assert decoder.duration_s == 2
    assert decoder._nr == 3
    assert not decoder.snapshot()["t"].size


def test_compact_history_preserves_receiver_times_and_pulse_bins(decoder):
    from mode_ac.decoder import _MATCH, _pack, unpack
    data = np.array([(3598.123456789, 0xffffff, -51.12345678, 179.99999999, .000125, .059995),
                     (3599.123456789, 42, 0., -180., .002505, .003)], _MATCH)
    packed = _pack(data)
    assert packed.dtype.itemsize == 24
    decoder._history.append(packed)
    restored = unpack(**decoder.snapshot(packed=True))
    for key in ("a", "t"):
        np.testing.assert_array_equal(restored[key], data[key])
    for key in ("ilat", "ilon"):
        np.testing.assert_allclose(restored[key], data[key], atol=5.1e-8, rtol=0)
    for key in ("dt", "dt2"):
        np.testing.assert_array_equal(np.rint(restored[key] * 1e5), np.rint(data[key] * 1e5))
