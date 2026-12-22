"""Both altitude codes of surveillance replies: 25 ft steps, and the older 100 ft (Gillham) one light aircraft use."""
import pyModeS as pms
import pytest

import decode_cffi

pytestmark = pytest.mark.skipif(not decode_cffi.has_beast_parser(), reason="native decoder not built")


def reply(code):
    """A DF4 reply with this 13-bit altitude code, from an address the decoder has just confirmed."""
    head = bytes([4 << 3, 0, code >> 8, code & 255])
    parity = pms.crc((head + bytes(3)).hex().upper(), encode=True) ^ 0x402AC3
    return head + parity.to_bytes(3, "big")


def altitude(code):
    known, answer = decode_cffi.DecodeBatcher().decode_batch(
        [(bytes.fromhex("5e402ac33b460e"), 0, 12), (reply(code), 0, 24)])
    assert known["addr"] == answer["addr"] == 0x402AC3
    return answer.get("baro_alt")


def test_every_altitude_code_matches_pymodes():
    feet = 0
    for code in range(1 << 13):
        if code & 0x40:
            continue  # metres, which nobody sends
        want = pms.common.altitude(f"{code:013b}")
        if want is not None and want < -1200:
            want = None
        got = altitude(code)
        assert got == want, f"{code:013b}"
        feet += got is not None and not code & 0x10
    assert feet > 1200


@pytest.mark.parametrize("code, feet", [("0010100100010", 1900), ("0011010001010", 8000), ("0010000101000", 1000)])
def test_heard_from_light_aircraft(code, feet):
    assert altitude(int(code, 2)) == feet
