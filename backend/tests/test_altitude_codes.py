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


def test_census_uses_validity_and_wire_increment():
    from receiver_metrics import QualityMinute

    minute = QualityMinute()
    for code in range(8192):
        decoded = altitude(code)
        minute.altitude(4, reply(code), {} if decoded is None else {"baro_alt": decoded})
    assert minute.metres == 4096  # including M and Q both set
    assert minute.absent == 1 and minute.invalid > 0
    assert sum(minute.formats[4]) + minute.absent + minute.invalid == 4096
    assert minute.formats[4][0] == 2048
    assert minute.formats[4][1] > 1200


def test_census_ac12_and_exclusions():
    from receiver_metrics import QualityMinute

    minute = QualityMinute()
    for tc in range(32):
        for q in (0, 1):
            raw = bytes([17 << 3, 0, 0, 0, tc << 3, 2 | q, 0]) + bytes(7)
            minute.altitude(17, raw, {"baro_alt": 1000})
            minute.altitude(18, raw, {"baro_alt": 1000})
    minute.altitude(17, bytes(14), {})
    minute.altitude(17, bytes(6) + b'\x10' + bytes(7), {})
    assert minute.formats[17] == [11, 11]
    assert minute.absent == minute.invalid == 1
    assert minute.summary(True)["alt100"] == 11
    assert minute.summary(False)["alt100"] is None


def test_accepted_census_before_tracking(monkeypatch):
    import aircraft_state as state
    import config
    import time

    monkeypatch.setattr(config, "INGEST_MODE", "beast")
    receiver = state.AircraftState()
    known = bytes.fromhex("5e402ac33b460e")
    receiver.process_message({"raw": known, "timestamp": 12})
    for code, feet in [(0x10, -1000), (0x98, 0), (0x130, 1000), (0x428, 1000)]:
        assert altitude(code) == feet
        receiver.process_message({"raw": reply(code), "timestamp": 24})
    minute = receiver.receiver.quality
    assert minute.formats[4] == [3, 1]
    for corrected in (0, 1):
        answer = dict(df=20, addr=0x402AC3, correctedbits=corrected, baro_alt=1000, commb=3 << 18)
        receiver._decode(bytes([20 << 3]) + reply(0x428)[1:] + bytes(7), 0, time.time(), 36, native_decoded=answer)
    assert minute.formats[20] == [0, 1]
    assert minute.repaired == 1
