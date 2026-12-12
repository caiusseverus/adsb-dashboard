"""Native velocity output, ABI compatibility and surface CPR."""
from types import SimpleNamespace

import pyModeS as pms
import pytest

import decode_cffi as decoder


VELOCITY = bytes.fromhex("8D485020994409940838175B284F")
SURFACE = bytes.fromhex("8C4841753AAB238733C8CD4020B1")


def _tc19(subtype, ew, ns, vertical):
    # Two 11-bit horizontal fields followed by the 11-bit vertical field.
    me = (19 << 51) | (subtype << 48) | (ew << 32) | (ns << 21) | (vertical << 10)
    prefix = f"8D485020{me:014X}"
    return bytes.fromhex(prefix + f"{pms.crc(prefix + '000000'):06X}")


def test_velocity_batch_matches_single_and_resets_fields():
    batcher = decoder.DecodeBatcher(max_messages=1)
    if not batcher._has_velocity:
        pytest.skip("native velocity extension unavailable")
    messages = [(raw, 0, 0) for raw in (
        VELOCITY, _tc19(1, 1, 1, 0), _tc19(2, 4, 5, 1025),
        _tc19(3, 0, 151, 0), _tc19(4, 1280, 1125, 0), _tc19(1, 0, 1, 3),
    )]
    results = batcher.decode_batch(messages)
    assert results == [decoder.decode_message(*msg) for msg in messages]
    velocity, stopped, fast, indicated, true, missing = results
    assert velocity["tc19"] and velocity["nac_v"] == 0
    assert velocity["gs"] == pytest.approx(159.201, abs=0.001)
    assert velocity["heading"] == pytest.approx(182.8804, abs=0.001)
    assert velocity["heading_type"] == 1
    assert velocity["geom_rate"] == -832 and "baro_rate" not in velocity
    assert stopped["gs"] == 0 and "heading" not in stopped
    assert fast["gs"] == 20 and fast["baro_rate"] == 0 and "geom_rate" not in fast
    assert indicated["ias"] == 150 and "heading" not in indicated
    assert true["tas"] == 400 and true["heading"] == 90 and true["heading_type"] == 4
    assert "gs" not in missing and missing["geom_rate"] == 128

    surface, = batcher.decode_batch([(SURFACE, 0, 0)])
    assert not surface["tc19"] and "gs" not in surface and "geom_rate" not in surface


def test_legacy_velocity_abi(monkeypatch):
    lib = decoder._get_lib()
    legacy = SimpleNamespace(decode_message=lib.decode_message)
    if hasattr(lib, "decode_messages_batch"):
        legacy.decode_messages_batch = lib.decode_messages_batch
    monkeypatch.setattr(decoder, "_lib", legacy)
    messages = [(VELOCITY, 0, 0), (SURFACE, 0, 0)]
    results = decoder.DecodeBatcher().decode_batch(messages)
    assert results == [decoder.decode_message(*msg) for msg in messages]
    assert "tc19" not in results[0] and results[0]["heading_type"] == 1
    assert results[1]["cpr_type"] == 1


def test_native_surface_pair():
    position = decoder.solve_cpr_surface(52, 4, 115609, 116941, 39199, 110269, 1)
    assert position == pytest.approx((52.320607, 4.734735), abs=1e-6)
