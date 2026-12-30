"""Only positive scores and valid, anonymous fields leave the MB inspector."""
from concurrent.futures import ThreadPoolExecutor
from types import SimpleNamespace

import pytest

import decode_cffi as decoder
from tests.test_comm_b_formats import _weather
from tests.test_commb_native import _overlap
from tests.test_flight_details import vertical_intent

native = pytest.mark.skipif(not decoder.COMMB_INSPECT_AVAILABLE, reason="native inspector unavailable")


@native
def test_competing_interpretations_are_independent():
    tied = _overlap(63, 125)[4:11]
    track, heading = decoder.inspect_commb(tied)
    assert track == {"id": 6, "score": 56, "fields": {
        "gs": 400, "track": 270, "roll": 0, "track_rate": 1.96875, "tas": 250,
    }}
    assert heading == {"id": 7, "score": 56, "fields": {
        "ias": 512, "magnetic_heading": 0.17578125, "mach": pytest.approx(0.8),
        "baro_rate": 2016, "inertial_rate": 4000,
    }}
    rows = decoder.inspect_commb(_overlap(100, 100)[4:11])
    assert [(row["id"], row["score"]) for row in rows] == [(6, 44), (7, 56)]


@native
def test_inspector_omits_invalid_and_identifying_fields():
    for tag, index in [(0, 0), (0x10, 1), (0x20, 2), (0x30, 3)]:
        assert decoder.inspect_commb(bytes([tag]) + bytes(6)) == [{"id": index, "score": 56, "fields": {}}]
    assert decoder.inspect_commb(bytes.fromhex("ffffff00000000")) == []
    caps, = decoder.inspect_commb(bytes.fromhex("fa810100000000"))
    assert caps["fields"] == {"advertised_count": 9}
    intent, = decoder.inspect_commb(vertical_intent()[4:11])
    assert intent["fields"] == {"nav_altitude_mcp": 20000, "nav_altitude_fms": 12000, "nav_qnh": pytest.approx(1013.2)}
    weather, = decoder.inspect_commb(_weather().to_bytes(7, "big"))
    assert weather["fields"] == {"met_source": 1, "wind_speed": 60, "wind_direction": 270, "oat": -56.5}
    extra = ((35, 35, 1), (36, 46, 250), (47, 47, 1), (50, 50, 1), (51, 56, 32))
    full, = decoder.inspect_commb(_weather(extra=extra).to_bytes(7, "big"))
    assert full["fields"] == {**weather["fields"], "static_pressure": 250, "turbulence": 0, "humidity": 50}


@native
def test_inspect_parallel_calls_need_only_stateless_symbol(monkeypatch):
    # No full decode, filter rotation or shared buffer is accessible here.
    lib = SimpleNamespace(inspect_commb_v1=decoder._get_lib().inspect_commb_v1)
    monkeypatch.setattr(decoder, "_lib", lib)
    samples = [bytes(7), _overlap(63, 125)[4:11], vertical_intent()[4:11], bytes.fromhex("ffffff00000000")]
    expected = [decoder.inspect_commb(raw) for raw in samples]
    with ThreadPoolExecutor(max_workers=4) as pool:
        assert list(pool.map(decoder.inspect_commb, samples * 16)) == expected * 16


def test_inspect_requires_mb_length_and_new_library(monkeypatch):
    monkeypatch.setattr(decoder, "_lib", SimpleNamespace())
    for length in (0, 6, 8, 14):
        with pytest.raises(ValueError):
            decoder.inspect_commb(bytes(length))
    with pytest.raises(RuntimeError, match="updated native decoder"):
        decoder.inspect_commb(bytes(7))
