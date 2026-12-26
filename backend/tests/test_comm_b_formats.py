"""Which register a Comm-B reply is taken for: waiting broadcasts, low FMS altitudes, weather reports."""
import shutil
import subprocess
from pathlib import Path

import pytest

import aircraft_state as state
import decode_cffi as decoder
from tests.test_flight_details import _bits, vertical_intent
from tests.test_live_values_expire import ICAO, _crc, all_call

native = pytest.mark.skipif(not state._NATIVE_DECODE, reason="native library unavailable")


def _decode(raw, dr=0, um=0):
    head = bytes([raw[0], dr << 3 | um >> 3, (um & 7) << 5]) + raw[3:11]
    decoder.decode_message(all_call())  # makes the address known
    return decoder.decode_message(head + (_crc(head) ^ ICAO).to_bytes(3, "big"))


@native
@pytest.mark.parametrize("dr, um, read", [(0, 0, True), (4, 0, True), (5, 0, True), (1, 0, False), (31, 0, False),
                                          (0, 1, False), (4, 1, False)])
def test_a_waiting_broadcast_does_not_make_a_reply_noise(dr, um, read):
    assert ("nav_qnh" in _decode(vertical_intent(), dr, um)) is read


@native
def test_an_fms_altitude_near_the_ground():
    low = _decode(vertical_intent(mcp=3008, fms=384, qnh=997))
    assert (low["nav_altitude_mcp"], low["nav_altitude_fms"]) == (3008, 384) and low["nav_qnh"] == pytest.approx(997)
    # Not without the selected altitude and the pressure setting beside it.
    for missing in ((1, 13), (27, 39)):
        raw = vertical_intent(mcp=3008, fms=384, qnh=997)
        mb = int.from_bytes(raw[4:11], "big") & ~_bits((*missing, (1 << (missing[1] - missing[0] + 1)) - 1))
        assert "nav_altitude_fms" not in _decode(raw[:4] + mb.to_bytes(7, "big") + raw[11:])


def _weather(source=1, wind=60, direction=270, oat=-56.5, extra=()):
    return _bits((1, 4, source), (5, 5, 1), (6, 14, wind), (15, 23, round(direction * 256 / 180)),
                 (24, 34, round(oat * 4) % 2048), *extra)


POSITION = 0x58C385B91A66AB  # an ADS-B position (BDS 0,5) a radar read back, heard 20 Dec 2026


@pytest.mark.skipif(not shutil.which("cc"), reason="requires a C compiler")
def test_weather_reports(tmp_path):
    good = [_weather(), _weather(source=4, wind=250, oat=12.25), _weather(extra=((35, 35, 1), (36, 46, 238)))]
    bad = [POSITION, _weather(source=0), _weather(source=5), _weather(wind=251), _weather(oat=-81), _weather(oat=61),
           _weather() & ~_bits((5, 5, 1)), _weather(extra=((36, 46, 238),)), _weather(extra=((48, 49, 1),)),
           _weather(extra=((51, 56, 9),))]
    source = Path(__file__).resolve().parents[1] / "native"
    binary = tmp_path / "weather"
    harness = """
        #include <stdio.h>
        #include <stdlib.h>
        #include "comm_b.c"
        int main(int n, char **v) {
            for (int i = 1; i < n; ++i) {
                struct modesMessage mm = {0};
                unsigned long long mb = strtoull(v[i], NULL, 16);
                for (int j = 0; j < 7; ++j) mm.MB[j] = mb >> (48 - 8 * j);
                int score = decodeBDS44(&mm, true);
                printf("%d %d %.0f %.2f %d\\n", score > 0, mm.wind_speed, mm.wind_direction, mm.oat, mm.static_pressure);
            }
            return 0;
        }
    """
    subprocess.run(["cc", "-ffunction-sections", "-Wl,--gc-sections", "-I", source, "-x", "c", "-", "-lm", "-o", binary],
                   input=harness, text=True, check=True)
    out = subprocess.check_output([binary, *(f"{mb:x}" for mb in good + bad)], text=True).splitlines()
    assert out[:3] == ["1 60 270 -56.50 0", "1 250 270 12.25 0", "1 60 270 -56.50 238"]
    assert [line[0] for line in out[3:]] == ["0"] * len(bad)
