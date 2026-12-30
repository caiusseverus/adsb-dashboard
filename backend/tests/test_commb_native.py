"""The optional diagnostic sidecar must preserve native decoding and old ABIs."""
from pathlib import Path
import shutil
import subprocess
from types import SimpleNamespace

import pytest

import aircraft_state
import config
import decode_cffi as decoder
from tests.test_flight_details import _bits, all_call, comm_b, track_and_turn, vertical_intent
from tests.test_live_values_expire import ICAO, _crc

PRESENT = 1 << 48


def _overlap(rate, speed):
    # BDS 5,0 track rate and TAS also make plausible 6,0 vertical rates.
    return comm_b(_bits((1, 1, 1), (12, 13, 3), (14, 23, 512), (24, 24, 1), (25, 34, 200),
                        (35, 35, 1), (36, 45, rate), (46, 46, 1), (47, 56, speed)))


def _reply21(dr, um):
    head = bytes([21 << 3, dr << 3 | um >> 3, (um & 7) << 5, 0]) + bytes(7)
    return head + (_crc(head) ^ ICAO).to_bytes(3, "big")


@pytest.mark.skipif(not aircraft_state._NATIVE_DECODE, reason="native library unavailable")
def test_commb_words_and_compatibility(monkeypatch):
    lib = decoder._get_lib()
    if not decoder._has_commb(lib):
        pytest.skip("native Comm-B diagnostics unavailable")
    monkeypatch.setattr(config, "COMMB_DIAGNOSTICS", True)
    mask = 0xFA8101
    frames = [(raw, 0, 0) for raw in (
        all_call(), comm_b(0), comm_b(0xFFFFFF00000000), comm_b(mask << 32),
        _overlap(63, 125), _overlap(100, 100), _overlap(0, 100),
        _reply21(1, 1), _reply21(4, 1), _reply21(5, 0), vertical_intent(), track_and_turn(),
    )]
    batcher = decoder.DecodeBatcher(max_messages=1)
    decoded = batcher.decode_batch(frames)
    assert decoded == [decoder.decode_message(*args) for args in frames]
    assert "commb" not in decoded[0]
    empty = 1 | (1 << 9) | (2 << 18)
    both = (1 << 6) | (1 << 7)
    assert [row["commb"] ^ PRESENT for row in decoded[1:]] == [
        empty, 0, 16 | (16 << 9) | (4 << 18) | (mask << 24),
        both | (both << 9) | (1 << 18), both | (128 << 9) | (9 << 18), both | (64 << 9) | (8 << 18),
        1 << 22, 2 << 22, empty, 32 | (32 << 9) | (7 << 18), 64 | (64 << 9) | (8 << 18),
    ]
    # Overwrite the old Comm-B slots with unrelated, rejected and malformed frames.
    batcher.decode_batch([frames[0], frames[0], (bytes(14), 0, 0), (b"", 0, 0)])
    assert list(batcher._commb[0:4]) == [0] * 4
    assert decoded[3]["commb"] >> 24 == (1 << 24) | mask

    plain = [{key: value for key, value in row.items() if key != "commb"} for row in decoded]
    monkeypatch.setattr(config, "COMMB_DIAGNOSTICS", False)
    assert decoder.DecodeBatcher().decode_batch(frames) == plain
    assert [decoder.decode_message(*args) for args in frames] == plain
    monkeypatch.setattr(config, "COMMB_DIAGNOSTICS", True)
    old = SimpleNamespace(**{name: getattr(lib, name) for name in dir(lib)
                             if name.startswith("decode_message") and not name.endswith("commb_v1")})
    monkeypatch.setattr(decoder, "_lib", old)
    assert decoder.DecodeBatcher().decode_batch(frames) == plain
    assert [decoder.decode_message(*args) for args in frames] == plain


@pytest.mark.skipif(not shutil.which("cc"), reason="requires a C compiler")
def test_corrected_skip_and_synthetic_three_way_scores(tmp_path):
    source = Path(__file__).resolve().parents[1] / "native"
    binary = tmp_path / "scores"
    harness = """
        #include "comm_b.c"
        static int no_match(struct modesMessage *mm, bool store) { assert(!store); return 0; }
        static int low(struct modesMessage *mm, bool store) { assert(!store); return 5; }
        static int high(struct modesMessage *mm, bool store) {
            if (store) mm->commb_format = COMMB_GICB_CAPS;
            return 8;
        }
        int main(void) {
            struct modesMessage mm = {.correctedbits = 1};
            uint64_t word;
            decodeCommBWithDiagnostics(&mm, &word);
            assert(word == ((1ULL << 48) | (3 << 22)));
            mm.correctedbits = 0;
            for (int i = 0; i < 9; i++) comm_b_decoders[i] = no_match;
            comm_b_decoders[1] = comm_b_decoders[2] = comm_b_decoders[4] = low;
            decodeCommBWithDiagnostics(&mm, &word);
            assert(word == ((1ULL << 48) | (1 << 18) | (22 << 9) | 22));
            comm_b_decoders[4] = high; // replace an earlier tie with a unique winner
            for (int bit = 0; bit < 24; ++bit) {
                memset(mm.MB, 0, sizeof(mm.MB));
                mm.MB[bit / 8] = 0x80 >> (bit % 8);
                decodeCommBWithDiagnostics(&mm, &word);
                assert(word == ((1ULL << 48) | (1ULL << (47-bit)) | (4 << 18) | (16 << 9) | 22));
            }
        }
    """
    sources = ["decode_api", "mode_s", "mode_ac", "crc", "cpr", "icao_filter", "ais_charset", "fasthash"]
    subprocess.run(["cc", "-I", source, "-x", "c", "-", *(source / f"{name}.c" for name in sources),
                    "-lm", "-o", binary], input=harness, text=True, check=True)
    subprocess.run([binary], check=True)
