"""Boundary tests for the streaming and standalone Beast parsers."""
import asyncio
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest

import beast_client
import decode_cffi


MODE_AC = b"\x1a1" + bytes(9)
SHORT = b"\x1a2" + bytes(7) + b"1234567"
LONG = b"\x1a3" + bytes(7) + b"abcdefghijklmn"
ESCAPED = b"\x1a2" + bytes(7) + b"123456\x1a\x1a"


@pytest.fixture
def native():
    if not decode_cffi.has_beast_parser():
        pytest.skip("native parser unavailable")
    return decode_cffi.BeastParser(max_frames=2)


def test_standalone_drains_all_complete_frames_and_counts_errors(native):
    frames, malformed = native.parse_chunk(MODE_AC + SHORT + b"bad" + LONG + MODE_AC + b"XX" + ESCAPED[:-1])
    assert [f["type"] for f in frames] == [0x31, 0x32, 0x33, 0x31]
    assert malformed == 5
    assert native.parse_chunk(b"") == ([], 0)
    frames, malformed = native.parse_chunk(ESCAPED[-1:])
    assert [f["raw"] for f in frames] == [b"123456\x1a"]
    assert malformed == 0


def test_input_larger_than_native_buffer_preserves_partial_frame(native):
    assert native.parse_chunk(ESCAPED[:-1]) == ([], 0)
    frames, malformed = native.parse_chunk(ESCAPED[-1:] + (LONG + SHORT) * 2000)
    assert malformed == 0
    assert [f["raw"] for f in frames] == [b"123456\x1a"] + [b"abcdefghijklmn", b"1234567"] * 2000


def test_live_mode_s_filter_handles_old_libraries(native, monkeypatch):
    lib = decode_cffi._get_lib()
    legacy = SimpleNamespace(beast_parser_init=lib.beast_parser_init, beast_parse_chunk=lib.beast_parse_chunk)
    monkeypatch.setattr(decode_cffi, "_lib", legacy)
    parser = decode_cffi.BeastParser(max_frames=1)
    frames, malformed, skipped = parser.parse_mode_s_chunk(MODE_AC * 3 + SHORT + MODE_AC + LONG)
    assert [f["type"] for f in frames] == [0x32, 0x33]
    assert (malformed, skipped) == (0, 4)


@pytest.mark.parametrize("use_native", [False, True])
def test_live_client_drains_and_resets_on_reconnect(use_native, monkeypatch):
    messages = []
    client = beast_client.BeastClient("localhost", 30005, messages.append)
    if not use_native:
        client._native_parser = None
    elif client._native_parser is None:
        pytest.skip("native parser unavailable")
    for counter in ("malformed_bytes", "mode_ac_skipped", "reconnect_discarded_bytes"):
        monkeypatch.setattr(beast_client, counter, 0)

    async def read_stream(data):
        reader = SimpleNamespace(read=AsyncMock(side_effect=[data, b""]))
        writer = SimpleNamespace(close=Mock(), wait_closed=AsyncMock())
        monkeypatch.setattr(asyncio, "open_connection", AsyncMock(return_value=(reader, writer)))
        client._running = True
        with pytest.raises(ConnectionError):
            await client._connect_and_read()

    # A disconnect halfway through the final escape would otherwise consume
    # the next connection's first sync byte and synthesize an old frame.
    asyncio.run(read_stream(MODE_AC * 256 + b"bad" + SHORT + ESCAPED[:-1]))
    assert [f["raw"] for f in messages] == [b"1234567"]
    asyncio.run(read_stream(LONG))
    assert [f["raw"] for f in messages] == [b"1234567", b"abcdefghijklmn"]
    assert beast_client.mode_ac_skipped == 256
    assert beast_client.malformed_bytes == 3
    assert beast_client.reconnect_discarded_bytes == len(ESCAPED) - 1
