"""Socket read timestamps and per-stream identity survive both parser paths."""

import asyncio
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest

import beast_client


@pytest.mark.parametrize("native", [False, True])
def test_receipt_is_taken_at_frame_completion_before_dispatch(monkeypatch, native):
    frames = []
    client = beast_client.BeastClient("localhost", 30005, frames.append, name="MLAT west")
    if not native:
        client._native_parser = None
    elif client._native_parser is None:
        pytest.skip("native Beast parser unavailable")

    clock = Mock(wraps=beast_client.time)
    clock.time.side_effect = [100, 101, 90]
    clock.monotonic.side_effect = [1, 2, 3]
    monkeypatch.setattr(beast_client, "time", clock)
    monkeypatch.setattr(beast_client, "chunk_timings", [])
    wire = b"\x1a2" + (123).to_bytes(6, "big") + b"\x3c1234567"

    async def read(*chunks):
        reader = SimpleNamespace(read=AsyncMock(side_effect=[*chunks, b""]))
        writer = SimpleNamespace(close=Mock(), wait_closed=AsyncMock())
        monkeypatch.setattr(asyncio, "open_connection", AsyncMock(return_value=(reader, writer)))
        client._running = True
        with pytest.raises(ConnectionError):
            await client._connect_and_read()

    asyncio.run(read(wire[:5], wire[5:] + wire))
    asyncio.run(read(wire))
    assert [(f["received_wall"], f["received_mono"], f["connection_generation"], f["sequence"])
            for f in frames] == [(101, 2, 1, 1), (101, 2, 1, 2), (90, 3, 2, 3)]
    assert all(f["timestamp"] == 123 and f["source"] == "MLAT west" for f in frames)

    # Direct replay must never inherit live timing after a disconnect.
    client._buf.extend(wire)
    client._parse_frames()
    assert frames[-1] == {"raw": b"1234567", "timestamp": 123, "signal": 60, "type": 0x32}


@pytest.mark.parametrize("native", [False, True])
def test_read_endpoint_available_to_first_callback_across_large_read(monkeypatch, native):
    frames = []
    client = beast_client.BeastClient("localhost", 30005, lambda f: frames.append(f.copy()), name="receiver")
    if not native:
        client._native_parser = None
    elif client._native_parser is None:
        pytest.skip("native Beast parser unavailable")

    def wire(ticks):
        body = ticks.to_bytes(6, "big") + b"\x3c1234567"
        return b"\x1a2" + body.replace(b"\x1a", b"\x1a\x1a")

    marker = int.from_bytes(b"\xff\x00MLAT", "big")
    timestamps = [*range(1, 241), 239, 0, marker]
    chunk = b"".join(map(wire, timestamps))
    assert len(chunk) < 4096
    reader = SimpleNamespace(read=AsyncMock(side_effect=[chunk, wire(marker) + wire(0), b""]))
    writer = SimpleNamespace(close=Mock(), wait_closed=AsyncMock())
    monkeypatch.setattr(asyncio, "open_connection", AsyncMock(return_value=(reader, writer)))
    monkeypatch.setattr(beast_client, "chunk_timings", [])
    client._running = True
    with pytest.raises(ConnectionError):
        asyncio.run(client._connect_and_read())

    assert [f["timestamp"] for f in frames] == timestamps + [marker, 0]
    assert [f["read_end_ticks"] for f in frames] == [239] * len(timestamps) + [None, None]
