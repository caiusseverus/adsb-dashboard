"""Exercise the socket reader, including the bounded wait between Beast reads."""
import asyncio
import time
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest

import beast_client
from frame_queue import FrameQueue


def _stream(monkeypatch, inbox, chunks, delivered):
    reader = SimpleNamespace(read=AsyncMock(side_effect=[*chunks, b""]))
    writer = SimpleNamespace(close=Mock(), wait_closed=AsyncMock())
    monkeypatch.setattr(asyncio, "open_connection", AsyncMock(return_value=(reader, writer)))
    client = beast_client.BeastClient("localhost", 1, name="receiver", inbox=inbox, on_batch=delivered)
    client._running = True
    return client, writer


# Each 4096-byte read delivers 256 complete short frames without escaping.
READ = (b"\x1a2" + (123).to_bytes(6, "big") + b"\x3c1234567") * 256


@pytest.mark.asyncio
@pytest.mark.parametrize("native", [False, True])
async def test_burst_waits_for_drain_and_preserves_frames(monkeypatch, native):
    inbox = FrameQueue(20_000)
    drops = []
    received = []
    pauses = []

    async def drain(delay):
        pauses.append(delay)
        # Model a decoder that catches up partway through each burst.
        assert 18_000 <= inbox.qsize() <= 18_255
        while not inbox.empty():
            received.append(inbox.get_nowait()[0])

    client, writer = _stream(monkeypatch, inbox, [READ] * 145,
                             lambda frames: drops.append(inbox.put_frames(frames, None)))
    monkeypatch.setattr(beast_client, "asyncio", SimpleNamespace(
        open_connection=asyncio.open_connection, wait_for=asyncio.wait_for, sleep=drain))
    if native and client._native_parser is None:
        pytest.skip("Native parser unavailable")
    if not native:
        client._native_parser = None
    with pytest.raises(ConnectionError, match="Remote closed"):
        await client._connect_and_read()
    while not inbox.empty():
        received.append(inbox.get_nowait()[0])
    assert len(pauses) == 2
    assert sum(drops) == 0
    assert [f["sequence"] for f in received] == list(range(1, 145 * 256 + 1))
    assert all(f["timestamp"] == f["read_end_ticks"] == 123 and
               f["received_mono"] <= f["enqueued_mono"] for f in received)
    writer.close.assert_called_once()


@pytest.mark.asyncio
async def test_stalled_decoder_has_one_wait_budget_and_counts_overflow(monkeypatch):
    inbox = FrameQueue(1024)
    drops = []
    client, _ = _stream(monkeypatch, inbox, [READ] * 20,
                        lambda frames: drops.append(inbox.put_frames(frames, None)))
    clock = Mock(wraps=time)
    now = 10.0
    clock.monotonic.side_effect = lambda: now

    async def delay(seconds):
        nonlocal now
        now += seconds

    monkeypatch.setattr(beast_client, "time", clock)
    monkeypatch.setattr(beast_client, "asyncio", SimpleNamespace(
        open_connection=asyncio.open_connection, wait_for=asyncio.wait_for, sleep=delay))
    with pytest.raises(ConnectionError, match="Remote closed"):
        await client._connect_and_read()
    assert now == pytest.approx(10 + beast_client._BURST_WAIT_S)
    assert inbox.full()
    assert sum(drops) == 16 * 256


@pytest.mark.asyncio
async def test_cancellation_during_backpressure_closes_socket(monkeypatch):
    inbox = FrameQueue(1024)
    waiting = asyncio.Event()

    async def wait(seconds):
        waiting.set()
        await asyncio.Future()

    client, writer = _stream(monkeypatch, inbox, [READ] * 5,
                             lambda frames: inbox.put_frames(frames, None))
    monkeypatch.setattr(beast_client, "asyncio", SimpleNamespace(
        open_connection=asyncio.open_connection, wait_for=asyncio.wait_for, sleep=wait))
    task = asyncio.create_task(client._connect_and_read())
    await asyncio.wait_for(waiting.wait(), 1)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert inbox.qsize() == 1024
    assert not client.connected
    writer.wait_closed.assert_awaited_once()


@pytest.mark.asyncio
async def test_budget_rearms_only_after_recovery(monkeypatch):
    inbox = FrameQueue(1024)
    now = 0.0
    drops = []

    def deliver(frames):
        drops.append(inbox.put_frames(frames, None))
        if len(drops) == 6:
            # Drain below half capacity only after two overflow reads.
            while not inbox.empty():
                inbox.get_nowait()

    async def delay(seconds):
        nonlocal now
        now += seconds

    client, _ = _stream(monkeypatch, inbox, [READ] * 11, deliver)
    clock = Mock(wraps=time)
    clock.monotonic.side_effect = lambda: now
    monkeypatch.setattr(beast_client, "time", clock)
    monkeypatch.setattr(beast_client, "asyncio", SimpleNamespace(
        open_connection=asyncio.open_connection, wait_for=asyncio.wait_for, sleep=delay))
    with pytest.raises(ConnectionError, match="Remote closed"):
        await client._connect_and_read()
    assert now == pytest.approx(2 * beast_client._BURST_WAIT_S)
    assert drops == [0] * 4 + [256, 256] + [0] * 4 + [256]
