"""
Unit tests for BeastClient._unescape and _parse_frames.

No network connection required — all tests inject raw bytes directly.
"""

import sys
import os
sys.path.insert(0, os.path.dirname(os.path.dirname(__file__)))

from beast_client import BeastClient


def make_client(messages: list) -> BeastClient:
    """Create a BeastClient whose on_message appends to `messages`."""
    return BeastClient("localhost", 30005, lambda msg: messages.append(msg))


# ---------------------------------------------------------------------------
# _unescape
# ---------------------------------------------------------------------------

class TestUnescape:
    def setup_method(self):
        self.client = make_client([])

    def test_normal_bytes(self):
        # 7 plain bytes — no escaping needed
        buf = bytearray(b"\x01\x02\x03\x04\x05\x06\x07extra")
        data, end = self.client._unescape(buf, 0, 7)
        assert data == b"\x01\x02\x03\x04\x05\x06\x07"
        assert end == 7

    def test_escaped_0x1a(self):
        # 0x1a 0x1a in the stream represents a single 0x1a byte
        buf = bytearray(b"\x1a\x1a\x02\x03")
        data, end = self.client._unescape(buf, 0, 3)
        assert data == b"\x1a\x02\x03"
        assert end == 4  # consumed 4 raw bytes to produce 3 unescaped

    def test_partial_read_returns_none(self):
        # Buffer ends before enough unescaped bytes are available
        buf = bytearray(b"\x01\x02")
        data, end = self.client._unescape(buf, 0, 5)
        assert data is None
        assert end is None

    def test_partial_escape_pair_returns_none(self):
        # Buffer ends mid-escape sequence (0x1a at end, no second byte yet)
        buf = bytearray(b"\x01\x1a")
        data, end = self.client._unescape(buf, 0, 2)
        assert data is None
        assert end is None

    def test_framing_error_unescaped_sync(self):
        # 0x1a followed by a non-0x1a byte signals a new frame start — framing error
        buf = bytearray(b"\x01\x1a\x33\x99")
        data, end = self.client._unescape(buf, 0, 3)
        assert data is False

    def test_start_offset(self):
        # start parameter is respected
        buf = bytearray(b"\x00\x00\xAA\xBB\xCC")
        data, end = self.client._unescape(buf, 2, 3)
        assert data == b"\xAA\xBB\xCC"
        assert end == 5


# ---------------------------------------------------------------------------
# _parse_frames / _dispatch integration
# ---------------------------------------------------------------------------

def _build_frame(msg_type: int, timestamp: bytes, signal: int, payload: bytes) -> bytearray:
    """Build a raw Beast frame with proper 0x1a escaping in the body."""
    body = timestamp + bytes([signal]) + payload
    escaped = bytearray()
    for b in body:
        escaped.append(b)
        if b == 0x1A:
            escaped.append(0x1A)  # escape
    return bytearray([0x1A, msg_type]) + escaped


class TestParseFrames:
    def setup_method(self):
        self.messages = []
        self.client = make_client(self.messages)

    def _feed(self, data: bytes):
        self.client._buf.extend(data)
        self.client._parse_frames()

    def test_single_short_frame(self):
        # Mode-S short: type 0x32, 7-byte payload
        ts = b"\x00\x01\x02\x03\x04\x05"
        payload = bytes(7)
        frame = _build_frame(0x32, ts, 0xAB, payload)
        self._feed(frame)
        assert len(self.messages) == 1
        assert self.messages[0]["type"] == 0x32
        assert self.messages[0]["signal"] == 0xAB
        assert self.messages[0]["timestamp"] == 0x000102030405

    def test_single_long_frame(self):
        # Mode-S long: type 0x33, 14-byte payload
        ts = b"\x00\x00\x00\x00\x00\x01"
        payload = bytes(14)
        frame = _build_frame(0x33, ts, 0x10, payload)
        self._feed(frame)
        assert len(self.messages) == 1
        assert self.messages[0]["type"] == 0x33

    def test_two_consecutive_frames(self):
        ts = b"\x00\x00\x00\x00\x00\x01"
        f1 = _build_frame(0x32, ts, 0x01, bytes(7))
        f2 = _build_frame(0x33, ts, 0x02, bytes(14))
        self._feed(f1 + f2)
        assert len(self.messages) == 2

    def test_partial_frame_waits_for_more(self):
        ts = b"\x00\x00\x00\x00\x00\x01"
        frame = _build_frame(0x32, ts, 0x01, bytes(7))
        # Feed only the first half
        self._feed(frame[:len(frame) // 2])
        assert len(self.messages) == 0
        # Feed the rest
        self._feed(frame[len(frame) // 2:])
        assert len(self.messages) == 1

    def test_sync_recovery_skips_garbage(self):
        garbage = b"\xDE\xAD\xBE\xEF"
        ts = b"\x00\x00\x00\x00\x00\x01"
        frame = _build_frame(0x32, ts, 0x55, bytes(7))
        self._feed(garbage + frame)
        assert len(self.messages) == 1

    def test_unknown_type_byte_skipped(self):
        # 0x1A followed by an unknown type byte (not 0x31/0x32/0x33) — should skip
        bad = bytearray([0x1A, 0xFF])
        ts = b"\x00\x00\x00\x00\x00\x01"
        good = _build_frame(0x32, ts, 0x01, bytes(7))
        self._feed(bad + good)
        assert len(self.messages) == 1

    def test_escaped_0x1a_in_payload_decoded_correctly(self):
        # Force a 0x1A byte in the payload — it must be escaped in the raw stream
        ts = b"\x00\x00\x00\x00\x00\x01"
        payload = bytes([0x1A] + [0x00] * 6)  # first payload byte is 0x1A
        frame = _build_frame(0x32, ts, 0x01, payload)
        self._feed(frame)
        assert len(self.messages) == 1
        assert self.messages[0]["raw"].startswith(b"\x1A")

    def test_mode_ac_frame(self):
        # Mode-AC (0x31) frames are silently dropped before dispatch — no ICAO address,
        # useless to process_message, and ~10-20% of traffic at a typical receiver.
        ts = b"\x00\x00\x00\x00\x00\x01"
        frame = _build_frame(0x31, ts, 0x20, bytes(2))
        self._feed(frame)
        assert len(self.messages) == 0

    def test_native_parser_matches_python_parser(self):
        ts1 = b"\x00\x00\x00\x00\x00\x01"
        ts2 = b"\x00\x00\x00\x00\x00\x02"
        payload1 = bytes([0x1A] + [0x00] * 6)
        payload2 = bytes(range(14))
        stream = _build_frame(0x32, ts1, 0x11, payload1) + _build_frame(0x33, ts2, 0x22, payload2)

        py_messages = []
        py_client = make_client(py_messages)
        py_client._native_parser = None
        py_client._buf.extend(stream)
        py_client._parse_frames()

        native_messages = []
        native_client = make_client(native_messages)
        if native_client._native_parser is None:
            return
        native_client._parse_frames_native(bytes(stream))

        assert native_messages == py_messages


# ---------------------------------------------------------------------------
# Stream names in the log
# ---------------------------------------------------------------------------

def test_log_lines_name_the_stream(monkeypatch, caplog):
    """Several streams run at once, so a timeout must say which one went quiet."""
    import asyncio
    import logging

    client = BeastClient("localhost", 30005, lambda msg: None, name="feed-a")

    async def quiet_stream():
        client._running = False
        raise asyncio.TimeoutError

    monkeypatch.setattr(client, "_connect_and_read", quiet_stream)
    with caplog.at_level(logging.WARNING, logger="beast_client"):
        asyncio.run(client.run())

    assert "feed-a" in caplog.text
    assert "timed out" in caplog.text


def _log_of(monkeypatch, caplog, steps, **options):
    """Runs a client against a clock and a stream that does each step: an exception, or (seconds, data)."""
    import asyncio
    import logging

    import beast_client

    now, steps = [1000.0], list(steps)
    client = BeastClient("localhost", 30005, lambda msg: None, name="feed-a", **options)

    class Reader:
        async def read(self, _size):
            if len(steps) == 1:
                client._running = False
            step = steps.pop(0)
            if isinstance(step, Exception):
                now[0] += 30 if isinstance(step, asyncio.TimeoutError) else 5
                raise step
            now[0] += step
            return b"\x00"

    class Writer:
        def close(self):
            pass

        async def wait_closed(self):
            pass

    async def connect(*_):
        return Reader(), Writer()

    async def no_wait(_s):
        pass

    monkeypatch.setattr(beast_client.asyncio, "open_connection", connect)
    monkeypatch.setattr(beast_client.asyncio, "sleep", no_wait)
    monkeypatch.setattr(beast_client.time, "monotonic", lambda: now[0])
    with caplog.at_level(logging.INFO, logger="beast_client"):
        asyncio.run(client.run())
    return [r.getMessage() for r in caplog.records]


def test_a_silent_stream_is_logged_once_and_once_when_it_is_back(monkeypatch, caplog):
    import asyncio
    lines = _log_of(monkeypatch, caplog, [1, *[asyncio.TimeoutError() for _ in range(20)], 2, 1, asyncio.TimeoutError()])
    assert lines == ["Beast stream timed out: feed-a (no data for 30 s) – retrying",
                     "Beast stream is back: feed-a, after 602 s without data",
                     "Beast stream timed out: feed-a (no data for 30 s) – retrying"]


def test_a_stream_that_is_often_quiet_is_logged_only_after_its_time(monkeypatch, caplog):
    import asyncio
    quiet = [asyncio.TimeoutError() for _ in range(9)]
    assert _log_of(monkeypatch, caplog, [*quiet, 5, *quiet, 5], silent_after_s=300) == []
    caplog.clear()
    lines = _log_of(monkeypatch, caplog, [*quiet, *quiet, 5], silent_after_s=300)
    assert lines == ["Beast stream timed out: feed-a (no data for 300 s) – retrying",
                     "Beast stream is back: feed-a, after 545 s without data"]


def test_a_failing_connection_is_logged_once_for_each_reason(monkeypatch, caplog):
    refused = [ConnectionRefusedError("refused") for _ in range(4)]
    lines = _log_of(monkeypatch, caplog, [*refused, OSError("no route"), ConnectionRefusedError("refused"), 1])
    assert [line.split("): ")[-1].split(" –")[0] for line in lines[:2]] == ["refused", "no route"]
    assert lines[2:] == ["Beast stream is back: feed-a, after 31 s without data"]


def test_small_packets_are_read_together_and_none_is_lost():
    import asyncio

    packets = 40
    batches = []

    async def play():
        async def send(_, writer):
            for i in range(packets):
                writer.write(b"\x1a2" + (12_000 * (i + 1)).to_bytes(6, "big").replace(b"\x1a", b"\x1a\x1a")
                             + b"\x20" + bytes.fromhex("5D40621D4F94D7"))
                await writer.drain()
                await asyncio.sleep(0.002)
            await asyncio.sleep(0.1)
            writer.close()

        async with await asyncio.start_server(send, "127.0.0.1", 0) as server:
            client = BeastClient("127.0.0.1", server.sockets[0].getsockname()[1], on_batch=batches.append)
            client._running = True
            try:
                await client._connect_and_read()
            except ConnectionError:
                pass

    asyncio.run(play())
    assert [frame["timestamp"] for batch in batches for frame in batch] == [12_000 * (i + 1) for i in range(packets)]
    assert len(batches) <= packets / 2


def test_a_connection_that_held_is_made_again_at_once_and_one_that_did_not_only_after_a_wait(monkeypatch):
    import asyncio

    import beast_client

    monkeypatch.setattr(beast_client, "_RETRY_S", 0.4)
    came, left = [], []

    async def play():
        loop, done = asyncio.get_running_loop(), asyncio.Event()

        async def drop(_, writer):
            came.append(loop.time())
            if len(came) == 1:               # as the Pi's receiver does when its Wi-Fi stalls: after a while, without a word
                await asyncio.sleep(0.6)
            left.append(loop.time())
            writer.close()
            if len(came) == 4:
                done.set()

        async with await asyncio.start_server(drop, "127.0.0.1", 0) as server:
            client = BeastClient("127.0.0.1", server.sockets[0].getsockname()[1], lambda msg: None)
            running = asyncio.create_task(client.run())
            await asyncio.wait_for(done.wait(), 10)
            running.cancel()
            await asyncio.gather(running, return_exceptions=True)

    asyncio.run(play())
    assert came[1] - left[0] < 0.2
    assert all(later - earlier > 0.35 for earlier, later in zip(came[1:], came[2:]))
