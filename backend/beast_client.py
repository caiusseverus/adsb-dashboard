"""
Beast TCP client.

Beast binary format:
  0x1a          – frame sync (never escaped)
  <type>        – 0x31 (Mode-AC, 2-byte msg)
                  0x32 (Mode-S short, 7-byte msg)
                  0x33 (Mode-S long, 14-byte msg)
  <6 bytes>     – 12 MHz timestamp (big-endian)
  <1 byte>      – signal level (RSSI)
  <N bytes>     – message payload

Any 0x1a byte *inside* the data (timestamp/signal/message) is escaped as
0x1a 0x1a.  The leading sync 0x1a is never escaped.
"""

import asyncio
import logging
import time
from collections import deque
from typing import Callable, Optional, Tuple, Union

from beast_clock import UNTIMED
from frame_queue import FrameQueue
from beast_control import BeastControl

try:
    import decode_cffi as _decode_cffi
except Exception:  # pragma: no cover - native parser is optional at runtime
    _decode_cffi = None

log = logging.getLogger(__name__)

_MSG_LEN = {0x31: 2, 0x32: 7, 0x33: 14}
_READ_BYTES = 4096
# The receiver sends a packet every few milliseconds, and each read wakes every thread down the line.
# This pause lets a few packets come together, which about halves the load. The time of a message is
# not affected: it comes from the receiver's own clock.
_GATHER_S = 0.02
# Leave room for concurrent reads from the receiver and MLAT feeds. Bound
# the delay across a whole burst, not per read, so overload still sheds work.
_BURST_WAIT_S = 1.0
_DRAIN_POLL_S = 0.01
_RETRY_S = 5.0   # from one try to connect to the next: one that held for longer is made again at once

# Cumulative count of non-0x1A bytes discarded while re-synchronising the frame
# stream (readsb: stats_current.remote_malformed_beast).  Exposed via /api/debug/perf.
# All BeastClient instances (main + MLAT) aggregate into this single counter.
malformed_bytes: int = 0
mode_ac_skipped: int = 0
reconnect_discarded_bytes: int = 0
chunk_timings: deque[dict[str, float | int | str]] = deque(maxlen=400)


def _record_chunk_timing(sample: dict[str, float | int | str]) -> None:
    chunk_timings.append(sample)

class BeastClient:
    def __init__(self, host: str, port: int, on_message: Callable[[dict], None] | None = None,
                 name: str = "Beast", *, on_batch: Callable[[list[dict]], None] | None = None,
                 connections: int = 0, silent_after_s: float = 0.0, control: BeastControl | None = None,
                 inbox: FrameQueue | None = None):
        if (on_message is None) == (on_batch is None):
            raise ValueError("Supply exactly one Beast message or batch handler")
        self.control = control
        self._inbox = inbox
        self._on_batch = on_batch
        self._name = name  # says in the log which stream a line is about
        self._host = host
        self._port = port
        self._on_message = on_message
        self._buf = bytearray()
        self._running = False
        # A client that replaces another goes on counting, as the count tells streams apart.
        self.connections = connections
        self.connected = False
        self._sequence = 0
        self._silent_after_s = silent_after_s  # no data for less than this is usual, and not worth a line
        self._data_mono = time.monotonic()     # when data last came
        self._told: set[str] = set()           # what the log says is wrong; each once until data comes again
        self._native_parser = None
        if _decode_cffi is not None:
            try:
                if _decode_cffi.has_beast_parser():
                    self._native_parser = _decode_cffi.BeastParser()
            except Exception:
                log.debug("BeastClient: native parser unavailable", exc_info=True)

    async def run(self) -> None:
        self._running = True
        self._data_mono = time.monotonic()
        while self._running:
            began = time.monotonic()
            try:
                await self._connect_and_read()
            except asyncio.TimeoutError:
                silent_s = time.monotonic() - self._data_mono
                if silent_s >= self._silent_after_s:
                    self._tell("silent", "Beast stream timed out: %s (no data for %.0f s) – retrying", self._name, silent_s)
            except (ConnectionRefusedError, OSError) as exc:
                self._tell(str(exc), "Beast connection failed: %s (%s:%s): %s – retrying every 5 s",
                           self._name, self._host, self._port, exc)
                await asyncio.sleep(max(0.0, began + _RETRY_S - time.monotonic()))
            except Exception as exc:
                log.error("Unexpected error in Beast client: %s: %s – retrying in 5 s", self._name, exc)
                await asyncio.sleep(5)

    def _tell(self, what: str, *line) -> None:
        if what not in self._told:
            self._told.add(what)
            log.warning(*line)

    async def _connect_and_read(self) -> None:
        log.debug("Connecting to Beast stream: %s at %s:%s", self._name, self._host, self._port)
        reader, writer = await asyncio.open_connection(self._host, self._port)
        self.connections += 1
        self.connected = True
        log.debug("Beast stream connected: %s", self._name)
        global reconnect_discarded_bytes
        reconnect_discarded_bytes += len(self._buf)
        self._buf.clear()
        try:
            if self.control is not None:
                await self.control.connected(writer)
            if self._native_parser is not None:
                reconnect_discarded_bytes += self._native_parser.reset()
            inbox = self._inbox
            capacity = inbox.maxsize if inbox is not None else 0
            deadline = None
            while self._running:
                # wait_for raises TimeoutError, which is caught in run()
                chunk = await asyncio.wait_for(reader.read(_READ_BYTES), timeout=30)
                if not chunk:
                    if self.control is not None and writer.is_closing() and self.control.state != "failed":
                        return  # A local reset needs no network failure delay.
                    raise ConnectionError("Remote closed the connection")
                # A split frame is received when its last byte arrives. All
                # frames completed by this read share the same clock sample.
                receipt = {
                    "received_wall": time.time(),
                    "received_mono": time.monotonic(),
                    "connection_generation": self.connections,
                    "source": self._name,
                }
                if self._told:
                    log.info("Beast stream is back: %s, after %.0f s without data",
                             self._name, receipt["received_mono"] - self._data_mono)
                    self._told.clear()
                self._data_mono = receipt["received_mono"]
                t_parse_start = time.perf_counter()
                t_parse_cpu_start = time.thread_time()
                if self._native_parser is not None:
                    frames_dispatched = self._parse_frames_native(chunk, receipt)
                    parser_mode = "native"
                else:
                    self._buf.extend(chunk)
                    if len(self._buf) > 65536:
                        # Buffer overflow — likely connected to a non-Beast endpoint or
                        # a pathological stream. Reconnect rather than exhaust memory.
                        raise ConnectionError("Beast buffer exceeded 64 KB — reconnecting")
                    frames_dispatched = self._parse_frames(receipt)
                    parser_mode = "python"
                parse_cpu_s = time.thread_time() - t_parse_cpu_start
                parse_wall_s = time.perf_counter() - t_parse_start
                _record_chunk_timing({
                    "ts_s": receipt["received_wall"],
                    "chunk_bytes": len(chunk),
                    "frames": frames_dispatched,
                    "parse_wall_ms": round(parse_wall_s * 1000, 2),
                    "parse_cpu_ms": round(parse_cpu_s * 1000, 2),
                    "parse_offcpu_ms": round(max(0.0, parse_wall_s - parse_cpu_s) * 1000, 2),
                    "parser_mode": parser_mode,
                })
                # A delayed TCP feed can deliver seconds of data at once.
                # Let the decoder catch up before expanding the next read
                # into Python objects. StreamReader already limits buffering.
                if capacity > 0:
                    depth = inbox.qsize()
                    if depth <= capacity // 2:
                        deadline = None
                    elif depth >= capacity * 9 // 10:
                        now = time.monotonic()
                        if deadline is None:
                            deadline = now + _BURST_WAIT_S
                        while now < deadline and inbox.qsize() > capacity * 4 // 5:
                            await asyncio.sleep(min(_DRAIN_POLL_S, deadline - now))
                            now = time.monotonic()
                if len(chunk) < _READ_BYTES:  # a full read: there may be more waiting
                    await asyncio.sleep(_GATHER_S)
        finally:
            self.connected = False
            if self.control is not None:
                self.control.disconnected()
            writer.close()
            try:
                await writer.wait_closed()
            except Exception:
                pass

    def _parse_frames_native(self, chunk: bytes, receipt: dict | None = None) -> int:
        global malformed_bytes, mode_ac_skipped
        frames, malformed, skipped = self._native_parser.parse_mode_s_chunk(chunk)
        malformed_bytes += malformed
        mode_ac_skipped += skipped
        return self._dispatch_frames(frames, receipt)

    def _parse_frames(self, receipt: dict | None = None) -> int:
        global malformed_bytes, mode_ac_skipped
        buf = self._buf
        frames = []
        while len(buf) >= 2:
            # Synchronize on 0x1a
            if buf[0] != 0x1A:
                idx = buf.find(0x1A)
                if idx == -1:
                    malformed_bytes += len(buf)
                    buf.clear()
                    break
                malformed_bytes += idx
                del buf[:idx]
                continue

            msg_type = buf[1]
            if msg_type not in _MSG_LEN:
                # If we see 0x1a 0x1a, it's an escaped byte in a lost frame; skip 1 byte
                malformed_bytes += 1
                del buf[:1]
                continue

            needed = 6 + 1 + _MSG_LEN[msg_type]
            data, end = self._unescape(buf, 2, needed)

            if data is None:
                # Incomplete data: wait for more bytes
                break
            
            if data is False:
                # Framing error: found unescaped 0x1a. Discard current sync byte.
                malformed_bytes += 1
                del buf[:1]
                continue

            # Success
            del buf[:end]
            # Mode-AC frames (0x31) carry no ICAO address and are discarded by
            # process_message anyway — skip dispatch to avoid the dict allocation
            # and queue overhead (~10-20% of frames at a typical receiver).
            if msg_type == 0x31:
                mode_ac_skipped += 1
                continue
            frames.append({
                "raw": data[7:],
                "timestamp": int.from_bytes(data[:6], "big"),
                "signal": data[6],
                "type": msg_type,
            })
        return self._dispatch_frames(frames, receipt)

    def _unescape(self, buf: bytearray, start: int, needed: int) -> Tuple[Union[bytes, bool, None], Optional[int]]:
        """
        Returns:
            (bytes, end_pos) on success
            (None, None) if more data is required
            (False, error_pos) if a framing error (unescaped 0x1a) is encountered
        """
        result = bytearray()
        pos = start
        while len(result) < needed:
            if pos >= len(buf):
                return None, None
            
            b = buf[pos]
            if b == 0x1A:
                if pos + 1 >= len(buf):
                    return None, None
                
                if buf[pos + 1] == 0x1A:
                    result.append(0x1A)
                    pos += 2
                else:
                    # Unescaped sync byte within the frame body
                    return False, pos
            else:
                result.append(b)
                pos += 1
                
        return bytes(result), pos

    def _dispatch_frames(self, frames: list[dict], receipt: dict | None) -> int:
        if receipt is not None:
            # Find the read endpoint before the first callback can queue a
            # frame. The decoder may split this read across several batches.
            receipt["read_end_ticks"] = next(
                (f["timestamp"] for f in reversed(frames)
                 if f["timestamp"] not in UNTIMED), None,
            )
            for frame in frames:
                self._sequence += 1
                frame.update(receipt)
                frame["sequence"] = self._sequence
        if self._on_batch is not None:
            if frames:
                self._on_batch(frames)
            return len(frames)
        for frame in frames:
            try:
                self._on_message(frame)
            except Exception as exc:
                log.error("Error in Beast message handler: %s", exc)
        return len(frames)
