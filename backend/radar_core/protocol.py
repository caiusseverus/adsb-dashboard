"""
radar_core/protocol.py — Python side of the radar-core IPC protocol.

Wire format: 4-byte big-endian uint32 length prefix, followed by msgpack payload.
All message types mirror the Go protocol/messages.go definitions exactly.
Field names use short keys (matching the codec tags) to minimise wire size.
"""

from __future__ import annotations

import struct
from dataclasses import dataclass, field
from typing import Optional

import msgpack

from beast_clock import RadarClock, WorkerReply

# ---------------------------------------------------------------------------
# Message type constants
# ---------------------------------------------------------------------------

# Inbound (Python → radar-core)
MSG_RADAR_EVENT      = 1
MSG_POSITION_UPDATE  = 2
MSG_CONFIG_UPDATE    = 3
MSG_SNAPSHOT_REQ     = 4
# 5 was RESET_IID, which cleared a code's own sync (until 15 Dec 2026); do not reuse.
MSG_RADAR_EVENT_BATCH = 6

# Outbound (radar-core → Python)
MSG_BURST_FIRED   = 10
MSG_FRAME_READY   = 11
# 12 was IID_STATE, each code's own sync (until 15 Dec 2026); do not reuse.
MSG_SNAPSHOT_RESP = 13
MSG_HEALTH        = 14
# 15 and 16 were the retired frame solver's FM_FRAME_RESULT and FM_STATE; do not reuse.
# 17 was MULTI_SYNC_STATE, a code's multi-aircraft sync refinement; the worker no longer sends it.
MSG_BURST_FIRED_BATCH = 18
MSG_SITE_FIT          = 19  # one usable site fit of one radar on an IID
MSG_RADAR_FINGERPRINT = 20  # one radar's pulse spacing and burst shape on an IID
MSG_RADAR_SYNC        = 21  # the sync of one listed radar on an IID, by radar id
MSG_SEARCH_STATUS     = 22  # where the radar search stands on every code

# ---------------------------------------------------------------------------
# Framing
# ---------------------------------------------------------------------------

_MAX_FRAME_BYTES = 16 << 20  # 16 MiB — SnapshotResp with 79 IIDs can reach ~9 MB


class FrameTooLargeError(Exception):
    pass


def frame_bytes(payload: bytes) -> bytes:
    """Return a length-prefixed frame, including when joining several writes."""
    if len(payload) > _MAX_FRAME_BYTES:
        raise FrameTooLargeError(f"payload {len(payload)} exceeds max {_MAX_FRAME_BYTES}")
    return struct.pack(">I", len(payload)) + payload


def write_frame(sock_or_file, payload: bytes) -> None:
    """Write one length-prefixed frame."""
    write_all(sock_or_file, frame_bytes(payload))


def write_all(stream, data: bytes) -> None:
    """A raw socket file may accept only a prefix of a framed write."""
    while data:
        written = stream.write(data)
        if not written:
            raise OSError("radar socket write made no progress")
        if written == len(data):
            return
        data = memoryview(data)[written:]


def read_frame(sock_or_file) -> bytes:
    """Read one length-prefixed frame.  Blocks until a full frame is available."""
    header = _read_exactly(sock_or_file, 4)
    (n,) = struct.unpack(">I", header)
    if n > _MAX_FRAME_BYTES:
        raise FrameTooLargeError(f"frame length {n} exceeds max {_MAX_FRAME_BYTES}")
    return _read_exactly(sock_or_file, n)


def _read_exactly(f, n: int) -> bytes:
    buf = bytearray()
    while len(buf) < n:
        chunk = f.read(n - len(buf))
        if not chunk:
            raise EOFError("connection closed mid-frame")
        buf.extend(chunk)
    return bytes(buf)


# ---------------------------------------------------------------------------
# Codec
# ---------------------------------------------------------------------------

def encode(msg: dict) -> bytes:
    """Serialise a message dict to msgpack bytes."""
    return msgpack.packb(msg, use_bin_type=True)


def decode(payload: bytes) -> dict:
    """Deserialise a msgpack payload to a plain dict."""
    return msgpack.unpackb(payload, raw=False)


# ---------------------------------------------------------------------------
# Message constructors — inbound (Python → radar-core)
# ---------------------------------------------------------------------------

def radar_event(
    arrival_us: float,
    iid: int,
    icao: int,
    signal_dbfs: Optional[float] = None,
    clock: RadarClock | None = None,
) -> bytes:
    return encode(_radar_event_message(arrival_us, iid, icao, signal_dbfs, clock))


def radar_event_batch(
    events: list[WorkerReply],
    batch_created_ts: Optional[float] = None,
) -> bytes:
    first_arrival_us = events[0][0] if events else None
    last_arrival_us = events[-1][0] if events else None
    return encode({
        "t": MSG_RADAR_EVENT_BATCH,
        "e": [_radar_event_message(*event) for event in events],
        "n": len(events),
        "bc": batch_created_ts,
        "fa": first_arrival_us,
        "la": last_arrival_us,
    })


def position_update(
    icao: int,
    lat: float,
    lon: float,
    alt_ft: Optional[int],
    ts: float,
    provenance: dict | None = None,
) -> bytes:
    return encode({
        "t": MSG_POSITION_UPDATE,
        **({"pos": provenance} if provenance is not None else {}),
        "c": icao,
        "la": lat,
        "lo": lon,
        "al": alt_ft,
        "ts": ts,
    })


def config_update(key: str, value) -> bytes:
    return encode({"t": MSG_CONFIG_UPDATE, "k": key, "v": value})


def snapshot_req(req_id: int, scope: str) -> bytes:
    return encode({"t": MSG_SNAPSHOT_REQ, "r": req_id, "sc": scope})


# ---------------------------------------------------------------------------
# Message decoders — outbound (radar-core → Python)
# ---------------------------------------------------------------------------

def decode_burst_fired(d: dict) -> dict:
    """Return the dict as-is; field access uses short keys."""
    return d


def decode_frame_ready(d: dict) -> dict:
    return d


def decode_health(d: dict) -> dict:
    return d


def dispatch(payload: bytes) -> dict:
    """Decode a raw payload and return as a dict.  Raises KeyError on unknown type."""
    d = decode(payload)
    msg_type = d["t"]
    if msg_type not in (
        MSG_BURST_FIRED, MSG_BURST_FIRED_BATCH, MSG_FRAME_READY,
        MSG_SNAPSHOT_RESP, MSG_HEALTH,
        MSG_SITE_FIT, MSG_RADAR_FINGERPRINT, MSG_RADAR_SYNC, MSG_SEARCH_STATUS,
        MSG_RADAR_EVENT, MSG_POSITION_UPDATE, MSG_CONFIG_UPDATE,
        MSG_SNAPSHOT_REQ, MSG_RADAR_EVENT_BATCH,
    ):
        raise ValueError(f"unknown message type {msg_type}")
    return d


def _radar_event_message(
    arrival_us: float,
    iid: int,
    icao: int,
    signal_dbfs: Optional[float],
    clock: RadarClock | None = None,
) -> dict:
    return {
        **({"clock": clock} if clock is not None else {}),
        "t": MSG_RADAR_EVENT,
        "a": arrival_us,
        "i": iid,
        "c": icao,
        "s": signal_dbfs,
    }
