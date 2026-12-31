"""
decode_cffi.py — Python cffi wrapper for libdecode.so.

Provides decode_message() as a drop-in replacement for the pyModeS calls
in aircraft_state.py.  Returns a plain dict with the same keys the current
decoder produces, or None if the message was rejected.

The shared library is expected at:
  1. $LIBDECODE_PATH  (override for packaging / cross-compile)
  2. <this file's dir>/native/libdecode.so  (dev default)
  3. <this file's dir>/libdecode.so          (make install target)
"""

import os
import logging
import math
import struct
from pathlib import Path
from cffi import FFI

import config

log = logging.getLogger(__name__)

# ── ABI declaration ────────────────────────────────────────────────────────

_CDEF = """
typedef struct {
    int      df;
    unsigned addr;
    int      correctedbits;
    int      addrtype;

    bool     callsign_valid;
    char     callsign[16];

    bool     baro_alt_valid;
    int      baro_alt;
    int      airground;

    bool     squawk_valid;
    unsigned squawk;

    bool     cpr_valid;
    bool     cpr_odd;
    int      cpr_type;
    unsigned cpr_lat;
    unsigned cpr_lon;

    bool     heading_valid;
    float    heading;
    int      heading_type;
    bool     ias_valid;
    unsigned ias;
    bool     tas_valid;
    unsigned tas;
    bool     mach_valid;
    double   mach;
    bool     baro_rate_valid;
    int      baro_rate;

    bool     nav_altitude_mcp_valid;
    unsigned nav_altitude_mcp;
    bool     nav_altitude_fms_valid;
    unsigned nav_altitude_fms;
    bool     nav_heading_valid;
    float    nav_heading;
    bool     nav_modes_valid;
    unsigned nav_modes;

    bool          acas_ra_valid;
    unsigned char MV[7];

    bool     category_valid;
    unsigned category;

    bool     emergency_valid;
    int      emergency;

    int      iid;
} decode_result_t;

typedef struct {
    bool     tc19;
    bool     gs_valid;
    bool     geom_rate_valid;
    unsigned nac_v;
    float    gs;
    int      geom_rate;
} velocity_result_t;

typedef struct {
    unsigned present;
    float    roll;
    float    track_rate;
    float    qnh;
    unsigned nac_p;
    unsigned sil;
    unsigned version;
    int      geom_delta;
} details_result_t;

typedef struct {
    uint8_t  msg_type;
    uint64_t timestamp;
    uint8_t  signal;
    uint8_t  msg_len;
    uint8_t  payload[14];
} beast_frame_t;

typedef struct {
    uint8_t  data[65536];
    uint32_t len;
} beast_parser_t;

void decode_init(void);
void decode_cleanup(void);
int  decode_message(const uint8_t *msg_bytes, int msg_len,
                    uint8_t signal, uint64_t timestamp,
                    decode_result_t *result);
int decode_messages_batch(const beast_frame_t *frames, int frame_count,
                          decode_result_t *results, int *statuses);
int decode_message_with_velocity(const uint8_t *msg_bytes, int msg_len,
                                 uint8_t signal, uint64_t timestamp,
                                 decode_result_t *result, velocity_result_t *velocity);
int decode_messages_batch_with_velocity(const beast_frame_t *frames, int frame_count,
                                        decode_result_t *results, int *statuses,
                                        velocity_result_t *velocities);
int decode_message_with_details(const uint8_t *msg_bytes, int msg_len,
                                uint8_t signal, uint64_t timestamp,
                                decode_result_t *result, velocity_result_t *velocity,
                                details_result_t *details);
int decode_messages_batch_with_details(const beast_frame_t *frames, int frame_count,
                                       decode_result_t *results, int *statuses,
                                       velocity_result_t *velocities, details_result_t *details);
int decode_message_with_commb_v1(const uint8_t *msg_bytes, int msg_len,
                                 uint8_t signal, uint64_t timestamp,
                                 decode_result_t *result, velocity_result_t *velocity,
                                 details_result_t *details, uint64_t *word);
int decode_messages_batch_with_commb_v1(const beast_frame_t *frames, int frame_count,
                                        decode_result_t *results, int *statuses,
                                        velocity_result_t *velocities, details_result_t *details,
                                        uint64_t *words);
typedef struct {
    int score;
    float gs, track, roll, track_rate, tas, ias, magnetic_heading, mach;
    float baro_rate, inertial_rate, nav_altitude_mcp, nav_altitude_fms, nav_qnh;
    float advertised_count, met_source, wind_speed, wind_direction, oat;
    float static_pressure, turbulence, humidity;
} commb_candidate_v1_t;
void inspect_commb_v1(const uint8_t mb[7], commb_candidate_v1_t candidates[9]);
void beast_parser_init(beast_parser_t *parser);
int  beast_parse_chunk(beast_parser_t *parser,
                       const uint8_t *chunk, uint32_t chunk_len,
                       beast_frame_t *out_frames, int max_frames,
                       uint32_t *malformed_bytes);
int beast_parse_chunk_filtered(beast_parser_t *parser,
                               const uint8_t *chunk, uint32_t chunk_len,
                               beast_frame_t *out_frames, int max_frames,
                               uint32_t *malformed_bytes, uint32_t *mode_ac_skipped);
int solve_cpr_airborne(int even_cprlat, int even_cprlon,
                       int odd_cprlat,  int odd_cprlon,
                       int fflag,
                       double *out_lat, double *out_lon);

int decodeCPRsurface(double reflat, double reflon,
                     int even_cprlat, int even_cprlon,
                     int odd_cprlat, int odd_cprlon,
                     int fflag, double *out_lat, double *out_lon);

int solve_cpr_relative(double reflat,  double reflon,
                       int cprlat,     int cprlon,
                       int fflag,      int surface,
                       double *out_lat, double *out_lon);
"""

# ── Library loading ────────────────────────────────────────────────────────

def _find_lib() -> str:
    env = os.environ.get("LIBDECODE_PATH")
    if env:
        return env
    here = Path(__file__).parent
    for candidate in (here / "native" / "libdecode.so", here / "libdecode.so"):
        if candidate.exists():
            return str(candidate)
    raise FileNotFoundError(
        "libdecode.so not found. Run `make` in backend/native/ first."
    )


_ffi = FFI()
_ffi.cdef(_CDEF)

_lib = None   # loaded lazily on first call
_has_beast_parser = None
COMMB_AVAILABLE = False  # set at native library load, independent of configuration
COMMB_INSPECT_AVAILABLE = False

# Pre-allocated output buffers for CPR solvers.
# Reused on every call — safe because the decode thread is single-threaded.
_cpr_out_lat = _ffi.new("double *")
_cpr_out_lon = _ffi.new("double *")

def _has_commb(lib):
    return hasattr(lib, "decode_message_with_commb_v1") and hasattr(lib, "decode_messages_batch_with_commb_v1")


def _get_lib():
    global _lib, COMMB_AVAILABLE, COMMB_INSPECT_AVAILABLE
    if _lib is None:
        path = _find_lib()
        _lib = _ffi.dlopen(path)
        _lib.decode_init()
        COMMB_AVAILABLE = _has_commb(_lib)
        COMMB_INSPECT_AVAILABLE = hasattr(_lib, "inspect_commb_v1")
        log.info("decode_cffi: loaded %s", path)
    return _lib


def inspect_commb(payload: bytes) -> list[dict]:
    """Return positive interpretations of an MB payload without using the live decoder state."""
    if len(payload) != 7:
        raise ValueError("A Comm-B payload must be exactly seven bytes")
    lib = _get_lib()
    if not hasattr(lib, "inspect_commb_v1"):
        raise RuntimeError("Comm-B inspection needs an updated native decoder")
    candidates = _ffi.new("commb_candidate_v1_t[9]")
    lib.inspect_commb_v1(payload, candidates)
    results = []
    for index, row in enumerate(candidates):
        if row.score > 0:
            fields = {key: value for key, _ in _ffi.typeof(row).fields
                      if key != "score" and math.isfinite(value := getattr(row, key))}
            results.append({"id": index, "score": row.score, "fields": fields})
    return results


def has_beast_parser() -> bool:
    global _has_beast_parser
    if _has_beast_parser is None:
        lib = _get_lib()
        _has_beast_parser = all(
            hasattr(lib, name)
            for name in ("beast_parser_init", "beast_parse_chunk")
        )
    return bool(_has_beast_parser)


# ── Public API ─────────────────────────────────────────────────────────────

# Every message passes through these two, so each is read or written in one go: field by field
# through cffi took longer than the decoding. "@" aligns as the C compiler does.
_FRAME = struct.Struct("@BQBB14s0Q")
_RESULT = struct.Struct("@iIii?16s?ii?I??iII?fi?I?I?d?i?I?I?f?I?7s?I?ii0d")


def _decode_result_to_dict(fields: tuple, velocity=None, details=None) -> dict:
    """What the library found in one message. `fields` is an unpacked decode_result_t."""
    (df, addr, correctedbits, addrtype, callsign_valid, callsign, baro_alt_valid, baro_alt, airground,
     squawk_valid, squawk, cpr_valid, cpr_odd, cpr_type, cpr_lat, cpr_lon,
     heading_valid, heading, heading_type, ias_valid, ias, tas_valid, tas, mach_valid, mach,
     baro_rate_valid, baro_rate, nav_mcp_valid, nav_mcp, nav_fms_valid, nav_fms, nav_heading_valid, nav_heading,
     nav_modes_valid, nav_modes, acas_ra_valid, acas_ra, category_valid, category,
     emergency_valid, emergency, iid) = fields
    out: dict = {
        "df":           df,
        "addr":         addr,
        "correctedbits": correctedbits,
        "addrtype":     addrtype,
        "airground":    airground,
        "iid":          iid,  # DF11 interrogator identifier, 0 for all other DFs
    }
    if baro_alt_valid:
        out["baro_alt"] = baro_alt
    if squawk_valid:
        # squawk is stored as hex-encoded integer e.g. 0x7700 → "7700"
        out["squawk"] = f"{squawk:04X}"
    if df < 16:
        return out  # 56 bits have no room for the rest

    if callsign_valid:
        out["callsign"] = callsign.partition(b"\0")[0].decode("ascii", errors="replace").strip()

    if cpr_valid:
        out["cpr_odd"]  = cpr_odd
        out["cpr_type"] = cpr_type
        out["cpr_lat"]  = cpr_lat
        out["cpr_lon"]  = cpr_lon

    # An absent marker identifies older libraries without the velocity API.
    if velocity is not None and df in (17, 18):
        tc19 = out["tc19"] = velocity.tc19
        if tc19:
            out["nac_v"] = velocity.nac_v
            if velocity.gs_valid:
                out["gs"] = velocity.gs
                # A library from before BDS 5,0 had one leaves this in the reused slot for the next message.
                velocity.gs_valid = False
            if velocity.geom_rate_valid:
                out["geom_rate"] = velocity.geom_rate
    elif velocity is not None and velocity.gs_valid:  # BDS 5,0
        out["gs"] = velocity.gs

    if heading_valid:
        out["heading"]      = heading
        out["heading_type"] = heading_type
    if ias_valid:
        out["ias"] = ias
    if tas_valid:
        out["tas"] = tas
    if mach_valid:
        out["mach"] = mach
    if baro_rate_valid:
        out["baro_rate"] = baro_rate
    if nav_mcp_valid:
        out["nav_altitude_mcp"] = nav_mcp
    if nav_fms_valid:
        out["nav_altitude_fms"] = nav_fms
    if nav_heading_valid:
        out["nav_heading"] = nav_heading
    if nav_modes_valid:
        out["nav_modes"] = nav_modes
    if acas_ra_valid:
        out["acas_ra"] = acas_ra
    if category_valid:
        out["category"] = category
    if emergency_valid:
        out["emergency"] = emergency

    if details is not None and (present := details.present):
        # DETAIL_ bits of decode_api.h
        if present & 1:
            out["roll"] = details.roll
        if present & 2:
            out["track_rate"] = details.track_rate
        if present & 4:
            out["nav_qnh"] = details.qnh
        if present & 8:
            out["nac_p"] = details.nac_p
            out["sil"] = details.sil
        if present & 16:
            out["adsb_version"] = details.version
        if present & 32:
            out["geom_delta"] = details.geom_delta
    return out


# Extended status codes from decode_api.h. Older libraries return only -1.
_REJECTION_REASONS = {
    -2: "unconfirmed_address",
    -3: "invalid_parity",
    -4: "unsupported_df",
    -5: "empty_payload",
}


def decode_message(msg_bytes: bytes, signal: int = 0,
                   timestamp: int = 0, *, explain_rejections: bool = False) -> dict | str | None:
    """
    Decode one raw Mode-S payload (7 or 14 bytes).

    Parameters
    ----------
    msg_bytes : raw bytes from Beast frame (after unescaping)
    signal    : Beast amplitude byte (0 = weakest, 255 = strongest)
    timestamp : 48-bit Beast clock value

    Returns
    -------
    Decoded fields, or None on rejection. With explain_rejections, return
    a reason string for rejections reported by the native decoder.
    """
    msg_len = len(msg_bytes)
    if msg_len not in (7, 14):
        return None

    lib = _get_lib()
    result = _ffi.new("decode_result_t *")
    buf    = _ffi.from_buffer(msg_bytes)

    args = (buf, msg_len, signal & 0xFF, timestamp & 0xFFFFFFFFFFFF, result)
    velocity = details = word = None
    if hasattr(lib, "decode_message_with_details"):
        velocity, details = _ffi.new("velocity_result_t *"), _ffi.new("details_result_t *")
        if config.COMMB_DIAGNOSTICS and _has_commb(lib):
            word = _ffi.new("uint64_t *")
            rc = lib.decode_message_with_commb_v1(*args, velocity, details, word)
        else:
            rc = lib.decode_message_with_details(*args, velocity, details)
    elif hasattr(lib, "decode_message_with_velocity"):
        velocity = _ffi.new("velocity_result_t *")
        rc = lib.decode_message_with_velocity(*args, velocity)
    else:
        rc = lib.decode_message(*args)
    if rc != 0:
        return _REJECTION_REASONS.get(rc, "native_rejected") if explain_rejections else None

    decoded = _decode_result_to_dict(_RESULT.unpack(_ffi.buffer(result)), velocity, details)
    if word is not None and decoded["df"] in (20, 21):
        decoded["commb"] = word[0]
    return decoded


class DecodeBatcher:
    """Reusable native batch decoder for the hot Beast decoder thread."""

    def __init__(self, max_messages: int = 128):
        if max_messages <= 0:
            raise ValueError("max_messages must be > 0")
        lib = _get_lib()
        self._has_native_batch = hasattr(lib, "decode_messages_batch")
        self._has_velocity = hasattr(lib, "decode_messages_batch_with_velocity")
        self._has_details = hasattr(lib, "decode_messages_batch_with_details")
        self._has_commb = config.COMMB_DIAGNOSTICS and _has_commb(lib)
        self._max_messages = 0
        self._ensure_capacity(max_messages)

    def _ensure_capacity(self, message_count: int) -> None:
        required = max(1, message_count)
        if required <= self._max_messages:
            return
        new_max = max(required, self._max_messages * 2)
        self._frames = _ffi.new("beast_frame_t[]", new_max)
        self._results = _ffi.new("decode_result_t[]", new_max)
        self._statuses = _ffi.new("int[]", new_max)
        self._velocities = _ffi.new("velocity_result_t[]", new_max) if self._has_velocity else None
        self._details = _ffi.new("details_result_t[]", new_max) if self._has_details else None
        self._commb = _ffi.new("uint64_t[]", new_max) if self._has_commb else None
        self._max_messages = new_max

    def decode_batch(self, messages: list[tuple[bytes, int, int]], *,
                     explain_rejections: bool = False) -> list[dict | str | None]:
        if not messages:
            return []

        if not self._has_native_batch:
            return [
                decode_message(raw, signal=signal, timestamp=timestamp, explain_rejections=explain_rejections)
                for raw, signal, timestamp in messages
            ]

        self._ensure_capacity(len(messages))
        pack = _FRAME.pack
        # A message of another length keeps its place, with a type the library rejects.
        frames = b"".join([
            pack(0x33 if (n := len(raw)) == 14 else 0x32 if n == 7 else 0, timestamp & 0xFFFFFFFFFFFF,
                 signal & 0xFF, n if n <= 255 else 0, raw)
            for raw, signal, timestamp in messages
        ])
        _ffi.memmove(self._frames, frames, len(frames))

        lib = _get_lib()
        args = (self._frames, len(messages), self._results, self._statuses)
        commb = self._commb
        if commb is not None:
            lib.decode_messages_batch_with_commb_v1(*args, self._velocities, self._details, commb)
        elif self._has_details:
            lib.decode_messages_batch_with_details(*args, self._velocities, self._details)
        elif self._has_velocity:
            lib.decode_messages_batch_with_velocity(*args, self._velocities)
        else:
            lib.decode_messages_batch(*args)

        out: list[dict | str | None] = []
        velocities, all_details = self._velocities, self._details
        results = _RESULT.iter_unpack(_ffi.buffer(self._results, len(messages) * _RESULT.size))
        for i, (rc, fields) in enumerate(zip(_ffi.unpack(self._statuses, len(messages)), results)):
            if rc != 0:
                out.append(_REJECTION_REASONS.get(rc, "native_rejected") if explain_rejections else None)
            elif (df := fields[0]) < 17:  # only ADS-B and Comm-B have more; most messages are neither
                out.append(_decode_result_to_dict(fields))
            else:
                decoded = _decode_result_to_dict(fields, velocities[i] if velocities is not None else None,
                                                 all_details[i] if all_details is not None else None)
                if commb is not None and df in (20, 21):
                    decoded["commb"] = commb[i]
                out.append(decoded)
        return out


def solve_cpr_airborne(even_cprlat: int, even_cprlon: int,
                       odd_cprlat: int, odd_cprlon: int,
                       fflag: int) -> tuple | None:
    """Global CPR decode from an even+odd frame pair.

    fflag = 0 if the most-recently-received frame is even, 1 if odd.
    Returns (lat, lon) on success, None on failure (ambiguous zone, etc.).
    """
    rc = _get_lib().solve_cpr_airborne(even_cprlat, even_cprlon,
                                       odd_cprlat,  odd_cprlon,
                                       fflag, _cpr_out_lat, _cpr_out_lon)
    return (_cpr_out_lat[0], _cpr_out_lon[0]) if rc == 0 else None


def solve_cpr_surface(ref_lat: float, ref_lon: float,
                      even_lat: int, even_lon: int, odd_lat: int, odd_lon: int,
                      fflag: int) -> tuple | None:
    """Resolve the surface pair's quadrant using a nearby reference position."""
    rc = _get_lib().decodeCPRsurface(ref_lat, ref_lon, even_lat, even_lon,
                                    odd_lat, odd_lon, fflag, _cpr_out_lat, _cpr_out_lon)
    return (_cpr_out_lat[0], _cpr_out_lon[0]) if rc == 0 else None


def solve_cpr_relative(reflat: float, reflon: float,
                       cprlat: int, cprlon: int,
                       fflag: int, surface: int = 0) -> tuple | None:
    """Local CPR decode using a reference position.

    surface = 0 for airborne (default), 1 for surface movement.
    Returns (lat, lon) on success, None on failure.
    """
    rc = _get_lib().solve_cpr_relative(reflat, reflon, cprlat, cprlon,
                                       fflag, surface,
                                       _cpr_out_lat, _cpr_out_lon)
    return (_cpr_out_lat[0], _cpr_out_lon[0]) if rc == 0 else None


def cleanup() -> None:
    """Release CRC tables. Call once at process exit (optional)."""
    global _lib
    if _lib is not None:
        _lib.decode_cleanup()
        _lib = None


class BeastParser:
    """Stateful wrapper around the native Beast stream parser."""

    def __init__(self, max_frames: int = 256):
        if max_frames <= 0:
            raise ValueError("max_frames must be > 0")
        self._parser = _ffi.new("beast_parser_t *")
        self._frames = _ffi.new("beast_frame_t[]", max_frames)
        self._malformed = _ffi.new("uint32_t *")
        self._max_frames = max_frames
        self._skipped = _ffi.new("uint32_t *")
        lib = _get_lib()
        self._filtered = getattr(lib, "beast_parse_chunk_filtered", None)
        lib.beast_parser_init(self._parser)

    def reset(self) -> int:
        """Discard a partial frame when the TCP stream changes."""
        discarded = int(self._parser.len)
        _get_lib().beast_parser_init(self._parser)
        return discarded

    def parse_chunk(self, chunk: bytes) -> tuple[list[dict], int]:
        """Return all complete frames, including Mode A/C."""
        frames, malformed, _ = self._parse(chunk, mode_s_only=False)
        return frames, malformed

    def parse_mode_s_chunk(self, chunk: bytes) -> tuple[list[dict], int, int]:
        """Return Mode S frames, discarded bytes and skipped Mode A/C frames."""
        return self._parse(chunk, mode_s_only=True)

    def _parse(self, chunk: bytes, mode_s_only: bool) -> tuple[list[dict], int, int]:
        # Bound each append well below the native buffer capacity. A TCP read
        # fits in one call, and large offline captures cannot overflow the buffer.
        buf = _ffi.from_buffer(chunk) if chunk else _ffi.NULL
        lib = _get_lib()
        filtered = mode_s_only and self._filtered is not None
        out: list[dict] = []
        offset = malformed = skipped = 0
        size = min(len(chunk), 4096)
        while True:
            args = (self._parser, buf + offset if offset else buf, size,
                    self._frames, self._max_frames, self._malformed)
            if filtered:
                count = self._filtered(*args, self._skipped)
                skipped += self._skipped[0]
            else:
                count = lib.beast_parse_chunk(*args)
            offset += size
            malformed += self._malformed[0]
            for kind, timestamp, signal, length, payload in _FRAME.iter_unpack(
                    _ffi.buffer(self._frames, count * _FRAME.size)):
                if mode_s_only and kind == 0x31:  # older native libraries
                    skipped += 1
                    continue
                out.append({"raw": payload if length == 14 else payload[:length],
                            "timestamp": timestamp, "signal": signal, "type": kind})
            # A full output array can leave complete frames behind. Drain them
            # before appending more bytes, even when this was the last read.
            if count == self._max_frames and self._parser.len:
                size = 0
            elif offset == len(chunk):
                return out, malformed, skipped
            else:
                size = min(len(chunk) - offset, 4096)
