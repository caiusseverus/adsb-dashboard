"""
Thread-safe in-memory state for live aircraft and message-rate tracking.
"""

import math
import secrets
import statistics
import time
import threading
import logging
import re
from collections import Counter, deque, OrderedDict
from itertools import repeat
from dataclasses import dataclass, field
from enum import IntEnum
from typing import NamedTuple, Optional

import pyModeS as pms
from utils_geo import EARTH_RADIUS_NM, haversine_nm as _haversine_nm, bearing_deg as _bearing_deg
from pyModeS.decoder.bds import bds40 as _bds40, bds50 as _bds50, bds60 as _bds60

# Native C decode library (Phase 2 acceleration).  Falls back to pyModeS if
# libdecode.so has not been built.
try:
    import decode_cffi as _decode_cffi
    _decode_cffi._get_lib()          # trigger load / init now; raises on failure
    _NATIVE_DECODE = True
    _NATIVE_DECODE_ERROR: str | None = None
except Exception as _exc:
    _NATIVE_DECODE = False
    _NATIVE_DECODE_ERROR = f"{type(_exc).__name__}: {_exc}"
    # Decoding still works without it, several times slower, which used to go unnoticed.
    logging.getLogger(__name__).warning(
        "Fast decoder not available, using the slow Python one. Build it with "
        "'make -C backend/native'. Reason: %s", _NATIVE_DECODE_ERROR)

import acas as acas_decoder
from gps_watch import KIND as _GPS_KIND
from event_state import EventState, EMERGENCY_STATES
from event_state import LOSS_TIMEOUT as _EVENT_LOSS_TIMEOUT
import config
import enrichment
import freshness
from beast_clock import MAX_LATE_US, RadarReply, MLAT_TS_MARKER as _MLAT_TS_MARKER, TICKS_PER_S, TICKS_PER_US, BeastClock
from beast_clock import UAT_TS_MARKER as _UAT_TS_MARKER, UNTIMED as _UNTIMED
from beast_clock import TimingRef as _TimingRef, measurement_interval as _measurement_interval
from db import INTERESTING_TYPE_CODES
from receiver_metrics import ReceiverMetrics, Second, position_metrics, window_metrics
from signal_utils import (
    average_raw_signals_to_dbfs,
    clamp_dbfs,
    clamp_raw_signal,
    dbfs_to_raw_signal,
    raw_signal_to_dbfs,
)
from utils import country_from_registration

log = logging.getLogger(__name__)

# ---------------------------------------------------------------------------
# Performance timing stores — written by process_message and _push_updates,
# read by /api/debug/perf.  deques are thread-safe for single-writer appends.
# ---------------------------------------------------------------------------
# Per-message end-to-end processing time in seconds, including native predecode.
msg_timings: deque[float] = deque(maxlen=2000)
# Per-message time spent in native predecode before lock acquisition (seconds)
predecode_timings: deque[float] = deque(maxlen=2000)
# Per-message time spent waiting to acquire self._lock (seconds)
lock_wait_timings: deque[float] = deque(maxlen=2000)
# Per-message time spent doing actual work under the lock (seconds)
decode_timings: deque[float] = deque(maxlen=2000)
# Per-batch decoder phase breakdown in milliseconds, written by
# process_messages_batch() and read by /api/debug/perf.
decoder_phase_timings: deque[dict] = deque(maxlen=400)
# Per-_push_updates invocation breakdown: {loop_ms, broadcast_ms, total_ms, ac_count}
push_timings: deque[dict] = deque(maxlen=120)
_perf_trace_lock = threading.Lock()
_MSG_TRACE_INTERVAL_S = 0.05
msg_perf_trace: deque[tuple[float, float, float, float, float]] = deque(maxlen=1200)
push_perf_trace: deque[dict] = deque(maxlen=600)


def record_msg_perf_sample(
    ts_s: float,
    total_ms: float,
    predecode_ms: float,
    lock_wait_ms: float,
    decode_ms: float,
) -> None:
    """Keep a low-rate moving waveform for the latency oscilloscope.

    The decoder path is hot, so keep this extremely cheap: coalesce samples into
    50 ms buckets and retain the max seen in the current bucket.
    """
    with _perf_trace_lock:
        if msg_perf_trace and ts_s - msg_perf_trace[-1][0] < _MSG_TRACE_INTERVAL_S:
            prev_ts, prev_total_ms, prev_predecode_ms, prev_wait_ms, prev_decode_ms = msg_perf_trace[-1]
            msg_perf_trace[-1] = (
                ts_s,
                max(prev_total_ms, total_ms),
                max(prev_predecode_ms, predecode_ms),
                max(prev_wait_ms, lock_wait_ms),
                max(prev_decode_ms, decode_ms),
            )
            return
        msg_perf_trace.append((ts_s, total_ms, predecode_ms, lock_wait_ms, decode_ms))


def record_push_perf_sample(sample: dict) -> None:
    with _perf_trace_lock:
        push_perf_trace.append(sample)


def get_latency_waveforms(window_s: float = 30.0, bin_ms: int = 250) -> dict:
    """Return short-window latency traces rebinned for live waveform rendering."""
    now_s = time.time()
    cutoff_s = now_s - window_s
    bin_s = max(0.05, bin_ms / 1000.0)
    bin_count = max(1, int(math.ceil(window_s / bin_s)))
    total_decode_ms = [0.0] * bin_count
    predecode_ms = [0.0] * bin_count
    decode_ms = [0.0] * bin_count
    lock_wait_ms = [0.0] * bin_count
    snapshot_ms = [0.0] * bin_count
    serialize_ms = [0.0] * bin_count
    broadcast_ms = [0.0] * bin_count

    with _perf_trace_lock:
        msg_samples = tuple(msg_perf_trace)
        push_samples = tuple(push_perf_trace)

    for ts_s, total_ms, pre_ms, wait_ms, pure_decode_ms in msg_samples:
        if ts_s < cutoff_s:
            continue
        idx = min(bin_count - 1, max(0, int((ts_s - cutoff_s) / bin_s)))
        total_decode_ms[idx] = max(total_decode_ms[idx], total_ms)
        predecode_ms[idx] = max(predecode_ms[idx], pre_ms)
        decode_ms[idx] = max(decode_ms[idx], pure_decode_ms)
        lock_wait_ms[idx] = max(lock_wait_ms[idx], wait_ms)

    for sample in push_samples:
        ts_s = float(sample.get("ts_s", 0.0))
        if ts_s < cutoff_s:
            continue
        idx = min(bin_count - 1, max(0, int((ts_s - cutoff_s) / bin_s)))
        snapshot_ms[idx] = max(snapshot_ms[idx], float(sample.get("snapshot_ms", 0.0)))
        serialize_ms[idx] = max(serialize_ms[idx], float(sample.get("serialize_ms", 0.0)))
        broadcast_ms[idx] = max(broadcast_ms[idx], float(sample.get("broadcast_ms", 0.0)))

    return {
        "window_s": window_s,
        "bin_ms": bin_ms,
        "total_decode_ms": total_decode_ms,
        "predecode_ms": predecode_ms,
        "decode_ms": decode_ms,
        "lock_wait_ms": lock_wait_ms,
        "snapshot_ms": snapshot_ms,
        "serialize_ms": serialize_ms,
        "broadcast_ms": broadcast_ms,
    }

_ICAO_HEX_RE = re.compile(r"^[0-9A-F]{6}$")
_HEXDB_QUEUE_MAX = 600      # hard ceiling: startup batch + live overflow
_SIGHTING_LRU_MAX = 10_000  # ~800 KB worst case; evicts oldest on busy long-running sites

# ---------------------------------------------------------------------------
# Message source classification (mirrors readsb SOURCE_* in track.h)
# Higher value = higher integrity.  Used by altitude and position filters
# to decide whether a new reading can override the current one.
# ---------------------------------------------------------------------------
class MsgSource(IntEnum):
    INVALID        = 0
    MODE_AC        = 1
    MLAT           = 2
    MODE_S         = 3   # DF0/4/5/16/20/21 Address/Parity, ICAO filter hit
    MODE_S_CHECKED = 4   # DF11, clean or single-bit-corrected CRC
    ADSR           = 5   # DF18
    ADSB           = 6   # DF17 (clean or corrected — good_crc differentiates)

# ICAO filter — clean DF17 or DF11 acquisition squitters.
# Address/Parity DFs (0/4/5/16/20/21) are only decoded if the ICAO
# appears here — prevents ghost aircraft from CRC-syndrome collisions.
_CONFIRMED_ICAO_MAX    = 20_000   # LRU cap (readsb: icaoFilterAdd)
_ICAO_FILTER_EXPIRY_S  = 60.0     # evict if not refreshed within 60 s (readsb: icaoFilterExpire)
_AP_DFS = frozenset({0, 4, 5, 16, 20, 21})
_SOURCE_OF_DF = tuple(
    MsgSource.ADSB if df == 17 else MsgSource.ADSR if df == 18 else MsgSource.MODE_S_CHECKED if df == 11
    else MsgSource.MODE_S if df in _AP_DFS else MsgSource.INVALID for df in range(32)
)
_TIMING_CLASS_OF_DF = tuple(map(int, _SOURCE_OF_DF))
# The per-message record behind the Timing and Message plot pages is a fifth of the work on
# each message, so it is only kept while a page reads it, and this long after the last read.
_TIMING_KEEP_S = 30.0
# DF4/5 IID attribution: attribute a DF4/5 to the IID of the most recent DF11
# from the same aircraft, provided it arrived within this window.  30 s is
# generous enough that a DF4 arriving just before the paired DF11 (same dwell)
# still gets attributed via the previous sweep's cached value.
_DWELL_ATTRIBUTION_WINDOW_US = 30_000_000

# DF values that can arise from a single-bit error corrupting a DF17 type field.
# readsb: fixDF17msgtype() in mode_s.c — flips the DF field back to 17 and
# verifies CRC.  Only 112-bit (14-byte) messages are eligible.
_DF17_BIT_ERROR_CANDIDATES = frozenset({1, 16, 19, 21, 25})

# Altitude filtering constants (mirrors readsb track.h / updateAltitude())
_ALT_MIN_FT             = -1_000  # below this is a bad decode (subterranean)
_ALT_MAX_FT             = 60_000  # above this is a bad decode (service ceiling)
_ALT_RELIABLE_MAX       = 20      # ALTITUDE_BARO_RELIABLE_MAX
_ALT_RELIABLE_PUBLISH   = 2       # minimum alt_reliable to include altitude in snapshot output
_ALT_LOW_DELTA_FT       = 300     # below this delta, accept unconditionally
_ALT_DEFAULT_MAX_FPM    = 3_000   # default rate ceiling when no vertical rate known (was 12500)
_ALT_DEFAULT_MIN_FPM    = -3_000  # (was -12500)
_ALT_HARD_MAX_FPM       = 6_000   # physical ceiling for Layer 6 override paths only
_ALT_RATE_TOLERANCE_FPM = 1500    # ± window around reported vertical rate
_ALT_RATE_AGE_SLOP_MAX  = 11000   # max extra fpm slop added for stale rate data
_ALT_QBIT_CEILING_FT    = 50175   # above this, Q-bit encoding becomes unreliable
_ALT_STALE_WINDOW_S     = 30.0    # beyond this, alt_reliable is capped to 0
_ALT_FAST_UPDATE_S      = 2.0     # CRC=0 + age < this → good_crc = MAX

# MLAT quality constants
_MLAT_MIN_DT_S        = 0.5   # minimum fix interval for speed-based spike detection
_MLAT_MAX_SPEED_KT    = 750   # implied groundspeed ceiling (kt) — above this = spike
_MLAT_FIX_MAXLEN      = 20    # rolling fix-buffer depth per source (~10–20 s at 1–2 Hz)
_MLAT_STALE_EVICT_S   = 120   # evict a source's per-aircraft state after this silence (s)
_MLAT_ALIGN_WINDOW    = 2.0   # max age difference (s) for cross-source residual pairing
_MLAT_RESIDUAL_MAXLEN = 30    # rolling residual buffer depth per source
_MLAT_PEER_WINDOW     = 4.0   # max age difference (s) of another network's fix when scoring one network
_MLAT_PEER_MIN        = 2     # other networks needed: with one, a difference has no clear owner
_MLAT_PEER_TRACK_S    = (4.0, 20.0)  # fix spacing (s) used for another network's own velocity
_MLAT_PEER_MIN_SPEED  = 50 / 3600  # nm/s; below this the direction of travel is unclear
_MLAT_DELAY_OFFSETS   = 10    # comparisons on one aircraft before its delay counts for the network
_MLAT_DELAY_AIRCRAFT  = (3, 30)  # aircraft needed to know a network's delay, and the most recent ones kept
_MLAT_DELAY_RANGE_S   = (2.0, 15.0)  # smaller delays are noise and are left; no more than the larger is taken off
_MLAT_DELAY_KEEP_S    = 1.0   # a delay already corrected stays so down to this, rather than come and go
_MLAT_FUSION_WINDOW   = 4.0   # max fix age (s) for inclusion in weighted fusion

# ADS-B position reliability constants (mirrors readsb track.c pos_reliable)
_POS_RELIABLE_MAX              = 4.0    # ceiling for the reliability score
_POS_RELIABLE_DECAY            = 0.26   # per-failure penalty
_POS_RELIABLE_PUBLISH          = 2.0    # minimum score to include lat/lon in snapshot output (2 odd + 2 even)
_POS_RELIABLE_RESET_TIMEOUT_S  = 3600.0 # 60-min silence → reset scores
_ADSB_MAX_SPEED_KT             = 1500   # hard ceiling for ADS-B speed check
_SPEED_UNCERTAINTY_KT_PER_S    = 3.0    # ceiling widens +3 kt per second elapsed
_MLAT_FORCE_INTERVAL_S         = 30.0   # mlatForce: min interval between force-accepts
_MLAT_FORCE_DISTANCE_NM        = 13.5   # mlatForce: min distance from ADS-B pos (25 km)
_ADSB_POSITION_HISTORY_MAX_AGE_S = 1800.0
_ADSB_POSITION_HISTORY_MAXLEN = 3600
_ADSB_POSITION_MIN_SAMPLE_INTERVAL_S = 0.4

# CPR duplicate detection constants
# How long a position serves as the reference for a single CPR half, also through silence. Half a cell is 180 nm
# in the air, further than an aircraft flies in it. Past the first limit the new place must also be reachable.
_POSITION_MEMORY_S  = 600.0
_REFERENCE_PLAIN_S  = 180.0
_REACHABLE_KT       = 800.0
_CPR_DUP_WINDOW_S   = 2.0    # window for considering identical frames as duplicates
_CPR_DUP_CACHE_LEN  = 6      # max recent CPR frames cached per aircraft

# Position discard cache constants (prevents double-penalising the same bad position)
_DISCARD_CACHE_LEN  = 4
_DISCARD_CACHE_TTL  = 4.0    # seconds

# ── Kalman filter constants ────────────────────────────────────────────────
# 2-D constant-velocity filter; state = [east_m, north_m, ve_m/s, vn_m/s]
_KF_SIGMA_A  = 5.0       # m/s² process noise (typical aircraft manoeuvring accel)
_KF_SIGMA_M0 = 50.0      # m    base MLAT measurement noise (quality=1.0 source)
_KF_GATE_D2  = 13.816    # chi² innovations gate, 99.9 % threshold, 2 DOF
_KF_R_EARTH  = 6_371_000.0


# ── Kalman helper functions ────────────────────────────────────────────────

def _enu(lat: float, lon: float, ref_lat: float, ref_lon: float) -> tuple[float, float]:
    """Lat/lon → approximate ENU metres relative to reference point.
    Accurate to <0.1 % for offsets up to ~50 km — sufficient for MLAT.
    """
    north = math.radians(lat - ref_lat) * _KF_R_EARTH
    east  = math.radians(lon - ref_lon) * math.cos(math.radians(ref_lat)) * _KF_R_EARTH
    return east, north


def _latlon_from_enu(east: float, north: float,
                     ref_lat: float, ref_lon: float) -> tuple[float, float]:
    lat = ref_lat + math.degrees(north / _KF_R_EARTH)
    lon = ref_lon + math.degrees(east / (_KF_R_EARTH * math.cos(math.radians(ref_lat))))
    return lat, lon


def _kf_init(e: float, n: float) -> tuple[list, list]:
    """Initialise state and covariance at a known ENU position, zero velocity."""
    x = [e, n, 0.0, 0.0]
    P0p = 500.0 ** 2   # 500 m initial position uncertainty (1-sigma)
    P0v = 150.0 ** 2   # 150 m/s (~300 kt) initial velocity uncertainty
    P = [P0p, 0.0, 0.0, 0.0,
         0.0, P0p, 0.0, 0.0,
         0.0, 0.0, P0v, 0.0,
         0.0, 0.0, 0.0, P0v]
    return x, P


def _kf_predict(x: list, P: list, dt: float) -> tuple[list, list]:
    """Constant-velocity predict step.  P is 4×4 stored row-major (16 floats)."""
    dt2 = dt * dt
    dt3 = dt2 * dt
    dt4 = dt2 * dt2
    # x_pred = F * x
    x_p = [x[0] + x[2]*dt, x[1] + x[3]*dt, x[2], x[3]]
    # F*P*F' — expanded analytically, exploiting F sparsity
    FPFt = [
        P[0]  + dt*(P[8]+P[2])  + dt2*P[10],   # (0,0) e,e
        P[1]  + dt*(P[9]+P[3])  + dt2*P[11],   # (0,1) e,n
        P[2]  + dt*P[10],                        # (0,2) e,ve
        P[3]  + dt*P[11],                        # (0,3) e,vn
        P[4]  + dt*(P[12]+P[6]) + dt2*P[14],   # (1,0) n,e
        P[5]  + dt*(P[13]+P[7]) + dt2*P[15],   # (1,1) n,n
        P[6]  + dt*P[14],                        # (1,2) n,ve
        P[7]  + dt*P[15],                        # (1,3) n,vn
        P[8]  + dt*P[10],                        # (2,0) ve,e
        P[9]  + dt*P[11],                        # (2,1) ve,n
        P[10],                                    # (2,2) ve,ve
        P[11],                                    # (2,3) ve,vn
        P[12] + dt*P[14],                        # (3,0) vn,e
        P[13] + dt*P[15],                        # (3,1) vn,n
        P[14],                                    # (3,2) vn,ve
        P[15],                                    # (3,3) vn,vn
    ]
    # Add process noise Q (constant-velocity model, σ_a²)
    sa2 = _KF_SIGMA_A * _KF_SIGMA_A
    FPFt[0]  += sa2 * dt4 / 4   # e,e
    FPFt[5]  += sa2 * dt4 / 4   # n,n
    FPFt[10] += sa2 * dt2        # ve,ve
    FPFt[15] += sa2 * dt2        # vn,vn
    FPFt[2]  += sa2 * dt3 / 2   # e,ve
    FPFt[8]  += sa2 * dt3 / 2   # ve,e
    FPFt[7]  += sa2 * dt3 / 2   # n,vn
    FPFt[13] += sa2 * dt3 / 2   # vn,n
    return x_p, FPFt


def _kf_update(x_p: list, P_p: list,
               e_meas: float, n_meas: float,
               quality: float) -> tuple[list, list, bool]:
    """Kalman measurement update with chi-squared innovations gate.

    Measurement noise R = (σ_m0 / quality)² — poor-geometry sources get
    larger noise and therefore contribute less to the fused estimate.
    Returns (x_new, P_new, accepted).
    """
    sigma_m = _KF_SIGMA_M0 / max(quality, 0.1)
    R = sigma_m * sigma_m

    # Innovation y = z − H·x_pred  (H extracts position rows)
    y0 = e_meas - x_p[0]
    y1 = n_meas - x_p[1]

    # S = H·P·H' + R  (top-left 2×2 of P, plus R on diagonal)
    S00 = P_p[0] + R
    S01 = P_p[1]
    S10 = P_p[4]
    S11 = P_p[5] + R

    det_S = S00*S11 - S01*S10
    if abs(det_S) < 1.0:          # degenerate — skip update
        return x_p, P_p, False

    Si00 = S11 / det_S
    Si01 = -S01 / det_S
    Si10 = -S10 / det_S
    Si11 = S00 / det_S

    # Chi-squared innovations gate: d² = y' S⁻¹ y
    d2 = Si00*y0*y0 + (Si01+Si10)*y0*y1 + Si11*y1*y1
    if d2 > _KF_GATE_D2:
        return x_p, P_p, False     # outlier — reject measurement

    # Kalman gain K = P·H'·S⁻¹  (4×2, stored as two column vectors K0, K1)
    K0 = [P_p[i*4]*Si00 + P_p[i*4+1]*Si10 for i in range(4)]
    K1 = [P_p[i*4]*Si01 + P_p[i*4+1]*Si11 for i in range(4)]

    x_new = [x_p[i] + K0[i]*y0 + K1[i]*y1 for i in range(4)]
    # P_new = (I − K·H)·P  →  P[i,j] − K0[i]·P[0,j] − K1[i]·P[1,j]
    P_new = [P_p[i*4+j] - K0[i]*P_p[j] - K1[i]*P_p[4+j]
             for i in range(4) for j in range(4)]
    return x_new, P_new, True


def _kalman_init(ac: "Aircraft", lat: float, lon: float, now: float) -> None:
    """Initialise (or re-initialise) the per-aircraft Kalman state."""
    x, P = _kf_init(0.0, 0.0)   # ENU origin = current position
    ac.kalman_state = {"x": x, "P": P, "ref_lat": lat, "ref_lon": lon, "ts": now}


def _kalman_update_position(ac: "Aircraft", lat: float, lon: float,
                             now: float, quality: float) -> tuple[float, float] | None:
    """Sequential predict+update cycle for one incoming MLAT fix.

    Each source fix is treated as an independent measurement; quality score
    controls measurement noise so weaker sources contribute proportionally less.
    Rejected fixes leave both the state and last accepted timestamp unchanged.
    """
    ks = ac.kalman_state
    dt = now - ks["ts"]

    x_p, P_p = _kf_predict(ks["x"], ks["P"], dt)

    e_meas, n_meas = _enu(lat, lon, ks["ref_lat"], ks["ref_lon"])
    x_new, P_new, accepted = _kf_update(x_p, P_p, e_meas, n_meas, quality)
    if not accepted:
        # A prediction is not a fix. Repeated rejects must eventually trigger
        # the stale-state reset instead of coasting indefinitely.
        return None

    ks["x"] = x_new
    ks["P"] = P_new
    ks["ts"] = now

    return _latlon_from_enu(x_new[0], x_new[1], ks["ref_lat"], ks["ref_lon"])


class MlatFix(NamedTuple):
    """A single MLAT position fix from one network."""
    ts:  float   # time.time() when received
    lat: float
    lon: float


class AdsbPositionSample(NamedTuple):
    """Timestamped ADS-B position sample for sweep-time interpolation."""
    ts: float
    lat: float
    lon: float
    groundspeed_kts: float | None
    track_deg: float | None
    heading_deg: float | None
    airspeed_kts: int | None
    beast_ts_us: int | None = None  # Primary receiver time in µs. Zero is the first frame.
    position_sequence: int | None = None  # Per-aircraft Beast fix, independent of timestamp.
    timing_ref: _TimingRef | None = None


def _alt_baro_reliable(ac: "Aircraft") -> bool:
    """Mirror of readsb altBaroReliable(): alt_reliable >= ALT_RELIABLE_PUBLISH."""
    return ac.alt_reliable >= _ALT_RELIABLE_PUBLISH


def _penalise_alt_reliable(ac: "Aircraft", good_crc: int = 0) -> None:
    """Decrement alt_reliable and invalidate source on floor breach."""
    ac.alt_reliable -= (good_crc + 1)
    if ac.alt_reliable <= 0:
        ac.alt_reliable = 0
        ac._alt_source = None


def _compute_vrate_window(ac: "Aircraft", now: float,
                          timing_ref: _TimingRef | None = None) -> tuple[float, float]:
    """Return (min_fpm, max_fpm) tolerance window from the freshest vrate reading.

    Prefers geometric vrate over baro when it is fresher; adds an age-based slop
    allowance so the window widens as the reading gets older.
    """
    geom_age_ms = (
        _measurement_interval(timing_ref, ac._vrate_geom_ref, now - ac._vrate_geom_ts) * 1000
        if ac._vrate_geom_fpm is not None else math.inf
    )
    baro_age_ms = (
        _measurement_interval(timing_ref, ac._vrate_baro_ref, now - ac._vrate_baro_ts) * 1000
        if ac._vrate_baro_fpm is not None else math.inf
    )
    # A different message may already have supplied a newer vertical rate.
    # Never use a future sample to validate an earlier altitude.
    if geom_age_ms < 0:
        geom_age_ms = float("inf")
    if baro_age_ms < 0:
        baro_age_ms = float("inf")
    if geom_age_ms < baro_age_ms:
        vrate = ac._vrate_geom_fpm
        slop = min(_ALT_RATE_AGE_SLOP_MAX, int(geom_age_ms / 2))
    elif math.isfinite(baro_age_ms):
        vrate = ac._vrate_baro_fpm
        slop = min(_ALT_RATE_AGE_SLOP_MAX, int(baro_age_ms / 2))
    else:
        return _ALT_DEFAULT_MIN_FPM, _ALT_DEFAULT_MAX_FPM
    return vrate - _ALT_RATE_TOLERANCE_FPM - slop, vrate + _ALT_RATE_TOLERANCE_FPM + slop


def _accept_altitude(ac: "Aircraft", alt: int, source: "MsgSource",
                     crc_clean: bool, now: float, timing_ref: _TimingRef | None = None,
                     *, radar_eligible: bool = False) -> bool:
    """Update ac.altitude if alt passes the readsb-equivalent 8-layer filter.

    Maintains alt_reliable score (0..ALT_RELIABLE_MAX).  Altitude is only
    published in snapshots when alt_reliable >= ALT_RELIABLE_PUBLISH (2).
    Mirrors readsb updateAltitude() in track.c.
    """
    # Check ordering before even an invalid Q-bit can penalise confidence.
    # Distinct observations can share a host read time; zero age is safe.
    baro_age_s = _measurement_interval(
        timing_ref, ac._alt_ref, now - ac._alt_ts if ac._alt_ts > 0 else _ALT_STALE_WINDOW_S
    )
    if (baro_age_s < 0 or (ac._alt_ts == 0 and now < ac.last_alt_ts)
            or _measurement_interval(timing_ref, ac._alt_receiver_ref, 0) < 0):
        return False

    # Layer 0: range gate
    if not (_ALT_MIN_FT <= alt <= _ALT_MAX_FT):
        return False

    # Layer 1: MLAT veto
    # mlat-client copies baro alt from a secondary reply on another receiver —
    # not from the MLAT geometry. readsb: "terrible altitude source, ignore".
    if source == MsgSource.MLAT:
        return False

    # Layer 2: Q-bit anomaly above 50,175 ft
    # Gillham/Q-bit encoding produces invalid values above this ceiling.
    # Apply to MODE_S only (ADS-B TC9-22 uses its own encoding).
    if source == MsgSource.MODE_S and alt > _ALT_QBIT_CEILING_FT:
        _penalise_alt_reliable(ac)
        return False

    # Layer 3: compute good_crc — message confidence score
    # Mirrors readsb: mm->crc == 0 gates the high-confidence path.
    good_crc = 0
    if crc_clean and source > MsgSource.MODE_S_CHECKED:
        # CRC residual zero + ADSB/ADSR source — highest confidence
        if baro_age_s < _ALT_FAST_UPDATE_S:
            good_crc = _ALT_RELIABLE_MAX       # 20: rapid clean ADS-B update
        else:
            good_crc = _ALT_RELIABLE_MAX // 3  # 7: clean but infrequent

    # Layer 4: cap alt_reliable by data staleness — only when altitude actually changed
    delta = (alt - ac.altitude) if ac.altitude is not None else 0
    fpm = 0
    if abs(delta) >= _ALT_LOW_DELTA_FT:
        # Implied rate (readsb formula: delta*600 / (baroAge_100ms + 10))
        baro_age_units = baro_age_s * 10 + 10  # prevent div/0
        fpm = delta * 600.0 / baro_age_units
        if baro_age_s < _ALT_STALE_WINDOW_S:
            stale_cap = int(_ALT_RELIABLE_MAX * (1.0 - baro_age_s / _ALT_STALE_WINDOW_S))
            ac.alt_reliable = min(ac.alt_reliable, stale_cap)
        else:
            # Stale + large delta: cap at publish threshold, not zero —
            # prevents oscillation on slow-beacon Mode-S aircraft
            ac.alt_reliable = min(ac.alt_reliable, _ALT_RELIABLE_PUBLISH)

    # Layer 5: dynamic vertical rate window
    min_fpm, max_fpm = (
        _compute_vrate_window(ac, now, timing_ref)
        if abs(delta) >= _ALT_LOW_DELTA_FT
        else (_ALT_DEFAULT_MIN_FPM, _ALT_DEFAULT_MAX_FPM)
    )

    # Layer 6: accept/reject decision (four paths)
    accept = False
    reset_reliable = False
    if abs(delta) < _ALT_LOW_DELTA_FT:
        accept = True                    # tiny delta: unconditional
    elif fpm != 0 and min_fpm <= fpm <= max_fpm:
        accept = True                    # rate consistent with reported vrate
    elif good_crc >= ac.alt_reliable and (fpm == 0 or abs(fpm) <= _ALT_HARD_MAX_FPM):
        accept = True                    # high-confidence source overrides history
        reset_reliable = True
    elif source > (ac._alt_source or MsgSource.INVALID) and (fpm == 0 or abs(fpm) <= _ALT_HARD_MAX_FPM):
        accept = True                    # better source than current
        reset_reliable = True

    # Layer 7: accept path — score increment
    if accept:
        if reset_reliable:
            ac.alt_reliable = 0
        # MODE_S anti-inflate: infrequent alt on MLAT target should not build confidence
        if source == MsgSource.MODE_S and ac.mlat and baro_age_s > 5.0:
            score_add = -1
        else:
            score_add = good_crc + 1
        ac.alt_reliable = max(0, min(_ALT_RELIABLE_MAX, ac.alt_reliable + score_add))
        ac.altitude = alt
        ac._alt_source = source
        ac._alt_ts = now
        ac._alt_ref = timing_ref
        if timing_ref is not None:
            ac._alt_receiver_ref = timing_ref
        ac.last_alt_ts = now
        ac._altitude_cached_readsb = False
        ac._alt_radar_eligible = radar_eligible
        if ac.max_altitude is None or alt > ac.max_altitude:
            ac.max_altitude = alt
        return True

    # Layer 8: discard path — cumulative penalty
    _penalise_alt_reliable(ac, good_crc)
    return False


def _update_range_bearing(ac: "Aircraft") -> None:
    """Recompute range_nm and bearing_deg from ac.lat/lon and receiver coords."""
    if config.RECEIVER_LAT is not None and config.RECEIVER_LON is not None:
        ac.range_nm   = round(_haversine_nm(config.RECEIVER_LAT, config.RECEIVER_LON, ac.lat, ac.lon), 1)
        ac.bearing_deg = round(_bearing_deg(config.RECEIVER_LAT, config.RECEIVER_LON, ac.lat, ac.lon), 1)


@dataclass(slots=True)
class _CprPair:
    surface: bool
    frames: list = field(default_factory=lambda: [None, None])
    anchor: tuple[float, float, float] | None = None
    recent: list = field(default_factory=list)
    receiver_epoch: int | None = None


def _is_cpr_duplicate(pair: _CprPair, raw: bytes, oe: int, now: float) -> bool:
    """Return True if an identical CPR frame has been seen within _CPR_DUP_WINDOW_S.

    Same raw bytes means the same transponder encoding was received more than once
    (e.g. reflected signal or two nearby feeders forwarding the same frame).
    Duplicate frames should not update CPR pairing or pos_reliable (readsb:
    cpr_duplicate_check in track.c).
    """
    cutoff = now - _CPR_DUP_WINDOW_S
    fresh = [(r, o, ts) for r, o, ts in pair.recent if ts >= cutoff]
    for r, o, _ in fresh:
        if r == raw and o == oe:
            pair.recent = fresh
            return True
    fresh.append((raw, oe, now))
    if len(fresh) > _CPR_DUP_CACHE_LEN:
        fresh.pop(0)
    pair.recent = fresh
    return False


def _cpr_reference(pair: _CprPair, now: float) -> tuple[float | None, float | None]:
    """Single-frame CPR needs a same-source anchor or coverage within half a cell."""
    if pair.anchor is not None:
        if 0 <= now - pair.anchor[2] <= (_REFERENCE_PLAIN_S if pair.surface else _POSITION_MEMORY_S):
            return pair.anchor[:2]
        pair.anchor = None
    if config.MAX_RANGE_NM <= (45 if pair.surface else 180):
        return config.RECEIVER_LAT, config.RECEIVER_LON
    return None, None


def _pos_reliable(ac: "Aircraft") -> bool:
    """Mirror of readsb posReliable() in track.h.

    MLAT positions bypass the CPR reliability threshold — they are validated
    by the MLAT network geometry, not by CPR pair confirmation.
    """
    if ac.lat is None:
        return False
    if ac._pos_source == "mlat" or (ac.mlat and ac._pos_source is None):
        return True
    return (ac.pos_reliable_odd  >= _POS_RELIABLE_PUBLISH and
            ac.pos_reliable_even >= _POS_RELIABLE_PUBLISH and
            (ac.pos_global or (ac.pos_by_ref and config.MAX_RANGE_NM <= 180)))


def _published_position(ac: "Aircraft") -> tuple[float | None, float | None, float | None, float | None]:
    """Return lat/lon/range/bearing only when the position is publishable."""
    if not _pos_reliable(ac):
        return None, None, None, None
    return ac.lat, ac.lon, ac.range_nm, ac.bearing_deg


# Any reply keeps an aircraft listed, so each value also needs a limit of its own:
# readsb's TRACK_EXPIRE, 60 s after it was last heard.
_VALUE_EXPIRY_S = 60.0
_POSITION_TYPES = frozenset((*range(5, 19), 20, 21, 22))  # ADS-B messages that hold (half of) a position
_ADSB_SENT_S = 6 * 3600.0     # how long an aircraft is remembered as one that sends its position
_EXPIRING_FIELDS = (
    "squawk", "airspeed_kts", "heading_deg", "vertical_rate_fpm", "mach", "selected_alt",
    "alt_geom", "gs", "track", "track_rate", "roll", "true_heading", "geom_rate", "emergency",
    "nav_qnh", "nav_altitude_fms", "nav_heading", "nav_modes", "nic", "rc", "nac_p", "nac_v",
    "sil", "gva", "sda", "adsb_version", "wind_dir", "wind_speed", "oat", "tat",
)


def _field_age(ac: "Aircraft", name: str, now: float, mono: float | None) -> float:
    """Seconds since the field was last heard."""
    heard = ac._field_times.get(name)
    if heard is None:  # only readsb's JSON sends it, on every row until readsb itself drops it
        return now - ac._readsb_seen_ts if ac._readsb_seen_ts is not None else 0.0
    receipt = ac._field_receipts.get(name)
    return mono - receipt if mono is not None and receipt is not None else now - heard[0]


def _current(ac: "Aircraft", name: str, now: float, mono: float | None):
    """The field's value, or None once it has not been heard for _VALUE_EXPIRY_S."""
    value = getattr(ac, name)
    return value if value is not None and _field_age(ac, name, now, mono) <= _VALUE_EXPIRY_S else None


def _current_values(ac: "Aircraft", now: float, mono: float | None) -> dict:
    """Everything about an aircraft that goes out of date, as it may be shown now."""
    pos_wall = _measurement_wall(ac.last_pos_ts, ac._position_ref, ac._radar_pos_observed_mono, now, mono)
    alt_wall = _measurement_wall(ac.last_alt_ts, ac._alt_ref, ac._radar_alt_observed_mono, now, mono)
    pos_age = round(now - pos_wall, 1) if pos_wall > 0 else None
    alt_age = round(now - alt_wall, 1) if alt_wall > 0 else None

    position = _published_position(ac)
    if pos_age is not None and pos_age > _VALUE_EXPIRY_S:
        position = None, None, None, None

    on_ground = bool(_current(ac, "on_ground", now, mono))
    if on_ground:
        altitude = 0  # as for readsb's "ground"
        if "on_ground" in ac._field_times:
            alt_age = round(max(0.0, _field_age(ac, "on_ground", now, mono)), 1)
    elif not _alt_baro_reliable(ac) or (alt_age is not None and alt_age > _VALUE_EXPIRY_S):
        altitude = None
    elif ac._altitude_cached_readsb and ac._readsb_seen_ts is not None and now - ac._readsb_seen_ts > _VALUE_EXPIRY_S:
        altitude = None
    else:
        altitude = ac.altitude

    values = {name: _current(ac, name, now, mono) for name in _EXPIRING_FIELDS}
    values.update(
        zip(("lat", "lon", "range_nm", "bearing_deg"), position),
        pos_confident=position[0] is not None,
        altitude=altitude,
        on_ground=on_ground,
        last_pos_age=pos_age,
        last_alt_age=alt_age,
        airspeed_type=ac.airspeed_type if values["airspeed_kts"] is not None else None,
    )
    return values


def _json_position_origin(row: dict) -> str:
    """Coordinate-level source flags override the aircraft's general address type."""
    kind = row.get("type") or ""
    coordinates = {"lat", "lon"}
    if kind == "mlat" or coordinates.intersection(row.get("mlat") or ()):
        return "mlat"
    if kind.startswith(("tisb", "adsr")) or coordinates.intersection(row.get("tisb") or ()):
        return "rebroadcast"
    if kind in ("adsb_icao", "adsb_icao_nt") and not row["hex"].startswith("~"):
        return "adsb"
    return "unknown"


def _interesting(ac: "Aircraft") -> bool:
    return bool(ac.type_code and ac.type_code.upper() in INTERESTING_TYPE_CODES)


def _aircraft_age(ac: "Aircraft", now: float, mono: float | None) -> float:
    seen = ac._last_receipt_mono
    if mono is None or seen is None or config.INGEST_MODE == "readsb":
        return now - ac.last_seen
    age = max(0.0, mono - seen)
    # A hybrid aircraft may also be kept active by a newer producer snapshot.
    if config.INGEST_MODE == "hybrid" and ac._readsb_seen_ts is not None:
        json_age = now - ac._readsb_seen_ts
        if json_age >= 0:
            age = min(age, json_age)
    return age


def _measurement_wall(stamp: float, ref: _TimingRef | None, observed_mono: float | None,
                      now: float, mono: float | None) -> float:
    """Project measured age onto today's wall clock without editing its history."""
    if ref is not None and observed_mono is not None and mono is not None:
        return now - (mono - observed_mono)
    return stamp


def _own_position_age(ac: "Aircraft", now: float, mono: float | None) -> float | None:
    """Seconds since the aircraft itself last gave a place that may be shown. None: none, or not trusted."""
    sent = ac._own_pos_ts
    if not sent or not _pos_reliable(ac):
        return None
    if sent == ac.last_pos_ts:  # aged as its place on the dashboard is, whatever the wall clock did since
        sent = _measurement_wall(sent, ac._position_ref, ac._radar_pos_observed_mono, now, mono)
    return max(0.0, now - sent)


def _heard_values(ac: "Aircraft", now: float, mono: float) -> tuple[float | None, list[float | None]]:
    """Distance and ages for freshness.py. Values from readsb's JSON were not timed here, and count as not heard."""
    place = _own_position_age(ac, now, mono)
    altitude = None
    if ac.altitude is not None and ac._alt_ts and _alt_baro_reliable(ac) and not ac._altitude_cached_readsb:
        altitude = max(0.0, now - _measurement_wall(ac._alt_ts, ac._alt_ref, ac._radar_alt_observed_mono, now, mono))
    ages = [place, altitude]
    for name in freshness.VALUES[2:]:
        heard = (getattr(ac, name) is not None and name in ac._field_times
                 and (config.INGEST_MODE == "beast" or ac._field_receipts.get(name) is not None))
        ages.append(max(0.0, _field_age(ac, name, now, mono)) if heard else None)
    # An MLAT place since then has taken over the distance.
    near = place is not None and place <= freshness.PLACE_S and ac._pos_source != "mlat"
    return ac.range_nm if near else None, ages


def _aircraft_to_dict(ac: "Aircraft", now: float, mono: float | None = None) -> tuple[dict, bool, bool]:
    """Serialise one Aircraft to a snapshot dict.

    Returns (entry_dict, has_pos, is_mlat) so the caller can accumulate
    live counters without calling _pos_reliable() a second time.
    """
    current = _current_values(ac, now, mono)

    try:
        mlat_sources = {
            src: {
                # Match cumulative spikes, not the bounded position buffer.
                "fixes":        ac.mlat_fix_counts.get(src, len(buf)),
                "spikes":       sum(ac.mlat_spike_counts.get(src, {}).values()),
                "spike_detail": dict(ac.mlat_spike_counts.get(src, {})),
                # Against the other networks, this one left out.
                **dict(zip(("delay_s", "median_residual"), _peer_score(ac.mlat_peer_offsets.get(src, ())))),
                "delay_removed_s": round(ac.mlat_fix_delays.get(src, 0.0), 2),
            }
            for src, buf in ac.mlat_fixes.items()
        }
    except RuntimeError:
        mlat_sources = {}

    tracked = (max(0.0, mono - ac._first_receipt_mono)
               if mono is not None and ac._first_receipt_mono is not None else now - ac.first_seen)
    entry = {
        "icao":              ac.icao,
        "callsign":          ac.callsign,
        **current,
        "signal":            _signal_dbfs(ac),
        "local_rate":        round(ac.local_count / max(1.0, tracked), 2)
                             if config.INGEST_MODE != "readsb" else None,
        "signal_raw":        ac.signal_raw,
        "msg_count":         ac.msg_count,
        "forwarded_msg_count": ac.forwarded_msg_count,
        "uat_msg_count": ac.uat_msg_count,
        "readsb_msg_count": ac.readsb_msg_count,
        "readsb_signal": ac.readsb_signal,
        "age":               round(_aircraft_age(ac, now, mono), 1),
        "tracked_s":         max(0, int(tracked)),
        "registration":      ac.registration,
        "type_code":         ac.type_code,
        "type_desc":         ac.type_desc,
        "type_full_name":    ac.type_full_name,
        "type_category":     ac.type_category,
        "wtc":               ac.wtc,
        "emitter_category":  ac.emitter_category,
        "military":          ac.military,
        "operator":          ac.operator,
        "country":           ac.country,
        "year":              ac.year,
        "manufacturer":      ac.manufacturer,
        "interesting":       _interesting(ac),
        "sighting_count":    ac.sighting_count,
        "mlat":              ac.mlat,
        "mlat_source":       ac.mlat_source,
        "mlat_msg_count":    ac.mlat_msg_count,
        "altitude_cached_readsb": ac._altitude_cached_readsb,
        "mlat_quality":      dict(ac.mlat_quality_scores),
        "mlat_sources":      mlat_sources,
        "acas_ra_active":    ac.acas_ra_ts is not None and (now - ac.acas_ra_ts) < 60,
        "acas_ra_desc":      ac.acas_ra_desc,
        "acas_ra_corrective": ac.acas_ra_corrective,
        "acas_threat_icao":  ac.acas_threat_icao,
        "acas_sensitivity":  ac.acas_sensitivity,
        "pos_global":        ac.pos_global,
        "pos_reliable_odd":  ac.pos_reliable_odd,
        "pos_reliable_even": ac.pos_reliable_even,
        "pos_source":        ac._pos_source,
        "position_origin":   ac.position_origin,
        "pos_rejected_count": ac.pos_rejected_count,
    }
    return entry, current["pos_confident"], ac.mlat


def _try_fix_df17(raw_bytes: bytes) -> Optional[bytes]:
    """Attempt single-bit DF field correction to DF17.

    If a 112-bit frame arrives with a DF value that is exactly one bit flip
    away from 17, force the DF to 17 and accept if the CRC passes.
    Mirrors readsb fixDF17msgtype() in mode_s.c.
    Returns corrected bytes on success, None otherwise.
    """
    if len(raw_bytes) < 14:
        return None
    df = (raw_bytes[0] >> 3) & 0x1F
    if df not in _DF17_BIT_ERROR_CANDIDATES:
        return None
    corrected = bytearray(raw_bytes)
    corrected[0] = (corrected[0] & 0x07) | (17 << 3)
    if pms.crc(corrected.hex().upper()) == 0:
        return bytes(corrected)
    return None


def _in_discard_cache(ac: "Aircraft", lat: float, lon: float, now: float) -> bool:
    # Round to 5dp (~1 m) so near-identical decodes from different reference
    # positions match reliably (raw floats may differ in low-order bits)
    rlat, rlon = round(lat, 5), round(lon, 5)
    return any(
        lt == rlat and ln == rlon and now - ts < _DISCARD_CACHE_TTL
        for lt, ln, ts in ac._discard_cache
    )


def _add_to_discard_cache(ac: "Aircraft", lat: float, lon: float, now: float) -> None:
    ac._discard_cache.append((round(lat, 5), round(lon, 5), now))
    if len(ac._discard_cache) > _DISCARD_CACHE_LEN:
        ac._discard_cache.pop(0)


def _reachable(pair: _CprPair, lat: float, lon: float, now: float) -> bool:
    """Whether a place from a single half can be where the aircraft got to since its reference.

    Two aircraft can share an address: the half of one, read near the other, gives a place that neither is at.
    """
    if pair.anchor is None or (elapsed := now - pair.anchor[2]) <= _REFERENCE_PLAIN_S:
        return True
    return _haversine_nm(*pair.anchor[:2], lat, lon) <= _REACHABLE_KT * elapsed / 3600


# What an aircraft that comes back after a silence takes up again.
_POSITION_FIELDS = (
    "lat", "lon", "range_nm", "bearing_deg", "last_pos_ts", "_own_pos_ts", "_position_ref", "_position_received_wall",
    "_radar_pos_observed_mono", "_position_wall_watermark", "_position_sequence", "pos_global", "pos_by_ref",
    "pos_reliable_odd", "pos_reliable_even", "_pos_source", "position_origin", "_cpr_pairs",
)


def _position_to_keep(ac: "Aircraft") -> dict | None:
    """The position state of an aircraft that goes off the list, if it is a trusted one that it sent itself."""
    if ac.position_origin != "adsb" or ac.last_pos_ts != ac._own_pos_ts or not ac.pos_global or not _pos_reliable(ac):
        return None
    # Halves heard before the silence must not pair with later ones; only the references stay.
    pairs = {key: _CprPair(pair.surface, anchor=pair.anchor, receiver_epoch=pair.receiver_epoch)
             for key, pair in ac._cpr_pairs.items() if key[0] is None and pair.anchor is not None}
    if not pairs:
        return None
    return {name: getattr(ac, name) for name in _POSITION_FIELDS} | {"_cpr_pairs": pairs}


def _reset_cpr_state(ac: "Aircraft") -> None:
    """Clear CPR pairing state so the aircraft must re-establish from a fresh pair."""
    ac.pos_reliable_odd  = 0.0
    ac.pos_reliable_even = 0.0
    ac._cpr_pairs = {key: pair for key, pair in ac._cpr_pairs.items() if key[0] is not None}
    ac.pos_global = False
    ac.pos_by_ref = False


def _apply_position_gate(ac: "Aircraft", lat: float, lon: float, now: float,
                         *, first_global: bool = False, timing_ref: _TimingRef | None = None) -> bool:
    """Speed-gate and stale-timeout check for an incoming CPR position.

    Returns True if the position should be accepted, False if it should be
    discarded.  Mutates reliability scores and CPR state as a side effect.
    """
    # Compare only within the receiver epoch, falling back to publication
    # time when the two observations have no common receiver clock.
    elapsed_s = _measurement_interval(timing_ref, ac._position_ref, now - max(ac.last_pos_ts, ac._position_wall_watermark))
    if ac.last_pos_ts and elapsed_s <= 0:
        return False
    if ac.last_pos_ts > 0 and elapsed_s > _POS_RELIABLE_RESET_TIMEOUT_S:
        _reset_cpr_state(ac)
        return True
    # No reference point yet — accept unconditionally
    if ac.lat is None or ac.lon is None or ac.last_pos_ts == 0:
        return True
    if first_global or not (ac.pos_global or ac.pos_by_ref):
        return True

    dist_nm = _haversine_nm(ac.lat, ac.lon, lat, lon)
    # Ceiling widens with time to account for position uncertainty (+3 kt/s)
    ceiling_kt = _ADSB_MAX_SPEED_KT + _SPEED_UNCERTAINTY_KT_PER_S * elapsed_s
    implied_kt = (dist_nm / elapsed_s) * 3600
    if implied_kt <= ceiling_kt:
        return True

    # Speed exceeded — penalise reliability unless this position is already cached
    ac.pos_rejected_count += 1
    if _in_discard_cache(ac, lat, lon, now):
        return False
    ac.pos_reliable_odd  = max(0.0, ac.pos_reliable_odd  - _POS_RELIABLE_DECAY)
    ac.pos_reliable_even = max(0.0, ac.pos_reliable_even - _POS_RELIABLE_DECAY)
    if ac.pos_reliable_odd < _POS_RELIABLE_DECAY or ac.pos_reliable_even < _POS_RELIABLE_DECAY:
        _reset_cpr_state(ac)  # sustained failures: force fresh pair
    _add_to_discard_cache(ac, lat, lon, now)
    return False


def _accept_adsb_position(ac: "Aircraft", lat: float, lon: float,
                          pos_from_global: bool, cpr_odd: bool, now: float,
                          beast_ts_us: int | None = None, *, origin: str = "adsb",
                          timing_ref: _TimingRef | None = None) -> bool:
    """Write a validated ADS-B CPR position to the aircraft record.

    Applies a speed-check gate (readsb track.c speed_check) and maintains a
    soft reliability score (pos_reliable_odd/even).  A failed check penalises
    the score; when score reaches zero the CPR state is reset so the aircraft
    must re-establish position from a fresh even+odd pair.  lat/lon are still
    stored (needed as reference for local CPR decode) but suppressed in snapshot
    output until pos_reliable reaches _POS_RELIABLE_PUBLISH.
    """
    first_global = pos_from_global and ac.pos_by_ref and not ac.pos_global
    if not _apply_position_gate(ac, lat, lon, now, first_global=first_global, timing_ref=timing_ref):
        return False
    if first_global:
        # Relative-only confidence cannot veto or promote a first paired fix.
        ac.pos_reliable_odd = ac.pos_reliable_even = 0.0
        ac.pos_by_ref = False

    # Fast-track: if within ~27 nm (50 km) of last known position, promote
    # directly to publish threshold (mirrors readsb incrementReliable fast-path)
    if ac.lat is not None and ac.lon is not None and ac.pos_global:
        dist_nm = _haversine_nm(ac.lat, ac.lon, lat, lon)
        if dist_nm < 27.0:
            if cpr_odd:
                ac.pos_reliable_odd  = max(ac.pos_reliable_odd,  _POS_RELIABLE_PUBLISH)
            else:
                ac.pos_reliable_even = max(ac.pos_reliable_even, _POS_RELIABLE_PUBLISH)

    # Position accepted — increment reliability score for the frame that triggered decode
    if cpr_odd:
        ac.pos_reliable_odd  = min(ac.pos_reliable_odd  + 1.0, _POS_RELIABLE_MAX)
    else:
        ac.pos_reliable_even = min(ac.pos_reliable_even + 1.0, _POS_RELIABLE_MAX)
    ac.lat = round(lat, 5)
    ac.lon = round(lon, 5)
    # The latest fix may be remapped earlier in wall time. Keep its actual
    # wall estimate, plus a conservative cross-domain ordering watermark.
    ac.last_pos_ts = ac._own_pos_ts = now
    ac._position_wall_watermark = max(ac._position_wall_watermark, now)
    ac._position_sequence += 1
    ac.position_origin = origin
    ac._position_ref = timing_ref
    ac.mlat = False
    ac.mlat_source = None
    if pos_from_global:
        ac.pos_global = True
        ac.pos_by_ref = False
        ac._pos_source = "global_cpr"
    else:
        # A local update retains any established global anchor.
        ac.pos_by_ref = True
        ac._pos_source = "local_cpr"
    _update_range_bearing(ac)
    if origin in ("adsb", "forwarded") and (ac.pos_global or config.MAX_RANGE_NM <= 180):
        _record_adsb_position_sample(ac, ac.last_pos_ts, beast_ts_us, position_sequence=ac._position_sequence,
                                     timing_ref=timing_ref)
    return True


def _record_adsb_position_sample(ac: "Aircraft", now: float, beast_ts_us: int | None = None,
                                 *, position_sequence: int | None = None,
                                 timing_ref: _TimingRef | None = None) -> None:
    """Append a compact ADS-B position sample for later sweep-time lookup."""
    if ac.lat is None or ac.lon is None:
        return
    history = ac.adsb_position_history
    if history:
        last = history[-1]
        if (
            (last.beast_ts_us is not None or beast_ts_us is None)
            and 0 <= _measurement_interval(timing_ref, last.timing_ref, now - last.ts)
            < _ADSB_POSITION_MIN_SAMPLE_INTERVAL_S
            and abs(last.lat - ac.lat) < 1e-5
            and abs(last.lon - ac.lon) < 1e-5
        ):
            return

    history.append(
        AdsbPositionSample(
            ts=now,
            lat=ac.lat,
            lon=ac.lon,
            groundspeed_kts=ac.gs,
            track_deg=ac.track,
            heading_deg=ac.heading_deg,
            airspeed_kts=ac.airspeed_kts,
            beast_ts_us=beast_ts_us,
            position_sequence=position_sequence,
            timing_ref=timing_ref,
        )
    )

    cutoff = now - _ADSB_POSITION_HISTORY_MAX_AGE_S
    while history and history[0].ts < cutoff:
        history.popleft()


def _fuse_ecef(candidates: list[tuple[float, float, float]]) -> tuple[float, float]:
    """ECEF weighted centroid of (lat_deg, lon_deg, weight) candidates.

    Correct for any lat/lon separation; at MLAT disagreement distances (< 10 nm)
    the result is nearly identical to a simple weighted average of lat/lon, but
    the ECEF approach is correct by construction and costs negligible extra compute.
    """
    total_w = sum(w for _, _, w in candidates)
    fx = fy = fz = 0.0
    for lat, lon, w in candidates:
        rlat, rlon = math.radians(lat), math.radians(lon)
        fx += math.cos(rlat) * math.cos(rlon) * w / total_w
        fy += math.cos(rlat) * math.sin(rlon) * w / total_w
        fz += math.sin(rlat)                  * w / total_w
    r = math.sqrt(fx * fx + fy * fy + fz * fz)
    return math.degrees(math.asin(fz / r)), math.degrees(math.atan2(fy, fx))


def _compute_cross_source_residuals(ac: "Aircraft", source: str, lat: float, lon: float, now: float) -> None:
    """Record inter-network position residuals against all other sources with recent fixes.

    Called only for non-spiked fixes so residual distributions reflect real quality,
    not position noise from bad fixes.  Both the new source and each counterpart
    share the residual symmetrically.
    """
    for src, buf in ac.mlat_fixes.items():
        if src == source or not buf:
            continue
        # A late network's fix belongs beside what the others had then, not their latest.
        other = min(buf, key=lambda fix: abs(now - fix.ts))
        if abs(now - other.ts) > _MLAT_ALIGN_WINDOW:
            continue   # too stale for a meaningful comparison
        residual_nm = _haversine_nm(lat, lon, other.lat, other.lon)
        for s in (source, src):
            if s not in ac.mlat_residuals:
                ac.mlat_residuals[s] = deque(maxlen=_MLAT_RESIDUAL_MAXLEN)
            ac.mlat_residuals[s].append(residual_nm)


def _track_at(buf, when: float) -> tuple[float, float, float, float] | None:
    """Move a network's latest fix to another time along its own recent track.

    Returns (lat, lon, dlat/s, dlon/s), or None without a recent track.
    """
    last = buf[-1]
    dt = when - last.ts
    if abs(dt) > _MLAT_PEER_WINDOW:
        return None
    shortest, longest = _MLAT_PEER_TRACK_S
    for fix in reversed(buf):
        span = last.ts - fix.ts
        if span > longest:
            break
        if span >= shortest:
            vlat = (last.lat - fix.lat) / span
            vlon = ((last.lon - fix.lon + 180) % 360 - 180) / span
            return last.lat + vlat * dt, last.lon + vlon * dt, vlat, vlon
    return None


def _record_peer_residual(ac: "Aircraft", source: str, lat: float, lon: float, now: float) -> None:
    """Compare one network's fix with the others, leaving itself out.

    The reference is the median of the other networks' tracks at the time of
    this fix. All times here are arrivals, so the whole delay is measured and
    not what is left once it is corrected. Only the network that made the fix
    is charged with the offset, kept as (nm ahead, nm to the right, speed in
    nm/s) of the others' track.
    """
    peers = [track for src, buf in ac.mlat_fixes.items()
             if src != source and buf
             and (track := _track_at(buf, now - ac.mlat_fix_delays.get(src, 0.0))) is not None]
    if len(peers) < _MLAT_PEER_MIN:
        return
    nm_lon = 60 * math.cos(math.radians(lat))
    north = 60 * statistics.median(lat - p[0] for p in peers)
    # Longitude differences are wrapped so they hold across 180 degrees.
    east = nm_lon * statistics.median((lon - p[1] + 180) % 360 - 180 for p in peers)
    v_north = 60 * statistics.median(p[2] for p in peers)
    v_east = nm_lon * statistics.median(p[3] for p in peers)
    speed = math.hypot(v_north, v_east)
    if speed < _MLAT_PEER_MIN_SPEED:
        return   # no clear direction of travel, so delay and error cannot be told apart
    ac.mlat_peer_offsets.setdefault(source, deque(maxlen=_MLAT_RESIDUAL_MAXLEN)).append((
        (north * v_north + east * v_east) / speed,
        (east * v_north - north * v_east) / speed,
        speed,
    ))


def _peer_score(offsets) -> tuple[float | None, float | None]:
    """Split a network's offsets into (delay in s, remaining distance in nm).

    Offsets are taken by arrival, as fixes carry no measurement time. A network that
    delivers late therefore trails the others by a steady number of seconds.
    That lag is its delay; what is left after removing it is position error.
    """
    offsets = list(offsets)
    if len(offsets) < 3:
        return None, None
    delay = statistics.median(-ahead / speed for ahead, _, speed in offsets)
    distance = statistics.median(math.hypot(ahead + delay * speed, right) for ahead, right, speed in offsets)
    return round(delay, 2), round(distance, 3)


class _MlatDelays:
    """How far each network's fixes arrive behind the others', learned from the aircraft they share."""

    def __init__(self):
        self._seen: dict[str, OrderedDict[str, float]] = {}
        self._delay: dict[str, float] = {}
        self._learned: dict[str, float] = {}  # when
        self._saved: dict[str, tuple[float, float]] = {}

    def learn(self, source: str, icao: str, delay: float) -> None:
        seen = self._seen.setdefault(source, OrderedDict())
        seen[icao] = delay
        seen.move_to_end(icao)
        fewest, most = _MLAT_DELAY_AIRCRAFT
        if len(seen) > most:
            seen.popitem(last=False)
        if len(seen) >= fewest:
            least, largest = _MLAT_DELAY_RANGE_S
            if self.of(source):
                least = _MLAT_DELAY_KEEP_S
            middle = statistics.median(seen.values())
            self._delay[source] = min(middle, largest) if middle >= least else 0.0
            self._learned[source] = time.time()

    def of(self, source: str) -> float:
        """Seconds to take off the arrival time of this network's fixes."""
        return self._delay.get(source, 0.0)

    def restore(self, saved: dict[str, tuple[float, float]]) -> None:
        """Start from the delays (seconds, when learned) of before a restart, until enough aircraft give newer ones."""
        for source, (delay, when) in saved.items():
            self._delay[source], self._learned[source] = delay, when
        self._saved = dict(saved)

    def save(self, save) -> None:
        """Hand save the delays that have changed, or that were last saved over an hour before they were learned again."""
        known = {source: (self.of(source), when) for source, when in list(self._learned.items())}
        due = {source: (delay, when) for source, (delay, when) in known.items()
               if source not in self._saved or abs(delay - self._saved[source][0]) >= 0.1
               or when - self._saved[source][1] >= 3600}
        if due:
            save(due)
            self._saved.update(due)

    def clear(self) -> None:
        for known in (self._seen, self._delay, self._learned, self._saved):
            known.clear()


mlat_delays = _MlatDelays()


def _update_quality_score(ac: "Aircraft", source: str) -> None:
    """Recompute quality score combining spike rate (60%) and median inter-source residual (40%).

    When fewer than 3 residual samples are available the score is spike-rate-only,
    giving each source a fair chance before cross-source data accumulates.
    """
    total = ac.mlat_fix_counts[source] + sum(ac.mlat_spike_counts[source].values())
    spike_score = ac.mlat_fix_counts[source] / total if total > 0 else 1.0

    residuals = ac.mlat_residuals.get(source)
    if residuals and len(residuals) >= 3:
        median_nm = sorted(residuals)[len(residuals) // 2]
        # 0 nm → 1.0, 0.5 nm → 0.67, 1 nm → 0.50, 2 nm → 0.33
        residual_score = 1.0 / (1.0 + median_nm)
        quality = 0.6 * spike_score + 0.4 * residual_score
    else:
        quality = spike_score

    ac.mlat_quality_scores[source] = round(quality, 3)


def _select_output_position(
    ac: "Aircraft", cur_lat: float, cur_lon: float, is_spike: bool, now: float
) -> tuple[float, float] | None:
    """Choose the output position under the active MLAT_FUSION mode.

    Returns (lat, lon) to write to ac.lat/ac.lon, or None to skip the write.

    spike_filter — reject spiked fixes; clean fixes written as-is.
    weighted     — ECEF weighted centroid of all sources with recent buffered fixes;
                   falls back to current fix if no other source has a recent fix.
    """
    fusion = config.MLAT_FUSION

    if fusion == "spike_filter":
        return None if is_spike else (cur_lat, cur_lon)

    if fusion == "weighted":
        candidates: list[tuple[float, float, float]] = []
        for src, buf in ac.mlat_fixes.items():
            if not buf:
                continue
            fix = buf[-1]
            if now - fix.ts > _MLAT_FUSION_WINDOW:
                continue
            w = ac.mlat_quality_scores.get(src, 1.0)
            if w > 0:
                candidates.append((fix.lat, fix.lon, w))
        if len(candidates) >= 2:
            return _fuse_ecef(candidates)
        if candidates:
            return candidates[0][0], candidates[0][1]
        # No buffered fixes yet — use current fix if it is not a spike
        return None if is_spike else (cur_lat, cur_lon)

    return None


def _retime_mlat_source(ac: "Aircraft", source: str, delay: float) -> None:
    """Move a network's earlier fixes along when what is known of its delay changes."""
    shift = ac.mlat_fix_delays.get(source, 0.0) - delay
    ac.mlat_fix_delays[source] = delay
    if not shift or source not in ac.mlat_last_fix_ts:
        return
    buf = ac.mlat_fixes[source]
    ac.mlat_fixes[source] = deque((fix._replace(ts=fix.ts + shift) for fix in buf), maxlen=buf.maxlen)
    ac.mlat_last_fix_ts[source] += shift
    if ac.mlat_source == source and abs(shift) >= _MLAT_DELAY_KEEP_S:
        ac.kalman_state = None   # it followed this network in the old time


def _record_mlat_fix(ac: "Aircraft", source: str, lat: float, lon: float, arrived: float) -> bool:
    """Buffer an MLAT fix, run spike detection, and write position.

    The fix is taken to be from its arrival less the network's known delay, so
    one that comes late neither pulls the position back nor passes for fresh.

    Return whether the fix can anchor subsequent MLAT CPR decoding.
    A usable fix may still yield to a fresh ADS-B position for display.
    """
    # Initialise per-source state on first fix from this source
    if source not in ac.mlat_fixes:
        ac.mlat_fixes[source]          = deque(maxlen=_MLAT_FIX_MAXLEN)
        ac.mlat_spike_counts[source]   = {}
        ac.mlat_fix_counts[source]     = 0
        ac.mlat_quality_scores[source] = 1.0

    delay    = mlat_delays.of(source)
    _retime_mlat_source(ac, source, delay)
    buf      = ac.mlat_fixes[source]
    prev_ts  = ac.mlat_last_fix_ts.get(source)
    now      = arrived - delay
    # Not exactly equal: the earlier time may have been moved with the delay.
    if prev_ts is not None and abs(now - prev_ts) < 0.001:
        return False
    is_spike = False

    if prev_ts is not None and buf:
        if now < prev_ts:
            ac.mlat_spike_counts[source]["nonmonotonic"] = (
                ac.mlat_spike_counts[source].get("nonmonotonic", 0) + 1
            )
            return False
        else:
            prev = buf[-1]
            # Use accepted-fix timestamp for speed calc to avoid cascade:
            # mlat_last_fix_ts includes spiked fixes, so dt would shrink
            # while distance stays large → every subsequent fix looks fast.
            dt = now - prev.ts
            if dt < _MLAT_MIN_DT_S:
                # Gap too small for a reliable speed estimate — skip check, don't count as spike
                pass
            else:
                speed_kt = (_haversine_nm(prev.lat, prev.lon, lat, lon) / dt) * 3600
                if speed_kt > _MLAT_MAX_SPEED_KT:
                    ac.mlat_spike_counts[source]["speed"] = (
                        ac.mlat_spike_counts[source].get("speed", 0) + 1
                    )
                    is_spike = True

    if not is_spike:
        buf.append(MlatFix(ts=now, lat=lat, lon=lon))
        ac.mlat_fix_counts[source] += 1

    # Update rolling quality score: fraction of non-spiked attempted fixes
    total_attempts = ac.mlat_fix_counts[source] + sum(ac.mlat_spike_counts[source].values())
    if total_attempts > 0:
        ac.mlat_quality_scores[source] = round(ac.mlat_fix_counts[source] / total_attempts, 3)

    ac.mlat_last_fix_ts[source] = now

    # Pair distances feed the map overlay and the fusion weights; the
    # leave-one-out offset feeds the scorecard. Both run in every fusion mode.
    if not is_spike:
        _compute_cross_source_residuals(ac, source, lat, lon, now)
        _record_peer_residual(ac, source, lat, lon, arrived)
        offsets = ac.mlat_peer_offsets.get(source, ())
        if len(offsets) >= _MLAT_DELAY_OFFSETS:
            mlat_delays.learn(source, ac.icao, _peer_score(offsets)[0])
    _update_quality_score(ac, source)

    # Evict sources that have been silent for too long to prevent dict growth
    stale = [s for s, ts in ac.mlat_last_fix_ts.items()
             if now - ts > _MLAT_STALE_EVICT_S and s != source]
    for s in stale:
        ac.mlat_fixes.pop(s, None)
        ac.mlat_spike_counts.pop(s, None)
        ac.mlat_fix_counts.pop(s, None)
        ac.mlat_quality_scores.pop(s, None)
        ac.mlat_last_fix_ts.pop(s, None)
        ac.mlat_fix_delays.pop(s, None)
        ac.mlat_residuals.pop(s, None)
        ac.mlat_peer_offsets.pop(s, None)
        for key in list(ac._cpr_pairs):
            if key[0] == s:
                del ac._cpr_pairs[key]

    # A source can advance its own CPR anchor and diagnostics even when a
    # different feed has a newer displayed fix. Never rewind fusion or publish
    # a second observation at the same instant. Kalman may be ahead of the
    # displayed fix when fresh ADS-B or hybrid JSON owns the position.
    if ac.last_pos_ts and now <= max(ac.last_pos_ts, ac._position_wall_watermark):
        return not is_spike

    # Commit the position and its source together, only after fusion accepts it.
    if config.MLAT_FUSION == "kalman":
        if is_spike:
            return False
        ks = ac.kalman_state
        if ks is not None and now <= ks["ts"]:
            return True
        if ks is None or (now - ks["ts"]) > 60.0:
            _kalman_init(ac, lat, lon, now)
        else:
            quality = ac.mlat_quality_scores.get(source, 1.0)
            estimate = _kalman_update_position(ac, lat, lon, now, quality)
            if estimate is None:
                return False
            lat, lon = estimate
    elif config.MLAT_FUSION != "none":
        pos = _select_output_position(ac, lat, lon, is_spike, now)
        if pos is None:
            return False
        lat, lon = pos

    # Keep per-network diagnostics in hybrid, but only JSON selects a fix.
    if config.INGEST_MODE == "hybrid":
        return not is_spike

    # Keep fusion and per-network diagnostics warm, but don't let a secondary
    # fix move a fresh ADS-B track or change its source in the live snapshot.
    if not ac.mlat and _pos_reliable(ac) and now - ac.last_pos_ts <= config.POS_FRESH_S:
        return not is_spike

    if (ac.has_adsb and ac.lat is not None
            and now - ac._last_mlat_force_ts > _MLAT_FORCE_INTERVAL_S
            and _haversine_nm(ac.lat, ac.lon, lat, lon) > _MLAT_FORCE_DISTANCE_NM):
        ac._last_mlat_force_ts = now
        ac.pos_reliable_odd = ac.pos_reliable_even = _POS_RELIABLE_PUBLISH
    ac.lat, ac.lon = round(lat, 5), round(lon, 5)
    ac.last_pos_ts = ac._position_wall_watermark = now
    ac._position_sequence += 1
    ac._position_ref = None
    ac._pos_source = "mlat"
    ac.position_origin = "mlat"
    ac.mlat = True
    if source != "mlat" or ac.mlat_source is None:
        ac.mlat_source = source
    _update_range_bearing(ac)
    return not is_spike


def _log_enrichment(icao: str, ac, adsbx: dict | None, op_source: str) -> None:
    pending = op_source == "queued"
    reg_source = "adsbx" if adsbx and (adsbx.get("reg") or "").strip() and ac.registration == (adsbx.get("reg") or "").strip() else "—"
    type_source = "adsbx" if adsbx and (adsbx.get("icaotype") or "").strip() and ac.type_code == (adsbx.get("icaotype") or "").strip() else "—"
    mfr_source = "adsbx" if adsbx and (adsbx.get("manufacturer") or "").strip() and ac.manufacturer == (adsbx.get("manufacturer") or "").strip() else "—"
    year_source = "adsbx" if adsbx and (adsbx.get("year") or "").strip() and ac.year == (adsbx.get("year") or "").strip() else "—"
    enrichment.log_enrichment_trace(
        icao,
        "live:new",
        cache={
            "adsbx": enrichment.db.get_adsbx_cached(icao) is not None,
            "tar1090": enrichment.db.get_tar1090_cached(icao) is not None,
            "hexdb": enrichment.db.get_hexdb_cached(icao) is not None,
        },
        adsbx=adsbx,
        final={
            "registration": ac.registration,
            "type_code": ac.type_code,
            "operator": ac.operator,
            "manufacturer": ac.manufacturer,
            "year": ac.year,
            "country": ac.country,
            "military": "Y" if ac.military else "N",
        },
        resolved_sources={
            "registration": reg_source,
            "type_code": type_source,
            "operator": op_source,
            "manufacturer": mfr_source,
            "year": year_source,
            "military": "adsbx" if adsbx else "icao_block",
        },
        pending=pending,
    )


def _signal_dbfs(ac) -> float | None:
    """The aircraft's level as shown: the mean of its last Beast samples, or readsb's own figure.

    Worked out when asked for, about once a second, and not for each of its messages.
    """
    raws = tuple(ac.signal_recent_raws)  # copied in one step, as the decoder may be adding to it
    return average_raw_signals_to_dbfs(raws) if raws else ac.signal


def _apply_type_info(ac, type_code: str) -> None:
    """Fill type_full_name, type_category, and wtc from the type database (in-place).
    No-ops if type_info is not found or fields are already set."""
    ti = enrichment.db.get_type_info(type_code)
    if not ti:
        return
    ac.type_full_name = ti.get("name") or ac.type_full_name
    ac.type_category  = ti.get("desc") or ac.type_category
    ac.wtc            = ti.get("wtc")  or ac.wtc


def _apply_hexdb_data(ac, data: dict) -> None:
    """Apply a hexdb.io response to an Aircraft object (call while holding state lock).
    Fills any fields that are still missing — registration, type, type_desc, and operator."""
    if not data:
        return
    if not ac.registration:
        ac.registration = (data.get("Registration") or "").strip() or None
    if not ac.type_code:
        ac.type_code = (data.get("ICAOTypeCode") or "").strip() or None
        if ac.type_code:
            _apply_type_info(ac, ac.type_code)
    if not ac.type_desc:
        mfr  = (data.get("Manufacturer") or "").strip()
        typ  = (data.get("Type") or "").strip()
        ac.type_desc = (f"{mfr} {typ}".strip()) or None
        if not ac.manufacturer and mfr:
            ac.manufacturer = mfr
    if not ac.operator:
        # For non-military aircraft, OperatorFlagCode is an ICAO airline designator —
        # look it up in operators.js for a clean airline name.
        # Skip this for military aircraft: hexdb often puts the type code there (e.g.
        # "LYNX"), which can match an unrelated airline entry with the wrong country.
        if not ac.military:
            flag_code = (data.get("OperatorFlagCode") or "").strip()
            if flag_code:
                op = enrichment.db.get_operator(flag_code)
                if op:
                    ac.operator = op.get("n")
                    if not ac.country:
                        ac.country = op.get("c")
                    return
        owners = (data.get("RegisteredOwners") or "").strip()
        # Reject short or purely-numeric strings (e.g. "00", "0") that indicate
        # missing data rather than a real operator name
        if owners and len(owners) >= 3 and not owners.isdigit():
            ac.operator = owners


@dataclass(slots=True)
class Aircraft:
    icao: str
    first_seen: float = field(default_factory=time.time)
    last_seen: float = field(default_factory=time.time)
    _first_receipt_mono: float | None = None
    _last_receipt_mono: float | None = None
    callsign: Optional[str] = None
    altitude: Optional[int] = None
    squawk: Optional[str] = None
    readsb_ra_ts: float = 0
    readsb_emergency: Optional[str] = None
    signal: Optional[float] = None   # dBFS from readsb's JSON; see _signal_dbfs for Beast
    signal_raw: Optional[int] = None
    signal_recent_raws: deque[int] = field(default_factory=lambda: deque(maxlen=8), repr=False)
    readsb_signal: float | None = None
    readsb_msg_count: int = 0
    forwarded_msg_count: int = 0
    uat_msg_count: int = 0  # forwarded messages relayed from 978 MHz
    local_count: int = 0
    msg_count: int = 0
    registration: Optional[str] = None
    type_code: Optional[str] = None
    type_desc: Optional[str] = None
    type_full_name: Optional[str] = None  # long name from icao_aircraft_types2
    type_category: Optional[str] = None   # desc code e.g. "L1J", "H1T"
    wtc: Optional[str] = None             # wake turbulence category: L/M/H/J
    emitter_category: Optional[str] = None  # what the aircraft says it is in ADS-B, e.g. "A3"
    military: bool = False
    operator: Optional[str] = None
    country: Optional[str] = None
    year: Optional[str] = None            # manufacture year (ADSBExchange)
    manufacturer: Optional[str] = None    # e.g. "Boeing", "Airbus"
    # EHS (Enhanced Mode-S) fields — decoded from DF20/21 Comm-B replies
    airspeed_kts:      Optional[int]   = None
    airspeed_type:     Optional[str]   = None   # "IAS" or "TAS"
    heading_deg:       Optional[float] = None
    vertical_rate_fpm: Optional[int]   = None
    mach:              Optional[float] = None
    selected_alt:      Optional[int]   = None
    lat: Optional[float] = None           # last known latitude (WGS-84)
    lon: Optional[float] = None           # last known longitude (WGS-84)
    range_nm: Optional[float] = None      # distance from receiver (nautical miles)
    bearing_deg: Optional[float] = None   # bearing from receiver (degrees true)
    _cpr_pairs: dict[tuple[str | tuple[str, str] | None, int, int, bool], _CprPair] = field(default_factory=dict, repr=False)
    pos_global: bool = False  # True once a global CPR decode (even+odd pair) has succeeded
    pos_by_ref: bool = False  # True once a local position_with_ref decode has succeeded
    # Soft position reliability score (readsb: pos_reliable_odd/even in track.c).
    # Incremented by +1.0 on each accepted position; penalised by -0.26 on speed-check
    # failure; CPR state reset when either falls to zero.  lat/lon suppressed in snapshot
    # output until score reaches _POS_RELIABLE_PUBLISH (avoids wrong-zone first-position errors).
    pos_reliable_odd:    float = 0.0
    pos_reliable_even:   float = 0.0
    # Discard cache: prevents double-penalising the same bad position on retransmit
    _discard_cache:      list  = field(default_factory=list, repr=False)
    # mlatForce: timestamp of last forced MLAT position accept (ADS-B→MLAT transition)
    _last_mlat_force_ts: float = field(default=0.0, repr=False)
    # Position source: "global_cpr", "local_cpr", or "mlat" — set on each accepted position
    _pos_source: Optional[str] = field(default=None, repr=False)
    position_origin: str = "unknown"  # Origin of the selected fix, independent of CPR method.
    # Count of positions rejected by the speed gate
    pos_rejected_count: int = field(default=0, repr=False)
    _last_published_ts: float = field(default=0.0, repr=False)
    _last_published_sequence: int = field(default=0, repr=False)
    _last_published_ref: _TimingRef | None = field(default=None, repr=False)
    _last_published_mlat: bool = field(default=False, repr=False)
    sighting_count: int = 1               # from aircraft_registry; 1 = unique (never seen before)
    max_altitude: Optional[int] = None    # highest altitude seen this visit
    # MLAT
    has_adsb: bool = False               # True once a DF17 WITHOUT the MLAT timestamp is seen
    mlat: bool = False                    # True if position is MLAT-derived (timestamp-confirmed)
    mlat_source: Optional[str] = None    # name of the MLAT server that established the position
    mlat_msg_count: int = 0              # Beast frames with the MLAT timestamp marker
    last_pos_ts: float = 0.0             # unix ts of last accepted position update (snapshot)
    _own_pos_ts: float = field(default=0.0, repr=False)  # the same of the last it sent itself: MLAT leaves this alone
    _position_sequence: int = field(default=0, repr=False)
    _position_ref: _TimingRef | None = field(default=None, repr=False)
    _position_received_wall: float | None = field(default=None, repr=False)
    _radar_pos_observed_mono: float | None = field(default=None, repr=False)
    _radar_alt_observed_mono: float | None = field(default=None, repr=False)
    _readsb_position_time_known: bool = field(default=False, repr=False)
    _position_wall_watermark: float = field(default=0.0, repr=False)
    _alt_ref: _TimingRef | None = field(default=None, repr=False)
    _alt_receiver_ref: _TimingRef | None = field(default=None, repr=False)
    last_alt_ts: float = 0.0             # unix ts of last measured altitude update (zero if unknown)
    _altitude_cached_readsb: bool = False
    _alt_radar_eligible: bool = False
    _readsb_seen_ts: float | None = None
    _readsb_epoch: int = 0
    # Altitude reliability score (readsb: alt_reliable / updateAltitude())
    alt_reliable:    int   = field(default=0,   repr=False)  # 0..ALT_RELIABLE_MAX
    _alt_ts:         float = field(default=0.0, repr=False)  # time of last baro_alt write
    _alt_source:     Optional["MsgSource"] = field(default=None, repr=False)
    # Vertical rate fields for the dynamic rate window (Layer 5 of altitude filter)
    _vrate_baro_fpm: Optional[int]   = field(default=None, repr=False)
    _vrate_geom_fpm: Optional[int]   = field(default=None, repr=False)
    _vrate_baro_ts:  float           = field(default=0.0,  repr=False)
    _vrate_geom_ts:  float           = field(default=0.0,  repr=False)
    _vrate_baro_ref: _TimingRef | None = field(default=None, repr=False)
    _vrate_geom_ref: _TimingRef | None = field(default=None, repr=False)
    # ACAS/TCAS fields
    acas_ra_active:     bool           = False
    acas_ra_desc:       Optional[str]  = None
    acas_ra_corrective: bool           = False
    acas_sensitivity:   Optional[int]  = None
    acas_threat_icao:   Optional[str]  = None
    acas_ra_ts:         Optional[float]= None
    # MLAT per-source quality tracking — populated by _record_mlat_fix()
    # source → deque[MlatFix] (rolling fix buffer per network)
    mlat_fixes:          dict = field(default_factory=dict)
    # source → {reason: count} — nonmonotonic / speed spike counters
    mlat_spike_counts:   dict = field(default_factory=dict)
    # source → int — count of non-spiked (accepted) fixes
    mlat_fix_counts:     dict = field(default_factory=dict)
    # source → float [0.0–1.0] — rolling quality score (good fixes / total)
    mlat_quality_scores: dict = field(default_factory=dict)
    # source → float — timestamp of most recent fix (for stale eviction)
    mlat_last_fix_ts:    dict = field(default_factory=dict)
    mlat_fix_delays:     dict = field(default_factory=dict)  # seconds taken off the arrival of that fix
    # source → deque[float] — rolling inter-network position residuals in nm (Phase B)
    mlat_residuals:      dict = field(default_factory=dict)
    # source → deque[(ahead nm, right nm, speed nm/s)] — offset from the other networks' median track
    mlat_peer_offsets: dict = field(default_factory=dict)
    # Kalman filter state — populated on first MLAT fix when MLAT_FUSION=kalman
    # dict: {x, P, ref_lat, ref_lon, ts}  or None before first fix
    kalman_state:        Optional[dict] = None
    adsb_position_history: deque[AdsbPositionSample] = field(
        default_factory=lambda: deque(maxlen=_ADSB_POSITION_HISTORY_MAXLEN),
        repr=False,
    )

    # ── ADS-B motion and additional readsb JSON fields ──────
    alt_geom:         Optional[int]   = None  # geometric (GNSS) altitude ft
    gs:               Optional[float] = None  # ground speed kt
    track:            Optional[float] = None  # true track over ground °
    track_rate:       Optional[float] = None  # track rate of change °/s
    roll:             Optional[float] = None  # roll angle °
    true_heading:     Optional[float] = None  # true heading °
    geom_rate:        Optional[int]   = None  # geometric vertical rate fpm
    emergency:        Optional[str]   = None  # "none"|"general"|"lifeguard"…
    nav_qnh:          Optional[float] = None  # altimeter setting hPa
    nav_altitude_fms: Optional[int]   = None  # FMS selected altitude ft
    nav_heading:      Optional[float] = None  # selected heading °
    nav_modes:        Optional[list]  = None  # ["autopilot","vnav",…]
    nic:              Optional[int]   = None  # navigation integrity category
    rc:               Optional[int]   = None  # radius of containment m
    nac_p:            Optional[int]   = None  # navigation accuracy (position)
    nac_v:            Optional[int]   = None  # navigation accuracy (velocity)
    sil:              Optional[int]   = None  # source integrity level
    gva:              Optional[int]   = None  # geometric vertical accuracy
    sda:              Optional[int]   = None  # system design assurance
    adsb_version:     Optional[int]   = None  # ADS-B transponder version 0/1/2
    wind_dir:         Optional[int]   = None  # derived wind direction °
    wind_speed:       Optional[int]   = None  # derived wind speed kt
    oat:              Optional[int]   = None  # outside air temperature °C
    tat:              Optional[int]   = None  # total air temperature °C


    on_ground:        bool            = False  # its last ADS-B position report was a surface one

    # Original local ADS-B frames for independent Comm-B comparisons only.
    _commb_velocity: tuple | None = field(default=None, repr=False)
    _commb_intent: tuple | None = field(default=None, repr=False)
    # The last BDS 5,0 (time, roll, track, ground speed, airspeed) and 6,0 (time, heading, Mach), for wind.py.
    _wind_ground: tuple | None = field(default=None, repr=False)
    _wind_air: tuple | None = field(default=None, repr=False)
    _gps_counts: list[int] = field(default_factory=lambda: [0, 0, 0, 0], repr=False)  # for gps_watch.py

    # When ADS-B last gave a value that Comm-B also carries, see _apply_details.
    _adsb_intent_ts: dict[str, float] = field(default_factory=dict, repr=False)

    # Keep primary ordering even if the selected field came from a fallback.
    _field_times: dict[str, tuple[float, _TimingRef | None]] = field(default_factory=dict, repr=False)
    _field_receipts: dict[str, float | None] = field(default_factory=dict, repr=False)  # host monotonic, if known
    _field_receiver_refs: dict[str, _TimingRef] = field(default_factory=dict, repr=False)
    _event_reports: dict[str, tuple[float, _TimingRef | None]] = field(default_factory=dict, repr=False)
    _readsb_squawk_epoch: int | None = field(default=None, init=False, repr=False)
    # A changed code heard once: (code, wall time, source, receiver time). See EventState.squawk.
    _held_squawk: tuple | None = field(default=None, init=False, repr=False)

    def _observe_field(self, name: str, ts: float, timing_ref: _TimingRef | None = None) -> bool:
        # Several times for most messages: the receiver's clock decides within one epoch, else the wall clock.
        if timing_ref is not None:
            primary = self._field_receiver_refs.get(name)
            if primary is not None and primary[0] == timing_ref[0] and primary[2] > timing_ref[2]:
                return False
            self._field_receiver_refs[name] = timing_ref
        previous = self._field_times.get(name)
        if previous is not None:
            before, ref = previous
            if (ref[2] > timing_ref[2] if ref is not None and timing_ref is not None and ref[0] == timing_ref[0]
                    else before > ts):
                return False
        self._field_times[name] = (ts, timing_ref)
        self._field_receipts[name] = self._last_receipt_mono
        return True

    def _set_from_json(self, name: str, value, ts: float) -> None:
        """Take readsb's value for a field that Beast replies can also carry. Beast's own
        value outlives a row without one in hybrid mode, until it expires."""
        if value is not None:
            setattr(self, name, value)
            self._field_times[name], self._field_receipts[name] = (ts, None), None
        elif config.INGEST_MODE == "readsb":
            setattr(self, name, None)


def _tc19_fields(raw: bytes) -> dict:
    """Decode each velocity component independently for fallback and legacy libraries.

    pyModeS can lose a valid vertical rate when either horizontal component
    is unavailable. Bit offsets below are relative to the 56-bit ME payload.
    """
    subtype = raw[4] & 7
    if subtype not in (1, 2, 3, 4):
        return {}
    me = int.from_bytes(raw[4:11], "big")
    fields = {"nac_v": (me >> 43) & 7}
    scale = 4 if subtype in (2, 4) else 1
    first = (me >> 32) & 1023
    second = (me >> 21) & 1023
    if subtype <= 2:
        if first and second:
            east = (first - 1) * (-1 if me & (1 << 42) else 1)
            north = (second - 1) * (-1 if me & (1 << 31) else 1)
            fields["gs"] = math.hypot(east, north) * scale
            if east or north:
                fields["heading"] = math.degrees(math.atan2(east, north)) % 360
    else:
        if me & (1 << 42):
            fields["heading"] = first * 360 / 1024
        if second:
            fields["tas" if me & (1 << 31) else "ias"] = (second - 1) * scale
    rate = (me >> 10) & 511
    if rate:
        key = "baro_rate" if me & (1 << 20) else "geom_rate"
        fields[key] = (rate - 1) * (-64 if me & (1 << 19) else 64)
    return fields


# DO-260B table 2-14: lowest code of each step, its speed and the step size, kt.
_MOVEMENT_STEPS = ((109, 100, 5), (94, 70, 2), (39, 15, 1), (13, 2, 0.5), (9, 1, 0.25), (2, 0.125, 0.125))


def _surface_motion(raw: bytes) -> tuple[float | None, float | None]:
    """Ground speed (kt) and track (deg) of a surface position message, None where not reported."""
    me = int.from_bytes(raw[4:11], "big")
    movement = (me >> 44) & 127
    speed = {1: 0.0, 124: 175.0}.get(movement)
    if 2 <= movement <= 123:
        speed = next(base + (movement - code) * step for code, base, step in _MOVEMENT_STEPS if movement >= code)
    return speed, ((me >> 36) & 127) * 360 / 128 if me & (1 << 43) else None


def _apply_surface_motion(ac: Aircraft, raw: bytes, now: float, timing_ref: _TimingRef | None) -> None:
    """A surface report replaces what the aircraft last said in the air."""
    if not ac._observe_field("on_ground", now, timing_ref):
        return
    ac.on_ground = True
    speed, track = _surface_motion(raw)
    for name, value in (("gs", speed), ("track", track), ("vertical_rate_fpm", None), ("geom_rate", None)):
        if ac._observe_field(name, now, timing_ref):
            setattr(ac, name, value)


def _apply_tc19(ac: Aircraft, fields: dict, now: float,
                timing_ref: _TimingRef | None = None) -> None:
    if "gs" in fields:
        if ac._observe_field("gs", now, timing_ref):
            ac.gs = fields["gs"]
        if ac._observe_field("track", now, timing_ref):
            ac.track = fields.get("heading") if fields["gs"] else None
    elif "heading" in fields and ac._observe_field("heading_deg", now, timing_ref):
        ac.heading_deg = fields["heading"]
    for kind in ("ias", "tas"):
        if kind in fields and ac._observe_field("airspeed_kts", now, timing_ref):
            ac.airspeed_kts = fields[kind]
            ac.airspeed_type = kind.upper()
    if "baro_rate" in fields and ac._observe_field("vertical_rate_fpm", now, timing_ref):
        ac.vertical_rate_fpm = ac._vrate_baro_fpm = fields["baro_rate"]
        ac._vrate_baro_ts = now
        ac._vrate_baro_ref = timing_ref
    if "geom_rate" in fields and ac._observe_field("geom_rate", now, timing_ref):
        ac.geom_rate = ac._vrate_geom_fpm = fields["geom_rate"]
        ac._vrate_geom_ts = now
        ac._vrate_geom_ref = timing_ref
    if "nac_v" in fields and ac._observe_field("nac_v", now, timing_ref):
        ac.nac_v = fields["nac_v"]


# Bits of nav_modes_t (decode_types.h), named as readsb names them.
_NAV_MODES = ((1, "autopilot"), (2, "vnav"), (4, "althold"), (8, "approach"), (16, "lnav"), (32, "tcas"))
_GEOM_ALT_BASE_AGE_S = 10.0  # a difference is only added to a pressure altitude this recent


def _apply_details(ac: Aircraft, fields: dict, adsb: bool, now: float, timing_ref: _TimingRef | None) -> None:
    """Crew settings and position accuracy, only shown. In the other ingest modes readsb's JSON fills them."""
    for name in ("nac_p", "sil", "adsb_version", "nav_heading", "nav_altitude_fms"):
        if name in fields and ac._observe_field(name, now, timing_ref):
            value = fields[name]
            setattr(ac, name, round(value, 2) if name == "nav_heading" else value)

    # ADS-B gives all the autopilot modes and Comm-B three of them, so taking both in turn would flicker.
    for name in ("nav_qnh", "nav_modes"):
        if name not in fields or (
                not adsb and 0 <= now - ac._adsb_intent_ts.get(name, -math.inf) <= _VALUE_EXPIRY_S):
            continue
        if ac._observe_field(name, now, timing_ref):
            if adsb:
                ac._adsb_intent_ts[name] = now
            value = fields[name]
            setattr(ac, name, round(value, 1) if name == "nav_qnh"
                    else [label for bit, label in _NAV_MODES if value & bit])

    if adsb:  # Comm-B's selected altitude is taken in _decode_ehs
        if "nav_altitude_mcp" in fields and ac._observe_field("selected_alt", now, timing_ref):
            ac.selected_alt = fields["nav_altitude_mcp"]
        if "category" in fields:
            ac.emitter_category = f"{fields['category']:02X}"


def _apply_geom_altitude(ac: Aircraft, difference: int, now: float, timing_ref: _TimingRef | None) -> None:
    if (ac.altitude is not None and _alt_baro_reliable(ac)
            and abs(_measurement_interval(timing_ref, ac._alt_ref, now - ac._alt_ts)) <= _GEOM_ALT_BASE_AGE_S
            and ac._observe_field("alt_geom", now, timing_ref)):
        ac.alt_geom = ac.altitude + difference


def _solve_cpr(pair: _CprPair, odd: int, now: float, native: bool):
    """Return (position, paired). Only a paired surface fix can use a distant receiver."""
    current = pair.frames[odd]
    other = pair.frames[1 - odd]
    surface = pair.surface
    ref = _cpr_reference(pair, now)

    if other is not None and 0 <= now - other[-1] < (25 if surface else 10):
        even_frame, odd_frame = pair.frames
        if surface and None in ref:
            # A pair only needs quadrant disambiguation, not a half-cell reference.
            ref = (config.RECEIVER_LAT, config.RECEIVER_LON)
            if None in ref:
                return None, False
        if native:
            args = (*even_frame[:2], *odd_frame[:2], odd)
            if surface:
                pos = _decode_cffi.solve_cpr_surface(*ref, *args)
            else:
                pos = _decode_cffi.solve_cpr_airborne(*args)
        else:
            # Use arrival order for parity, including tied receipt times.
            args = (even_frame[0], odd_frame[0], 1 - odd, odd)
            pos = pms.adsb.surface_position(*args, *ref) if surface else pms.adsb.airborne_position(*args)
        return pos, True

    if None in ref:
        return None, False
    if native:
        args = (*ref, *current[:2], odd)
        pos = _decode_cffi.solve_cpr_relative(*args, int(surface))
    else:
        pos = pms.adsb.position_with_ref(current[0], *ref)
    return pos, False


def _apply_cpr(ac: Aircraft, df: int, raw: bytes, nd: dict | None, surface: bool,
               mlat_source: str | None, now: float, beast_ts_us: int | None,
               stream_name: str | None = None, timing_ref: _TimingRef | None = None) -> None:
    # DF18 control fields distinguish rebroadcast and non-transponder sources.
    domain = mlat_source
    if mlat_source is None and stream_name is not None:
        domain = ("forwarded", stream_name)
    # One bounded slot for each clock domain. An untimed frame must neither
    # pair with timed parity nor evict it or its position anchor.
    epoch = timing_ref[0] if timing_ref is not None else None
    key = (domain, df, raw[0] & 7 if df == 18 else 0, epoch is not None)
    pair = ac._cpr_pairs.get(key)
    measured = timing_ref[2] / TICKS_PER_S if timing_ref is not None else now
    if pair is not None and pair.receiver_epoch != epoch:
        pair = None
    # A late frame must not evict newer parity, a source anchor, or an
    # airborne/surface pair before the position gate can reject it.
    # MLAT parities belong to their own network. Only publication is
    # ordered against the selected aircraft position in _record_mlat_fix.
    elapsed = _measurement_interval(timing_ref, ac._position_ref, now - max(ac.last_pos_ts, ac._position_wall_watermark))
    same_instant = mlat_source is None and ac.last_pos_ts > 0 and elapsed == 0
    if mlat_source is None and ac.last_pos_ts and elapsed < 0:
        return
    if same_instant and not (pair and pair.surface == surface
                             and ac._pos_source == "local_cpr" and not ac.pos_global
                             and ac._position_sequence == 1):
        return
    if pair is not None and any(f is not None and f[-1] > measured for f in pair.frames):
        return
    if pair is None or pair.surface != surface:
        pair = ac._cpr_pairs[key] = _CprPair(surface, receiver_epoch=epoch)
    if nd is not None:
        odd = int(nd["cpr_odd"])
        frame = (nd["cpr_lat"], nd["cpr_lon"], measured)
    else:
        msg = raw.hex().upper()
        odd = pms.adsb.oe_flag(msg)
        frame = (msg, measured)
    if same_instant:
        # A matching opposite parity can corroborate the first relative fix
        # without creating another observation or moving it at zero elapsed time.
        other = pair.frames[1 - odd]
        if other is None or other[-1] != measured:
            return
        candidate = _CprPair(surface, pair.frames.copy(), pair.anchor)
        candidate.frames[odd] = frame
        pos, paired = _solve_cpr(candidate, odd, measured, nd is not None)
        if paired and pos is not None and (round(pos[0], 5), round(pos[1], 5)) == (ac.lat, ac.lon):
            if _is_cpr_duplicate(pair, raw, odd, measured):
                return
            pair.frames[odd] = frame
            pair.anchor = (ac.lat, ac.lon, measured)
            ac.pos_global, ac.pos_by_ref = True, False
            ac._pos_source = "global_cpr"
        return
    if _is_cpr_duplicate(pair, raw, odd, measured):
        return
    pair.frames[odd] = frame
    pos, paired = _solve_cpr(pair, odd, measured, nd is not None)
    if pos is None:
        return
    lat, lon = pos
    if not (-90 <= lat <= 90 and -180 <= lon <= 180):
        return
    if (config.RECEIVER_LAT is not None and config.RECEIVER_LON is not None
            and _haversine_nm(config.RECEIVER_LAT, config.RECEIVER_LON, lat, lon) > config.MAX_RANGE_NM):
        return
    if not paired and not _reachable(pair, lat, lon, measured):
        return
    if mlat_source is not None:
        accepted = _record_mlat_fix(ac, mlat_source, lat, lon, now)
    else:
        # DF18 control field 0 is direct ADS-B from a non-transponder.
        # Other CF values may describe non-ICAO addresses or rebroadcasts.
        if df == 18 and (raw[0] & 7) in (2, 3, 5, 6):
            origin = "rebroadcast"
        elif df == 17 or (df == 18 and (raw[0] & 7) == 0):
            origin = "adsb" if stream_name is None else "forwarded"
        else:
            origin = "unknown"
        accepted = _accept_adsb_position(ac, lat, lon, paired, bool(odd), now,
                                         beast_ts_us=beast_ts_us, origin=origin, timing_ref=timing_ref)
    if accepted and (paired or pair.anchor is not None):
        pair.anchor = (lat, lon, measured)


def _decode_df17_18(
    ac: Aircraft, df: int, raw: bytes, raw_len: int, _nd: dict | None,
    crc_clean: bool, source: MsgSource, mlat: bool, mlat_source: Optional[str],
    now: float, beast_ts_us: int | None = None, stream_name: str | None = None,
    timing_ref: _TimingRef | None = None,
) -> None:
    """Apply ADS-B identity, altitude, velocity and source-specific CPR."""
    if df == 17 and crc_clean and not mlat and len(raw) == 14:
        ac._gps_counts[_GPS_KIND[raw[4] >> 3]] += 1
    callsign = altitude = surface = None
    if _nd is not None:
        callsign = _nd.get("callsign")
        altitude = _nd.get("baro_alt")
        if _nd.get("cpr_odd") is not None and _nd.get("cpr_type", 2) in (1, 2):
            surface = _nd.get("cpr_type") == 1
        velocity = _nd.get("tc19")
        if velocity is None and len(raw) == 14 and crc_clean:
            velocity = raw[4] >> 3 == 19
    else:
        msg = raw.hex().upper()
        try:
            tc = pms.adsb.typecode(msg)
            if tc is None:
                return
            velocity = tc == 19
            if 1 <= tc <= 4:
                callsign = pms.adsb.callsign(msg)
            elif 5 <= tc <= 8:
                surface = True
            elif 9 <= tc <= 18 or 20 <= tc <= 22:
                surface = False
                if tc <= 18:
                    altitude = pms.adsb.altitude(msg)
        except (ValueError, TypeError, IndexError):
            return

    if callsign and ac._observe_field("callsign", now, timing_ref):
        ac.callsign = callsign.strip().rstrip('_')
        if ac.callsign and not ac.operator:
            op = enrichment.db.get_operator(ac.callsign[:3])
            if op:
                ac.operator = op.get("n")
                if not ac.country:
                    ac.country = op.get("c")
    if altitude is not None:
        _accept_altitude(ac, int(altitude), source, crc_clean, now, timing_ref, radar_eligible=(
            stream_name is None and (df == 17 or (df == 18 and (raw[0] & 7) == 0))
        ))
    if not mlat and config.INGEST_MODE == "hybrid":
        return
    if velocity and not mlat:
        fields = _nd if _nd and _nd.get("tc19") else _tc19_fields(raw)
        _apply_tc19(ac, fields, now, timing_ref)
    if _nd is not None and not mlat and config.INGEST_MODE == "beast":
        if velocity:
            if "geom_delta" in _nd:
                _apply_geom_altitude(ac, _nd["geom_delta"], now, timing_ref)
        elif surface is None:  # a position carries none of them
            _apply_details(ac, _nd, True, now, timing_ref)
    if surface is not None:
        if not mlat:
            if surface:
                _apply_surface_motion(ac, raw, now, timing_ref)
            elif ac._observe_field("on_ground", now, timing_ref):
                ac.on_ground = False
        network = (mlat_source or "mlat") if mlat else None
        _apply_cpr(ac, df, raw, _nd, surface, network, now, beast_ts_us, stream_name, timing_ref)


def _decode_ehs(
    ac: "Aircraft",
    raw: bytes,
    _nd: "dict | None",
    mlat: bool,
    now: float,
    timing_ref: _TimingRef | None = None,
) -> None:
    """Apply EHS (Enhanced Surveillance) BDS 4.0/5.0/6.0 data from a DF20/21 frame.

    Supports both native C (_nd is not None) and pyModeS fallback paths.
    Mutates *ac* in place; no return value.
    """
    if _nd is not None:
        if not mlat and config.INGEST_MODE == "beast":
            if "roll" in _nd:  # BDS 5,0
                if ac._observe_field("roll", now, timing_ref):
                    ac.roll = round(_nd["roll"], 2)
                if "track_rate" in _nd and ac._observe_field("track_rate", now, timing_ref):
                    ac.track_rate = round(_nd["track_rate"], 2)
                if "tas" in _nd and "gs" in _nd and "heading" in _nd:
                    ac._wind_ground = (now, _nd["roll"], _nd["heading"], _nd["gs"], _nd["tas"])
            elif "mach" in _nd and _nd.get("heading_type") == 3:  # BDS 6,0
                ac._wind_air = (now, _nd["heading"], _nd["mach"])
            elif "nav_altitude_mcp" in _nd or "nav_altitude_fms" in _nd or "nav_qnh" in _nd:  # BDS 4,0
                _apply_details(ac, _nd, False, now, timing_ref)
        nd_tas              = _nd.get('tas')
        nd_heading_type     = _nd.get('heading_type')
        nd_heading          = _nd.get('heading')
        nd_ias              = _nd.get('ias')
        nd_mach             = _nd.get('mach')
        nd_baro_rate        = _nd.get('baro_rate')
        nd_nav_altitude_mcp = _nd.get('nav_altitude_mcp')

        # BDS 4.0: selected altitude
        if not mlat and nd_nav_altitude_mcp is not None and ac._observe_field("selected_alt", now, timing_ref):
            ac.selected_alt = nd_nav_altitude_mcp

        # BDS 5.0: TAS + ground track
        if nd_tas is not None and ac._observe_field("airspeed_kts", now, timing_ref):
            ac.airspeed_kts  = nd_tas
            ac.airspeed_type = "TAS"
        # heading_type 1 = HEADING_GROUND_TRACK (BDS 5.0)
        if (nd_heading_type == 1 and nd_heading is not None and not mlat
                and config.INGEST_MODE == "beast" and ac._observe_field("track", now, timing_ref)):
            ac.track = round(float(nd_heading), 1)

        # BDS 6.0: IAS + Mach + magnetic heading + baro vertical rate
        if nd_ias is not None and ac._observe_field("airspeed_kts", now, timing_ref):
            ac.airspeed_kts  = nd_ias
            ac.airspeed_type = "IAS"
        if nd_mach is not None and ac._observe_field("mach", now, timing_ref):
            ac.mach = round(float(nd_mach), 3)
        # heading_type 3 = HEADING_MAGNETIC (BDS 6.0)
        if nd_heading_type == 3 and nd_heading is not None and ac._observe_field("heading_deg", now, timing_ref):
            ac.heading_deg = round(float(nd_heading), 1)
        if not mlat and nd_baro_rate is not None and ac._observe_field("vertical_rate_fpm", now, timing_ref):
            ac.vertical_rate_fpm = nd_baro_rate
            ac._vrate_baro_fpm   = nd_baro_rate
            ac._vrate_baro_ts    = now
            ac._vrate_baro_ref = timing_ref
    else:
        # pyModeS EHS fallback — BDS register detection + field extraction
        raw_hex = raw.hex().upper()
        if _bds40.is40(raw_hex):
            if not mlat:
                try:
                    sel = pms.commb.selalt40mcp(raw_hex)
                    if sel is not None and ac._observe_field("selected_alt", now, timing_ref):
                        ac.selected_alt = int(sel)
                except Exception:
                    pass

        elif _bds50.is50(raw_hex):
            try:
                tas = pms.commb.tas50(raw_hex)
                if tas is not None and ac._observe_field("airspeed_kts", now, timing_ref):
                    ac.airspeed_kts  = int(round(tas))
                    ac.airspeed_type = "TAS"
            except Exception:
                pass
            try:
                trk = pms.commb.trk50(raw_hex)
                if (trk is not None and not mlat and config.INGEST_MODE == "beast"
                        and ac._observe_field("track", now, timing_ref)):
                    ac.track = round(float(trk), 1)
            except Exception:
                pass

        elif _bds60.is60(raw_hex):
            try:
                ias = pms.commb.ias60(raw_hex)
                if ias is not None and ac._observe_field("airspeed_kts", now, timing_ref):
                    ac.airspeed_kts  = int(round(ias))
                    ac.airspeed_type = "IAS"
            except Exception:
                pass
            try:
                mach = pms.commb.mach60(raw_hex)
                if mach is not None and ac._observe_field("mach", now, timing_ref):
                    ac.mach = round(float(mach), 3)
            except Exception:
                pass
            try:
                hdg = pms.commb.hdg60(raw_hex)
                if hdg is not None and ac._observe_field("heading_deg", now, timing_ref):
                    ac.heading_deg = round(float(hdg), 1)
            except Exception:
                pass
            if not mlat:
                try:
                    vr = pms.commb.vr60baro(raw_hex)
                    if vr is not None and ac._observe_field("vertical_rate_fpm", now, timing_ref):
                        ac.vertical_rate_fpm = int(round(vr))
                        ac._vrate_baro_fpm   = int(round(vr))
                        ac._vrate_baro_ts    = now
                        ac._vrate_baro_ref = timing_ref
                except Exception:
                    pass


def _mean_signal(histogram: Counter) -> float | None:
    if not histogram:
        return None
    return round(sum(raw * n for raw, n in histogram.items()) / histogram.total(), 1)


def _plot_motion(ac: Aircraft, now: float, ref: _TimingRef):
    """(altitude, speed, track, vertical rate) as known when this message came, None where too old.
    A late reply cannot inherit a value measured later on the receiver clock.

    Runs for every message, so the interval of beast_clock.measurement_interval is written out."""
    epoch, _, ticks = ref
    times = ac._field_times

    def current(name, value):
        if value is None or not math.isfinite(value):
            return None
        heard = times.get(name)
        if heard is None:
            age = now - ac._readsb_seen_ts if ac._readsb_seen_ts is not None else 0
        elif (measured := heard[1]) is not None and measured[0] == epoch:
            age = (ticks - measured[2]) / TICKS_PER_S
        else:
            age = now - heard[0]
        return value if 0 <= age <= _VALUE_EXPIRY_S else None

    altitude = None
    if ac.on_ground and current("on_ground", True):
        altitude = 0
    elif ac.altitude is not None and ac.alt_reliable >= _ALT_RELIABLE_PUBLISH:
        heard = ac._readsb_seen_ts if ac._altitude_cached_readsb else ac.last_alt_ts
        if heard and 0 <= _measurement_interval(ref, ac._alt_ref, now - heard) <= _VALUE_EXPIRY_S:
            altitude = ac.altitude
    rate = current("vertical_rate_fpm", ac.vertical_rate_fpm)
    if rate is None:
        rate = current("geom_rate", ac.geom_rate)
    return altitude, current("gs", ac.gs), current("track", ac.track), rate


def _plot_geometry(range_nm, age, altitude, receiver_ft):
    """Project the ground arc into the receiver tangent plane, as in Sky."""
    if (altitude is None or range_nm is None or range_nm < 0
            or age is None or not 0 <= age <= _VALUE_EXPIRY_S):
        return None, None
    arc = range_nm / EARTH_RADIUS_NM
    radius = EARTH_RADIUS_NM * 1852 + altitude * 0.3048
    up = (altitude - receiver_ft) * 0.3048 - 2 * radius * math.sin(arc / 2) ** 2
    horizontal = radius * math.sin(arc)
    distance = math.hypot(up, horizontal)
    elevation = round(math.degrees(math.atan2(up, horizontal)), 3) if distance else None
    return elevation, round(distance / 1852, 3)


class AircraftState:
    reply_monitor = None

    def __init__(self, aircraft_timeout: int = 60):
        self._timeout = aircraft_timeout
        self._lock = threading.Lock()
        self._aircraft: dict[str, Aircraft] = {}

        # Keep individual seconds for the chart so late data can repair closed minutes.
        self._cur_sec = int(time.time())
        self._sec_counts = {self._cur_sec: 0}
        self._rate_end = self._cur_sec
        self._observation_origin: float | None = None
        self._receiver_lag_since: float | None = None
        self._last_primary_mono: float | None = None
        self._wall_offset: float | None = None
        self._chart_wall_offset: float | None = None
        self._chart_last_mono: float | None = None
        self._chart_last_wall: float | None = None
        self._chart_wall_revision = 0
        self._frozen_minute_rates: dict[int, tuple] = {}
        self._last_local_receipt_mono: float | None = None
        self._observation_sources: Counter[str] = Counter()
        self._readsb_last_time: float | None = None
        self._readsb_last_snapshot_wall: float | None = None
        self._readsb_recent_snapshots: OrderedDict[tuple[float, int], None] = OrderedDict()
        self._readsb_restart_candidate: tuple[float, int] | None = None
        self._readsb_epoch = 0
        self._readsb_squawk_snapshot: tuple[float, int, float] | None = None
        self._readsb_squawk_epoch = 0
        self.receiver = ReceiverMetrics(_NATIVE_DECODE and getattr(_decode_cffi, "COMMB_AVAILABLE", False),
                                        native=_NATIVE_DECODE)
        self.receiver_runtime = None

        # Per-minute stats (rolling 60-minute window for chart)
        # Each entry: (minute, ac_total, ac_civil, ac_military,
        #              sig_avg, sig_min, sig_max)
        self._min_stats: deque[tuple] = deque(maxlen=60)
        self._cur_min: int = self._cur_sec // 60
        self._cur_min_signals: Counter = Counter()  # raw amplitudes, bounded to 256 bins
        self._cur_min_df_counts: dict[int, int] = {} # DF type → message count this minute
        # Rolling DF history (parallel to _min_stats)
        self._min_df_stats: deque[tuple] = deque(maxlen=60)  # (minute, df_counts_dict)

        self._total: int = 0
        # MLAT stats (parallel to the regular per-sec/per-min counters)
        self._mlat_total: int = 0
        self._cur_sec_mlat_count: int = 0
        self._mlat_sec_counts: deque[tuple[int, int]] = deque(maxlen=60)
        self._cur_min_mlat_count: int = 0
        self._min_mlat_counts: deque[tuple[int, int]] = deque(maxlen=60)  # (minute, count)

        self._adsbx_queue: set[str] = set()  # ICAOs awaiting ADSBx enrichment (off decode thread)
        self._hexdb_queue: set[str] = set()  # ICAOs awaiting hexdb.io operator lookup

        self._events = EventState()

        # Unique aircraft seen today (resets at midnight; seeded from DB on startup)
        self._today_day: int = int(time.time() // 86400)  # UTC day number
        self._today_icaos: set[str] = set()
        self._today_mil_icaos: set[str] = set()

        # sighting_count seed from DB (icao -> count); bounded LRU so long-tail
        # historical ICAOs are evicted rather than accumulating indefinitely
        self._sighting_counts: OrderedDict[str, int] = OrderedDict()

        # Confirmed-ICAO filter (equivalent to readsb icao_filter.c).
        # Only clean DF17 and clean DF11 acquisition squitters establish trust.
        # Address/Parity DFs (0/4/5/16/20/21) are only decoded if the ICAO
        # appears here — prevents ghost aircraft from CRC-syndrome collisions.
        # Value is the last independent confirmation time.
        self._confirmed_icaos: OrderedDict[str, tuple[float, _TimingRef | None, float | None]] = OrderedDict()

        # History deque cache for get_snapshot() — the completed-minute deques only
        # change once per minute, so we rebuild the list copies at most 1×/min instead
        # of 60×/min (once per second).
        self._snapshot_history_minute: int = -1
        self._snapshot_history_cache: tuple | None = None  # (rate_list, df_list, mlat_list)

        # DF11 interrogator identifier events:
        # (wall_ts, timing_epoch, arrival_us, iid, icao)
        # timing_epoch+arrival_us are used for the high-frequency timing-lane view.
        self._iid_events: deque[tuple[float, int, int | None, int, str]] = deque(maxlen=50_000)

        # IID recency cache for DF4/5 attribution: icao → (iid, arrival_us).
        # Updated on every DF11; used to attribute DF4/5 in the same or previous dwell.
        self._last_iid_by_icao: dict[str, tuple[int, int]] = {}
        self._adsb_sent: dict[str, float] = {}  # monotonic time of the last ADS-B position message of each sender, listed or not
        self._kept_positions: dict[str, tuple[float, dict]] = {}  # of aircraft off the list: (monotonic time it goes, state)

        # High-frequency message timing buffer for the timing page/stream.
        # Stores
        # (seq, arrival_us, df, msg_len, signal_dbfs, source_class, icao, bearing_deg, range_nm, iid)
        # for primary-stream Beast messages.
        # At 4000 msg/s (dense European airspace) × 15s = 60,000 entries.
        # Needs to cover timing_window_s (up to 10 s) + render holdback (0.65 s) + margin.
        self._timing_events: deque[tuple[int, int, int, int, float | None, int, str, float | None, float | None, int | None]] = deque(maxlen=60_000)
        # Slot 1 retains full ticks in this epoch. Convert only at the API boundary.
        # Parallel to the timing ring. Snapshot values, never mutable Aircraft objects.
        self._plot_samples: deque[tuple] = deque(maxlen=self._timing_events.maxlen)
        self._plot_last_ticks: OrderedDict[str, int] = OrderedDict()
        # A page left open over a restart comes back within seconds, so begin with the record on.
        self._timing_wanted_until: float = time.monotonic() + _TIMING_KEEP_S
        self._timing_seq: int = 0
        # The only place the receiver's counter is unwrapped; the radar events
        # returned by process_message() carry its time.
        self._beast_clock = BeastClock()
        self._sampled_clock: _TimingRef | None = None  # where it was at the last freshness_values
        self._receiver_connection: int | None = None  # number of the one the last message came over
        # (receiver ticks, address) of replies to a question put to one aircraft, for the aircraft locator,
        # which empties it. None while there is no locator.
        self.individual_replies: deque[tuple[int, int]] | None = None
        # Atomic pair for timing readers that do not hold the state lock.
        self._timing_anchor: tuple[int, float] | None = None
        self._timing_epoch: int = 0
        self._clock_source = secrets.token_hex(8)
        # Lock order: aircraft state (decoder only) -> publication -> radar
        # stores. Worker callbacks must never reacquire the aircraft-state lock.
        self.radar_publication_lock = threading.Lock()
        self.on_radar_clock_reset = None

        # readsb ingest tracking — not used in Beast mode
        # Cumulative message total from the last aircraft.json poll (for delta computation).
        # Initialised to -1 so the first poll is detected and its delta suppressed
        # (readsb's cumulative count could be millions at startup — without this the
        # first poll floods the rate counters and spikes msg_per_sec for 60 seconds).
        self._readsb_last_total: int = -1
        # Per-aircraft readsb cumulative message counts (for per-session delta tracking)
        self._readsb_msg_counts: dict[str, int] = {}
        self._beast_accepted = [0] * 32
        self._beast_rejected: dict[str, dict[int | None, int]] = {}
        self._native_batch_errors = 0
        self._native_single_errors = 0
        self._native_batch_decoder = None
        if _NATIVE_DECODE:
            try:
                self._native_batch_decoder = _decode_cffi.DecodeBatcher()
            except Exception:
                self._native_batch_decoder = None

    # ------------------------------------------------------------------
    # Public API
    # ------------------------------------------------------------------

    def get_beast_decode_stats(self) -> dict:
        """Lifetime Mode S outcomes. Rejected DFs are read from the original payload."""
        with self._lock:
            observation_sources = dict(self._observation_sources)
            accepted = {str(df): n for df, n in enumerate(self._beast_accepted) if n}
            rejected = {
                reason: {str(df) if df is not None else "unknown": n for df, n in counts.items()}
                for reason, counts in self._beast_rejected.items()
            }
        return {
            "observation_time_sources": observation_sources,
            "accepted": sum(accepted.values()),
            "accepted_by_df": accepted,
            "rejected": sum(sum(counts.values()) for counts in rejected.values()),
            "rejected_by_reason": rejected,
            "native_batch_errors": self._native_batch_errors,
            "native_single_errors": self._native_single_errors,
        }

    def _reject_beast(self, raw: bytes, reason: str, local: bool) -> None:
        if local:
            self.receiver.current.rejected[reason] += 1
        df = raw[0] >> 3 if raw else None
        counts = self._beast_rejected.get(reason)
        if counts is None:
            counts = self._beast_rejected[reason] = {}
        counts[df] = counts.get(df, 0) + 1

    def _predecode_native_message(self, raw: bytes, signal: int, timestamp: int) -> dict | str | None:
        if not _NATIVE_DECODE:
            return None
        try:
            return _decode_cffi.decode_message(raw, signal, timestamp, explain_rejections=True)
        except Exception:
            self._native_single_errors += 1
            return "native_error"

    def _predecode_native_batch(self, messages: list[tuple[bytes, int, int]]) -> list[dict | str | None]:
        """Only a batch API failure warrants falling back to individual calls."""
        if self._native_batch_decoder is not None:
            try:
                results = self._native_batch_decoder.decode_batch(messages, explain_rejections=True)
                if len(results) == len(messages):
                    return results
            except Exception:
                pass
            self._native_batch_errors += 1
        return [self._predecode_native_message(*item) for item in messages]

    def _observation_time(self, msg: dict, timing_ref: tuple[int, int, int] | None,
                          wall: float, mono: float) -> float:
        """Map the shared receiver timeline to seconds at the completing read."""
        if timing_ref is None:
            self._observation_sources["receipt" if "received_wall" in msg else "processing"] += 1
            return wall
        source = "receiver"
        elapsed = timing_ref[2] / TICKS_PER_S
        # Align wall time once per continuous feed. Subsequent NTP steps must
        # not change the interval between two observations or mimic a restart.
        gap = self._last_primary_mono is None or mono - self._last_primary_mono > 60
        if "received_mono" in msg and "received_wall" in msg:
            if gap or self._wall_offset is None:
                self._wall_offset = wall - mono
            wall = self._wall_offset + mono
        # Backdate the first frame even when this read spans several batches.
        end = msg.get("read_end_ticks")
        if end is not None:
            span = (end - msg["timestamp"]) % (1 << 48)
            if span <= MAX_LATE_US * TICKS_PER_US:
                wall -= span / TICKS_PER_S
        offset = wall - elapsed
        if self._observation_origin is None or gap:
            self._observation_origin = offset
            # The computer's clock can have been put back since the last positions.
            # Left ahead of it, they would keep every new one out until it caught up.
            for ac in self._aircraft.values():
                if ac._position_wall_watermark > wall or ac.last_pos_ts > wall:
                    ac._position_wall_watermark = min(ac._position_wall_watermark, wall)
                    ac.last_pos_ts = min(ac.last_pos_ts, wall)
                ac._own_pos_ts = min(ac._own_pos_ts, wall)
            self._receiver_lag_since = None
        elif self._timing_anchor == (timing_ref[1], mono):
            # Only advancing counter samples can discipline the wall mapping.
            # Allow two seconds for a delayed feed to catch up. If lag persists
            # across reads, the receiver may be counting samples slower than
            # real time. Re-anchor at receipt without changing the radar clock.
            if offset - self._observation_origin <= 2.0:
                self._observation_origin = min(self._observation_origin, offset)
                self._receiver_lag_since = None
            elif "received_mono" in msg and "received_wall" in msg:
                if self._receiver_lag_since is None:
                    self._receiver_lag_since = mono
                elif mono - self._receiver_lag_since >= 2.0:
                    self._observation_origin = offset
                    self._receiver_lag_since = None
                    source = "reanchored"
        self._observation_sources[source] += 1
        self._last_primary_mono = mono
        return self._observation_origin + elapsed

    def _apply_beast_message(self, raw: bytes, signal: int, timestamp: int,
                             stream_name: str | None, now: float, decoded: dict | str | None,
                             msg: dict, radar_observation_times: list[float] | None = None):
        if timestamp == _UAT_TS_MARKER and stream_name is None:
            # A real aircraft, but relayed from 978 MHz: treat it as another
            # feed, outside this receiver's clock and 1090 MHz figures.
            stream_name = "uat"
        received_mono = msg.get("received_mono")
        mono = received_mono if received_mono is not None else time.monotonic()
        received_wall = msg.get("received_wall")
        beast = config.INGEST_MODE != "readsb"
        # All messages of one read share its times: the first of them settles the chart.
        if (beast and received_wall is not None and received_mono is not None
                and (received_mono != self._chart_last_mono or received_wall != self._chart_last_wall)):
            self._align_chart_wall(received_wall, received_mono, now)
        connection = msg.get("connection_generation")
        if stream_name is None and connection is not None and connection != self._receiver_connection:
            self._receiver_connection = connection
            self._beast_clock.reconnected()
        timing_ref = self._timing_arrival_ref(timestamp, stream_name, mono)
        observed = self._observation_time(msg, timing_ref, msg.get("received_wall", now), mono)
        # An MLAT feed can also forward genuine ADS-B. Only the marker
        # identifies a synthetic position, irrespective of the stream name.
        mlat = timestamp == _MLAT_TS_MARKER
        if beast or mlat:
            self._total += 1
            if mlat:
                self._mlat_total += 1
            chart_time = observed
            if timing_ref is not None and self._wall_offset is not None and self._chart_wall_offset is not None:
                shift = self._chart_wall_offset - self._wall_offset
                if abs(shift) >= 2.0:
                    chart_time += shift
            self._tick(now, mlat, chart_time)

        receiver = self.receiver
        second = receiver.current
        local = not mlat and stream_name is None
        if local:
            second.local += 1
            # Both Beast parsers skip Mode A/C. Audit the original key,
            # since decoding also uses zero for missing signal.
            byte = msg.get("signal")
            if type(byte) is int and 0 <= byte <= 255:
                receiver.quality.bins[byte] += 1
            else:
                receiver.quality.missing += 1
            if receiver.last_message is None or observed > receiver.last_message:
                receiver.last_message = observed
            if received_mono is not None:
                last = self._last_local_receipt_mono
                if last is None or received_mono > last:
                    self._last_local_receipt_mono = received_mono
        elif mlat:
            second.synthetic += 1
        else:
            second.forwarded += 1

        if len(raw) not in (7, 14):
            return self._reject_beast(raw, "invalid_length", local)
        if _NATIVE_DECODE and not isinstance(decoded, dict):
            # Replaying here could use addresses learned later in the batch.
            return self._reject_beast(raw, decoded or "native_rejected", local)
        event = self._decode(raw, signal, observed, timestamp, mlat=mlat, timing_ref=timing_ref,
                             mlat_source=(stream_name or "mlat") if mlat else None,
                             stream_name=stream_name, native_decoded=decoded,
                             received_wall=received_wall, received_mono=received_mono,
                             observed_mono=(observed - self._wall_offset
                                            if timing_ref is not None and received_wall is not None
                                            and received_mono is not None and self._wall_offset is not None else None))
        if event is not None and radar_observation_times is not None:
            radar_observation_times.append(observed)
        return event

    def process_message(self, msg: dict, mlat_source: Optional[str] = None) -> tuple[int, int, str, float | None] | None:
        """Process a decoded Beast message.

        mlat_source: name of the MLAT server this message came from, or None for
        the primary Beast stream.

        MLAT detection uses the Beast timestamp marker (0xFF004D4C4154) as ground
        truth.  This works on any stream — including the regular port 30005 feed
        where readsb echoes synthesized MLAT positions back.  ADS-B frames forwarded
        by the mlat-client carry their original real timestamp and are NOT tagged MLAT.
        """
        raw: bytes = msg["raw"]
        signal: int = msg.get("signal", 0)
        if type(signal) is not int:
            signal = 0
        timestamp: int = msg.get("timestamp", 0)
        now = time.time()

        t0 = time.perf_counter()
        native_decoded = self._predecode_native_message(raw, signal, timestamp)
        t_predecoded = time.perf_counter()
        with self._lock:
            t_locked = time.perf_counter()
            self._roll_today()
            radar_event = self._apply_beast_message(raw, signal, timestamp, mlat_source, now, native_decoded, msg)
        t_done = time.perf_counter()
        msg_timings.append(t_done - t0)
        predecode_timings.append(t_predecoded - t0)
        lock_wait_timings.append(t_locked - t_predecoded)
        decode_timings.append(t_done - t_locked)
        record_msg_perf_sample(
            now,
            (t_done - t0) * 1000,
            (t_predecoded - t0) * 1000,
            (t_locked - t_predecoded) * 1000,
            (t_done - t_locked) * 1000,
        )
        return radar_event

    def process_messages_batch(self, batch: list[tuple[dict, "Optional[str]"]], *,
                               integer_icao: bool = False, include_clock: bool = False,
                               radar_observation_times: list[float] | None = None,
                               ) -> list[RadarReply]:
        """Process a batch of decoded Beast messages under a single lock acquisition.

        Reduces per-message lock acquire/release overhead and GIL context-switch
        frequency compared to calling process_message() for each message individually.
        Freshness and rates use each observation. Batch time drives housekeeping.
        """
        if not batch:
            return []
        now = time.time()
        dequeue_mono = time.monotonic()
        enqueued = batch[0][0].get("enqueued_mono")
        radar_events: list[RadarReply] = []

        t0 = time.perf_counter()
        t_cpu0 = time.thread_time()
        inputs = [(msg["raw"], value if type(value := msg.get("signal")) is int else 0,
                   msg.get("timestamp", 0)) for msg, _ in batch]
        decoded = self._predecode_native_batch(inputs) if _NATIVE_DECODE else repeat(None)
        t_predecoded = time.perf_counter()
        predecode_cpu_s = time.thread_time() - t_cpu0
        with self._lock:
            t_locked = time.perf_counter()
            t_apply_cpu0 = time.thread_time()
            self._roll_today()
            for (raw, signal, timestamp), (msg, stream), result in zip(inputs, batch, decoded):
                radar_event = self._apply_beast_message(raw, signal, timestamp, stream, now, result, msg,
                                                       radar_observation_times)
                if radar_event is not None:
                    if integer_icao:
                        ticks, iid, icao, dbfs = radar_event
                        addr = result["addr"] if _NATIVE_DECODE else int(icao, 16)
                        radar_event = (ticks, iid, addr, dbfs)
                    if include_clock:
                        # Read while holding _lock, before the next message: one
                        # delivery batch can straddle the physical counter restart.
                        radar_event = (*radar_event, {
                            "v": 1, "src": self._clock_source, "epoch": self._timing_epoch,
                            "raw": int(timestamp), "ticks": radar_event[0],
                        })
                    radar_events.append(radar_event)
            t_applied = time.perf_counter()
            apply_cpu_s = time.thread_time() - t_apply_cpu0
        t_done = time.perf_counter()
        total_cpu_s = time.thread_time() - t_cpu0

        # Record per-message averages so timing deques remain comparable with
        # single-message path (lock_wait is shared across the batch).
        n = len(batch)
        per_total = (t_done - t0) / n
        per_predecode = (t_predecoded - t0) / n
        per_wait = (t_locked - t_predecoded) / n
        per_decode = (t_done - t_locked) / n
        msg_timings.extend(repeat(per_total, n))
        predecode_timings.extend(repeat(per_predecode, n))
        lock_wait_timings.extend(repeat(per_wait, n))
        decode_timings.extend(repeat(per_decode, n))
        record_msg_perf_sample(
            now,
            per_total * 1000,
            per_predecode * 1000,
            per_wait * 1000,
            per_decode * 1000,
        )
        decoder_phase_timings.append({
            "ts_s": now,
            "batch_size": n,
            "queue_age_ms": max(0, dequeue_mono - enqueued) * 1000 if enqueued is not None else None,
            "predecode_wall_ms": round((t_predecoded - t0) * 1000, 2),
            "predecode_cpu_ms": round(predecode_cpu_s * 1000, 2),
            "predecode_offcpu_ms": round(max(0.0, (t_predecoded - t0) - predecode_cpu_s) * 1000, 2),
            "lock_wait_ms": round((t_locked - t_predecoded) * 1000, 2),
            "apply_wall_ms": round((t_applied - t_locked) * 1000, 2),
            "apply_cpu_ms": round(apply_cpu_s * 1000, 2),
            "apply_offcpu_ms": round(max(0.0, (t_applied - t_locked) - apply_cpu_s) * 1000, 2),
            "total_wall_ms": round((t_done - t0) * 1000, 2),
            "total_cpu_ms": round(total_cpu_s * 1000, 2),
            "total_offcpu_ms": round(max(0.0, (t_done - t0) - total_cpu_s) * 1000, 2),
        })
        return radar_events

    def _want_timing(self) -> None:
        """A page reads the per-message record. Called with _lock held. After a pause it starts empty."""
        now = time.monotonic()
        if now >= self._timing_wanted_until:
            self._timing_events.clear()
            self._plot_samples.clear()
            self._plot_last_ticks.clear()
            self._iid_events.clear()
        self._timing_wanted_until = now + _TIMING_KEEP_S

    # ── DF11 interrogator helpers ────────────────────────────────────────────

    @staticmethod
    def _timing_wire_event(event):
        return (event[0], event[1] // TICKS_PER_US, *event[2:])

    def get_timing_events(self, since_seq: int, limit: int | None = None) -> list[tuple[int, int, int, int, float | None, int, str, float | None, float | None, int | None]]:
        """Return widened timing-event tuples with seq > since_seq.

        Caller supplies the sequence id of the last event it received so only new
        events are returned, keeping response sizes small (~200 msg / 100 ms poll).
        Iterate newest-first under the state lock and stop as soon as the caller's
        last seen sequence is reached, so the hot websocket path does not rescan
        the full timing deque on every tick.
        """
        with self._lock:
            self._want_timing()
            if self._timing_events and since_seq > self._timing_events[-1][0]:
                since_seq = 0

            events: list[tuple[int, int, int, int, float | None, int, str, float | None, float | None, int | None]] = []
            for event in reversed(self._timing_events):
                if event[0] <= since_seq:
                    break
                events.append(self._timing_wire_event(event))
                if limit is not None and len(events) >= limit:
                    break

        events.reverse()
        return events

    def get_message_field_batch(self, since_seq: int, epoch: int | None, limit: int, *,
                                motion: bool = False) -> tuple[int, int, int, int, list]:
        """Read clock, epoch, cursor, gap and event-time position ages atomically."""
        with self._lock:
            self._want_timing()
            if (epoch is not None and epoch != self._timing_epoch) or since_seq > self._timing_seq:
                since_seq = 0
            events = []
            for event, sample in zip(reversed(self._timing_events), reversed(self._plot_samples)):
                if event[0] <= since_seq or len(events) >= limit:
                    break
                events.append((event, sample))
            now_us, epoch, seq = self.get_timing_now_us(), self._timing_epoch, self._timing_seq
        # Projection and wire conversion run outside the decoder lock and only
        # clients asking for motion pay for the trigonometry.
        rows = []
        for event, sample in reversed(events):
            row = self._timing_wire_event(event)
            if motion:
                age, altitude, speed, track, rate, interval, receiver_ft = sample
                geometry = _plot_geometry(event[8], age, altitude, receiver_ft)
                rows.append((*row, age, altitude, speed, track, rate, interval, *geometry))
            else:
                rows.append((*row, sample[0]))
        events = rows
        skipped = events[0][0] - since_seq - 1 if since_seq and events else 0
        return now_us, epoch, seq, skipped, events

    def radar_clock_generation(self) -> tuple[str, int]:
        """Current primary source and epoch. Source stays fixed for this instance."""
        return self._clock_source, self._timing_epoch

    def get_timing_now_us(self) -> int:
        """Advance from the most recent receiver time, ignoring late arrivals."""
        anchor = self._timing_anchor
        if anchor is None:
            return 0
        arrival_us, mono = anchor
        return arrival_us + max(0, int((time.monotonic() - mono) * 1_000_000))

    def get_timing_window_events(self, window_us: int, since_seq: int = 0, epoch: int | None = None) -> tuple[int, int, int, list]:
        """Read the event window, Beast clock, epoch, and sequence atomically."""
        with self._lock:
            self._want_timing()
            now_us = self.get_timing_now_us()
            cutoff_us = max(0, now_us - window_us)
            if epoch != self._timing_epoch or since_seq > self._timing_seq:
                since_seq = 0
            events = []
            for event in reversed(self._timing_events):
                if event[0] <= since_seq:
                    break
                if event[1] >= cutoff_us * TICKS_PER_US:
                    events.append(self._timing_wire_event(event))
            events.reverse()
            return now_us, self._timing_epoch, self._timing_seq, events

    def get_recent_timing_window(self, window_us: int) -> tuple[int, list[tuple[int, int, int, float | None, int, str, float | None, float | None, int | None]]]:
        """Return recent widened timing events without the sequence id."""
        with self._lock:
            self._want_timing()
            now_us = self.get_timing_now_us()
            cutoff_us = max(0, now_us - window_us)
            recent = []
            scan_limit = cutoff_us - MAX_LATE_US
            for event in reversed(self._timing_events):
                # A late event can precede the cutoff while earlier entries
                # are still in range. Stop only beyond the clock's tolerance.
                if event[1] < scan_limit * TICKS_PER_US:
                    break
                if event[1] >= cutoff_us * TICKS_PER_US:
                    recent.append(self._timing_wire_event(event)[1:])
        recent.reverse()
        recent.sort(key=lambda event: event[0])
        return now_us, recent

    def get_iid_timeline(self, window_s: float = 10.0) -> tuple[int, dict[int, dict]]:
        """Return current-epoch DF11 lanes in receiver-time order."""
        with self._lock:
            self._want_timing()
            now_us = self.get_timing_now_us()
            cutoff_us = max(0, now_us - int(window_s * 1_000_000))
            timeline: dict[int, dict] = {}
            scan_limit = cutoff_us - MAX_LATE_US
            for _, epoch, arrival_us, iid, icao in reversed(self._iid_events):
                if epoch != self._timing_epoch or (arrival_us is not None and arrival_us < scan_limit):
                    break
                if arrival_us is None or arrival_us < cutoff_us:
                    continue
                lane = timeline.get(iid)
                if lane is None:
                    lane = timeline[iid] = {"arrivals_us": [], "latest_icao": icao, "latest_us": arrival_us}
                elif arrival_us > lane["latest_us"]:
                    lane["latest_icao"] = icao
                    lane["latest_us"] = arrival_us
                lane["arrivals_us"].append(arrival_us)
        for lane in timeline.values():
            del lane["latest_us"]
            lane["arrivals_us"].sort()
        return now_us, timeline

    # ── MLAT diagnostic helpers (used by mlat.py endpoints) ─────────────────

    def get_mlat_fixes_all(self) -> dict:
        """Per-source fix positions for every tracked MLAT aircraft."""
        out: dict = {}
        with self._lock:
            for icao, ac in self._aircraft.items():
                if not ac.mlat or not ac.mlat_fixes:
                    continue
                srcs = {
                    src: [[round(f.lat, 6), round(f.lon, 6)] for f in buf]
                    for src, buf in ac.mlat_fixes.items()
                    if buf
                }
                if srcs:
                    out[icao] = srcs
        return out

    def get_mlat_fixes_for(self, icao: str) -> dict | None:
        """Per-source fix buffer for a single aircraft, or None if not tracked."""
        with self._lock:
            ac = self._aircraft.get(icao)
            if ac is None:
                return None
            return {
                src: [[round(f.lat, 6), round(f.lon, 6)] for f in buf]
                for src, buf in ac.mlat_fixes.items()
            }

    def get_mlat_residuals(self) -> list:
        """Residual data for all MLAT aircraft that have a position and residuals."""
        import statistics as _statistics
        out: list = []
        with self._lock:
            for icao, ac in self._aircraft.items():
                if not ac.mlat or ac.lat is None or ac.lon is None:
                    continue
                if not ac.mlat_residuals:
                    continue
                all_vals = [
                    _statistics.median(buf)
                    for buf in ac.mlat_residuals.values()
                    if len(buf) >= 3
                ]
                if not all_vals:
                    continue
                out.append({
                    "icao":            icao,
                    "lat":             round(ac.lat, 5),
                    "lon":             round(ac.lon, 5),
                    "sources":         list(ac.mlat_residuals.keys()),
                    "avg_residual_nm": round(sum(all_vals) / len(all_vals), 3),
                })
        return out

    def expire_aircraft(self) -> list["Aircraft"]:
        """Remove stale aircraft and return them for visit logging."""
        now, mono = time.time(), time.monotonic()
        expired = []
        with self._lock:
            stale = [icao for icao, ac in self._aircraft.items()
                     if _aircraft_age(ac, now, mono) > self._timeout]
            self._kept_positions = {i: kept for i, kept in self._kept_positions.items() if kept[0] > mono}
            self._adsb_sent = {i: sent for i, sent in self._adsb_sent.items() if mono - sent < _ADSB_SENT_S}
            for icao in stale:
                ac = self._aircraft.pop(icao)
                expired.append(ac)
                if (kept := _position_to_keep(ac)) is not None:
                    age = now - _measurement_wall(ac.last_pos_ts, ac._position_ref, ac._radar_pos_observed_mono, now, mono)
                    if 0 <= age < _POSITION_MEMORY_S:
                        self._kept_positions[icao] = mono + _POSITION_MEMORY_S - age, kept
                # Remove auxiliary ICAO-keyed state so it does not accumulate
                # indefinitely as aircraft churn through the tracked set.
                self._last_iid_by_icao.pop(icao, None)
                self._readsb_msg_counts.pop(icao, None)

            # Prune ICAO filter: evict entries not refreshed within expiry window.
            # Mirrors readsb icaoFilterExpire() which runs every ~60 s.
            icao_cutoff = now - _ICAO_FILTER_EXPIRY_S
            stale_icaos = [k for k, (ts, _, seen_mono) in self._confirmed_icaos.items()
                           if (mono - seen_mono > _ICAO_FILTER_EXPIRY_S
                               if seen_mono is not None else ts < icao_cutoff)]
            for k in stale_icaos:
                del self._confirmed_icaos[k]

            # 60-minute pos_reliable timeout: aircraft silent for an hour gets
            # reliability reset so the next position must re-establish trust.
            for ac in self._aircraft.values():
                if (ac.pos_reliable_odd != 0.0 or ac.pos_reliable_even != 0.0):
                    pos_wall = _measurement_wall(ac.last_pos_ts, ac._position_ref, ac._radar_pos_observed_mono, now, mono)
                    if pos_wall > 0 and (now - pos_wall) > _POS_RELIABLE_RESET_TIMEOUT_S:
                        ac.pos_reliable_odd  = 0.0
                        ac.pos_reliable_even = 0.0
        return expired

    def get_aux_dict_sizes(self) -> dict:
        """Return sizes of auxiliary ICAO-keyed dicts for observability."""
        with self._lock:
            return {
                "aircraft":            len(self._aircraft),
                "last_iid_by_icao":    len(self._last_iid_by_icao),
                "kept_positions":      len(self._kept_positions),
                "adsb_sent":           len(self._adsb_sent),
                "acas_candidates":     sum(r["kind"] == "acas" and r["status"] == "pending" for r in self._events.open.values()),
                "last_acas_ts":        sum(r["kind"] == "acas" for r in self._events.open.values()),
                "readsb_msg_counts":   len(self._readsb_msg_counts),
                "confirmed_icaos":     len(self._confirmed_icaos),
                "adsbx_queue":         len(self._adsbx_queue),
                "hexdb_queue":         len(self._hexdb_queue),
                "sighting_counts_lru": len(self._sighting_counts),
            }

    def drain_all(self) -> list:
        """Remove and return all currently tracked aircraft for visit close-out on shutdown."""
        with self._lock:
            drained = list(self._aircraft.values())
            self._aircraft.clear()
        return drained

    def tracked(self) -> list:
        """The aircraft being tracked."""
        with self._lock:
            return list(self._aircraft.values())

    def get_icaos(self) -> set[str]:
        """Return the current set of tracked ICAO addresses (no snapshot build)."""
        with self._lock:
            return set(self._aircraft.keys())

    def set_timeout(self, seconds: int) -> None:
        """Update the aircraft expiry timeout (called by memory_guard on pressure changes)."""
        with self._lock:
            self._timeout = seconds

    def init_today(self, icaos: set[str], mil_icaos: set[str]) -> None:
        """Seed today's unique-aircraft sets from DB on startup (persistence across restarts)."""
        with self._lock:
            self._today_icaos = set(icaos)
            self._today_mil_icaos = set(mil_icaos)

    def seed_sighting_counts(self, counts: dict[str, int]) -> None:
        """Seed sighting_count from DB so new Aircraft objects get correct values."""
        with self._lock:
            self._sighting_counts = OrderedDict(counts)

    def seed_adsbx_queue(self, icaos: list[str]) -> None:
        """Look these aircraft up in the ADSBx database again."""
        with self._lock:
            self._adsbx_queue.update(icaos)

    def seed_hexdb_queue(self, icaos: list[str]) -> None:
        """Add a batch of ICAOs to the hexdb re-enrichment queue."""
        with self._lock:
            for icao in icaos:
                if len(self._hexdb_queue) >= _HEXDB_QUEUE_MAX:
                    break
                self._hexdb_queue.add(icao)

    def update_sighting_counts(self, counts: dict[str, int]) -> None:
        """Refresh in-memory sighting_count for live aircraft after a DB write."""
        with self._lock:
            for icao, count in counts.items():
                ac = self._aircraft.get(icao)
                if ac:
                    ac.sighting_count = count
                self._sighting_counts[icao] = count
                self._sighting_counts.move_to_end(icao)
                while len(self._sighting_counts) > _SIGHTING_LRU_MAX:
                    self._sighting_counts.popitem(last=False)

    def pop_hexdb_queue(self, max_n: int = 10) -> set[str]:
        """Return up to max_n ICAOs awaiting hexdb lookup; removes them from the queue."""
        with self._lock:
            batch = set(list(self._hexdb_queue)[:max_n])
            self._hexdb_queue -= batch
            return batch

    def drain_event_updates(self, now: float, *, lock_timeout: float | None = None) -> list[dict]:
        if not self._lock.acquire(timeout=-1 if lock_timeout is None else lock_timeout):
            return []
        try:
            return self._events.drain(now)
        finally:
            self._lock.release()

    def restore_events(self, rows: list[dict], now: float) -> None:
        with self._lock:
            self._events.restore(rows, now)

    def event_diagnostics(self) -> dict:
        with self._lock:
            return self._events.diagnostics()

    def without_adsb(self, heard_s: float) -> list[str]:
        """The aircraft heard within heard_s that have no position of their own to show: none, too old or not trusted."""
        now, mono = time.time(), time.monotonic()

        def shown(ac):
            age = _own_position_age(ac, now, mono)
            return age is not None and age <= _VALUE_EXPIRY_S
        with self._lock:
            return [ac.icao for ac in self._aircraft.values() if _aircraft_age(ac, now, mono) <= heard_s and not shown(ac)]

    def get_aircraft_live(self, icao: str) -> dict | None:
        """Return a point-in-time snapshot of a single aircraft, or None if not tracked."""
        now, mono = time.time(), time.monotonic()
        with self._lock:
            ac = self._aircraft.get(icao)
            if ac is None:
                return None
            current = _current_values(ac, now, mono)
            return {
                "icao":          ac.icao,
                "callsign":      ac.callsign,
                **current,
                "signal":        _signal_dbfs(ac),
                "signal_raw":    ac.signal_raw,
                "msg_count":     ac.msg_count,
                "forwarded_msg_count": ac.forwarded_msg_count,
                "uat_msg_count": ac.uat_msg_count,
                "readsb_msg_count": ac.readsb_msg_count,
                "readsb_signal": ac.readsb_signal,
                "age":           round(_aircraft_age(ac, now, mono), 1),
                "adsb_age_s":    round(max(0.0, now - ac._own_pos_ts), 1) if ac._own_pos_ts else None,
                "adsb_sent_s":   round(max(0.0, mono - self._adsb_sent[icao]), 1) if icao in self._adsb_sent else None,
                "registration":  ac.registration,
                "type_code":     ac.type_code,
                "type_desc":     ac.type_desc,
                "type_full_name": ac.type_full_name,
                "type_category": ac.type_category,
                "wtc":           ac.wtc,
                "emitter_category": ac.emitter_category,
                "military":      ac.military,
                "interesting":   _interesting(ac),
                "operator":      ac.operator,
                "country":       ac.country,
                "year":          ac.year,
                "manufacturer":  ac.manufacturer,
                "sighting_count":  ac.sighting_count,
                "mlat":            ac.mlat,
                "mlat_source":       ac.mlat_source,
                "mlat_msg_count":    ac.mlat_msg_count,
                "pos_global":        ac.pos_global,
                "pos_reliable_odd":  ac.pos_reliable_odd,
                "pos_reliable_even": ac.pos_reliable_even,
                "pos_source":        ac._pos_source,
                "position_origin":   ac.position_origin,
                "altitude_cached_readsb": ac._altitude_cached_readsb,
                "acas_ra_active":     ac.acas_ra_ts is not None and (now - ac.acas_ra_ts) < 60,
                "acas_ra_desc":       ac.acas_ra_desc,
                "acas_ra_corrective": ac.acas_ra_corrective,
                "acas_threat_icao":   ac.acas_threat_icao,
                "acas_sensitivity":   ac.acas_sensitivity,
            }

    def get_aircraft_position_history(self, icao: str, window_s: float = _ADSB_POSITION_HISTORY_MAX_AGE_S) -> list[dict]:
        """Return observations in ingest order; mapped wall times can be corrected."""
        cutoff = time.time() - window_s
        with self._lock:
            ac = self._aircraft.get(icao)
            if ac is None or not ac.adsb_position_history:
                return []
            return [
                {
                    "ts": sample.ts,
                    "lat": sample.lat,
                    "lon": sample.lon,
                    "groundspeed_kts": sample.groundspeed_kts,
                    "track_deg": sample.track_deg,
                    "heading_deg": sample.heading_deg,
                    "airspeed_kts": sample.airspeed_kts,
                    "beast_ts_us": sample.beast_ts_us,
                    "position_sequence": sample.position_sequence,
                    "receiver_epoch": sample.timing_ref[0] if sample.timing_ref is not None else None,
                    "receiver_ticks": sample.timing_ref[2] if sample.timing_ref is not None else None,
                }
                for sample in ac.adsb_position_history
                if sample.ts >= cutoff
            ]

    def get_position_histories_bulk(
        self, icaos: set[str], window_s: float = 300.0
    ) -> dict[str, list[tuple]]:
        """Return recent position samples for the specified ICAOs in one lock acquisition.

        Returns {icao: [(beast_ts_us, ts, lat, lon, gs, track), ...]} in ingest order.
        Only ICAOs with at least one sample in the window are included.
        Uses a single lock acquisition for all ICAOs — avoids per-ICAO lock overhead.
        """
        cutoff = time.time() - window_s
        with self._lock:
            result: dict[str, list[tuple]] = {}
            for icao in icaos:
                ac = self._aircraft.get(icao)
                if ac is None or not ac.adsb_position_history:
                    continue
                samples = [
                    (s.beast_ts_us, s.ts, s.lat, s.lon, s.groundspeed_kts, s.track_deg)
                    for s in ac.adsb_position_history
                    if s.ts >= cutoff
                ]
                if samples:
                    result[icao] = samples
            return result

    def get_positions_snapshot(self, *, for_radar: bool = False,
                               lock_timeout: float | None = None) -> list[dict]:
        """Return a lightweight list of current positions for all aircraft.

        Only copies the scalar fields needed to feed the radar position
        tracker.  Holds _lock only for the brief O(N) scalar scan — far cheaper
        than get_snapshot() which builds full per-aircraft dicts. A caller
        with a lock timeout receives an empty list if decoding keeps the lock.
        """
        now, mono = time.time(), time.monotonic()
        if not self._lock.acquire(timeout=-1 if lock_timeout is None else lock_timeout):
            return []
        try:
            if for_radar and self._chart_last_mono is not None and config.INGEST_MODE != "readsb":
                self._align_chart_wall(now, mono, now)
            result = []
            for ac in self._aircraft.values():
                if ac.lat is not None and ac.lon is not None:
                    altitude = ac.altitude if _alt_baro_reliable(ac) else None
                    pos_wall = _measurement_wall(ac.last_pos_ts, ac._position_ref, ac._radar_pos_observed_mono, now, mono)
                    alt_wall = _measurement_wall(ac.last_alt_ts, ac._alt_ref, ac._radar_alt_observed_mono, now, mono)
                    projected = ac._position_ref is not None and ac._radar_pos_observed_mono is not None
                    if for_radar and not (ac._alt_radar_eligible and alt_wall > 0
                                          and 0 <= now - alt_wall <= config.ALT_FRESH_S):
                        altitude = None
                    result.append({
                        "icao": ac.icao,
                        "lat": ac.lat,
                        "lon": ac.lon,
                        "altitude": altitude,
                        "gs": _current(ac, "gs", now, mono),
                        "track": _current(ac, "track", now, mono),
                        "last_pos_ts": ac.last_pos_ts if ac.last_pos_ts else None,
                        "position_sequence": ac._position_sequence or None,
                        "position_receiver_epoch": ac._position_ref[0] if ac._position_ref is not None else None,
                        "position_receiver_ticks": ac._position_ref[2] if ac._position_ref is not None else None,
                        "last_pos_age": round(now - pos_wall, 1) if pos_wall > 0 else None,
                        "pos_confident": _pos_reliable(ac),
                        "pos_source": ac._pos_source,
                        "position_origin": ac.position_origin,
                        **({"radar_position": self._radar_position_metadata(ac, altitude, alt_wall),
                            "radar_position_ts": pos_wall,
                            "radar_position_wall_revision": self._chart_wall_revision if projected else None}
                           if for_radar else {}),
                    })
            return result
        finally:
            self._lock.release()

    def _radar_position_metadata(self, ac: Aircraft, altitude: int | None, alt_wall: float) -> dict | None:
        """Coordinate time and barometric height are independent observations."""
        if ac.position_origin != "adsb":
            return None
        if ac._pos_source == "readsb":
            if not ac._readsb_position_time_known or ac._readsb_epoch != self._readsb_epoch:
                return None  # from before readsb's clock was put back or it restarted: its age is not known
            meta = {"source": "readsb_adsb", "time_basis": "seen_pos_estimate"}
        else:
            meta = {"source": "beast_adsb", "time_basis": "host_receipt"}
            if ac._position_ref is not None:
                epoch, _, ticks = ac._position_ref
                if epoch != self._timing_epoch:
                    return None  # Do not reseed a pre-reset fix as current.
                meta.update(time_basis="native_beast", clock=self._clock_source, epoch=epoch, ticks=ticks)
                if ac._radar_pos_observed_mono is not None:
                    meta["family_wall_ts"] = ac.last_pos_ts
            if ac._position_received_wall is not None:
                meta["receipt_ts"] = ac._position_received_wall
        if altitude is not None:
            meta["alt_baro_ts"] = alt_wall
            if ac._alt_ref is not None:
                e, _, ticks = ac._alt_ref
                meta.update(alt_clock=self._clock_source, alt_epoch=e, alt_ticks=ticks)
        return meta

    def pop_adsbx_queue(self, max_n: int = 20) -> set[str]:
        """Return up to max_n ICAOs awaiting ADSBx enrichment; removes them from the queue."""
        with self._lock:
            batch = set(list(self._adsbx_queue)[:max_n])
            self._adsbx_queue -= batch
            return batch

    def apply_adsbx(self, icao: str, adsbx: dict | None) -> None:
        """Apply ADSBx enrichment to a newly-seen aircraft (called from background task).

        Only uses in-memory lookups (get_type_info = dict, country_from_registration =
        in-memory), so it is safe to call from the asyncio event loop thread.
        """
        with self._lock:
            ac = self._aircraft.get(icao)
            if ac is None:
                return  # aircraft expired while queued

            if adsbx:
                if not ac.registration:
                    ac.registration = (adsbx.get("reg") or "").strip() or None
                if not ac.type_code:
                    ac.type_code = (adsbx.get("icaotype") or "").strip() or None
                if ac.type_code and not ac.type_full_name:
                    _apply_type_info(ac, ac.type_code)
                if not ac.type_desc:
                    mfr   = (adsbx.get("manufacturer") or "").strip()
                    model = (adsbx.get("model") or "").strip()
                    ac.type_desc = (f"{mfr} {model}".strip()) or None
                if not ac.manufacturer:
                    mfr = (adsbx.get("manufacturer") or "").strip()
                    ac.manufacturer = mfr or None
                if not ac.year:
                    ac.year = (adsbx.get("year") or "").strip() or None
                if not ac.operator and adsbx.get("ownop"):
                    ac.operator = adsbx["ownop"]

                # ADSBx is authoritative for the military flag
                ac.military = bool(adsbx.get("mil"))
                if ac.military:
                    self._today_mil_icaos.add(icao)
                    if not ac.year and ac.registration:
                        ac.year = enrichment.extract_us_mil_serial_year(ac.registration)

                # Registration-prefix country overrides ICAO block for civil aircraft
                if ac.registration and not ac.military:
                    reg_country = country_from_registration(ac.registration)
                    if reg_country:
                        ac.country = reg_country

            # Queue hexdb HTTP lookup if any key field is still missing
            if not ac.operator or not ac.registration or not ac.type_code:
                if len(self._hexdb_queue) < _HEXDB_QUEUE_MAX:
                    self._hexdb_queue.add(icao)

            if config.DEBUG_ENRICHMENT == 1:
                op_source = (
                    "adsbx" if adsbx and adsbx.get("ownop") and ac.operator == adsbx.get("ownop")
                    else "queued"
                )
                _log_enrichment(icao, ac, adsbx, op_source)

    def apply_hexdb(self, icao: str, data: dict) -> None:
        """Apply a hexdb.io response to a live aircraft (fills any still-missing fields)."""
        with self._lock:
            ac = self._aircraft.get(icao)
            if ac is None:
                return
            _apply_hexdb_data(ac, data)

    # Fields stripped in 'reduced' mode (elevated/high pressure).
    # Diagnostic data not needed for core live display.
    _REDUCED_DROP = frozenset({
        "mlat_sources", "mlat_quality",
        "pos_global", "pos_reliable_odd", "pos_reliable_even",
        "acas_ra_desc", "acas_ra_corrective", "acas_threat_icao", "acas_sensitivity",
    })

    # Allowlist for 'thin' mode (critical pressure).
    # Only fields required to render the live table and map.
    _THIN_KEEP = frozenset({
        "icao", "callsign", "lat", "lon", "altitude", "bearing_deg", "range_nm",
        "signal", "msg_count", "military", "interesting", "mlat", "mlat_source",
        "type_code", "operator", "age", "acas_ra_active", "squawk", "pos_confident",
        "pos_source", "position_origin", "last_pos_age",
    })

    def receiver_minutes(self, after: int) -> list[dict]:
        """Completed minute records are immutable. Keep them for retry after write failures."""
        with self._lock:
            return [row for row in self.receiver.minutes if row["ts"] > after]

    @staticmethod
    def _message_age(last_receipt: float | None, last_message: float | None,
                     now: float, mono: float) -> float | None:
        """Seconds since the last receiver message; None before the first."""
        age = mono - last_receipt if last_receipt is not None else (
            now - last_message if last_message is not None else None)
        return round(max(0, age), 2) if age is not None else None

    def last_message_age_s(self) -> float | None:
        with self._lock:
            last_receipt = self._last_local_receipt_mono if config.INGEST_MODE != "readsb" else None
            last_message = self.receiver.last_message
        return self._message_age(last_receipt, last_message, time.time(), time.monotonic())

    def wind_values(self, since: float, now: float) -> list[tuple]:
        """For wind.py, aircraft that answered both BDS 5,0 and 6,0 since the last call: time, address, lat, lon,
        altitude, track, ground speed, airspeed, magnetic heading, Mach. Only in level flight at a sure place."""
        out = []
        with self._lock:
            for icao, ac in self._aircraft.items():
                ground, air = ac._wind_ground, ac._wind_air
                if (ground is None or air is None or not since < max(ground[0], air[0]) <= now
                        or abs(ground[0] - air[0]) >= 3 or abs(ground[1]) >= 3 or ground[4] <= 120 or air[2] <= 0.2
                        or ac._pos_source == "mlat" or not _pos_reliable(ac)
                        or not 0 <= now - ac.last_pos_ts < 12
                        or ac.altitude is None or not _alt_baro_reliable(ac) or not 0 <= now - ac._alt_ts < 12):
                    continue
                out.append((ground[0], int(icao, 16), ac.lat, ac.lon, ac.altitude, *ground[2:], *air[1:]))
        return out

    def gps_values(self) -> list[tuple]:
        """For gps_watch.py, aircraft that sent ADS-B since the last call: address, messages of each kind, and a
        sure and recent place and altitude or None."""
        out = []
        with self._lock:
            now = time.time()
            for icao, ac in self._aircraft.items():
                if not any(ac._gps_counts):
                    continue
                counts, ac._gps_counts = ac._gps_counts, [0, 0, 0, 0]
                placed = ac._pos_source != "mlat" and _pos_reliable(ac) and 0 <= now - ac.last_pos_ts <= _VALUE_EXPIRY_S
                high = ac.altitude is not None and _alt_baro_reliable(ac) and 0 <= now - ac._alt_ts <= _VALUE_EXPIRY_S
                out.append((int(icao, 16), counts, *((ac.lat, ac.lon) if placed else (None, None)),
                            ac.altitude if high else None))
        return out

    def freshness_values(self, now: float, mono: float) -> list[tuple]:
        """For freshness.py, the airborne aircraft heard from just now: whether it sends ADS-B, its distance from a
        recent place of its own, the age of each value or None, and the receiver's own time from that place to the
        newest message, None if it was not timed. The lock is held to copy the list only."""
        with self._lock:
            newest = self._beast_clock.newest()
            listed = [(ac, icao in self._adsb_sent, ac._position_ref)
                      for icao, ac in self._aircraft.items()]
        if newest == self._sampled_clock:
            newest = None  # nothing arrived since the last time: the same moment is not counted twice
        else:
            self._sampled_clock = newest
        rows = []
        for ac, adsb, placed in listed:
            if _aircraft_age(ac, now, mono) > freshness.HEARD_S or _current(ac, "on_ground", now, mono):
                continue
            distance, ages = _heard_values(ac, now, mono)
            since = _measurement_interval(newest, placed, None) if distance is not None else None
            rows.append((adsb, distance, ages, since if since is not None and since <= freshness.PLACE_S else None))
        return rows

    def get_snapshot(self, mode: str = "full") -> dict:
        now, mono = time.time(), time.monotonic()

        # ----------------------------------------------------------------
        # Stage 1 — acquire lock, copy minimal state, release immediately.
        #
        # Heavy dict-building work (per-aircraft field extraction, history
        # list construction, mode stripping) runs in Stage 2 without the
        # lock, so the decode thread is not blocked while we iterate.
        #
        # Safety of attribute reads outside the lock:
        #   - Simple scalar attributes (int, float, str, bool, None) are
        #     safe: the GIL makes single-attribute assignment atomic.
        #   - Container attributes (mlat_fixes, mlat_residuals, etc.) are
        #     accessed defensively with try/except RuntimeError to handle
        #     the rare case where the decode thread resizes them mid-read.
        #   - aircraft_refs is a list() snapshot taken under the lock, so
        #     it is stable even if self._aircraft is mutated afterwards.
        # ----------------------------------------------------------------
        with self._lock:
            # Advance during receiver silence too, even with no decoder traffic.
            if self._chart_last_mono is not None and config.INGEST_MODE != "readsb":
                self._align_chart_wall(now, mono, now)
            self._roll_sec_if_needed(now)
            seconds = list(self.receiver.seconds)
            last_message = self.receiver.last_message
            last_receipt = self._last_local_receipt_mono if config.INGEST_MODE != "readsb" else None
            # Scalar counters
            total_messages = self._total
            mlat_total     = self._mlat_total
            unique_today         = len(self._today_icaos)
            unique_today_military = len(self._today_mil_icaos)
            adsbx_qsize    = len(self._adsbx_queue)
            hexdb_qsize    = len(self._hexdb_queue)

            # Rate data — small bounded deque slices
            # Allow two seconds for a delayed batch or skipped JSON poll.
            # Longer outages must still decay to zero on the wall clock.
            end = self._cur_sec
            if 0 < end - self._rate_end <= 2:
                end = self._rate_end
            sec_slice = self._rate_seconds(end - 10, end)
            mlat_sec_slice = list(self._mlat_sec_counts)[-10:]
            cur_min_secs   = self._rate_seconds(self._cur_min * 60, end)
            cur_min_sigs   = self._cur_min_signals.copy()
            cur_min        = self._cur_min
            cur_min_df     = dict(self._cur_min_df_counts)
            cur_min_mlat   = self._cur_min_mlat_count

            # History cache — rebuilt at most once per minute
            if self._snapshot_history_minute != self._cur_min or self._snapshot_history_cache is None:
                self._snapshot_history_cache = (
                    [self._minute_rates(row) for row in self._min_stats],
                    list(self._min_df_stats),
                    list(self._min_mlat_counts),
                )
                self._snapshot_history_minute = self._cur_min
            hist_min_stats, hist_df_stats, hist_mlat_counts = self._snapshot_history_cache

            # Stable list of aircraft object references — O(N) pointer copy
            aircraft_refs = list(self._aircraft.values())

        # ----------------------------------------------------------------
        # Stage 2 — build payload outside lock
        # ----------------------------------------------------------------

        msg_per_sec  = round(sum(sec_slice)      / max(len(sec_slice), 1),      1)
        mlat_per_sec = round(sum(c for _, c in mlat_sec_slice) / max(len(mlat_sec_slice), 1), 1)

        if cur_min_secs:
            cur_mn = min(cur_min_secs)
            cur_mx = max(cur_min_secs)
            cur_me = round(sum(cur_min_secs) / len(cur_min_secs), 1)
        else:
            cur_mn = cur_mx = cur_me = 0.0

        cur_sig_avg = _mean_signal(cur_min_sigs)

        cur_mil = cur_with_pos = cur_mlat_pos = mlat_aircraft_count = 0
        aircraft_list = []
        positions = []

        for ac in aircraft_refs:
            entry, has_pos, is_mlat = _aircraft_to_dict(ac, now, mono)
            pos_wall = _measurement_wall(ac.last_pos_ts, ac._position_ref, ac._radar_pos_observed_mono, now, mono)
            positions.append((pos_wall if has_pos else None, is_mlat, entry["range_nm"]))
            if ac.military:
                cur_mil += 1
            if has_pos:
                cur_with_pos += 1
            if is_mlat:
                mlat_aircraft_count += 1
                if has_pos:
                    cur_mlat_pos += 1
            aircraft_list.append(entry)

        live_military = cur_mil
        cur_stats = (cur_min, cur_mn, cur_mx, cur_me,
                     len(aircraft_refs), len(aircraft_refs) - cur_mil, cur_mil,
                     cur_sig_avg, min(cur_min_sigs) if cur_min_sigs else None,
                     max(cur_min_sigs) if cur_min_sigs else None,
                     cur_with_pos, cur_mlat_pos)

        # During a backwards correction, do not append a duplicate/out-of-order
        # current label after archived rows that are still ahead of wall time.
        rate_history = [r for r in hist_min_stats if r[0] < cur_min] + [cur_stats]
        df_history = [r for r in hist_df_stats if r[0] < cur_min] + [(cur_min, cur_min_df)]
        mlat_history = [r for r in hist_mlat_counts if r[0] < cur_min] + [(cur_min, cur_min_mlat)]

        # Mode stripping
        if mode == "reduced":
            for entry in aircraft_list:
                for key in self._REDUCED_DROP:
                    entry.pop(key, None)
        elif mode == "thin":
            aircraft_list = [
                {k: v for k, v in entry.items() if k in self._THIN_KEEP}
                for entry in aircraft_list
            ]

        receiver = window_metrics(seconds)
        receiver.update(position_metrics(positions, now))
        receiver["last_message_age_s"] = self._message_age(last_receipt, last_message, now, mono)
        if self.receiver_runtime is not None:
            receiver.update(self.receiver_runtime())

        return {
            "receiver": receiver,
            "aircraft_count":         len(aircraft_list),
            "live_military":          live_military,
            "msg_per_sec":            msg_per_sec,
            "total_messages":         total_messages,
            "mlat_total":             mlat_total,
            "mlat_per_sec":           mlat_per_sec,
            "mlat_aircraft_count":    mlat_aircraft_count,
            "unique_today":           unique_today,
            "unique_today_military":  unique_today_military,
            "adsbx_queue_size":       adsbx_qsize,
            "hexdb_queue_size":       hexdb_qsize,
            "aircraft": sorted(aircraft_list, key=lambda x: x["msg_count"], reverse=True),
            "rate_history": [
                {"minute": m, "min": mn, "max": mx, "mean": me,
                 "ac_total": t, "ac_civil": c, "ac_military": mil,
                 "signal_avg": sa, "signal_min": sn, "signal_max": sx,
                 "ac_with_pos": wp, "ac_mlat": ml}
                for m, mn, mx, me, t, c, mil, sa, sn, sx, wp, ml in rate_history[-60:]
            ],
            "df_history": [
                {"minute": m, "counts": {str(k): v for k, v in counts.items()}}
                for m, counts in df_history[-60:]
            ],
            "mlat_history": [
                {"minute": m, "count": c}
                for m, c in mlat_history[-60:]
            ],
        }

    # ------------------------------------------------------------------
    # Internal helpers
    # ------------------------------------------------------------------

    def _align_chart_wall(self, wall: float, mono: float, chart_now: float) -> None:
        """Rebase only the live wall chart after a host-clock discontinuity."""
        if self._chart_last_mono is not None and mono < self._chart_last_mono:
            return  # a read queued before the step must not reverse detection
        self._chart_last_mono, self._chart_last_wall = mono, wall
        offset = wall - mono
        previous = self._chart_wall_offset
        if previous is None:
            self._chart_wall_offset = offset
        elif abs(offset - previous) >= 2.0:
            self._chart_wall_offset = offset
            self._chart_wall_revision += 1
            # Archive labels/rates remain immutable. Drop incomplete chart
            # buckets instead of synthesising gaps or counting into the past.
            self._frozen_minute_rates = {row[0]: self._minute_rates(row) for row in self._min_stats}
            self._cur_sec = self._rate_end = int(chart_now)
            self._cur_min = self._cur_sec // 60
            self._sec_counts = {self._cur_sec: 0}
            self._cur_sec_mlat_count = self._cur_min_mlat_count = 0
            self._cur_min_df_counts.clear()
            self._cur_min_signals.clear()
            self._mlat_sec_counts.clear()
            self.receiver.seconds.clear()
            self.receiver.current = Second()
            self.receiver.commb.reset(self._cur_sec)
            self.receiver.reset_quality()
            self._snapshot_history_cache = None

    def _roll_today(self) -> None:
        """Start the unique-aircraft sets again at UTC midnight, as the stored days do."""
        day = int(time.time() // 86400)
        if day != self._today_day:
            self._today_day = day
            self._today_icaos.clear()
            self._today_mil_icaos.clear()

    def _roll_sec_if_needed(self, now: float) -> None:
        """Rotate the current-second bucket if the wall-clock second has advanced."""
        sec = int(now)
        if sec <= self._cur_sec:
            return
        # Bound catch-up after a suspended host or a large wall-clock adjustment.
        if sec - self._cur_sec > 3600:
            self._cur_sec = (sec // 60 - 59) * 60
            self._cur_min = self._cur_sec // 60
            self._cur_sec_mlat_count = self._cur_min_mlat_count = 0
            self._sec_counts = {self._cur_sec: 0}
            self._cur_min_df_counts.clear()
            self._cur_min_signals.clear()
            self.receiver.current = Second()
            self.receiver.commb.reset(self._cur_sec)
            self.receiver.reset_quality(sec)
        while self._cur_sec < sec:
            self._mlat_sec_counts.append((self._cur_sec, self._cur_sec_mlat_count))
            self.receiver.close_second()
            self._cur_sec += 1
            self._sec_counts[self._cur_sec] = 0
            self._sec_counts.pop(self._cur_sec - 3660, None)
            self._cur_sec_mlat_count = 0
            if self._cur_sec % 60 == 0:
                self._roll_minute_if_needed(self._cur_sec)

    def _roll_minute_if_needed(self, now: float) -> None:
        """Flush accumulated per-minute stats when the wall-clock minute advances."""
        minute = int(now // 60)
        if minute != self._cur_min:
            if self._min_stats and self._cur_min <= self._min_stats[-1][0]:
                # Repeated wall minutes are live-only; do not replace history.
                self.receiver.commb.reset(self._cur_sec)
                self.receiver.reset_quality()
                self._cur_min = minute
                self._cur_min_signals.clear()
                self._cur_min_df_counts = {}
                self._cur_min_mlat_count = 0
                return
            secs = self._rate_seconds(self._cur_min * 60, self._cur_sec)
            total = len(self._aircraft)
            mil = sum(1 for ac in self._aircraft.values() if ac.military)
            positions = [(ac.last_pos_ts if _pos_reliable(ac) and now - ac.last_pos_ts <= _VALUE_EXPIRY_S else None,
                          ac.mlat, ac.range_nm)
                         for ac in self._aircraft.values()]
            with_pos = sum(ts is not None for ts, _, _ in positions)
            mlat_pos = sum(ts is not None and mlat for ts, mlat, _ in positions)
            if secs:
                self.receiver.close_minute(self._cur_min * 60, len(secs), positions)
            sigs = self._cur_min_signals
            sig_avg = _mean_signal(sigs)
            sig_min = min(sigs) if sigs else None
            sig_max = max(sigs) if sigs else None
            if len(self._min_stats) == self._min_stats.maxlen:
                self._frozen_minute_rates.pop(self._min_stats[0][0], None)
            self._min_stats.append(
                (self._cur_min, total, total - mil, mil,
                 sig_avg, sig_min, sig_max, with_pos, mlat_pos)
            )
            self._min_df_stats.append((self._cur_min, dict(self._cur_min_df_counts)))
            self._min_mlat_counts.append((self._cur_min, self._cur_min_mlat_count))
            self._cur_min = minute
            self._cur_min_signals.clear()
            self._cur_min_df_counts = {}
            self._cur_min_mlat_count = 0

    def _rate_seconds(self, start: int, end: int) -> list[int]:
        return [self._sec_counts[t] for t in range(start, end) if t in self._sec_counts]

    def _minute_rates(self, row: tuple) -> tuple:
        frozen = self._frozen_minute_rates.get(row[0])
        if frozen is not None:
            return frozen
        start = row[0] * 60
        secs = self._rate_seconds(start, start + 60)
        return (row[0], min(secs, default=0), max(secs, default=0),
                round(sum(secs) / max(1, len(secs)), 1), *row[1:])

    def _add_rate(self, sec: int, count: int) -> None:
        if sec in self._sec_counts:
            self._sec_counts[sec] += count
            if sec < self._cur_min * 60:
                self._snapshot_history_cache = None

    def _tick(self, now: float, mlat: bool, observed: float) -> None:
        if int(now) > self._cur_sec:
            self._roll_sec_if_needed(now)
        sec = int(observed)
        if sec >= self._rate_end and config.INGEST_MODE != "readsb":
            self._rate_end = sec + 1
        self._add_rate(sec, 1)
        if mlat:
            self._cur_sec_mlat_count += 1
            self._cur_min_mlat_count += 1

    def _timing_arrival_ref(
        self,
        timestamp: int,
        stream_name: Optional[str],
        now_mono: float | None = None,
    ) -> tuple[int, int, int] | None:
        """Return (epoch, time in us, time in ticks) for a primary-stream message.

        MLAT and 978 MHz marker frames and auxiliary MLAT-side streams are
        excluded because their timestamps are not in the same receiver clock
        domain. Zero means the source had no timestamp. Each would look like a restart.
        """
        if stream_name is not None or timestamp in _UNTIMED:
            return None

        if now_mono is None:
            now_mono = time.monotonic()
        clock = self._beast_clock
        ticks = clock.read(int(timestamp), now_mono)
        if clock.epoch != self._timing_epoch:
            # Receiver restart: the page starts its window again.
            self._timing_events.clear()
            self._plot_samples.clear()
            self._plot_last_ticks.clear()
            self._timing_seq = 0
            if (replies := self.individual_replies) is not None:
                replies.clear()
            with self.radar_publication_lock:
                self._timing_epoch = clock.epoch
                if self.on_radar_clock_reset is not None:
                    self.on_radar_clock_reset()
            self._observation_origin = None
            self._wall_offset = None
            # Do not combine opposite parities from different receiver epochs.
            for aircraft in self._aircraft.values():
                for key in list(aircraft._cpr_pairs):
                    if key[0] is None and key[-1]:
                        del aircraft._cpr_pairs[key]
            self._last_iid_by_icao.clear()
            self._kept_positions.clear()
            self._timing_anchor = None
        arrival_us = ticks // TICKS_PER_US
        if self._timing_anchor is None or arrival_us > self._timing_anchor[0]:
            self._timing_anchor = (arrival_us, now_mono)
        return self._timing_epoch, arrival_us, ticks

    def _record_timing_event(
        self,
        timing_ref: tuple[int, int, int],
        df: int,
        raw_len: int,
        signal: int,
        icao: str,
        bearing_deg: float | None,
        range_nm: float | None,
        iid: int | None,
        position_age_s: float | None = None,
        motion: tuple = (None, None, None, None),
    ) -> None:
        """Keep one message for the Timing and Message plot pages."""
        ticks = timing_ref[2]
        signal_dbfs = raw_signal_to_dbfs(signal)
        self._timing_seq += 1
        self._timing_events.append((
            self._timing_seq,
            ticks,
            df,
            raw_len,
            signal_dbfs,
            _TIMING_CLASS_OF_DF[df],
            icao,
            bearing_deg,
            range_nm,
            iid,
        ))
        # Measure before sampling, cursor truncation or any display filters.
        previous = self._plot_last_ticks.get(icao)
        interval = None
        if previous is None or ticks >= previous:
            if previous is not None:
                interval = round((ticks - previous) / TICKS_PER_US, 3)
            self._plot_last_ticks[icao] = ticks
            self._plot_last_ticks.move_to_end(icao)
            if len(self._plot_last_ticks) > _CONFIRMED_ICAO_MAX:
                self._plot_last_ticks.popitem(last=False)
        self._plot_samples.append((position_age_s, *motion, interval, config.RECEIVER_ALT_FT))

    def _decode(self, raw: bytes, signal: int, now: float, timestamp: int,
                mlat: bool = False, mlat_source: Optional[str] = None,
                stream_name: Optional[str] = None,
                native_decoded: dict | None = None,
                timing_ref: tuple[int, int, int] | None = None,
                received_wall: float | None = None,
                received_mono: float | None = None,
                observed_mono: float | None = None) -> tuple[int, int, str, float | None] | None:
        local = not mlat and stream_name is None
        raw_len = len(raw)
        if raw_len < 7:          # Too short to contain an ICAO address
            return None
        # ── Native C decode path ─────────────────────────────────────────────
        # decode_cffi.decode_message() handles CRC check, ICAO extraction, and
        # all field decoding in one call.  The C library applies DF-field
        # correction (Modes.fixDF=1) and CRC bit correction (Modes.nfix_crc=1)
        # exactly as readsb does, so _try_fix_df17 is no longer needed.
        if _NATIVE_DECODE:
            _nd = native_decoded if native_decoded is not None else _decode_cffi.decode_message(raw, signal, timestamp)
            if _nd is None:
                return self._reject_beast(raw, "native_rejected", local)

            df = _nd['df']
            addr = _nd.get("addr")
            if not addr:
                return self._reject_beast(raw, "missing_address", local)
            icao = f"{addr:06X}"
            clean = _nd.get("correctedbits") == 0
            iid = _nd.get("iid")
        else:
            # pyModeS extracts addresses even when parity is invalid.
            _nd = None
            try:
                df = pms.df(raw.hex().upper())
                clean = True
                iid = None
                if raw_len == 14 and df != 17:
                    fixed = _try_fix_df17(raw)
                    if fixed is not None:
                        raw = fixed
                        df = 17
                        clean = False
                if df in (17, 18):
                    if raw_len != 14 or pms.crc(raw.hex().upper()) != 0:
                        return self._reject_beast(raw, "invalid_parity", local)
                elif df == 11:
                    # Interrogator parity occupies only the low seven bits.
                    iid = pms.crc(raw.hex().upper())
                    if raw_len != 7 or iid & ~0x7F:
                        return self._reject_beast(raw, "invalid_parity", local)
                elif df not in _AP_DFS:
                    return self._reject_beast(raw, "unsupported_df", local)
                icao = pms.icao(raw.hex().upper())
                if not icao or icao == "000000":
                    return self._reject_beast(raw, "missing_address", local)
                icao = icao.upper()
            except (ValueError, TypeError, IndexError):
                return self._reject_beast(raw, "fallback_error", local)

        # Mirror native address acquisition in input order, even when the
        # native batch has already seen a later frame for this aircraft.
        if clean and (df == 17 or (df == 11 and iid == 0)):
            confirmed = self._confirmed_icaos.get(icao)
            if confirmed is None or _measurement_interval(timing_ref, confirmed[1], now - confirmed[0]) >= 0:
                self._confirmed_icaos[icao] = (now, timing_ref, received_mono)
            self._confirmed_icaos.move_to_end(icao)
            if len(self._confirmed_icaos) > _CONFIRMED_ICAO_MAX:
                self._confirmed_icaos.popitem(last=False)
        elif df in _AP_DFS:
            confirmed = self._confirmed_icaos.get(icao)
            if confirmed is None or not 0 <= _measurement_interval(
                timing_ref, confirmed[1], now - confirmed[0]
            ) < _ICAO_FILTER_EXPIRY_S:
                return self._reject_beast(raw, "unconfirmed_address", local)

        if timing_ref is None and local and timestamp:
            timing_ref = self._timing_arrival_ref(timestamp, stream_name)
        crc_clean = df in (17, 18) and clean
        # MLAT-timestamp frame overrides source classification
        source = MsgSource.MLAT if mlat else _SOURCE_OF_DF[df]

        # --- Update or create aircraft record ---
        ac = self._aircraft.get(icao)
        if ac is None:
            ac = Aircraft(icao=icao, first_seen=now, last_seen=now, _first_receipt_mono=received_mono,
                          sighting_count=self._sighting_counts.get(icao, 1))

            # Fast in-memory lookups only — no SQLite I/O on the decode thread.
            # get_country_by_icao: binary search; get_hexdb_cached: LRU lookup.
            ac.country = enrichment.db.get_country_by_icao(icao)
            hexdb_cached = enrichment.db.get_hexdb_cached(icao)
            if hexdb_cached:
                _apply_hexdb_data(ac, hexdb_cached)

            # ADSBx enrichment (SQLite) is deferred to _adsbx_task so the decode
            # thread is never blocked on I/O.
            self._adsbx_queue.add(icao)

            until, kept = self._kept_positions.pop(icao, (0.0, None))
            # One from the future is of before the clock was put back, and would keep new ones out.
            if kept and (time.monotonic() if received_mono is None else received_mono) < until and kept["last_pos_ts"] < now:
                for name, value in kept.items():
                    setattr(ac, name, value)

            self._aircraft[icao] = ac

        if now > ac.last_seen:
            ac.last_seen = now
        if received_mono is not None:
            seen = ac._last_receipt_mono
            if seen is None or received_mono > seen:
                ac._last_receipt_mono = received_mono
            if ac._first_receipt_mono is None and config.INGEST_MODE == "hybrid":
                # Switch the hybrid track to elapsed time when Beast first sees
                # it, retaining known prior tracking duration where ordered.
                ac._first_receipt_mono = received_mono - max(0.0, now - ac.first_seen)
        if local:
            ac.msg_count += 1
            raw_signal = clamp_raw_signal(signal)
            ac.signal_raw = raw_signal
            if raw_signal is not None:
                ac.signal_recent_raws.append(raw_signal)
        elif not mlat:
            ac.forwarded_msg_count += 1
            if timestamp == _UAT_TS_MARKER:
                ac.uat_msg_count += 1
        if mlat:
            ac.mlat_msg_count += 1
            # Before the first position, use the stream as a provisional tag.
            # Once positioned, only an accepted fix can change the source.
            if ac._pos_source is None and not ac.has_adsb:
                ac.mlat = True
                if mlat_source != "mlat" or ac.mlat_source is None:
                    ac.mlat_source = mlat_source
        elif df == 17:
            ac.has_adsb = True
            if ac._pos_source is None:
                ac.mlat = False
                ac.mlat_source = None

        # Track unique aircraft seen today.
        if icao not in self._today_icaos:
            self._today_icaos.add(icao)
            if ac.military:
                self._today_mil_icaos.add(icao)
        elif ac.military and icao not in self._today_mil_icaos:
            self._today_mil_icaos.add(icao)

        # Accumulate per-minute signal and DF stats
        if local:
            ac.local_count += 1
            second = self.receiver.current
            second.df[df] += 1
            if not clean:
                # Even the original DF bits may have been repaired.
                second.corrected += 1
                self.receiver.quality.repaired += 1
            elif _nd is not None:
                self.receiver.quality.altitude(df, raw, _nd)
                if self.reply_monitor is not None and df in (0, 4, 16, 20):
                    self.reply_monitor.observe(self._total, timing_ref, raw, _nd)
            if df in (20, 21) and _nd is not None and self.receiver.commb.supported:
                word = _nd.get("commb", 0)
                pairs = self.receiver.commb.add(df, addr, word)
                if pairs and self.receiver.commb.examples is not None:
                    self.receiver.commb.examples.capture(now, df, pairs, word, raw, timing_ref, ac)
            elif (df == 17 and clean and _nd is not None and timing_ref is not None
                  and self.receiver.commb.examples is not None):
                if _nd.get("tc19"):
                    ac._commb_velocity = timing_ref, _nd
                elif raw[4] >> 3 == 29:
                    ac._commb_intent = timing_ref, _nd
            if raw_signal:
                second.signals[raw_signal] += 1
                self._cur_min_signals[raw_signal] += 1
        self._cur_min_df_counts[df] = self._cur_min_df_counts.get(df, 0) + 1
        self._beast_accepted[df] += 1

        # --- Decode ADS-B (DF 17 and DF 18) ---
        # DF17: Extended Squitter with true 24-bit CRC — highest integrity source.
        # DF18: TIS-B / ADS-R rebroadcast — same message structure, same altitude quality.
        if df in (17, 18) and raw_len == 14:
            if crc_clean and not mlat and (df == 17 or raw[0] & 7 == 0) and raw[4] >> 3 in _POSITION_TYPES:
                self._adsb_sent[icao] = max(self._adsb_sent.get(icao, -math.inf),
                                            time.monotonic() if received_mono is None else received_mono)
            before = ac._position_sequence
            _decode_df17_18(ac, df, raw, raw_len, _nd, crc_clean, source, mlat, mlat_source, now,
                            beast_ts_us=timing_ref[1] if timing_ref is not None else None,
                            stream_name=stream_name, timing_ref=timing_ref)
            if ac._position_sequence != before:
                ac._position_received_wall = received_wall
                ac._radar_pos_observed_mono = observed_mono if ac._position_ref is timing_ref else None
                if _pos_reliable(ac):
                    self.receiver.current.position(ac, ac.last_pos_ts, sequence=ac._position_sequence)

        # --- Altitude from surveillance altitude reply (DF 4) ---
        # Lower integrity than ADS-B: parity is XOR-masked with aircraft address.
        # Suppressed for MLAT frames: mlat-client copies baro alt from a secondary
        # reply on a different receiver — unreliable and potentially from a
        # different aircraft (readsb track.c: "terrible altitude source, ignore").
        elif df == 4 and raw_len == 7:
            if not mlat:
                try:
                    if _nd is not None:
                        alt = _nd.get('baro_alt')
                    else:
                        alt = pms.altcode(raw.hex().upper())
                    if alt is not None:
                        _accept_altitude(ac, int(alt), MsgSource.MODE_S, False, now, timing_ref,
                                         radar_eligible=local)
                except Exception:
                    pass

        # --- DF 20/21: Comm-B replies (28 hex chars / 112 bits) ---
        elif df in (20, 21) and raw_len == 14:
            # Altitude from DF20 — same parity integrity as DF4; same MLAT suppression.
            if df == 20 and not mlat:
                try:
                    if _nd is not None:
                        alt = _nd.get('baro_alt')
                    else:
                        alt = pms.altcode(raw.hex().upper())
                    if alt is not None:
                        _accept_altitude(ac, int(alt), MsgSource.MODE_S, False, now, timing_ref,
                                         radar_eligible=local)
                except Exception:
                    pass

            _decode_ehs(ac, raw, _nd, mlat, now, timing_ref)

        if timing_ref is not None and ac._alt_ref is timing_ref:
            ac._radar_alt_observed_mono = observed_mono

        if not mlat and stream_name is None:
            newest = self._events.last_message_ts
            if not newest or now > newest:
                self._events.last_message_ts = now
            if df == 0 and raw_len == 7:
                level = acas_decoder.decode_df0_sensitivity(raw.hex().upper())
                if level is not None and ac._observe_field("acas_sensitivity", now, timing_ref):
                    ac.acas_sensitivity = level
            elif df == 16 and raw_len == 14:
                self._events.counters["df16"] += 1
                self._apply_acas(ac, acas_decoder.decode_df16_mv(raw.hex().upper()), now, "DF16", timing_ref=timing_ref)
            elif df in (20, 21) and raw_len == 14 and raw[4] == 0x30:
                self._events.counters["bds30"] += 1
                self._apply_acas(ac, acas_decoder.decode_bds30(raw.hex().upper()), now, "BDS 3,0", timing_ref=timing_ref)
            elif df in (17, 18) and raw_len == 14 and crc_clean:
                if raw[4] == 0xE2:
                    self._events.counters["tc28_ra"] += 1
                    self._apply_acas(ac, acas_decoder.decode_ra_payload(raw[4:11].hex()), now, "TC28/2", timing_ref=timing_ref)
                elif raw[4] == 0xE1:
                    identity = int.from_bytes(raw[5:7], "big") & 0x1FFF
                    if identity:
                        code = _nd.get("squawk") if _nd is not None else pms.squawk(f"{identity:013b}")
                        if code:
                            self._events.squawk(ac, code, now, "TC28/1", EMERGENCY_STATES[raw[5] >> 5],
                                                timing_ref=timing_ref)
            if df in (5, 21):
                code = _nd.get("squawk") if _nd is not None else pms.idcode(raw.hex().upper())
                if code:
                    self._events.squawk(ac, code, now, f"DF{df}", timing_ref=timing_ref)

        timing_iid: int | None = None
        arrival_us = timing_ref[1] if timing_ref is not None else None
        # On the clock of the message itself: a batch is far shorter than the time this is kept.
        wanted = (time.monotonic() if received_mono is None else received_mono) < self._timing_wanted_until
        if df == 11 and iid is not None:
            timing_iid = int(iid)
            if wanted:
                self._iid_events.append((now, self._timing_epoch, arrival_us, timing_iid, icao))
            # An older DF11 must not replace the newest attribution candidate.
            if timing_iid and arrival_us is not None:
                previous = self._last_iid_by_icao.get(icao)
                if previous is None or arrival_us >= previous[1]:
                    self._last_iid_by_icao[icao] = (timing_iid, arrival_us)
        if timing_ref is None:
            return None
        if wanted:
            if df in (4, 5):
                cached = self._last_iid_by_icao.get(icao)
                if cached is not None and 0 <= arrival_us - cached[1] < _DWELL_ATTRIBUTION_WINDOW_US:
                    timing_iid = cached[0]
            lat, _, range_nm, bearing_deg = _published_position(ac)
            position_age_s = None
            if lat is not None and ac.last_pos_ts > 0:
                position_age_s = _measurement_interval(timing_ref, ac._position_ref, now - ac.last_pos_ts)
                if position_age_s < 0:
                    position_age_s = bearing_deg = range_nm = None
            self._record_timing_event(
                timing_ref, df, raw_len, signal, icao, bearing_deg, range_nm, timing_iid, position_age_s,
                _plot_motion(ac, now, timing_ref),
            )

        if df in (4, 5, 20, 21) and (replies := self.individual_replies) is not None:
            replies.append((timing_ref[2], addr if _nd is not None else int(icao, 16)))
        if df == 11 and timing_iid:
            return (timing_ref[2], timing_iid, icao, raw_signal_to_dbfs(signal))
        return None

    def _apply_acas(self, ac: "Aircraft", result: dict | None, now: float, source: str,
                    *, timing_ref: _TimingRef | None = None) -> None:
        if result is None:
            self._events.counters["rejected_ra"] += 1
            return
        threat = self._sanitize_threat_icao(result.get("threat_icao"), ac.icao, now)
        self._events.advisory(ac, result, now, source, threat, timing_ref=timing_ref)

    def _sanitize_threat_icao(self, threat_icao: Optional[str], own_icao: str, now: float) -> Optional[str]:
        """Filter implausible DF16 threat ICAOs caused by uncorrectable bit errors.

        DF16 (and other AP/DP parity messages) do not carry an explicit ICAO field, so a
        single bit error can produce a plausible-looking but bogus 24-bit address.
        Keep threat ICAO only when it has at least one corroboration signal:
          - currently tracked locally, or
          - present in cached aircraft datasets (ADSBx/tar1090/hexdb).
        Also reject malformed/self/unallocated ICAO blocks.
        """
        if not threat_icao:
            return None

        code = threat_icao.upper()
        if not _ICAO_HEX_RE.fullmatch(code):
            return None
        if code == own_icao:
            return None
        if enrichment.db.get_country_by_icao(code) is None:
            return None

        seen_live = False
        thr = self._aircraft.get(code)
        if thr and (now - thr.last_seen) <= 120:
            seen_live = True

        known_cached = any((
            enrichment.db.get_adsbx_cached(code),
            enrichment.db.get_tar1090_cached(code),
            enrichment.db.get_hexdb_cached(code),
        ))

        if not (seen_live or known_cached):
            return None

        return code

    # ------------------------------------------------------------------
    # readsb JSON ingest path (INGEST_MODE=readsb or hybrid)
    # ------------------------------------------------------------------

    def _advance_readsb_squawk_snapshot(
        self, now: float, total: int, confirmed_restart: bool,
    ) -> bool:
        """Order dated squawk snapshots without inheriting cache-only epochs."""
        wall_high = now
        previous = self._readsb_squawk_snapshot
        if previous is not None:
            previous_wall, previous_total, wall_high = previous
            if now < previous_wall:
                # A backwards step needs an advancing counter or a large
                # producer reset corroborated by the two-snapshot check.
                if total <= previous_total and not (confirmed_restart and total * 4 < previous_total):
                    return False
                self._readsb_squawk_epoch += 1
            elif total < previous_total and now <= wall_high:
                # During the overlap after a rollback, even an unseen old
                # file may have a later wall. Neither it nor a tied wall is
                # enough to reset the trusted counter for the next report.
                return False
            # A restart beyond the prior high-water mark can use plain wall
            # order; it does not need to grant a new squawk epoch.
        self._readsb_squawk_snapshot = (now, total, max(now, wall_high))
        return True

    def update_from_json(
        self,
        aircraft_list: list[dict],
        now: float,
        total_messages: int,
        df_counts: dict | None = None,
        *,
        source_timestamp_known: bool = True,
    ) -> None:
        """Update aircraft state from a readsb aircraft.json payload.

        Called by readsb_ingest.py once per poll cycle (~1 s).  Processes the
        complete aircraft snapshot rather than individual Beast frames, so there
        is no per-message queue or decoder thread.  Per-second and per-minute
        stats are derived from the total_messages delta between polls.

        df_counts: optional per-DF message counts from airspy_adsb stats.json
        (e.g. {17: 5000, 11: 1000, ...}).  When provided, populates the live
        DF type breakdown chart on the receiver page.
        """
        with self._lock:
            self._update_from_json_locked(
                aircraft_list, now, total_messages, df_counts,
                source_timestamp_known=source_timestamp_known,
            )

    def _update_from_json_locked(
        self,
        aircraft_list: list[dict],
        now: float,
        total_messages: int,
        df_counts: dict | None = None,
        *,
        source_timestamp_known: bool = True,
    ) -> None:
        """Inner implementation — must be called with self._lock held."""

        # A backwards filesystem timestamp can be a clock correction or an
        # old snapshot. A strictly advancing readsb total is evidence that
        # the producer advanced, even when its wall clock stepped backwards.
        previous_wall = self._readsb_last_snapshot_wall
        previous_total = self._readsb_last_total
        backwards = previous_wall is not None and now < previous_wall
        snapshot_id = (now, total_messages)
        is_new_snapshot = snapshot_id != (previous_wall, previous_total)
        # After a backward correction, a replayed old file may have a larger
        # wall timestamp. A known prior snapshot cannot confirm a restart.
        if is_new_snapshot and snapshot_id in self._readsb_recent_snapshots:
            return
        confirmed_restart = False
        if backwards and total_messages <= previous_total:
            # readsb does not publish a producer epoch. A single old file
            # isn't evidence of a simultaneous restart and wall step. Require
            # a large reset, then a second, close, internally advancing file.
            # This deliberately does not treat small decreases as restarts
            # until ordinary wall chronology returns.
            if total_messages * 4 >= previous_total:
                return
            pending = self._readsb_restart_candidate
            self._readsb_restart_candidate = snapshot_id
            max_gap = max(5, 4 * config.READSB_POLL_INTERVAL_S)
            if pending is None or not (0 <= now - pending[0] <= max_gap and total_messages > pending[1]):
                return
            confirmed_restart = True
        if is_new_snapshot:
            self._readsb_recent_snapshots[snapshot_id] = None
            if len(self._readsb_recent_snapshots) > 120:
                self._readsb_recent_snapshots.popitem(last=False)
        self._readsb_restart_candidate = None
        self._readsb_last_snapshot_wall = now
        restarted = total_messages < self._readsb_last_total
        if backwards or restarted:
            self._readsb_epoch += 1
        # ── Message-count bookkeeping ──────────────────────────────────────
        if restarted:
            # The first poll after a readsb restart establishes every baseline
            # again, even for aircraft absent from this particular snapshot.
            self._readsb_msg_counts.clear()
        if self._readsb_last_total < 0:
            # First poll: readsb's cumulative count could be very large (millions).
            # Set baseline without generating a delta to avoid spiking msg_per_sec.
            self._readsb_last_total = total_messages
            delta = 0
        else:
            delta = max(0, total_messages - self._readsb_last_total)
            self._readsb_last_total = total_messages

        if config.INGEST_MODE != "hybrid":
            self._total += delta

            self._roll_sec_if_needed(now)
            start = self._readsb_last_time
            self._readsb_last_time = now
            self._rate_end = int(now)
            if delta:
                if start is None or start >= now:
                    self._add_rate(int(now), delta)
                else:
                    # Difference rounded cumulative shares to preserve every
                    # message, including across fractional snapshot boundaries.
                    first = max(int(start), self._cur_sec - 3659)
                    assigned = round(delta * max(0, first - start) / (now - start))
                    for sec in range(first, int(now) + 1):
                        through = round(delta * (min(now, sec + 1) - start) / (now - start))
                        self._add_rate(sec, through - assigned)
                        assigned = through
                self.receiver.last_message = now

        self._roll_today()

        fresh_json = config.INGEST_MODE == "readsb" and abs(time.time() - now) < 10
        if fresh_json and delta > 0:
            # Accepted snapshot order is already checked above. The Events
            # heartbeat uses current wall time and must follow a correction.
            self._events.last_message_ts = now
        squawk_snapshot = (
            fresh_json and is_new_snapshot
            and (not source_timestamp_known
                 or self._advance_readsb_squawk_snapshot(now, total_messages, confirmed_restart))
        )

        # ── Per-aircraft update ────────────────────────────────────────────
        real_icaos = {str(row.get("hex", "")).upper() for row in aircraft_list}
        for ac_data in aircraft_list:
            raw_icao = ac_data.get("hex", "")
            if not raw_icao:
                continue
            # TIS-B addresses carry a '~' prefix — strip it but still track them,
            # unless an aircraft really has that address: it is another one.
            if raw_icao.startswith("~") and raw_icao.lstrip("~").upper() in real_icaos:
                continue
            icao = raw_icao.lstrip("~").upper()
            if not _ICAO_HEX_RE.fullmatch(icao):
                continue

            ac = self._aircraft.get(icao)
            seen = ac_data.get("seen")
            messages = ac_data.get("messages")
            previous_readsb_seen = (ac._readsb_seen_ts
                                    if ac is not None and ac._readsb_epoch == self._readsb_epoch else None)
            if isinstance(seen, (float, int)) and math.isfinite(seen) and seen >= 0:
                seen_ts = now - seen
            elif (previous_readsb_seen is not None and messages is not None
                  and messages == self._readsb_msg_counts.get(icao)):
                seen_ts = previous_readsb_seen
            else:
                seen_ts = now
            if ac is None:
                ac = Aircraft(icao=icao, first_seen=seen_ts, last_seen=seen_ts,
                              sighting_count=self._sighting_counts.get(icao, 1))
                ac.country = enrichment.db.get_country_by_icao(icao)
                hexdb_cached = enrichment.db.get_hexdb_cached(icao)
                if hexdb_cached:
                    _apply_hexdb_data(ac, hexdb_cached)
                # Defer SQLite enrichment to _adsbx_task
                self._adsbx_queue.add(icao)
                self._aircraft[icao] = ac
                self._today_icaos.add(icao)

            ac._readsb_seen_ts = seen_ts if previous_readsb_seen is None else max(previous_readsb_seen, seen_ts)
            if ac._readsb_epoch != self._readsb_epoch and (
                config.INGEST_MODE == "readsb"
                or (config.INGEST_MODE == "hybrid" and ac._last_receipt_mono is None
                    and not (ac.msg_count or ac.forwarded_msg_count or ac.mlat_msg_count))
            ):
                # readsb supplies all recency for a JSON-only aircraft, even
                # in hybrid mode. Don't carry the earlier wall epoch forward.
                ac.last_seen = seen_ts
            else:
                ac.last_seen = max(ac.last_seen, seen_ts)
            ac._readsb_epoch = self._readsb_epoch

            # Callsign
            flight = ac_data.get("flight")
            if flight is not None:
                cs = flight.strip()
                if cs:
                    ac.callsign = cs

            alt_baro = ac_data.get("alt_baro")
            ac.on_ground = alt_baro == "ground"

            # Aircraft recency does not date readsb's cached barometric sample.
            # Keep a measured Beast value while it is reliable and fresh. A
            # newer snapshot that carries only cached data cannot prove its
            # altitude supersedes that measurement.
            beast_alt_fresh = (ac._alt_ts > 0 and _alt_baro_reliable(ac)
                               and now - ac._alt_ts <= config.ALT_FRESH_S)
            if (not beast_alt_fresh and seen_ts >= ac.last_alt_ts
                    and (previous_readsb_seen is None or seen_ts >= previous_readsb_seen)):
                if alt_baro == "ground":
                    ac.altitude = 0
                elif isinstance(alt_baro, (float, int)) and math.isfinite(alt_baro):
                    ac.altitude = int(alt_baro)
                else:
                    ac.altitude = None
                ac._altitude_cached_readsb = ac.altitude is not None
                ac.alt_reliable = _ALT_RELIABLE_PUBLISH if ac.altitude is not None else 0
                # The cached value cannot be paired with a previous Beast
                # timestamp for altitude age or subsequent rate validation.
                ac.last_alt_ts = ac._alt_ts = 0.0
                ac._alt_ref = None
                ac._alt_source = None
                ac._alt_radar_eligible = False

            # In hybrid, readsb may describe the same RF reception as Beast.
            # Keep its signal and delta available without touching the local window.
            rssi = ac_data.get("rssi")
            if rssi is not None:
                ac.readsb_signal = clamp_dbfs(float(rssi))
                if config.INGEST_MODE == "readsb":
                    ac.signal = ac.readsb_signal
                    ac.signal_raw = dbfs_to_raw_signal(ac.signal)
                    ac.signal_recent_raws.clear()
                    if ac.signal_raw:
                        self._cur_min_signals[ac.signal_raw] += 1

            # Per-aircraft message delta (readsb gives cumulative from its start)
            readsb_msgs = ac_data.get("messages")
            if readsb_msgs is not None:
                prev_msgs = self._readsb_msg_counts.get(icao, readsb_msgs)
                msg_delta = max(0, readsb_msgs - prev_msgs)
                self._readsb_msg_counts[icao] = readsb_msgs
                ac.readsb_msg_count += msg_delta
                if config.INGEST_MODE == "readsb":
                    ac.msg_count += msg_delta

            origin = _json_position_origin(ac_data)
            is_mlat = origin == "mlat"
            if is_mlat and not ac.mlat and config.INGEST_MODE == "readsb":
                self._mlat_total += 1
                self._cur_sec_mlat_count += 1
                self._cur_min_mlat_count += 1
            ac.mlat = is_mlat
            ac.mlat_source = None
            if origin == "adsb":
                ac.has_adsb = True

            # Position
            ac._position_ref = None
            ac._position_received_wall = None
            seen_pos = ac_data.get("seen_pos")
            valid_seen_pos = (
                isinstance(seen_pos, (int, float)) and not isinstance(seen_pos, bool)
                and math.isfinite(seen_pos) and seen_pos >= 0
            )
            ac._readsb_position_time_known = source_timestamp_known and valid_seen_pos
            lat = ac_data.get("lat")
            lon = ac_data.get("lon")
            if lat is not None and lon is not None:
                ac.position_origin = origin
                ac._pos_source = "mlat" if is_mlat else "readsb"
                ac.lat = lat
                ac.lon = lon
                ac.last_pos_ts = ac._position_wall_watermark = now - (seen_pos if valid_seen_pos else 0)
                if not is_mlat:
                    ac._own_pos_ts = ac.last_pos_ts
                if origin == "adsb" and is_new_snapshot:  # by its own time: the file read may be an old one
                    self._adsb_sent[icao] = max(self._adsb_sent.get(icao, -math.inf),
                                                time.monotonic() - max(0.0, time.time() - ac.last_pos_ts))
                self.receiver.current.position(ac, ac.last_pos_ts)
                # Trust readsb's CPR decode: set reliability to max
                ac.pos_reliable_odd  = _POS_RELIABLE_MAX
                ac.pos_reliable_even = _POS_RELIABLE_MAX
                ac.pos_global = True
                _update_range_bearing(ac)
            else:
                # readsb no longer has a position for this aircraft — withdraw
                # it so stale coordinates aren't published.
                ac.position_origin = "unknown"
                ac._pos_source = None
                ac.lat = None
                ac.lon = None
                ac.range_nm = None
                ac.bearing_deg = None
                ac.pos_reliable_odd  = 0.0
                ac.pos_reliable_even = 0.0
                ac.pos_global = False
                ac.pos_by_ref = False
                ac.last_pos_ts = ac._position_wall_watermark = 0

            # A JSON snapshot repeats cached values. Only count transitions or
            # independently timestamped advisories. Hybrid uses Beast for events.
            squawk = ac_data.get("squawk")
            emergency = ac_data.get("emergency")
            publish_emergency = (
                squawk_snapshot and 0 <= now - seen_ts <= 5
                if config.INGEST_MODE == "readsb" else emergency is not None
            )
            if fresh_json and 0 <= now - seen_ts <= 5:
                if squawk and (squawk != ac.squawk or emergency != ac.readsb_emergency):
                    # Only a dated producer snapshot with a fresh aircraft row
                    # can establish ordering across an accepted clock change.
                    epoch = (self._readsb_squawk_epoch if source_timestamp_known and
                             isinstance(seen, (int, float)) and not isinstance(seen, bool)
                             and 0 <= seen <= 5 else None)
                    if squawk_snapshot and self._events.squawk(
                            ac, squawk, now, "readsb", emergency, readsb_epoch=epoch):
                        ac.readsb_emergency = emergency
                    else:
                        publish_emergency = False
                ra = ac_data.get("acas_ra")
                if isinstance(ra, dict):
                    try:
                        stamp = float(ra.get("unix_timestamp", 0))
                    except (ValueError, TypeError):
                        stamp = 0
                    if stamp > ac.readsb_ra_ts and abs(now - stamp) < 10:
                        ac.readsb_ra_ts = stamp
                        self._apply_acas(ac, acas_decoder.decode_ra_payload(ra.get("bytes")), stamp, "readsb")
            elif squawk is not None and config.INGEST_MODE == "hybrid":
                # A cached code has no measurement clock. Use it only as a
                # display fallback when the live Beast report is absent or old.
                live_code = ac._event_reports.get("squawk")
                if ((live_code is None or now - live_code[0] > _EVENT_LOSS_TIMEOUT)
                        and ac._observe_field("squawk", seen_ts)):
                    ac.squawk = squawk

            if squawk is None and squawk_snapshot:
                # No longer shown, but the visit and any open event keep the last code.
                ac._field_times["squawk"] = (-math.inf, None)
            elif squawk is not None and squawk == ac.squawk and config.INGEST_MODE == "readsb":
                ac._field_times["squawk"], ac._field_receipts["squawk"] = (seen_ts, None), None

            # "category" is the ADS-B emitter category (A3), not type_category, the
            # ICAO type description (L2J) that comes from the type table.

            # EHS fields
            def _number(key):
                value = ac_data.get(key)
                return int(value) if value is not None else None

            tas, ias = _number("tas"), _number("ias")
            ac._set_from_json("airspeed_kts", tas if tas is not None else ias, seen_ts)
            if tas is not None or ias is not None:
                ac.airspeed_type = "TAS" if tas is not None else "IAS"
            ac._set_from_json("heading_deg", ac_data.get("mag_heading"), seen_ts)
            ac._set_from_json("vertical_rate_fpm", _number("baro_rate"), seen_ts)
            ac._set_from_json("mach", ac_data.get("mach"), seen_ts)
            ac._set_from_json("selected_alt", _number("nav_altitude_mcp"), seen_ts)

            # Enrichment from readsb --db-file / --db-file-lt (free lookups)
            r = ac_data.get("r")
            if r and not ac.registration:
                ac.registration = r

            t = ac_data.get("t")
            if t and not ac.type_code:
                ac.type_code = t
                _apply_type_info(ac, t)

            desc = ac_data.get("desc")
            if desc and not ac.type_full_name:
                ac.type_full_name = desc

            # Military/interesting from dbFlags bitfield (requires readsb --db-file)
            db_flags = ac_data.get("dbFlags")
            if db_flags is not None:
                ac.military = bool(db_flags & 1)

            if ac.military:
                self._today_mil_icaos.add(icao)

            # ── readsb-only fields ──────────────────────────────────────────
            # readsb drops a value from the row once it is out of date.
            def _take(key, attr, cast=None):
                v = ac_data.get(key)
                setattr(ac, attr, cast(v) if cast and v is not None else v)

            _take("alt_geom",          "alt_geom",         int)
            _take("gs",                "gs")
            _take("track",             "track")
            _take("track_rate",        "track_rate")
            _take("roll",              "roll")
            _take("true_heading",      "true_heading")
            _take("geom_rate",         "geom_rate",        int)
            if publish_emergency:
                ac.emergency = emergency
            _take("nav_qnh",           "nav_qnh")
            _take("nav_altitude_fms",  "nav_altitude_fms", int)
            _take("nav_heading",       "nav_heading")
            _take("nav_modes",         "nav_modes")
            _take("nic",               "nic",              int)
            _take("rc",                "rc",               int)
            _take("nac_p",             "nac_p",            int)
            _take("nac_v",             "nac_v",            int)
            _take("sil",               "sil",              int)
            _take("gva",               "gva",              int)
            _take("sda",               "sda",              int)
            _take("version",           "adsb_version",     int)
            _take("wd",                "wind_dir",         int)
            _take("ws",                "wind_speed",       int)
            _take("oat",               "oat",              int)
            _take("tat",               "tat",              int)

            if lat is not None and lon is not None and origin == "adsb":
                _record_adsb_position_sample(ac, ac.last_pos_ts)

        # ── DF type breakdown from airspy_adsb (optional) ─────────────────
        # airspy_adsb stats.json provides per-period DF counts that map directly
        # to the live message-type chart.  Use them to replace the current-minute
        # bucket so the receiver page shows a real breakdown.
        if isinstance(df_counts, dict) and df_counts:
            self._cur_min_df_counts = {int(k): int(v) for k, v in df_counts.items()}
