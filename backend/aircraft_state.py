"""
Thread-safe in-memory state for live aircraft and message-rate tracking.
"""

import math
import time
import threading
import logging
import re
from collections import deque, OrderedDict
from dataclasses import dataclass, field
from datetime import date
from enum import IntEnum
from typing import NamedTuple, Optional

import pyModeS as pms
from utils_geo import haversine_nm as _haversine_nm, bearing_deg as _bearing_deg
from pyModeS.decoder.bds import bds40 as _bds40, bds50 as _bds50, bds60 as _bds60

# Native C decode library (Phase 2 acceleration).  Falls back to pyModeS if
# libdecode.so has not been built.
try:
    import decode_cffi as _decode_cffi
    _decode_cffi._get_lib()          # trigger load / init now; raises on failure
    _NATIVE_DECODE = True
except Exception:
    _NATIVE_DECODE = False

import acas as acas_decoder
import config
import enrichment
from beast_clock import TICKS_PER_US, BeastClock
from db import INTERESTING_TYPE_CODES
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

# Beast timestamp value used by mlat-client for all synthesized positions.
# Bytes: FF 00 4D 4C 41 54  ("FF00" + "MLAT" in ASCII).
# Aggregators recognise this as non-real so they don't ingest MLAT positions as ADS-B.
# We use it as ground truth: any Beast frame with this timestamp is MLAT-derived,
# regardless of which TCP stream delivered it.
_MLAT_TS_MARKER: int = int.from_bytes(b'\xff\x00MLAT', 'big')  # 0xFF004D4C4154
_ICAO_HEX_RE = re.compile(r"^[0-9A-F]{6}$")
_ACAS_CONFIRM_WINDOW_S = 12
_ACAS_MIN_CONFIRM_FRAMES = 2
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

# ICAO filter — confirmed addresses from DF17/18 clean CRC.
# Address/Parity DFs (0/4/5/16/20/21) are only decoded if the ICAO
# appears here — prevents ghost aircraft from CRC-syndrome collisions.
_CONFIRMED_ICAO_MAX    = 20_000   # LRU cap (readsb: icaoFilterAdd)
_ICAO_FILTER_EXPIRY_S  = 60.0     # evict if not refreshed within 60 s (readsb: icaoFilterExpire)
_AP_DFS = frozenset({0, 4, 5, 16, 20, 21})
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
    beast_ts_us: int = 0  # Beast clock in µs when this position was decoded (0 if unknown)


def _alt_baro_reliable(ac: "Aircraft") -> bool:
    """Mirror of readsb altBaroReliable(): alt_reliable >= ALT_RELIABLE_PUBLISH."""
    return ac.alt_reliable >= _ALT_RELIABLE_PUBLISH


def _penalise_alt_reliable(ac: "Aircraft", good_crc: int = 0) -> None:
    """Decrement alt_reliable and invalidate source on floor breach."""
    ac.alt_reliable -= (good_crc + 1)
    if ac.alt_reliable <= 0:
        ac.alt_reliable = 0
        ac._alt_source = None


def _compute_vrate_window(ac: "Aircraft", now: float) -> tuple[float, float]:
    """Return (min_fpm, max_fpm) tolerance window from the freshest vrate reading.

    Prefers geometric vrate over baro when it is fresher; adds an age-based slop
    allowance so the window widens as the reading gets older.
    """
    geom_age_ms = (now - ac._vrate_geom_ts) * 1000 if ac._vrate_geom_fpm is not None else float('inf')
    baro_age_ms = (now - ac._vrate_baro_ts) * 1000 if ac._vrate_baro_fpm is not None else float('inf')
    if ac._vrate_geom_fpm is not None and geom_age_ms < baro_age_ms:
        vrate = ac._vrate_geom_fpm
        slop = min(_ALT_RATE_AGE_SLOP_MAX, int(geom_age_ms / 2))
    elif ac._vrate_baro_fpm is not None:
        vrate = ac._vrate_baro_fpm
        slop = min(_ALT_RATE_AGE_SLOP_MAX, int(baro_age_ms / 2))
    else:
        return _ALT_DEFAULT_MIN_FPM, _ALT_DEFAULT_MAX_FPM
    return vrate - _ALT_RATE_TOLERANCE_FPM - slop, vrate + _ALT_RATE_TOLERANCE_FPM + slop


def _accept_altitude(ac: "Aircraft", alt: int, source: "MsgSource",
                     crc_clean: bool, now: float) -> bool:
    """Update ac.altitude if alt passes the readsb-equivalent 8-layer filter.

    Maintains alt_reliable score (0..ALT_RELIABLE_MAX).  Altitude is only
    published in snapshots when alt_reliable >= ALT_RELIABLE_PUBLISH (2).
    Mirrors readsb updateAltitude() in track.c.
    """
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
    baro_age_s = (now - ac._alt_ts) if ac._alt_ts > 0 else _ALT_STALE_WINDOW_S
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
        _compute_vrate_window(ac, now)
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
        ac.last_alt_ts = now  # kept for snapshot last_alt_age / coverage gate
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


def _is_cpr_duplicate(ac: "Aircraft", raw: bytes, oe: int, now: float) -> bool:
    """Return True if an identical CPR frame has been seen within _CPR_DUP_WINDOW_S.

    Same raw bytes means the same transponder encoding was received more than once
    (e.g. reflected signal or two nearby feeders forwarding the same frame).
    Duplicate frames should not update CPR pairing or pos_reliable (readsb:
    cpr_duplicate_check in track.c).
    """
    cutoff = now - _CPR_DUP_WINDOW_S
    fresh = [(r, o, ts) for r, o, ts in ac._cpr_recent if ts >= cutoff]
    for r, o, _ in fresh:
        if r == raw and o == oe:
            ac._cpr_recent = fresh
            return True
    fresh.append((raw, oe, now))
    if len(fresh) > _CPR_DUP_CACHE_LEN:
        fresh.pop(0)
    ac._cpr_recent = fresh
    return False


def _cpr_reference(ac: "Aircraft", now: float) -> tuple[float | None, float | None]:
    """An airborne relative decode needs a reference within half a CPR cell."""
    if (ac.lat is not None and ac.lon is not None and 0 <= now - ac.last_pos_ts <= 180
            and (ac.pos_global or ac._pos_source == "mlat")):
        return ac.lat, ac.lon
    # At wider receiver ranges a single frame can denote multiple positions
    # in coverage. Wait for a paired solution rather than guessing the zone.
    if config.MAX_RANGE_NM <= 180:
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


def _aircraft_to_dict(ac: "Aircraft", now: float) -> tuple[dict, bool, bool]:
    """Serialise one Aircraft to a snapshot dict.

    Returns (entry_dict, has_pos, is_mlat) so the caller can accumulate
    live counters without calling _pos_reliable() a second time.
    """
    pub_lat, pub_lon, pub_range_nm, pub_bearing_deg = _published_position(ac)
    has_pos = pub_lat is not None  # _published_position already called _pos_reliable

    try:
        mlat_sources = {
            src: {
                "fixes":        len(buf),
                "spikes":       sum(ac.mlat_spike_counts.get(src, {}).values()),
                "spike_detail": dict(ac.mlat_spike_counts.get(src, {})),
                "median_residual": (
                    round(sorted(ac.mlat_residuals[src])[len(ac.mlat_residuals[src]) // 2], 3)
                    if src in ac.mlat_residuals and len(ac.mlat_residuals[src]) >= 3
                    else None
                ),
            }
            for src, buf in ac.mlat_fixes.items()
        }
    except RuntimeError:
        mlat_sources = {}

    entry = {
        "icao":              ac.icao,
        "callsign":          ac.callsign,
        "altitude":          ac.altitude if _alt_baro_reliable(ac) else None,
        "squawk":            ac.squawk,
        "signal":            ac.signal,
        "signal_raw":        ac.signal_raw,
        "msg_count":         ac.msg_count,
        "age":               round(now - ac.last_seen, 1),
        "registration":      ac.registration,
        "type_code":         ac.type_code,
        "type_desc":         ac.type_desc,
        "type_full_name":    ac.type_full_name,
        "type_category":     ac.type_category,
        "wtc":               ac.wtc,
        "military":          ac.military,
        "operator":          ac.operator,
        "country":           ac.country,
        "year":              ac.year,
        "manufacturer":      ac.manufacturer,
        "lat":               pub_lat,
        "lon":               pub_lon,
        "range_nm":          pub_range_nm,
        "bearing_deg":       pub_bearing_deg,
        "airspeed_kts":      ac.airspeed_kts,
        "airspeed_type":     ac.airspeed_type,
        "heading_deg":       ac.heading_deg,
        "vertical_rate_fpm": ac.vertical_rate_fpm,
        "mach":              ac.mach,
        "selected_alt":      ac.selected_alt,
        "interesting":       bool(ac.type_code and ac.type_code.upper() in INTERESTING_TYPE_CODES),
        "sighting_count":    ac.sighting_count,
        "mlat":              ac.mlat,
        "mlat_source":       ac.mlat_source,
        "mlat_msg_count":    ac.mlat_msg_count,
        "last_pos_age":      round(now - ac.last_pos_ts, 1) if ac.last_pos_ts > 0 else None,
        "last_alt_age":      round(now - ac.last_alt_ts, 1) if ac.last_alt_ts > 0 else None,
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
        "pos_confident":     has_pos,
        "pos_source":        ac._pos_source,
        "pos_rejected_count": ac.pos_rejected_count,
        # readsb-only fields (None when in Beast mode)
        "alt_geom":          ac.alt_geom,
        "gs":                ac.gs,
        "track":             ac.track,
        "track_rate":        ac.track_rate,
        "roll":              ac.roll,
        "true_heading":      ac.true_heading,
        "geom_rate":         ac.geom_rate,
        "emergency":         ac.emergency,
        "nav_qnh":           ac.nav_qnh,
        "nav_altitude_fms":  ac.nav_altitude_fms,
        "nav_heading":       ac.nav_heading,
        "nav_modes":         ac.nav_modes,
        "nic":               ac.nic,
        "rc":                ac.rc,
        "nac_p":             ac.nac_p,
        "nac_v":             ac.nac_v,
        "sil":               ac.sil,
        "gva":               ac.gva,
        "sda":               ac.sda,
        "adsb_version":      ac.adsb_version,
        "wind_dir":          ac.wind_dir,
        "wind_speed":        ac.wind_speed,
        "oat":               ac.oat,
        "tat":               ac.tat,
    }
    return entry, has_pos, ac.mlat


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


def _reset_cpr_state(ac: "Aircraft") -> None:
    """Clear CPR pairing state so the aircraft must re-establish from a fresh pair."""
    ac.pos_reliable_odd  = 0.0
    ac.pos_reliable_even = 0.0
    ac.cpr_even   = None
    ac.cpr_odd    = None
    ac.pos_global = False
    ac.pos_by_ref = False


def _apply_position_gate(ac: "Aircraft", lat: float, lon: float, now: float) -> bool:
    """Speed-gate and stale-timeout check for an incoming CPR position.

    Returns True if the position should be accepted, False if it should be
    discarded.  Mutates reliability scores and CPR state as a side effect.
    """
    # Stale timeout: bypass speed check; reset CPR state and begin fresh
    # (mirrors readsb POS_RELIABLE_TIMEOUT)
    if ac.last_pos_ts > 0 and (now - ac.last_pos_ts) > _POS_RELIABLE_RESET_TIMEOUT_S:
        _reset_cpr_state(ac)
        return True

    # No reference point yet — accept unconditionally
    if ac.lat is None or ac.lon is None or ac.last_pos_ts == 0:
        return True
    if not (ac.pos_global or ac.pos_by_ref):
        return True

    elapsed_s = now - ac.last_pos_ts
    if elapsed_s <= 0:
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
                          beast_ts_us: int = 0) -> None:
    """Write a validated ADS-B CPR position to the aircraft record.

    Applies a speed-check gate (readsb track.c speed_check) and maintains a
    soft reliability score (pos_reliable_odd/even).  A failed check penalises
    the score; when score reaches zero the CPR state is reset so the aircraft
    must re-establish position from a fresh even+odd pair.  lat/lon are still
    stored (needed as reference for local CPR decode) but suppressed in snapshot
    output until pos_reliable reaches _POS_RELIABLE_PUBLISH.
    """
    if pos_from_global and ac.pos_by_ref and not ac.pos_global:
        # Relative-only confidence cannot veto or promote a first paired fix.
        ac.pos_reliable_odd = ac.pos_reliable_even = 0.0
        ac.pos_by_ref = False
    if not _apply_position_gate(ac, lat, lon, now):
        return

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
    ac.last_pos_ts = now
    if pos_from_global:
        ac.pos_global = True
        ac.pos_by_ref = False
        ac._pos_source = "global_cpr"
    else:
        # A local update retains any established global anchor.
        ac.pos_by_ref = True
        ac._pos_source = "local_cpr"
    _update_range_bearing(ac)
    if ac.pos_global or config.MAX_RANGE_NM <= 180:
        _record_adsb_position_sample(ac, now, beast_ts_us)


def _record_adsb_position_sample(ac: "Aircraft", now: float, beast_ts_us: int = 0) -> None:
    """Append a compact ADS-B position sample for later sweep-time lookup."""
    if ac.lat is None or ac.lon is None:
        return
    history = ac.adsb_position_history
    if history:
        last = history[-1]
        if (
            now - last.ts < _ADSB_POSITION_MIN_SAMPLE_INTERVAL_S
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
        other = buf[-1]
        if now - other.ts > _MLAT_ALIGN_WINDOW:
            continue   # too stale for a meaningful comparison
        residual_nm = _haversine_nm(lat, lon, other.lat, other.lon)
        for s in (source, src):
            if s not in ac.mlat_residuals:
                ac.mlat_residuals[s] = deque(maxlen=_MLAT_RESIDUAL_MAXLEN)
            ac.mlat_residuals[s].append(residual_nm)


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


def _record_mlat_fix(ac: "Aircraft", source: str, lat: float, lon: float, now: float) -> None:
    """Buffer an MLAT fix, run spike detection, and write position.

    Phase A (MLAT_FUSION=none): last-write-wins, no behaviour change.
    Phase B (spike_filter / weighted): position write is gated on quality.
    """
    # Initialise per-source state on first fix from this source
    if source not in ac.mlat_fixes:
        ac.mlat_fixes[source]          = deque(maxlen=_MLAT_FIX_MAXLEN)
        ac.mlat_spike_counts[source]   = {}
        ac.mlat_fix_counts[source]     = 0
        ac.mlat_quality_scores[source] = 1.0

    buf      = ac.mlat_fixes[source]
    prev_ts  = ac.mlat_last_fix_ts.get(source)
    is_spike = False

    if prev_ts is not None and buf:
        if now < prev_ts:
            # Non-monotonic timestamp (strict: equal timestamps from same batch are not spikes)
            ac.mlat_spike_counts[source]["nonmonotonic"] = (
                ac.mlat_spike_counts[source].get("nonmonotonic", 0) + 1
            )
            is_spike = True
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

    # Cross-source residuals feed the scorecard regardless of fusion mode.
    if not is_spike:
        _compute_cross_source_residuals(ac, source, lat, lon, now)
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
        ac.mlat_residuals.pop(s, None)

    # Position write — gated by MLAT_FUSION mode
    if config.MLAT_FUSION == "none":
        # Phase A behaviour: always write, last-write-wins
        ac.lat = round(lat, 5)
        ac.lon = round(lon, 5)
        ac.last_pos_ts = now
        ac._pos_source = "mlat"
        _update_range_bearing(ac)
    elif config.MLAT_FUSION == "kalman":
        if not is_spike:
            quality = ac.mlat_quality_scores.get(source, 1.0)
            ks = ac.kalman_state
            if ks is None or (now - ks["ts"]) > 60.0:
                # First fix or aircraft was silent > 60 s — (re-)initialise
                _kalman_init(ac, lat, lon, now)
                ac.lat, ac.lon = round(lat, 5), round(lon, 5)
            else:
                estimate = _kalman_update_position(ac, lat, lon, now, quality)
                if estimate is None:
                    return
                lat_k, lon_k = estimate
                ac.lat, ac.lon = round(lat_k, 5), round(lon_k, 5)
            ac.last_pos_ts = now
            ac._pos_source = "mlat"
            _update_range_bearing(ac)
    else:
        pos = _select_output_position(ac, lat, lon, is_spike, now)
        if pos is not None:
            ac.lat = round(pos[0], 5)
            ac.lon = round(pos[1], 5)
            ac.last_pos_ts = now
            ac._pos_source = "mlat"
            _update_range_bearing(ac)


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
    callsign: Optional[str] = None
    altitude: Optional[int] = None
    squawk: Optional[str] = None
    signal: Optional[float] = None   # canonical readsb-style aircraft dBFS
    signal_raw: Optional[int] = None
    signal_recent_raws: deque[int] = field(default_factory=lambda: deque(maxlen=8), repr=False)
    msg_count: int = 0
    registration: Optional[str] = None
    type_code: Optional[str] = None
    type_desc: Optional[str] = None
    type_full_name: Optional[str] = None  # long name from icao_aircraft_types2
    type_category: Optional[str] = None   # desc code e.g. "L1J", "H1T"
    wtc: Optional[str] = None             # wake turbulence category: L/M/H/J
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
    cpr_even: Optional[tuple] = field(default=None, repr=False)   # (raw_msg, timestamp)
    cpr_odd:  Optional[tuple] = field(default=None, repr=False)
    mlat_cpr_even: dict = field(default_factory=dict, repr=False)  # source → (cpr_lat, cpr_lon, ts) or (raw, ts)
    mlat_cpr_odd:  dict = field(default_factory=dict, repr=False)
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
    # Rolling cache of recent CPR raw frames for duplicate detection.
    # Entries: (raw_hex, oe_flag, timestamp).  Bounded by _CPR_DUP_CACHE_LEN.
    _cpr_recent:         list  = field(default_factory=list, repr=False)
    # mlatForce: timestamp of last forced MLAT position accept (ADS-B→MLAT transition)
    _last_mlat_force_ts: float = field(default=0.0, repr=False)
    # Position source: "global_cpr", "local_cpr", or "mlat" — set on each accepted position
    _pos_source: Optional[str] = field(default=None, repr=False)
    # Count of positions rejected by the speed gate
    pos_rejected_count: int = field(default=0, repr=False)
    sighting_count: int = 1               # from aircraft_registry; 1 = unique (never seen before)
    max_altitude: Optional[int] = None    # highest altitude seen this visit
    # MLAT
    has_adsb: bool = False               # True once a DF17 WITHOUT the MLAT timestamp is seen
                                         # (guarantees a real ADS-B transponder; blocks MLAT tag)
    mlat: bool = False                    # True if position is MLAT-derived (timestamp-confirmed)
    mlat_source: Optional[str] = None    # name of the MLAT server that established the position
    mlat_msg_count: int = 0              # Beast frames with the MLAT timestamp marker
    last_pos_ts: float = 0.0             # unix ts of last accepted position update (snapshot)
    last_alt_ts: float = 0.0             # unix ts of last accepted altitude update (snapshot)
    # Altitude reliability score (readsb: alt_reliable / updateAltitude())
    alt_reliable:    int   = field(default=0,   repr=False)  # 0..ALT_RELIABLE_MAX
    _alt_ts:         float = field(default=0.0, repr=False)  # time of last baro_alt write
    _alt_source:     Optional["MsgSource"] = field(default=None, repr=False)
    # Vertical rate fields for the dynamic rate window (Layer 5 of altitude filter)
    _vrate_baro_fpm: Optional[int]   = field(default=None, repr=False)
    _vrate_geom_fpm: Optional[int]   = field(default=None, repr=False)
    _vrate_baro_ts:  float           = field(default=0.0,  repr=False)
    _vrate_geom_ts:  float           = field(default=0.0,  repr=False)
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
    # source → deque[float] — rolling inter-network position residuals in nm (Phase B)
    mlat_residuals:      dict = field(default_factory=dict)
    # Kalman filter state — populated on first MLAT fix when MLAT_FUSION=kalman
    # dict: {x, P, ref_lat, ref_lon, ts}  or None before first fix
    kalman_state:        Optional[dict] = None
    adsb_position_history: deque[AdsbPositionSample] = field(
        default_factory=lambda: deque(maxlen=_ADSB_POSITION_HISTORY_MAXLEN),
        repr=False,
    )

    # ── Fields available only from readsb JSON (None in Beast-only mode) ──────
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


def _decode_df17_18(
    ac: "Aircraft",
    df: int,
    raw: bytes,
    raw_len: int,
    _nd: "dict | None",
    crc_clean: bool,
    source: "MsgSource",
    mlat: bool,
    mlat_source: "Optional[str]",
    now: float,
    beast_ts_us: int = 0,
) -> None:
    """Decode callsign, altitude, and CPR position from a DF17/18 ADS-B frame.

    Supports both the native C decode path (_nd is not None) and the pyModeS
    fallback (_nd is None).  Mutates *ac* in place; no return value.
    """
    if _nd is not None:
        # ── Native C path ───────────────────────────────────────────────────
        nd_callsign    = _nd.get('callsign')
        nd_baro_alt    = _nd.get('baro_alt')
        nd_cpr_odd     = _nd.get('cpr_odd')
        nd_heading_type = _nd.get('heading_type')
        nd_heading     = _nd.get('heading')
        nd_ias         = _nd.get('ias')
        nd_tas         = _nd.get('tas')
        nd_mach        = _nd.get('mach')
        nd_baro_rate   = _nd.get('baro_rate')

        # Callsign (type codes 1-4)
        if nd_callsign:
            ac.callsign = nd_callsign.strip().rstrip('_')
            if ac.callsign and not ac.operator:
                op = enrichment.db.get_operator(ac.callsign[:3])
                if op:
                    ac.operator = op.get("n")
                    if not ac.country:
                        ac.country = op.get("c")

        # Altitude (type codes 9-18, 20-22)
        if nd_baro_alt is not None:
            _accept_altitude(ac, nd_baro_alt, source, crc_clean, now)

        # CPR position (type codes 9-22)
        if nd_cpr_odd is not None:
            _cpr_oe = 1 if nd_cpr_odd else 0
            if not _is_cpr_duplicate(ac, raw, _cpr_oe, now):
                _cpr_lat_int = _nd['cpr_lat']
                _cpr_lon_int = _nd['cpr_lon']
                # ADS-B and MLAT frames maintain independent CPR pairs to avoid
                # cross-source contamination that produces garbage positions.
                if mlat:
                    _msrc = mlat_source or "mlat"
                    if _cpr_oe == 0:
                        ac.mlat_cpr_even[_msrc] = (_cpr_lat_int, _cpr_lon_int, now)
                    else:
                        ac.mlat_cpr_odd[_msrc]  = (_cpr_lat_int, _cpr_lon_int, now)
                else:
                    if _cpr_oe == 0:
                        ac.cpr_even = (_cpr_lat_int, _cpr_lon_int, now)
                    else:
                        ac.cpr_odd  = (_cpr_lat_int, _cpr_lon_int, now)

                pos = None
                pos_from_global = False
                global_bad = False
                if (not mlat
                        and ac.cpr_even and ac.cpr_odd
                        and abs(ac.cpr_even[2] - ac.cpr_odd[2]) < 10):
                    pos = _decode_cffi.solve_cpr_airborne(
                        ac.cpr_even[0], ac.cpr_even[1],
                        ac.cpr_odd[0],  ac.cpr_odd[1],
                        _cpr_oe,
                    )
                    if pos is not None:
                        pos_from_global = True
                    elif ac.pos_global:
                        global_bad = True
                elif (mlat
                        and _msrc in ac.mlat_cpr_even and _msrc in ac.mlat_cpr_odd
                        and abs(ac.mlat_cpr_even[_msrc][2] - ac.mlat_cpr_odd[_msrc][2]) < 10):
                    pos = _decode_cffi.solve_cpr_airborne(
                        ac.mlat_cpr_even[_msrc][0], ac.mlat_cpr_even[_msrc][1],
                        ac.mlat_cpr_odd[_msrc][0],  ac.mlat_cpr_odd[_msrc][1],
                        _cpr_oe,
                    )
                    if pos is not None:
                        pos_from_global = True
                    elif ac.pos_global:
                        global_bad = True

                if not pos_from_global and not global_bad:
                    ref_lat, ref_lon = _cpr_reference(ac, now)
                    if ref_lat is not None and ref_lon is not None:
                        pos = _decode_cffi.solve_cpr_relative(
                            ref_lat, ref_lon, _cpr_lat_int, _cpr_lon_int, _cpr_oe,
                        )

                if pos:
                    lat, lon = pos
                    if -90 <= lat <= 90 and -180 <= lon <= 180:
                        if (config.RECEIVER_LAT is not None
                                and config.RECEIVER_LON is not None
                                and _haversine_nm(
                                    config.RECEIVER_LAT, config.RECEIVER_LON,
                                    lat, lon) > config.MAX_RANGE_NM):
                            pass
                        elif mlat:
                            if (ac.has_adsb
                                    and ac.lat is not None
                                    and now - ac._last_mlat_force_ts > _MLAT_FORCE_INTERVAL_S
                                    and _haversine_nm(ac.lat, ac.lon, lat, lon) > _MLAT_FORCE_DISTANCE_NM):
                                ac._last_mlat_force_ts = now
                                ac.pos_reliable_odd  = _POS_RELIABLE_PUBLISH
                                ac.pos_reliable_even = _POS_RELIABLE_PUBLISH
                            _record_mlat_fix(ac, mlat_source or "mlat", lat, lon, now)
                        elif not mlat and config.INGEST_MODE != "hybrid":
                            _accept_adsb_position(ac, lat, lon, pos_from_global, _cpr_oe == 1, now,
                                                  beast_ts_us=beast_ts_us)
    else:
        # ── pyModeS fallback ─────────────────────────────────────────────────
        raw_hex = raw.hex().upper()
        try:
            tc = pms.adsb.typecode(raw_hex)
        except Exception:
            return
        if tc is None:
            return

        # Identification (callsign)
        if 1 <= tc <= 4:
            try:
                cs = pms.adsb.callsign(raw_hex)
                if cs:
                    ac.callsign = cs.strip().rstrip('_')
                    if ac.callsign and not ac.operator:
                        op = enrichment.db.get_operator(ac.callsign[:3])
                        if op:
                            ac.operator = op.get("n")
                            if not ac.country:
                                ac.country = op.get("c")
            except Exception:
                pass

        # Airborne position — altitude + CPR lat/lon
        elif 9 <= tc <= 18 or 20 <= tc <= 22:
            try:
                alt = pms.adsb.altitude(raw_hex)
                if alt is not None:
                    _accept_altitude(ac, int(alt), source, crc_clean, now)
            except Exception:
                pass
            try:
                oe = pms.adsb.oe_flag(raw_hex)
                if not _is_cpr_duplicate(ac, raw, oe, now):
                    if mlat:
                        _msrc = mlat_source or "mlat"
                        if oe == 0:
                            ac.mlat_cpr_even[_msrc] = (raw_hex, now)
                        else:
                            ac.mlat_cpr_odd[_msrc] = (raw_hex, now)
                    else:
                        if oe == 0:
                            ac.cpr_even = (raw_hex, now)
                        else:
                            ac.cpr_odd = (raw_hex, now)

                    pos = None
                    pos_from_global = False
                    global_bad = False
                    if (not mlat
                            and ac.cpr_even and ac.cpr_odd
                            and abs(ac.cpr_even[1] - ac.cpr_odd[1]) < 10):
                        pos = pms.adsb.position(
                            ac.cpr_even[0], ac.cpr_odd[0],
                            ac.cpr_even[1], ac.cpr_odd[1],
                        )
                        if pos is not None:
                            pos_from_global = True
                        elif ac.pos_global:
                            global_bad = True
                    elif (mlat
                            and _msrc in ac.mlat_cpr_even and _msrc in ac.mlat_cpr_odd
                            and abs(ac.mlat_cpr_even[_msrc][1] - ac.mlat_cpr_odd[_msrc][1]) < 10):
                        pos = pms.adsb.position(
                            ac.mlat_cpr_even[_msrc][0], ac.mlat_cpr_odd[_msrc][0],
                            ac.mlat_cpr_even[_msrc][1], ac.mlat_cpr_odd[_msrc][1],
                        )
                        if pos is not None:
                            pos_from_global = True
                        elif ac.pos_global:
                            global_bad = True

                    if not pos_from_global and not global_bad:
                        ref_lat, ref_lon = _cpr_reference(ac, now)
                        if ref_lat is not None and ref_lon is not None:
                            pos = pms.adsb.position_with_ref(raw_hex, ref_lat, ref_lon)

                    if pos:
                        lat, lon = pos
                        if -90 <= lat <= 90 and -180 <= lon <= 180:
                            if (config.RECEIVER_LAT is not None
                                    and config.RECEIVER_LON is not None
                                    and _haversine_nm(
                                        config.RECEIVER_LAT, config.RECEIVER_LON,
                                        lat, lon) > config.MAX_RANGE_NM):
                                pass
                            elif mlat:
                                if (ac.has_adsb
                                        and ac.lat is not None
                                        and now - ac._last_mlat_force_ts > _MLAT_FORCE_INTERVAL_S
                                        and _haversine_nm(ac.lat, ac.lon, lat, lon) > _MLAT_FORCE_DISTANCE_NM):
                                    ac._last_mlat_force_ts = now
                                    ac.pos_reliable_odd  = _POS_RELIABLE_PUBLISH
                                    ac.pos_reliable_even = _POS_RELIABLE_PUBLISH
                                _record_mlat_fix(ac, mlat_source or "mlat", lat, lon, now)
                            elif not mlat and config.INGEST_MODE != "hybrid":
                                _accept_adsb_position(ac, lat, lon, pos_from_global, oe == 1, now,
                                                      beast_ts_us=beast_ts_us)
            except Exception:
                pass


def _decode_ehs(
    ac: "Aircraft",
    raw: bytes,
    _nd: "dict | None",
    mlat: bool,
    now: float,
) -> None:
    """Apply EHS (Enhanced Surveillance) BDS 4.0/5.0/6.0 data from a DF20/21 frame.

    Supports both native C (_nd is not None) and pyModeS fallback paths.
    Mutates *ac* in place; no return value.
    """
    if _nd is not None:
        nd_tas              = _nd.get('tas')
        nd_heading_type     = _nd.get('heading_type')
        nd_heading          = _nd.get('heading')
        nd_ias              = _nd.get('ias')
        nd_mach             = _nd.get('mach')
        nd_baro_rate        = _nd.get('baro_rate')
        nd_nav_altitude_mcp = _nd.get('nav_altitude_mcp')

        # BDS 4.0: selected altitude
        if not mlat and nd_nav_altitude_mcp is not None:
            ac.selected_alt = nd_nav_altitude_mcp

        # BDS 5.0: TAS + ground track
        if nd_tas is not None:
            ac.airspeed_kts  = nd_tas
            ac.airspeed_type = "TAS"
        # heading_type 1 = HEADING_GROUND_TRACK (BDS 5.0)
        if nd_heading_type == 1 and nd_heading is not None:
            ac.heading_deg = round(float(nd_heading), 1)

        # BDS 6.0: IAS + Mach + magnetic heading + baro vertical rate
        if nd_ias is not None:
            ac.airspeed_kts  = nd_ias
            ac.airspeed_type = "IAS"
        if nd_mach is not None:
            ac.mach = round(float(nd_mach), 3)
        # heading_type 3 = HEADING_MAGNETIC (BDS 6.0)
        if nd_heading_type == 3 and nd_heading is not None:
            ac.heading_deg = round(float(nd_heading), 1)
        if not mlat and nd_baro_rate is not None:
            ac.vertical_rate_fpm = nd_baro_rate
            ac._vrate_baro_fpm   = nd_baro_rate
            ac._vrate_baro_ts    = now
    else:
        # pyModeS EHS fallback — BDS register detection + field extraction
        raw_hex = raw.hex().upper()
        if _bds40.is40(raw):
            if not mlat:
                try:
                    sel = pms.commb.selalt40mcp(raw_hex)
                    if sel is not None:
                        ac.selected_alt = int(sel)
                except Exception:
                    pass

        elif _bds50.is50(raw):
            try:
                tas = pms.commb.tas50(raw_hex)
                if tas is not None:
                    ac.airspeed_kts  = int(round(tas))
                    ac.airspeed_type = "TAS"
            except Exception:
                pass
            try:
                trk = pms.commb.trk50(raw_hex)
                if trk is not None:
                    ac.heading_deg = round(float(trk), 1)
            except Exception:
                pass

        elif _bds60.is60(raw):
            try:
                ias = pms.commb.ias60(raw_hex)
                if ias is not None:
                    ac.airspeed_kts  = int(round(ias))
                    ac.airspeed_type = "IAS"
            except Exception:
                pass
            try:
                mach = pms.commb.mach60(raw_hex)
                if mach is not None:
                    ac.mach = round(float(mach), 3)
            except Exception:
                pass
            try:
                hdg = pms.commb.hdg60(raw_hex)
                if hdg is not None:
                    ac.heading_deg = round(float(hdg), 1)
            except Exception:
                pass
            if not mlat:
                try:
                    vr = pms.commb.vr60baro(raw_hex)
                    if vr is not None:
                        ac.vertical_rate_fpm = int(round(vr))
                        ac._vrate_baro_fpm   = int(round(vr))
                        ac._vrate_baro_ts    = now
                except Exception:
                    pass


class AircraftState:
    def __init__(self, aircraft_timeout: int = 60):
        self._timeout = aircraft_timeout
        self._lock = threading.Lock()
        self._aircraft: dict[str, Aircraft] = {}

        # Per-second counters (rolling 60-second window for current rate)
        self._sec_counts: deque[tuple[int, int]] = deque(maxlen=60)
        self._cur_sec: int = int(time.time())
        self._cur_sec_count: int = 0

        # Per-minute stats (rolling 60-minute window for chart)
        # Each entry: (minute, msg_min, msg_max, msg_mean, ac_total, ac_civil, ac_military,
        #              sig_avg, sig_min, sig_max)
        self._min_stats: deque[tuple] = deque(maxlen=60)
        self._cur_min: int = int(time.time() // 60)
        self._cur_min_sec_counts: list[int] = []
        self._cur_min_signals: list[int] = []        # Beast RSSI bytes seen this minute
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

        # ACAS event queue: drained by main._db_writer() every minute
        self._pending_acas_events: deque[dict] = deque(maxlen=500)
        self._last_acas_ts: dict[str, tuple[float, str]] = {}  # icao → (ts, ra_desc)
        # Require repeated matching DF16 RA frames before persisting an event;
        # suppresses single-frame parity/noise artefacts.
        self._acas_candidates: dict[str, tuple[str, float, int]] = {}  # icao -> (signature, ts, count)

        # Unique aircraft seen today (resets at midnight; seeded from DB on startup)
        self._today_date: str = date.today().isoformat()
        self._today_ordinal: int = date.today().toordinal()
        self._today_icaos: set[str] = set()
        self._today_mil_icaos: set[str] = set()

        # sighting_count seed from DB (icao -> count); bounded LRU so long-tail
        # historical ICAOs are evicted rather than accumulating indefinitely
        self._sighting_counts: OrderedDict[str, int] = OrderedDict()

        # Confirmed-ICAO filter (equivalent to readsb icao_filter.c).
        # Populated from DF17/18 (clean CRC, authoritative ICAO).
        # Address/Parity DFs (0/4/5/16/20/21) are only decoded if the ICAO
        # appears here — prevents ghost aircraft from CRC-syndrome collisions.
        # Value is the last-seen timestamp for expiry pruning.
        self._confirmed_icaos: OrderedDict[str, float] = OrderedDict()

        # History deque cache for get_snapshot() — the completed-minute deques only
        # change once per minute, so we rebuild the list copies at most 1×/min instead
        # of 60×/min (once per second).
        self._snapshot_history_minute: int = -1
        self._snapshot_history_cache: tuple | None = None  # (rate_list, df_list, mlat_list)

        # DF11 interrogator identifier events:
        # (wall_ts, timing_epoch, arrival_us, iid, icao)
        # wall_ts is used for long-window counts/last-seen; timing_epoch+arrival_us
        # are used for the high-frequency timing-lane view.
        self._iid_events: deque[tuple[float, int, int | None, int, str]] = deque(maxlen=50_000)

        # IID recency cache for DF4/5 attribution: icao → (iid, arrival_us).
        # Updated on every DF11; used to attribute DF4/5 in the same or previous dwell.
        self._last_iid_by_icao: dict[str, tuple[int, float]] = {}

        # High-frequency message timing buffer for the timing page/stream.
        # Stores
        # (seq, arrival_us, df, msg_len, signal_dbfs, source_class, icao, bearing_deg, range_nm, iid)
        # for primary-stream Beast messages.
        # At 4000 msg/s (dense European airspace) × 15s = 60,000 entries.
        # Needs to cover timing_window_s (up to 10 s) + render holdback (0.65 s) + margin.
        self._timing_events: deque[tuple[int, int, int, int, float | None, int, str, float | None, float | None, int | None]] = deque(maxlen=60_000)
        # Aligned with _timing_events so other timing consumers retain the
        # existing ten-field tuples without copying them on every read.
        self._timing_position_ages: deque[float | None] = deque(maxlen=self._timing_events.maxlen)
        self._timing_seq: int = 0
        # The only place the receiver's counter is unwrapped; the radar events
        # returned by process_message() carry its time.
        self._beast_clock = BeastClock()
        self._timing_last_arrival_us: int = 0
        self._timing_last_wall_monotonic: float = time.monotonic()
        self._timing_epoch: int = 0

        # readsb ingest tracking — not used in Beast mode
        # Cumulative message total from the last aircraft.json poll (for delta computation).
        # Initialised to -1 so the first poll is detected and its delta suppressed
        # (readsb's cumulative count could be millions at startup — without this the
        # first poll floods _cur_sec_count and spikes msg_per_sec for 60 seconds).
        self._readsb_last_total: int = -1
        # Per-aircraft readsb cumulative message counts (for per-session delta tracking)
        self._readsb_msg_counts: dict[str, int] = {}
        self._native_batch_decoder = None
        if _NATIVE_DECODE:
            try:
                self._native_batch_decoder = _decode_cffi.DecodeBatcher()
            except Exception:
                self._native_batch_decoder = None

    # ------------------------------------------------------------------
    # Public API
    # ------------------------------------------------------------------

    def _predecode_native_message(self, raw: bytes, signal: int) -> dict | None:
        """Run the native parser outside the state lock when available."""
        if not _NATIVE_DECODE:
            return None
        try:
            return _decode_cffi.decode_message(raw, signal)
        except Exception:
            return None

    def _predecode_native_batch(self, messages: list[tuple[bytes, int, int]]) -> list[dict | None]:
        """Run native parser for a decoder batch when the batch API is available."""
        if not _NATIVE_DECODE:
            return [None] * len(messages)
        try:
            if self._native_batch_decoder is not None:
                return self._native_batch_decoder.decode_batch(messages)
        except Exception:
            pass
        return [
            self._predecode_native_message(raw, signal)
            for raw, signal, _timestamp in messages
        ]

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
        timestamp: int = msg.get("timestamp", 0)
        now = time.time()

        stream_name = mlat_source

        # Timestamp-based MLAT detection: definitive regardless of stream.
        if timestamp == _MLAT_TS_MARKER:
            # Synthesized MLAT frame — keep the supplied source name, or fall back
            # to "mlat" for frames detected on the regular stream via timestamp only.
            if mlat_source is None:
                mlat_source = "mlat"
        else:
            # Real timestamp → genuine ADS-B (or Mode-S without position).
            # Clear any stream-level MLAT hint: the mlat-client forwards real ADS-B
            # frames with their original timestamps, so stream origin is not reliable.
            mlat_source = None

        mlat = mlat_source is not None
        t0 = time.perf_counter()
        native_decoded = self._predecode_native_message(raw, signal)
        t_predecoded = time.perf_counter()
        with self._lock:
            t_locked = time.perf_counter()
            # Beast/MLAT ingest owns the live total/rate counters in both beast
            # and hybrid modes. In hybrid, readsb JSON still supplies aircraft
            # state, but its aggregate messages field can lag or differ from the
            # raw Beast stream and should not drive the live page counters.
            if config.INGEST_MODE != "readsb":
                self._total += 1
                if mlat:
                    self._mlat_total += 1
                self._tick(now, mlat=mlat)
            elif mlat:
                self._mlat_total += 1
                self._tick(now, mlat=True)
            radar_event = self._decode(
                raw,
                signal,
                now,
                timestamp,
                mlat=mlat,
                mlat_source=mlat_source,
                stream_name=stream_name,
                native_decoded=native_decoded,
            )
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

    def process_messages_batch(self, batch: list[tuple[dict, "Optional[str]"]]) -> list[tuple[int, int, str, float | None]]:
        """Process a batch of decoded Beast messages under a single lock acquisition.

        Reduces per-message lock acquire/release overhead and GIL context-switch
        frequency compared to calling process_message() for each message individually.
        All messages share one timestamp (now) — at typical batch sizes the staleness
        is <5 ms, which is negligible for rate counters and position freshness gates.
        """
        if not batch:
            return []
        now = time.time()
        radar_events: list[tuple[int, int, str, float | None]] = []

        # MLAT detection is pure computation — run outside the lock.
        processed: list[tuple[bytes, int, int, bool, "Optional[str]", "Optional[str]", dict | None]] = []
        predecode_inputs: list[tuple[bytes, int, int]] = []
        metadata: list[tuple[bytes, int, int, bool, "Optional[str]", "Optional[str]"]] = []
        t0 = time.perf_counter()
        t_cpu0 = time.thread_time()
        t_predecode_cpu0 = time.thread_time()
        for msg, mlat_source in batch:
            raw: bytes = msg["raw"]
            signal: int = msg.get("signal", 0)
            timestamp: int = msg.get("timestamp", 0)
            stream_name = mlat_source
            if timestamp == _MLAT_TS_MARKER:
                if mlat_source is None:
                    mlat_source = "mlat"
            else:
                mlat_source = None
            predecode_inputs.append((raw, signal, timestamp))
            metadata.append((raw, signal, timestamp, mlat_source is not None, mlat_source, stream_name))
        native_decoded_batch = self._predecode_native_batch(predecode_inputs)
        processed = [
            (*meta, native_decoded)
            for meta, native_decoded in zip(metadata, native_decoded_batch)
        ]
        if not processed:
            return []

        t_predecoded = time.perf_counter()
        predecode_cpu_s = time.thread_time() - t_predecode_cpu0
        with self._lock:
            t_locked = time.perf_counter()
            t_apply_cpu0 = time.thread_time()
            for raw, signal, timestamp, mlat, mlat_source, stream_name, native_decoded in processed:
                # Beast/MLAT ingest owns the live total/rate counters in both
                # beast and hybrid modes; readsb-only mode still derives totals
                # from aircraft.json deltas.
                if config.INGEST_MODE != "readsb":
                    self._total += 1
                    if mlat:
                        self._mlat_total += 1
                    self._tick(now, mlat=mlat)
                elif mlat:
                    self._mlat_total += 1
                    self._tick(now, mlat=True)
                radar_event = self._decode(
                    raw,
                    signal,
                    now,
                    timestamp,
                    mlat=mlat,
                    mlat_source=mlat_source,
                    stream_name=stream_name,
                    native_decoded=native_decoded,
                )
                if radar_event is not None:
                    radar_events.append(radar_event)
            t_applied = time.perf_counter()
            apply_cpu_s = time.thread_time() - t_apply_cpu0
        t_done = time.perf_counter()
        total_cpu_s = time.thread_time() - t_cpu0

        # Record per-message averages so timing deques remain comparable with
        # single-message path (lock_wait is shared across the batch).
        n = len(processed)
        per_total = (t_done - t0) / n
        per_predecode = (t_predecoded - t0) / n
        per_wait = (t_locked - t_predecoded) / n
        per_decode = (t_done - t_locked) / n
        for _ in range(n):
            msg_timings.append(per_total)
            predecode_timings.append(per_predecode)
            lock_wait_timings.append(per_wait)
            decode_timings.append(per_decode)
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

    # ── DF11 interrogator helpers ────────────────────────────────────────────

    def get_timing_events(self, since_seq: int, limit: int | None = None) -> list[tuple[int, int, int, int, float | None, int, str, float | None, float | None, int | None]]:
        """Return widened timing-event tuples with seq > since_seq.

        Caller supplies the sequence id of the last event it received so only new
        events are returned, keeping response sizes small (~200 msg / 100 ms poll).
        Iterate newest-first under the state lock and stop as soon as the caller's
        last seen sequence is reached, so the hot websocket path does not rescan
        the full timing deque on every tick.
        """
        with self._lock:
            if self._timing_events and since_seq > self._timing_events[-1][0]:
                since_seq = 0

            events: list[tuple[int, int, int, int, float | None, int, str, float | None, float | None, int | None]] = []
            for event in reversed(self._timing_events):
                if event[0] <= since_seq:
                    break
                events.append(event)
                if limit is not None and len(events) >= limit:
                    break

        events.reverse()
        return events

    def get_message_field_batch(self, since_seq: int, epoch: int | None, limit: int) -> tuple[int, int, int, int, list]:
        """Read clock, epoch, cursor, gap and event-time position ages atomically."""
        with self._lock:
            if (epoch is not None and epoch != self._timing_epoch) or since_seq > self._timing_seq:
                since_seq = 0
            events = []
            for event, age in zip(reversed(self._timing_events), reversed(self._timing_position_ages)):
                if event[0] <= since_seq or len(events) >= limit:
                    break
                events.append((*event, age))
            now_us, epoch, seq = self.get_timing_now_us(), self._timing_epoch, self._timing_seq
        events.reverse()
        skipped = events[0][0] - since_seq - 1 if since_seq and events else 0
        return now_us, epoch, seq, skipped, events

    def get_timing_now_us(self) -> int:
        """Estimate current Beast-relative time from the last primary-stream frame."""
        now_mono = time.monotonic()
        delta_us = max(0, int((now_mono - self._timing_last_wall_monotonic) * 1_000_000))
        return self._timing_last_arrival_us + delta_us

    def get_timing_window_events(self, window_us: int, since_seq: int = 0, epoch: int | None = None) -> tuple[int, int, int, list]:
        """Read the event window, Beast clock, epoch, and sequence atomically."""
        with self._lock:
            now_us = self.get_timing_now_us()
            cutoff_us = max(0, now_us - window_us)
            if epoch != self._timing_epoch or since_seq > self._timing_seq:
                since_seq = 0
            events = []
            for event in reversed(self._timing_events):
                if event[0] <= since_seq:
                    break
                if event[1] >= cutoff_us:
                    events.append(event)
            events.reverse()
            return now_us, self._timing_epoch, self._timing_seq, events

    def get_recent_timing_window(self, window_us: int) -> tuple[int, list[tuple[int, int, int, float | None, int, str, float | None, float | None, int | None]]]:
        """Return recent widened timing events without the sequence id."""
        with self._lock:
            now_mono = time.monotonic()
            delta_us = max(0, int((now_mono - self._timing_last_wall_monotonic) * 1_000_000))
            now_us = self._timing_last_arrival_us + delta_us
            cutoff_us = max(0, now_us - window_us)
            recent: list[tuple[int, int, int, float | None, int, str, float | None, float | None, int | None]] = []
            for _seq, arrival_us, df, msg_len, signal_dbfs, source_class, icao, bearing_deg, range_nm, iid in reversed(self._timing_events):
                if arrival_us < cutoff_us:
                    break
                recent.append((arrival_us, df, msg_len, signal_dbfs, source_class, icao, bearing_deg, range_nm, iid))
        recent.reverse()
        return now_us, recent

    def get_iid_timeline(self, window_s: float = 10.0) -> tuple[int, dict[int, dict]]:
        """Return per-IID DF11 data within the current Beast-time window.

        Returns (now_us, {iid: {arrivals_us: [int], latest_icao: str}}).
        Only events from the current Beast timing epoch are included so stream
        resets do not mix incompatible relative clocks in one lane view.
        """
        with self._lock:
            current_epoch = self._timing_epoch
            now_mono = time.monotonic()
            delta_us = max(0, int((now_mono - self._timing_last_wall_monotonic) * 1_000_000))
            now_us = self._timing_last_arrival_us + delta_us
            cutoff_us = max(0, now_us - int(window_s * 1_000_000))
            timeline: dict[int, dict] = {}
            for _wall_ts, epoch, arrival_us, iid, icao in reversed(self._iid_events):
                if epoch != current_epoch or arrival_us is None:
                    continue
                if arrival_us < cutoff_us:
                    break
                if iid not in timeline:
                    timeline[iid] = {"arrivals_us": [], "latest_icao": icao}
                timeline[iid]["arrivals_us"].append(arrival_us)
                if icao and not timeline[iid]["latest_icao"]:
                    timeline[iid]["latest_icao"] = icao
        for entry in timeline.values():
            entry["arrivals_us"].reverse()
        return now_us, timeline

    def get_iid_activity(self, window_s: float = 600.0) -> dict[int, dict]:
        """Return per-IID activity within the last window_s seconds.

        Shape: {iid: {"count": int, "last_seen": float, "latest_icao": str}}.
        Snapshot under the state lock so concurrent decoder-thread appends do not
        mutate the deque during iteration.
        """
        cutoff = time.time() - window_s
        with self._lock:
            iid_events = tuple(self._iid_events)
        activity: dict[int, dict] = {}
        for ts, _epoch, _arrival_us, iid, icao in iid_events:
            if ts < cutoff:
                continue
            entry = activity.get(iid)
            if entry is None:
                activity[iid] = {"count": 1, "last_seen": ts, "latest_icao": icao or ""}
                continue
            entry["count"] += 1
            if ts >= entry["last_seen"]:
                entry["last_seen"] = ts
                if icao:
                    entry["latest_icao"] = icao
        return activity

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
        now = time.time()
        expired = []
        with self._lock:
            stale = [icao for icao, ac in self._aircraft.items()
                     if now - ac.last_seen > self._timeout]
            for icao in stale:
                expired.append(self._aircraft.pop(icao))
                # Remove auxiliary ICAO-keyed state so it does not accumulate
                # indefinitely as aircraft churn through the tracked set.
                self._last_iid_by_icao.pop(icao, None)
                self._acas_candidates.pop(icao, None)
                self._last_acas_ts.pop(icao, None)
                self._readsb_msg_counts.pop(icao, None)

            # Prune ICAO filter: evict entries not refreshed within expiry window.
            # Mirrors readsb icaoFilterExpire() which runs every ~60 s.
            icao_cutoff = now - _ICAO_FILTER_EXPIRY_S
            stale_icaos = [k for k, ts in self._confirmed_icaos.items()
                           if ts < icao_cutoff]
            for k in stale_icaos:
                del self._confirmed_icaos[k]

            # TTL sweep of ACAS dicts catches entries for ICAOs that were never
            # tracked (ACAS message before aircraft object was created, or aircraft
            # that slipped through between expiry cycles).
            acas_cutoff = now - 120.0  # 4× ACAS_CONFIRM_WINDOW_S; safe beyond any dedup window
            stale_cands = [k for k, v in self._acas_candidates.items() if v[1] < acas_cutoff]
            for k in stale_cands:
                del self._acas_candidates[k]
            stale_last = [k for k, v in self._last_acas_ts.items() if v[0] < acas_cutoff]
            for k in stale_last:
                del self._last_acas_ts[k]

            # 60-minute pos_reliable timeout: aircraft silent for an hour gets
            # reliability reset so the next position must re-establish trust.
            for ac in self._aircraft.values():
                if (ac.pos_reliable_odd != 0.0 or ac.pos_reliable_even != 0.0):
                    if ac.last_pos_ts > 0 and (now - ac.last_pos_ts) > _POS_RELIABLE_RESET_TIMEOUT_S:
                        ac.pos_reliable_odd  = 0.0
                        ac.pos_reliable_even = 0.0
        return expired

    def get_aux_dict_sizes(self) -> dict:
        """Return sizes of auxiliary ICAO-keyed dicts for observability."""
        with self._lock:
            return {
                "aircraft":            len(self._aircraft),
                "last_iid_by_icao":    len(self._last_iid_by_icao),
                "acas_candidates":     len(self._acas_candidates),
                "last_acas_ts":        len(self._last_acas_ts),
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

    def pop_acas_events(self) -> list[dict]:
        """Return and clear all pending ACAS events (called every minute by db writer)."""
        with self._lock:
            evts = list(self._pending_acas_events)
            self._pending_acas_events.clear()
            return evts

    def get_aircraft_live(self, icao: str) -> dict | None:
        """Return a point-in-time snapshot of a single aircraft, or None if not tracked."""
        now = time.time()
        with self._lock:
            ac = self._aircraft.get(icao)
            if ac is None:
                return None
            pub_lat, pub_lon, pub_range_nm, pub_bearing_deg = _published_position(ac)
            return {
                "icao":          ac.icao,
                "callsign":      ac.callsign,
                "altitude":      ac.altitude if _alt_baro_reliable(ac) else None,
                "squawk":        ac.squawk,
                "signal":        ac.signal,
                "signal_raw":    ac.signal_raw,
                "msg_count":     ac.msg_count,
                "age":           round(now - ac.last_seen, 1),
                "registration":  ac.registration,
                "type_code":     ac.type_code,
                "type_desc":     ac.type_desc,
                "type_full_name": ac.type_full_name,
                "type_category": ac.type_category,
                "wtc":           ac.wtc,
                "military":      ac.military,
                "operator":      ac.operator,
                "country":       ac.country,
                "year":          ac.year,
                "manufacturer":  ac.manufacturer,
                "lat":              pub_lat,
                "lon":              pub_lon,
                "range_nm":         pub_range_nm,
                "bearing_deg":      pub_bearing_deg,
                "airspeed_kts":     ac.airspeed_kts,
                "airspeed_type":    ac.airspeed_type,
                "heading_deg":      ac.heading_deg,
                "vertical_rate_fpm": ac.vertical_rate_fpm,
                "mach":             ac.mach,
                "selected_alt":       ac.selected_alt,
                "sighting_count":  ac.sighting_count,
                "mlat":            ac.mlat,
                "mlat_source":       ac.mlat_source,
                "mlat_msg_count":    ac.mlat_msg_count,
                "pos_global":        ac.pos_global,
                "pos_reliable_odd":  ac.pos_reliable_odd,
                "pos_reliable_even": ac.pos_reliable_even,
                "pos_confident":     _pos_reliable(ac),
                "last_pos_age":    round(now - ac.last_pos_ts, 1) if ac.last_pos_ts > 0 else None,
                "last_alt_age":    round(now - ac.last_alt_ts, 1) if ac.last_alt_ts > 0 else None,
                "acas_ra_active":     ac.acas_ra_ts is not None and (now - ac.acas_ra_ts) < 60,
                "acas_ra_desc":       ac.acas_ra_desc,
                "acas_ra_corrective": ac.acas_ra_corrective,
                "acas_threat_icao":   ac.acas_threat_icao,
                "acas_sensitivity":   ac.acas_sensitivity,
                # readsb-only fields (None in Beast-only mode)
                "alt_geom":          ac.alt_geom,
                "gs":                ac.gs,
                "track":             ac.track,
                "track_rate":        ac.track_rate,
                "roll":              ac.roll,
                "true_heading":      ac.true_heading,
                "geom_rate":         ac.geom_rate,
                "emergency":         ac.emergency,
                "nav_qnh":           ac.nav_qnh,
                "nav_altitude_fms":  ac.nav_altitude_fms,
                "nav_heading":       ac.nav_heading,
                "nav_modes":         ac.nav_modes,
                "nic":               ac.nic,
                "rc":                ac.rc,
                "nac_p":             ac.nac_p,
                "nac_v":             ac.nac_v,
                "sil":               ac.sil,
                "gva":               ac.gva,
                "sda":               ac.sda,
                "adsb_version":      ac.adsb_version,
                "wind_dir":          ac.wind_dir,
                "wind_speed":        ac.wind_speed,
                "oat":               ac.oat,
                "tat":               ac.tat,
            }

    def get_aircraft_position_history(self, icao: str, window_s: float = _ADSB_POSITION_HISTORY_MAX_AGE_S) -> list[dict]:
        """Return recent ADS-B position samples for one aircraft."""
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
                }
                for sample in ac.adsb_position_history
                if sample.ts >= cutoff
            ]

    def get_position_histories_bulk(
        self, icaos: set[str], window_s: float = 300.0
    ) -> dict[str, list[tuple]]:
        """Return recent position samples for the specified ICAOs in one lock acquisition.

        Returns {icao: [(beast_ts_us, ts, lat, lon, gs, track), ...]} sorted oldest-first.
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

    def get_positions_snapshot(self) -> list[dict]:
        """Return a lightweight list of current positions for all aircraft.

        Only copies the scalar fields needed to feed the radar position
        tracker.  Holds _lock only for the brief O(N) scalar scan — far cheaper
        than get_snapshot() which builds full per-aircraft dicts.
        """
        now = time.time()
        with self._lock:
            result = []
            for ac in self._aircraft.values():
                if ac.lat is not None and ac.lon is not None:
                    result.append({
                        "icao": ac.icao,
                        "lat": ac.lat,
                        "lon": ac.lon,
                        "altitude": ac.altitude if _alt_baro_reliable(ac) else None,
                        "gs": ac.gs,
                        "track": ac.track,
                        "last_pos_ts": ac.last_pos_ts if ac.last_pos_ts else None,
                        "last_pos_age": round(now - ac.last_pos_ts, 1) if ac.last_pos_ts > 0 else None,
                        "pos_confident": _pos_reliable(ac),
                    })
            return result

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
    })

    def get_snapshot(self, mode: str = "full") -> dict:
        now = time.time()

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
            # Scalar counters
            total_messages = self._total
            mlat_total     = self._mlat_total
            unique_today         = len(self._today_icaos)
            unique_today_military = len(self._today_mil_icaos)
            adsbx_qsize    = len(self._adsbx_queue)
            hexdb_qsize    = len(self._hexdb_queue)

            # Rate data — small bounded deque slices
            sec_slice      = list(self._sec_counts)[-10:]
            mlat_sec_slice = list(self._mlat_sec_counts)[-10:]
            cur_min_secs   = list(self._cur_min_sec_counts)
            cur_min_sigs   = list(self._cur_min_signals)
            cur_min        = self._cur_min
            cur_min_df     = dict(self._cur_min_df_counts)
            cur_min_mlat   = self._cur_min_mlat_count

            # History cache — rebuilt at most once per minute
            if self._snapshot_history_minute != self._cur_min or self._snapshot_history_cache is None:
                self._snapshot_history_cache = (
                    list(self._min_stats),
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

        msg_per_sec  = round(sum(c for _, c in sec_slice)      / max(len(sec_slice), 1),      1)
        mlat_per_sec = round(sum(c for _, c in mlat_sec_slice) / max(len(mlat_sec_slice), 1), 1)

        if cur_min_secs:
            cur_mn = min(cur_min_secs)
            cur_mx = max(cur_min_secs)
            cur_me = round(sum(cur_min_secs) / len(cur_min_secs), 1)
        else:
            cur_mn = cur_mx = cur_me = 0.0

        cur_sig_avg = round(sum(cur_min_sigs) / len(cur_min_sigs), 1) if cur_min_sigs else None

        cur_mil = cur_with_pos = cur_mlat_pos = mlat_aircraft_count = 0
        aircraft_list = []

        for ac in aircraft_refs:
            entry, has_pos, is_mlat = _aircraft_to_dict(ac, now)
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

        rate_history = hist_min_stats + [cur_stats]
        df_history   = hist_df_stats  + [(cur_min, cur_min_df)]
        mlat_history = hist_mlat_counts + [(cur_min, cur_min_mlat)]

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

        return {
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

    def _roll_sec_if_needed(self, now: float) -> None:
        """Rotate the current-second bucket if the wall-clock second has advanced."""
        sec = int(now)
        if sec != self._cur_sec:
            self._sec_counts.append((self._cur_sec, self._cur_sec_count))
            self._mlat_sec_counts.append((self._cur_sec, self._cur_sec_mlat_count))
            self._cur_min_sec_counts.append(self._cur_sec_count)
            self._cur_sec = sec
            self._cur_sec_count = 0
            self._cur_sec_mlat_count = 0

    def _roll_minute_if_needed(self, now: float) -> None:
        """Flush accumulated per-minute stats when the wall-clock minute advances."""
        minute = int(now // 60)
        if minute != self._cur_min:
            secs = self._cur_min_sec_counts
            if secs:
                mn, mx, me = min(secs), max(secs), round(sum(secs) / len(secs), 1)
            else:
                mn = mx = me = 0.0
            total = len(self._aircraft)
            mil = sum(1 for ac in self._aircraft.values() if ac.military)
            with_pos = sum(1 for ac in self._aircraft.values() if _pos_reliable(ac))
            mlat_pos = sum(1 for ac in self._aircraft.values() if ac.mlat and _pos_reliable(ac))
            sigs = self._cur_min_signals
            sig_avg = round(sum(sigs) / len(sigs), 1) if sigs else None
            sig_min = min(sigs) if sigs else None
            sig_max = max(sigs) if sigs else None
            self._min_stats.append(
                (self._cur_min, mn, mx, me, total, total - mil, mil,
                 sig_avg, sig_min, sig_max, with_pos, mlat_pos)
            )
            self._min_df_stats.append((self._cur_min, dict(self._cur_min_df_counts)))
            self._min_mlat_counts.append((self._cur_min, self._cur_min_mlat_count))
            self._cur_min = minute
            self._cur_min_sec_counts = []
            self._cur_min_signals = []
            self._cur_min_df_counts = {}
            self._cur_min_mlat_count = 0

    def _tick(self, now: float, mlat: bool = False) -> None:
        self._roll_sec_if_needed(now)
        self._cur_sec_count += 1
        if mlat:
            self._cur_sec_mlat_count += 1
        self._roll_minute_if_needed(now)
        if mlat:
            self._cur_min_mlat_count += 1

    def _classify_timing_source(self, df: int) -> int:
        """Return a compact source classification for high-frequency timing events."""
        if df == 17:
            return int(MsgSource.ADSB)
        if df == 18:
            return int(MsgSource.ADSR)
        if df == 11:
            return int(MsgSource.MODE_S_CHECKED)
        if df in _AP_DFS:
            return int(MsgSource.MODE_S)
        return int(MsgSource.INVALID)

    def _timing_arrival_ref(
        self,
        timestamp: int,
        stream_name: Optional[str],
    ) -> tuple[int, int, int] | None:
        """Return (epoch, time in us, time in ticks) for a primary-stream message.

        MLAT marker frames and auxiliary MLAT-side streams are excluded because
        their timestamps are not in the same receiver clock domain. Zero means
        the source had no timestamp, and would look like a restart.
        """
        if stream_name is not None or timestamp in (0, _MLAT_TS_MARKER):
            return None

        now_mono = time.monotonic()
        clock = self._beast_clock
        ticks = clock.read(int(timestamp), now_mono)
        if clock.epoch != self._timing_epoch:
            # Receiver restart: the page starts its window again.
            self._timing_events.clear()
            self._timing_position_ages.clear()
            self._timing_seq = 0
            self._timing_epoch = clock.epoch
        arrival_us = ticks // TICKS_PER_US
        self._timing_last_arrival_us = arrival_us
        self._timing_last_wall_monotonic = now_mono
        return self._timing_epoch, arrival_us, ticks

    def _record_timing_event(
        self,
        timing_ref: tuple[int, int, int] | None,
        df: int,
        raw_len: int,
        signal: int,
        icao: str,
        bearing_deg: float | None,
        range_nm: float | None,
        iid: int | None,
        position_age_s: float | None = None,
    ) -> tuple[int, int] | None:
        """Append a self-contained recent-message timing event for the primary stream."""
        if timing_ref is None:
            return None
        timing_epoch, arrival_us, _ticks = timing_ref
        self._timing_seq += 1
        self._timing_events.append((
            self._timing_seq,
            arrival_us,
            df,
            raw_len,
            raw_signal_to_dbfs(signal),
            self._classify_timing_source(df),
            icao,
            bearing_deg,
            range_nm,
            iid,
        ))
        self._timing_position_ages.append(position_age_s)
        return timing_epoch, arrival_us

    def _decode(self, raw: bytes, signal: int, now: float, timestamp: int,
                mlat: bool = False, mlat_source: Optional[str] = None,
                stream_name: Optional[str] = None,
                native_decoded: dict | None = None) -> tuple[int, int, str, float | None] | None:
        raw_len = len(raw)
        if raw_len < 7:          # Too short to contain an ICAO address
            return None
        raw_hex: str | None = None

        def _raw_hex() -> str:
            nonlocal raw_hex
            if raw_hex is None:
                raw_hex = raw.hex().upper()
            return raw_hex

        # ── Native C decode path ─────────────────────────────────────────────
        # decode_cffi.decode_message() handles CRC check, ICAO extraction, and
        # all field decoding in one call.  The C library applies DF-field
        # correction (Modes.fixDF=1) and CRC bit correction (Modes.nfix_crc=1)
        # exactly as readsb does, so _try_fix_df17 is no longer needed.
        if _NATIVE_DECODE:
            msg_bytes = raw
            _nd = native_decoded if native_decoded is not None else _decode_cffi.decode_message(msg_bytes, signal)
            if _nd is None:
                return None   # bad CRC or unknown DF — discard

            df = _nd['df']
            timing_ref = self._timing_arrival_ref(timestamp, stream_name)
            # correctedbits>0 covers both DF-field and CRC-bit corrections.
            # Treat corrected DF17 frames as lower-confidence (crc_clean=False).
            df17_corrected = (df == 17 and _nd['correctedbits'] > 0)

            icao: Optional[str] = None
            crc_clean = False
            source = MsgSource.INVALID

            addr = _nd.get('addr')
            if addr:
                icao = f"{addr:06X}"

            if df in (17, 18):
                crc_clean = (_nd['correctedbits'] == 0) and not df17_corrected
                if icao:
                    self._confirmed_icaos[icao] = now
                    self._confirmed_icaos.move_to_end(icao)
                    if len(self._confirmed_icaos) > _CONFIRMED_ICAO_MAX:
                        self._confirmed_icaos.popitem(last=False)
                source = MsgSource.ADSR if df == 18 else MsgSource.ADSB
            elif df == 11:
                source = MsgSource.MODE_S_CHECKED
                # Record IID for interrogator tracking (native path only)
                timing_epoch, arrival_us = timing_ref[:2] if timing_ref is not None else (self._timing_epoch, None)
                self._iid_events.append((now, timing_epoch, arrival_us, int(_nd.get('iid', 0)), icao or ''))
            elif df in _AP_DFS:
                if not icao or icao not in self._confirmed_icaos:
                    return None
                self._confirmed_icaos[icao] = now
                self._confirmed_icaos.move_to_end(icao)
                source = MsgSource.MODE_S
        else:
            # ── pyModeS fallback (used when libdecode.so is not available) ───
            _nd = None
            try:
                df = pms.df(_raw_hex())
            except Exception:
                return None

            timing_ref = self._timing_arrival_ref(timestamp, stream_name)

            # DF17 type fixup
            df17_corrected = False
            if raw_len == 14 and df != 17:
                fixed = _try_fix_df17(raw)
                if fixed is not None:
                    raw = fixed
                    raw_len = len(raw)
                    raw_hex = None
                    df = 17
                    df17_corrected = True

            icao: Optional[str] = None
            crc_clean = False
            source = MsgSource.INVALID
            try:
                if df in (17, 18):
                    raw_hex_value = _raw_hex()
                    crc_residual = pms.crc(raw_hex_value)
                    crc_clean = (crc_residual == 0) and not df17_corrected
                    icao = pms.icao(raw_hex_value)
                    if icao:
                        icao_up = icao.upper()
                        self._confirmed_icaos[icao_up] = now
                        self._confirmed_icaos.move_to_end(icao_up)
                        if len(self._confirmed_icaos) > _CONFIRMED_ICAO_MAX:
                            self._confirmed_icaos.popitem(last=False)
                        icao = icao_up
                        source = MsgSource.ADSR if df == 18 else MsgSource.ADSB
                elif df == 11:
                    icao = pms.icao(_raw_hex())
                    if icao:
                        icao = icao.upper()
                    source = MsgSource.MODE_S_CHECKED
                elif df in _AP_DFS:
                    icao = pms.icao(_raw_hex())
                    if not icao or icao.upper() not in self._confirmed_icaos:
                        return None
                    icao_up = icao.upper()
                    self._confirmed_icaos[icao_up] = now
                    self._confirmed_icaos.move_to_end(icao_up)
                    icao = icao_up
                    source = MsgSource.MODE_S
            except Exception:
                pass

        if not icao:
            return None
        icao = icao.upper()
        # MLAT-timestamp frame overrides source classification
        if mlat:
            source = MsgSource.MLAT

        # --- Update or create aircraft record ---
        if icao not in self._aircraft:
            ac = Aircraft(icao=icao, sighting_count=self._sighting_counts.get(icao, 1))

            # Fast in-memory lookups only — no SQLite I/O on the decode thread.
            # get_country_by_icao: binary search; get_hexdb_cached: LRU lookup.
            ac.country = enrichment.db.get_country_by_icao(icao)
            hexdb_cached = enrichment.db.get_hexdb_cached(icao)
            if hexdb_cached:
                _apply_hexdb_data(ac, hexdb_cached)

            # ADSBx enrichment (SQLite) is deferred to _adsbx_task so the decode
            # thread is never blocked on I/O.
            self._adsbx_queue.add(icao)

            self._aircraft[icao] = ac

        ac = self._aircraft[icao]
        ac.last_seen = now
        ac.msg_count += 1
        raw_signal = clamp_raw_signal(signal)
        ac.signal_raw = raw_signal
        if raw_signal is not None:
            ac.signal_recent_raws.append(raw_signal)
            ac.signal = average_raw_signals_to_dbfs(ac.signal_recent_raws)
        if mlat:
            # MLAT-timestamp frame.  Only tag if we haven't confirmed a real ADS-B
            # transponder: some clients stamp ALL forwarded messages (including genuine
            # ADS-B DF17) with the MLAT marker.  has_adsb (set below by non-MLAT DF17)
            # acts as the tiebreak.
            if not ac.has_adsb:
                ac.mlat = True
                # Prefer a named server source over the auto-detected "mlat" label.
                if mlat_source != "mlat" or ac.mlat_source is None:
                    ac.mlat_source = mlat_source
            ac.mlat_msg_count += 1
        elif df == 17:
            # Non-MLAT-timestamp DF17 = genuine ADS-B transponder.  This is the only
            # frame type we can be sure is NOT an MLAT injection (synthesized MLAT
            # frames always carry the MLAT timestamp; real transponders never do).
            ac.has_adsb = True
            ac.mlat = False
            ac.mlat_source = None

        # Track unique aircraft seen today; reset sets at midnight.
        # Use ordinal day to avoid constructing an ISO date string on every message.
        today_ordinal = date.today().toordinal()
        if today_ordinal != self._today_ordinal:
            self._today_ordinal = today_ordinal
            self._today_date = date.fromordinal(today_ordinal).isoformat()
            self._today_icaos.clear()
            self._today_mil_icaos.clear()
        if icao not in self._today_icaos:
            self._today_icaos.add(icao)
            if ac.military:
                self._today_mil_icaos.add(icao)
        elif ac.military and icao not in self._today_mil_icaos:
            self._today_mil_icaos.add(icao)

        # Accumulate per-minute signal and DF stats
        if signal is not None:
            self._cur_min_signals.append(clamp_raw_signal(signal))
        self._cur_min_df_counts[df] = self._cur_min_df_counts.get(df, 0) + 1

        # --- Decode ADS-B (DF 17 and DF 18) ---
        # DF17: Extended Squitter with true 24-bit CRC — highest integrity source.
        # DF18: TIS-B / ADS-R rebroadcast — same message structure, same altitude quality.
        if df in (17, 18) and raw_len == 14:
            _decode_df17_18(ac, df, raw, raw_len, _nd, crc_clean, source, mlat, mlat_source, now,
                            beast_ts_us=timestamp // 12)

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
                        alt = pms.altcode(_raw_hex())
                    if alt is not None:
                        _accept_altitude(ac, int(alt), MsgSource.MODE_S, False, now)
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
                        alt = pms.altcode(_raw_hex())
                    if alt is not None:
                        _accept_altitude(ac, int(alt), MsgSource.MODE_S, False, now)
                except Exception:
                    pass

            _decode_ehs(ac, raw, _nd, mlat, now)

        # --- DF16: Long Air-Air Surveillance (ACAS RA in MV field) ---
        # Altitude from DF16 is intentionally not used — DF16 is an ACAS air-to-air
        # message and its parity is unreliable for altitude extraction.
        elif df == 16 and raw_len == 14:
            try:
                result = acas_decoder.decode_df16_mv(_raw_hex())
                if result and result.get("ara_active"):
                    self._apply_acas(ac, result, now)
            except Exception:
                pass

        # --- DF0: Short Air-Air Surveillance (sensitivity level only) ---
        elif df == 0 and raw_len == 7:
            try:
                sl = acas_decoder.decode_df0_sensitivity(_raw_hex())
                if sl is not None:
                    ac.acas_sensitivity = sl
            except Exception:
                pass

        # --- Squawk from identity reply (DF 5 / DF 21) ---
        if df in (5, 21):
            try:
                if _nd is not None:
                    sq = _nd.get('squawk')
                else:
                    sq = pms.idcode(_raw_hex())
                if sq:
                    ac.squawk = sq
            except Exception:
                pass

        _pub_lat, _pub_lon, range_nm, bearing_deg = _published_position(ac)
        _timing_arrival = timing_ref[1] if timing_ref is not None else None
        if _nd is not None and df == 11 and _nd.get('iid') is not None:
            timing_iid: int | None = int(_nd.get('iid', 0))
            # Cache IID so DF4/5 in the same or next dwell can be attributed
            if timing_iid and icao and _timing_arrival is not None:
                self._last_iid_by_icao[icao] = (timing_iid, _timing_arrival)
        elif df in (4, 5) and icao:
            _cached = self._last_iid_by_icao.get(icao)
            if (
                _cached is not None
                and _timing_arrival is not None
                and _timing_arrival - _cached[1] < _DWELL_ATTRIBUTION_WINDOW_US
            ):
                timing_iid = _cached[0]
            else:
                timing_iid = None
        else:
            timing_iid = None
        position_age_s = max(0.0, now - ac.last_pos_ts) if _pub_lat is not None and ac.last_pos_ts > 0 else None
        self._record_timing_event(timing_ref, df, raw_len, signal, icao, bearing_deg, range_nm, timing_iid, position_age_s)

        if df == 11 and timing_iid not in (None, 0) and timing_ref is not None:
            return (timing_ref[2], timing_iid, icao, raw_signal_to_dbfs(signal))
        return None

    def _apply_acas(self, ac: "Aircraft", result: dict, now: float) -> None:
        """Apply a decoded ACAS RA to the aircraft and enqueue a DB event.
        Deduplicates: events within 30s with the same description are skipped.

        DF16 air-air messages are AP/DP parity protected, so occasional one-off bit
        errors can appear as false RA activations. Persist only after repeated matching
        frames in a short window.
        """
        ra_desc = result["ra_description"]
        threat_icao = self._sanitize_threat_icao(result.get("threat_icao"), ac.icao, now)

        sig = self._acas_signature(result, threat_icao)
        prev = self._acas_candidates.get(ac.icao)
        if prev and prev[0] == sig and (now - prev[1]) <= _ACAS_CONFIRM_WINDOW_S:
            confirm_count = prev[2] + 1
        else:
            confirm_count = 1
        self._acas_candidates[ac.icao] = (sig, now, confirm_count)

        if confirm_count < _ACAS_MIN_CONFIRM_FRAMES:
            return

        # Only update live badge fields once confirmation threshold is met
        ac.acas_ra_desc       = ra_desc
        ac.acas_ra_corrective = result.get("ra_corrective", False)
        ac.acas_threat_icao   = threat_icao
        if result.get("sensitivity_level") is not None:
            ac.acas_sensitivity = result["sensitivity_level"]
        ac.acas_ra_ts = now

        last = self._last_acas_ts.get(ac.icao)
        if last and (now - last[0]) < 30 and last[1] == ra_desc:
            return  # duplicate

        self._last_acas_ts[ac.icao] = (now, ra_desc)

        if config.DEBUG_ENRICHMENT >= 1:
            log.info(
                "[acas]   %-8s  %-35s  tti=%d  threat=%-8s  alt=%-8s  sl=%s%s",
                ac.icao,
                ra_desc,
                result.get("tti", 0),
                threat_icao or "—",
                f"{ac.altitude}ft" if ac.altitude is not None else "?",
                result.get("sensitivity_level") if result.get("sensitivity_level") is not None else "?",
                "  MTE" if result.get("mte") else "",
            )

        self._pending_acas_events.append({
            "ts":              int(now),
            "icao":            ac.icao,
            "ra_description":  ra_desc,
            "ra_corrective":   int(result.get("ra_corrective", False)),
            "ra_sense":        result.get("ra_sense"),
            "ara_bits":        result.get("ara_bits"),
            "rac_bits":        result.get("rac_bits"),
            "rat":             int(result.get("rat", False)),
            "mte":             int(result.get("mte", False)),
            "tti":             result.get("tti", 0),
            "threat_icao":     threat_icao,
            "threat_alt":      result.get("threat_alt"),
            "threat_range_nm": result.get("threat_range_nm"),
            "threat_bearing_deg": result.get("threat_bearing_deg"),
            "sensitivity_level":  result.get("sensitivity_level"),
            "altitude":        ac.altitude,
        })

    def _acas_signature(self, result: dict, threat_icao: Optional[str]) -> str:
        """Return a compact signature used to corroborate repeated RA frames."""
        return "|".join((
            str(result.get("ara_bits") or ""),
            str(result.get("rac_bits") or ""),
            str(int(result.get("rat", False))),
            str(int(result.get("mte", False))),
            str(result.get("tti", 0)),
            threat_icao or "",
        ))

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
            enrichment.db.get_adsbx(code),
            enrichment.db.get_tar1090_cached(code),
            enrichment.db.get_hexdb_cached(code),
        ))

        if not (seen_live or known_cached):
            return None

        return code

    # ------------------------------------------------------------------
    # readsb JSON ingest path (INGEST_MODE=readsb or hybrid)
    # ------------------------------------------------------------------

    def update_from_json(
        self,
        aircraft_list: list[dict],
        now: float,
        total_messages: int,
        df_counts: dict | None = None,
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
            self._update_from_json_locked(aircraft_list, now, total_messages, df_counts)

    def _update_from_json_locked(
        self,
        aircraft_list: list[dict],
        now: float,
        total_messages: int,
        df_counts: dict | None = None,
    ) -> None:
        """Inner implementation — must be called with self._lock held."""

        # ── Message-count bookkeeping ──────────────────────────────────────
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

            # Accumulate per-second count (as a batch delta); roll second and minute buckets.
            self._roll_sec_if_needed(now)
            self._cur_sec_count += delta
        self._roll_minute_if_needed(now)

        # Midnight rollover (mirrors process_message path)
        today = date.today().isoformat()
        if today != self._today_date:
            self._today_date = today
            self._today_icaos.clear()
            self._today_mil_icaos.clear()

        # ── Per-aircraft update ────────────────────────────────────────────
        for ac_data in aircraft_list:
            raw_icao = ac_data.get("hex", "")
            if not raw_icao:
                continue
            # TIS-B addresses carry a '~' prefix — strip it but still track them
            icao = raw_icao.lstrip("~").upper()
            if not _ICAO_HEX_RE.fullmatch(icao):
                continue

            is_new = icao not in self._aircraft
            if is_new:
                ac = Aircraft(icao=icao, sighting_count=self._sighting_counts.get(icao, 1))
                ac.country = enrichment.db.get_country_by_icao(icao)
                hexdb_cached = enrichment.db.get_hexdb_cached(icao)
                if hexdb_cached:
                    _apply_hexdb_data(ac, hexdb_cached)
                # Defer SQLite enrichment to _adsbx_task
                self._adsbx_queue.add(icao)
                self._aircraft[icao] = ac
                self._today_icaos.add(icao)

            ac = self._aircraft[icao]
            ac.last_seen = now

            # Callsign
            flight = ac_data.get("flight")
            if flight is not None:
                cs = flight.strip()
                if cs:
                    ac.callsign = cs

            # Altitude — readsb encodes "ground" as the string "ground".
            # readsb has already validated the altitude, so set alt_reliable
            # to the publish threshold so it isn't suppressed in get_snapshot().
            alt_baro = ac_data.get("alt_baro")
            if alt_baro == "ground":
                ac.altitude = 0
                ac.alt_reliable = _ALT_RELIABLE_PUBLISH
                ac.last_alt_ts = now
            elif isinstance(alt_baro, (int, float)):
                ac.altitude = int(alt_baro)
                ac.alt_reliable = _ALT_RELIABLE_PUBLISH
                ac.last_alt_ts = now
            else:
                # readsb stopped reporting altitude — withdraw it so stale data
                # isn't published.
                ac.altitude = None
                ac.alt_reliable = 0

            # readsb already reports aircraft RSSI in display-grade dBFS.
            # Keep that as the live/public value, and derive a Beast-equivalent
            # raw amplitude byte only for existing storage paths that still use it.
            rssi = ac_data.get("rssi")
            if rssi is not None:
                ac.signal = clamp_dbfs(float(rssi))
                ac.signal_raw = dbfs_to_raw_signal(ac.signal)
                ac.signal_recent_raws.clear()
                if ac.signal_raw is not None:
                    self._cur_min_signals.append(ac.signal_raw)

            # Per-aircraft message delta (readsb gives cumulative from its start)
            readsb_msgs = ac_data.get("messages")
            if readsb_msgs is not None:
                prev_msgs = self._readsb_msg_counts.get(icao, readsb_msgs)
                msg_delta = max(0, readsb_msgs - prev_msgs)
                self._readsb_msg_counts[icao] = readsb_msgs
                ac.msg_count += msg_delta

            # MLAT flag: type=="mlat" or lat is in the mlat-derived field list
            ac_type    = ac_data.get("type", "")
            mlat_fields = ac_data.get("mlat", [])
            is_mlat = ac_type == "mlat" or "lat" in mlat_fields
            if is_mlat:
                if not ac.mlat:
                    # Only count the transition to MLAT, not every subsequent poll.
                    self._mlat_total += 1
                    self._cur_sec_mlat_count += 1
                    self._cur_min_mlat_count += 1
                ac.mlat = True
            elif ac_type.startswith("adsb"):
                # Confirmed ADS-B — clear any prior MLAT tag
                ac.mlat = False
                ac.has_adsb = True

            # Position
            lat = ac_data.get("lat")
            lon = ac_data.get("lon")
            if lat is not None and lon is not None:
                ac.lat = lat
                ac.lon = lon
                seen_pos = ac_data.get("seen_pos", 0)
                ac.last_pos_ts = now - seen_pos
                # Trust readsb's CPR decode: set reliability to max
                ac.pos_reliable_odd  = _POS_RELIABLE_MAX
                ac.pos_reliable_even = _POS_RELIABLE_MAX
                ac.pos_global = True
                _update_range_bearing(ac)
            else:
                # readsb no longer has a position for this aircraft — withdraw
                # it so stale coordinates aren't published.
                ac.lat = None
                ac.lon = None
                ac.range_nm = None
                ac.bearing_deg = None
                ac.pos_reliable_odd  = 0.0
                ac.pos_reliable_even = 0.0
                ac.pos_global = False
                ac.pos_by_ref = False
                ac.last_pos_ts = 0

            # Squawk
            squawk = ac_data.get("squawk")
            if squawk is not None:
                ac.squawk = squawk

            # Emitter category (A0–D7)
            category = ac_data.get("category")
            if category is not None:
                ac.type_category = category

            # EHS fields
            tas = ac_data.get("tas")
            ias = ac_data.get("ias")
            if tas is not None:
                ac.airspeed_kts  = int(tas)
                ac.airspeed_type = "TAS"
            elif ias is not None:
                ac.airspeed_kts  = int(ias)
                ac.airspeed_type = "IAS"

            mag_heading = ac_data.get("mag_heading")
            if mag_heading is not None:
                ac.heading_deg = mag_heading

            baro_rate = ac_data.get("baro_rate")
            if baro_rate is not None:
                ac.vertical_rate_fpm = int(baro_rate)

            mach = ac_data.get("mach")
            if mach is not None:
                ac.mach = mach

            nav_alt_mcp = ac_data.get("nav_altitude_mcp")
            if nav_alt_mcp is not None:
                ac.selected_alt = int(nav_alt_mcp)

            # Enrichment from readsb --db-file / --db-file-lt (free lookups)
            r = ac_data.get("r")
            if r and not ac.registration:
                ac.registration = r

            t = ac_data.get("t")
            if t and not ac.type_code:
                ac.type_code = t
                ti = enrichment.db.get_type_info(t)
                if ti:
                    ac.type_desc      = ti.get("Description", "")
                    ac.type_full_name = ti.get("Name", "")
                    ac.wtc            = ti.get("WTC", "")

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
            def _maybe(key, attr, cast=None):
                v = ac_data.get(key)
                if v is not None:
                    setattr(ac, attr, cast(v) if cast else v)

            _maybe("alt_geom",          "alt_geom",         int)
            _maybe("gs",                "gs")
            _maybe("track",             "track")
            _maybe("track_rate",        "track_rate")
            _maybe("roll",              "roll")
            _maybe("true_heading",      "true_heading")
            _maybe("geom_rate",         "geom_rate",        int)
            _maybe("emergency",         "emergency")
            _maybe("nav_qnh",           "nav_qnh")
            _maybe("nav_altitude_fms",  "nav_altitude_fms", int)
            _maybe("nav_heading",       "nav_heading")
            _maybe("nav_modes",         "nav_modes")
            _maybe("nic",               "nic",              int)
            _maybe("rc",                "rc",               int)
            _maybe("nac_p",             "nac_p",            int)
            _maybe("nac_v",             "nac_v",            int)
            _maybe("sil",               "sil",              int)
            _maybe("gva",               "gva",              int)
            _maybe("sda",               "sda",              int)
            _maybe("version",           "adsb_version",     int)
            _maybe("wd",                "wind_dir",         int)
            _maybe("ws",                "wind_speed",       int)
            _maybe("oat",               "oat",              int)
            _maybe("tat",               "tat",              int)

            if lat is not None and lon is not None and not is_mlat:
                _record_adsb_position_sample(ac, ac.last_pos_ts)

        # ── DF type breakdown from airspy_adsb (optional) ─────────────────
        # airspy_adsb stats.json provides per-period DF counts that map directly
        # to the live message-type chart.  Use them to replace the current-minute
        # bucket so the receiver page shows a real breakdown.
        if isinstance(df_counts, dict) and df_counts:
            self._cur_min_df_counts = {int(k): int(v) for k, v in df_counts.items()}
