"""
High-resolution in-memory coverage track buffer.

Stores aircraft position samples at HIRES_INTERVAL_S resolution for up to
HIRES_MAX_AGE_S.  Not persistent — data exists only while the process is
running.  Intended to replace the 1-minute coverage_samples DB query for the
timelapse player when data is available.

Thread-safe: a single Lock guards all state.

Memory controls (both configurable via .env):
  HIRES_MAX_AGE_S   — retention window (default 12 h)
  HIRES_MAX_POINTS  — global hard cap on total stored points (default: disabled).
                      When set, the oldest point is evicted whenever the cap is
                      reached so recent data is always retained.  Leave unset
                      (or set to 0) to rely solely on age-based eviction.
"""

import heapq
import logging
import time
import threading
from collections import deque

import config
from db import StatsDB   # for _get_type_group_idx (staticmethod, no DB I/O)

log = logging.getLogger(__name__)

HIRES_INTERVAL_S = 10                        # minimum seconds between samples for the same ICAO
HIRES_MAX_AGE_S  = config.HIRES_MAX_AGE_S   # retention window
HIRES_MAX_POINTS = config.HIRES_MAX_POINTS  # global point cap; set_max_points changes it

_lock         = threading.Lock()
_tracks:      dict[str, deque] = {}   # icao → deque of (ts, bearing, range, alt, mlat)
_meta:        dict[str, dict]  = {}   # icao → {military, interesting, type_code, type_category, operator}
_last_ts:     dict[str, int]   = {}   # icao → last recorded ts (rate-limiter)
_total_points: int = 0                # running total across all deques
_cap_logged:   bool = False           # warn once, until well below the cap again


def record(samples: list[tuple]) -> None:
    """Append a batch of position samples to the buffer.

    Each element of `samples`:
        (ts, icao, bearing_deg, range_nm, alt_ft,
         military, interesting, type_code, type_category, operator, mlat)

    Silently ignores samples where the same ICAO was recorded fewer than
    HIRES_INTERVAL_S seconds ago.  Prunes entries older than HIRES_MAX_AGE_S
    from all deques, even on empty batches.  When the global point cap is reached the
    globally oldest point is evicted to make room — the buffer behaves like
    a ring buffer, always retaining the most recent data.
    """
    global _total_points

    with _lock:
        cutoff = int(time.time()) - HIRES_MAX_AGE_S
        _prune_locked(cutoff)

        accepted = []
        for sample in samples:
            ts, icao = sample[:2]
            if ts < cutoff or ts - _last_ts.get(icao, 0) < HIRES_INTERVAL_S:
                continue
            _last_ts[icao] = ts
            accepted.append(sample)

        if HIRES_MAX_POINTS is not None:
            _make_room_locked(len(accepted))
            accepted = accepted[-HIRES_MAX_POINTS:]

        for ts, icao, bearing, range_nm, alt, military, interesting, tc, tcat, operator, mlat in accepted:
            _tracks.setdefault(icao, deque()).append((ts, bearing, range_nm, alt, int(bool(mlat))))
            _total_points += 1
            _meta[icao] = {
                "military":      bool(military),
                "interesting":   bool(interesting),
                "type_code":     tc,
                "type_category": tcat,
                "operator":      operator,
            }

        # The cap may have evicted the last point of an inactive aircraft.
        if HIRES_MAX_POINTS is not None:
            _remove_empty_locked()


def _make_room_locked(incoming: int) -> None:
    """Drop the oldest points of all, so that ``incoming`` more stay within the cap."""
    global _total_points, _cap_logged
    excess = min(_total_points, _total_points + incoming - HIRES_MAX_POINTS)
    if excess <= 0:
        if _total_points + incoming < 0.9 * HIRES_MAX_POINTS:
            _cap_logged = False  # well clear of the cap: warn again if it is reached again
        return
    if not _cap_logged:
        log.warning(
            "hires_buffer: global cap of %d points reached — "
            "evicting oldest points to retain recent data",
            HIRES_MAX_POINTS,
        )
        _cap_logged = True
    # One pass over the aircraft per batch, then only the ones that lose a point.
    oldest = [(dq[0][0], n, dq) for n, dq in enumerate(_tracks.values()) if dq]
    heapq.heapify(oldest)
    for _ in range(excess):
        _, n, dq = oldest[0]
        dq.popleft()
        if dq:
            heapq.heapreplace(oldest, (dq[0][0], n, dq))
        else:
            heapq.heappop(oldest)
    _total_points -= excess


def _remove_empty_locked() -> None:
    for icao in [key for key, dq in _tracks.items() if not dq]:
        del _tracks[icao]
        _meta.pop(icao, None)
        _last_ts.pop(icao, None)


def _prune_locked(cutoff: int) -> int:
    global _total_points
    before = _total_points
    for dq in _tracks.values():
        while dq and dq[0][0] < cutoff:
            dq.popleft()
            _total_points -= 1
    if before != _total_points:
        _remove_empty_locked()
    return before - _total_points


def set_policy(max_age_s: int, interval_s: int) -> None:
    """Update retention window and sampling interval (called by memory_guard).

    Takes effect on the next record() call.  Call prune_now() immediately
    after to free memory without waiting for the next recording cycle.
    """
    global HIRES_MAX_AGE_S, HIRES_INTERVAL_S
    with _lock:
        HIRES_MAX_AGE_S = max_age_s
        HIRES_INTERVAL_S = interval_s


def set_max_points(points: int | None) -> None:
    global HIRES_MAX_POINTS, _cap_logged
    with _lock:
        HIRES_MAX_POINTS = points
        _cap_logged = False


def prune_now() -> int:
    """Force an immediate age-based prune using the current HIRES_MAX_AGE_S.

    Returns the number of points removed.  Called by memory_guard on
    escalation so memory is freed without waiting for the next record() cycle.
    """
    with _lock:
        return _prune_locked(int(time.time()) - HIRES_MAX_AGE_S)


def stats() -> dict:
    """Return current buffer statistics for observability."""
    with _lock:
        return {
            "icao_count":   len(_tracks),
            "total_points": _total_points,
            "max_points":   HIRES_MAX_POINTS,  # None = disabled
            "max_age_s":    HIRES_MAX_AGE_S,
            "interval_s":   HIRES_INTERVAL_S,
        }


def query_tracks(start_ts: int, end_ts: int) -> dict:
    """Return position tracks for the requested time window.

    Response format is identical to db.StatsDB.query_timelapse_tracks so the
    frontend needs no changes:
        {start_ts, end_ts, tracks: [{icao, military, interesting, tg_idx, operator,
                                      points: [[dt_s, bearing, range, alt, mlat], ...]}, ...]}
    Only tracks with >= 2 points in the window are included.
    """
    with _lock:
        # Snapshot under lock; deques are copied as lists so we release quickly
        snapshot = {icao: list(dq) for icao, dq in _tracks.items()}
        meta_snap = dict(_meta)
        interval_s = HIRES_INTERVAL_S

    tracks = []
    for icao, pts in snapshot.items():
        window = [
            [ts - start_ts, round(b, 1), round(r, 1), int(a), mlat]
            for ts, b, r, a, mlat in pts
            if start_ts <= ts <= end_ts and a is not None and r and a > 0
        ]
        if len(window) < 2:
            continue
        m = meta_snap.get(icao, {})
        tg_idx = StatsDB._get_type_group_idx(m.get("type_code"), m.get("type_category"))
        tracks.append({
            "icao":        icao,
            "military":    m.get("military",    False),
            "interesting": m.get("interesting", False),
            "tg_idx":      tg_idx,
            "type_code":   m.get("type_code"),
            "operator":    m.get("operator"),
            "mlat":        bool(window[0][4]),
            "points":      window,
        })

    return {"start_ts": start_ts, "end_ts": end_ts, "interval_s": interval_s, "tracks": tracks}
