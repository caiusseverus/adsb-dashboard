"""
High-resolution in-memory coverage track buffer.

Stores aircraft position samples at HIRES_INTERVAL_S resolution for up to
HIRES_MAX_AGE_S.  Not persistent — data exists only while the process is
running.  Intended to replace the 1-minute coverage_samples DB query for the
timelapse player when data is available.

Thread-safe: a single Lock guards all state.

A point is three numbers of 4 bytes, so half a day of a busy sky takes about
10 MB; as Python objects it took 150.

Memory controls (both in Settings):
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
from array import array

import numpy as np

import config
from db import StatsDB   # for _get_type_group_idx (staticmethod, no DB I/O)

log = logging.getLogger(__name__)

HIRES_INTERVAL_S = 10                        # minimum seconds between samples for the same ICAO
HIRES_MAX_AGE_S  = config.HIRES_MAX_AGE_S   # retention window
HIRES_MAX_POINTS = config.HIRES_MAX_POINTS  # global point cap; set_max_points changes it

_lock         = threading.Lock()
_tracks:      dict[str, array] = {}   # icao → its points one after the other, WORDS numbers each (see _packed)
_meta:        dict[str, dict]  = {}   # icao → {military, interesting, type_code, type_category, operator}
_last_ts:     dict[str, int]   = {}   # icao → last recorded ts (rate-limiter)
_total_points: int = 0                # running total across all deques
_cap_logged:   bool = False           # warn once, until well below the cap again

WORDS = 3
_RANGE_BITS = 20                      # a bearing needs 12; this reaches five times round the earth
assert array("I").itemsize == 4


def _packed(ts: int, bearing: float, range_nm: float, alt: float | None, mlat: bool) -> tuple[int, int, int]:
    """Time; bearing and range in tenths, as they are shown; altitude and whether it came from MLAT.

    Without a range or altitude above zero a point is never shown: its altitude is kept as 0."""
    height = min(int(alt), 0x7FFFFFFF) if alt is not None and alt > 0 and range_nm else 0  # nonsense must still fit
    bearing, range_nm = (round(round(value, 1) * 10) for value in (bearing, range_nm))
    return ts, bearing << _RANGE_BITS | range_nm, height << 1 | bool(mlat)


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
            _tracks.setdefault(icao, array("I")).extend(_packed(ts, bearing, range_nm, alt, mlat))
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
    oldest = [(track[0], n, track) for n, track in enumerate(_tracks.values()) if track]
    heapq.heapify(oldest)
    for _ in range(excess):
        _, n, track = oldest[0]
        del track[:WORDS]
        if track:
            heapq.heapreplace(oldest, (track[0], n, track))
        else:
            heapq.heappop(oldest)
    _total_points -= excess


def _remove_empty_locked() -> None:
    for icao in [key for key, track in _tracks.items() if not track]:
        del _tracks[icao]
        _meta.pop(icao, None)
        _last_ts.pop(icao, None)


def _prune_locked(cutoff: int) -> int:
    global _total_points
    before = _total_points
    for track in _tracks.values():
        old = 0
        while old < len(track) and track[old] < cutoff:
            old += WORDS
        if old:
            del track[:old]
            _total_points -= old // WORDS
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
    tracks is an iterator, as there: as Python objects all points take ten times the finished answer.
    """
    with _lock:
        # Copied under the lock, so that it is released quickly
        snapshot = {icao: track.tobytes() for icao, track in _tracks.items()}
        meta_snap = dict(_meta)
        interval_s = HIRES_INTERVAL_S

    return {"start_ts": start_ts, "end_ts": end_ts, "interval_s": interval_s,
            "tracks": _shown_tracks(snapshot, meta_snap, start_ts, end_ts)}


def _shown_tracks(snapshot: dict[str, bytes], meta_snap: dict, start_ts: int, end_ts: int):
    for icao, packed in snapshot.items():
        ts, place, height = np.frombuffer(packed, "u4").reshape(-1, WORDS).T.astype("i8")
        shown = (ts >= start_ts) & (ts <= end_ts) & (height > 1)
        ts, place, height = ts[shown], place[shown], height[shown]
        window = [list(point) for point in zip(
            (ts - start_ts).tolist(), ((place >> _RANGE_BITS) / 10).tolist(), ((place & (1 << _RANGE_BITS) - 1) / 10).tolist(),
            (height >> 1).tolist(), (height & 1).tolist())]
        if len(window) < 2:
            continue
        m = meta_snap.get(icao, {})
        tg_idx = StatsDB._get_type_group_idx(m.get("type_code"), m.get("type_category"))
        yield {
            "icao":        icao,
            "military":    m.get("military",    False),
            "interesting": m.get("interesting", False),
            "tg_idx":      tg_idx,
            "type_code":   m.get("type_code"),
            "operator":    m.get("operator"),
            "mlat":        bool(window[0][4]),
            "points":      window,
        }
