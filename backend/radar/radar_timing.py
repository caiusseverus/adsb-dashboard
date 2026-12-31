"""Each radar's own timing, kept in memory for the radar page (stage 4b-2 of
retiring the code-level sync).

The worker gives every confirmed radar a lane with its own sync. Three of its
messages say how that sync is doing:

- RADAR_SYNC, every 5 s: the lane's period, phase, jitter, residual and, when
  not usable, why. Kept as a history: one entry every SYNC_KEEP_EVERY_S, and
  every entry where usable, holdover or the reason changed, for HISTORY_S.
- BURST_FIRED: how the code's lanes took the burst and, for each lane fed, how
  far the aircraft was from that lane's beam before the burst updated it. Kept
  per radar for BURST_WINDOW_S, at most MAX_BURSTS a radar, each with a
  sequence number so the page can ask only for what is new.
- FRAME_READY tagged with a radar: the lane's sweep frames; the last
  MAX_FRAMES are kept.

From the misses the population summary (how the aircraft heard spread about
the beam) and the anchor candidates (the aircraft whose misses agree best) are
worked out per radar, as the code-level charts worked them out per code.

Nothing here is written to the database: a restart begins again.
"""
from __future__ import annotations

import math
import secrets
import statistics
import struct
import threading
import time
from collections import deque
from dataclasses import dataclass, field

HISTORY_S = 2 * 3600.0
SYNC_KEEP_EVERY_S = 15.0
BURST_WINDOW_S = 15 * 60.0
MAX_BURSTS = 6_000  # ~6 a second for the whole window; bounds memory across ~90 radars
MAX_FRAMES = 30
# A miss beyond this is off the beam: the worker's own gate (lanes.go laneGateDeg).
GATE_DEG = 10.0
ANCHOR_MIN_BURSTS = 8
ANCHOR_CANDIDATES = 8

ROUTES = ("sorted", "sole", "gated", "seeded")


@dataclass
class _Radar:
    syncs: deque = field(default_factory=deque)    # dicts, oldest first
    bursts: deque = field(default_factory=deque)   # packed, see _pack
    frames: deque = field(default_factory=lambda: deque(maxlen=MAX_FRAMES))
    seq: int = 0
    epoch: str = field(default_factory=lambda: secrets.token_hex(16))
    last_seen: float = 0.0


# A burst as it is read: (seq, wall ts, arrival_us, icao, miss_deg or None, route, lane usable then, placed)
_BURST = ("seq", "ts", "arrival_us", "icao", "residual_deg", "route", "usable")
# As it is kept: there can be half a million, so 80 bytes each, half of what they took as Python objects.
_KEPT = struct.Struct("<qddIdBB")
_KEPT_TS = struct.Struct("<8xd")
_NO_MISS = float("nan")
_route_names: list[str] = []   # the few the worker uses, by their number in a kept burst


def _pack(seq, ts, arrival_us, icao, miss, route, usable, placed) -> bytes:
    if route not in _route_names:
        _route_names.append(route)
    return _KEPT.pack(seq, ts, arrival_us, icao, _NO_MISS if miss is None else miss, _route_names.index(route),
                      usable | placed << 1)


def _unpack(kept: bytes) -> tuple:
    seq, ts, arrival_us, icao, miss, route, flags = _KEPT.unpack(kept)
    return (seq, ts, arrival_us, icao, None if miss != miss else miss, _route_names[route], bool(flags & 1),
            bool(flags & 2))


def _sync_entry(sync: dict) -> dict:
    keys = (
        "ts", "present", "usable", "holdover", "not_usable", "period_s", "phase_epoch_us", "phase_offset_deg",
        "quality", "jitter_deg", "residual_deg", "sync_frames", "rejected_frames", "ref_icao",
        "bursts", "gated", "seeded", "sync_model",
    )
    entry = {key: sync.get(key) for key in keys}
    if sync.get("origin") is not None:
        entry["origin"] = dict(sync["origin"])
    return entry


def _same_state(a: dict, b: dict) -> bool:
    # A new site revision must survive sampling even if the lock was retained.
    return all(a.get(key) == b.get(key) for key in ("present", "usable", "holdover", "not_usable", "origin"))


def _mad(values: list[float], centre: float) -> float:
    return statistics.median(abs(v - centre) for v in values)


class RadarTiming:
    """Thread-safe: the worker client calls in from its reader thread."""

    def __init__(self, clock=time.time):
        self._clock = clock
        self._lock = threading.Lock()
        self._radars: dict[int, _Radar] = {}
        self.counts = {"syncs": 0, "bursts": 0, "burst_lanes": 0, "frames": 0}

    def reset_timing(self) -> None:
        """Drop histories and invalidate all outstanding per-radar cursors."""
        with self._lock:
            for radar in self._radars.values():
                radar.syncs.clear()
                radar.bursts.clear()
                radar.frames.clear()
                radar.seq += 1
                radar.epoch = secrets.token_hex(16)

    def _radar(self, radar_id: int, now: float) -> _Radar:
        radar = self._radars.get(radar_id)
        if radar is None:
            radar = self._radars[radar_id] = _Radar()
        radar.last_seen = now
        return radar

    # ── the worker's messages ───────────────────────────────────────────

    def on_radar_sync(self, radar_id: int, sync: dict) -> None:
        """A radar's sync as tracks keeps it (tracks._radar_sync); call it only
        for one tracks accepted."""
        entry = _sync_entry(sync)
        now = self._clock()
        with self._lock:
            self.counts["syncs"] += 1
            history = self._radar(int(radar_id), now).syncs
            if history and history[-1]["ts"] is not None and entry["ts"] is not None:
                last = history[-1]
                if entry["ts"] <= last["ts"]:
                    return
                if _same_state(last, entry) and entry["ts"] - last["ts"] < SYNC_KEEP_EVERY_S:
                    return
            history.append(entry)
            while history and history[0]["ts"] is not None and history[0]["ts"] < now - HISTORY_S:
                history.popleft()

    def on_burst(self, event: dict) -> None:
        """A BURST_FIRED from the worker; only its lanes (``ln``) are kept."""
        lanes = event.get("ln")
        if not lanes:
            return
        now = self._clock()
        route = str(event.get("rt") or "")
        arrival_us = float(event.get("cu") or 0.0)
        icao = int(event.get("c") or 0)
        placed = event.get("la") is not None and event.get("lo") is not None
        with self._lock:
            self.counts["bursts"] += 1
            for lane in lanes:
                try:
                    radar_id = int(lane["ri"])
                except (KeyError, TypeError, ValueError):
                    continue
                miss = lane.get("r")
                if miss is not None:
                    miss = float(miss)
                    if not math.isfinite(miss):
                        miss = None
                radar = self._radar(radar_id, now)
                radar.seq += 1
                radar.bursts.append(_pack(radar.seq, now, arrival_us, icao, miss, route, bool(lane.get("u")), placed))
                self.counts["burst_lanes"] += 1
                bursts = radar.bursts
                while bursts and (len(bursts) > MAX_BURSTS or _KEPT_TS.unpack_from(bursts[0])[0] < now - BURST_WINDOW_S):
                    bursts.popleft()

    def on_radar_frame(self, frame: dict) -> None:
        """A FRAME_READY tagged with the radar whose lane closed it (``ri``)."""
        try:
            radar_id = int(frame["ri"])
        except (KeyError, TypeError, ValueError):
            return
        now = self._clock()
        observations = [
            {
                "icao": f"{int(o.get('c') or 0):06X}", "lat": o.get("la"), "lon": o.get("lo"),
                "arrival_us": o.get("a"), "n_replies": o.get("n"), "pos_age_s": o.get("pa"),
                "interpolated": bool(o.get("ip")),
            }
            for o in frame.get("obs") or ()
        ]
        kept = {
            "ts": now, "frame_index": frame.get("fi"), "period_s": frame.get("p"),
            "ref_icao": f"{int(frame.get('rc') or 0):06X}", "ref_lat": frame.get("rla"), "ref_lon": frame.get("rlo"),
            "ref_arrival_us": frame.get("ra"), "quality": frame.get("q"), "observations": observations,
        }
        with self._lock:
            self.counts["frames"] += 1
            self._radar(radar_id, now).frames.append(kept)

    def prune(self, keep_ids=None) -> int:
        """Forget radars not heard of for HISTORY_S, or not in keep_ids when given."""
        now = self._clock()
        with self._lock:
            gone = [
                radar_id for radar_id, radar in self._radars.items()
                if radar.last_seen < now - HISTORY_S or (keep_ids is not None and radar_id not in keep_ids)
            ]
            for radar_id in gone:
                del self._radars[radar_id]
        return len(gone)

    # ── what the page reads ─────────────────────────────────────────────

    def timing(self, radar_id: int, *, since_seq: int = 0, cursor_epoch: str | None = None,
               history_s: float = HISTORY_S, window_s: float = BURST_WINDOW_S) -> dict:
        """One radar's timing: its sync history, its bursts after since_seq
        within window_s, its frames, and the summaries of the window. A
        sequence without a matching stream identity is not safe to resume."""
        now = self._clock()
        with self._lock:
            radar = self._radars.get(int(radar_id))
            if radar is None:
                syncs, bursts, frames, seq, epoch = [], [], [], 0, None
            else:
                syncs = [_sync_entry(s) for s in radar.syncs if s["ts"] is None or s["ts"] >= now - history_s]
                bursts = list(radar.bursts)
                frames = [dict(f) for f in radar.frames]
                seq, epoch = radar.seq, radar.epoch
        bursts = [b for b in map(_unpack, bursts) if b[1] >= now - window_s]
        first_seq = bursts[0][0] if bursts else seq + 1
        delta = bool(since_seq) and epoch is not None and cursor_epoch == epoch and first_seq - 1 <= since_seq <= seq
        reset = bool(since_seq) and not delta
        sent = [b for b in bursts if b[0] > since_seq] if delta else bursts
        return {
            "id": int(radar_id),
            "server_ts": now,
            "window_s": window_s,
            "sync_history": syncs,
            "bursts": [
                {**dict(zip(_BURST, b)), "icao": f"{b[3]:06X}"} for b in sent
            ],
            "cursor": {"epoch": epoch, "seq": seq, "delta": delta, "reset": reset},
            "routes": self._routes(bursts),
            "population": self._population(bursts),
            "anchor": self._anchor(bursts, syncs[-1]["ref_icao"] if syncs else None),
            "frames": [{k: v for k, v in f.items() if k != "observations"} | {"n_obs": len(f["observations"])} for f in frames],
            "latest_frame": frames[-1] if frames else None,
        }

    @staticmethod
    def _routes(bursts) -> dict:
        counts = {route: 0 for route in ROUTES}
        for b in bursts:
            if b[5] in counts:
                counts[b[5]] += 1
        return counts

    @staticmethod
    def _population(bursts) -> dict:
        """How the misses of the window spread: all bursts, and those placed
        while the radar's sync was usable."""
        def spread(misses: list[float]) -> dict:
            if not misses:
                return {"n": 0, "median_deg": None, "mad_deg": None, "p90_abs_deg": None, "off_beam": 0}
            ordered = sorted(abs(m) for m in misses)
            centre = statistics.median(misses)
            return {
                "n": len(misses),
                "median_deg": centre,
                "mad_deg": _mad(misses, centre),
                "p90_abs_deg": ordered[min(len(ordered) - 1, int(0.9 * len(ordered)))],
                "off_beam": sum(1 for m in misses if abs(m) > GATE_DEG),
            }

        return {
            "all": spread([b[4] for b in bursts if b[4] is not None]),
            "while_usable": spread([b[4] for b in bursts if b[4] is not None and b[6]]),
            "no_position": sum(1 for b in bursts if not b[7]),  # a miss can also lack a beam to miss
        }

    @staticmethod
    def _anchor(bursts, ref_icao: str | None) -> dict:
        """The aircraft whose misses agree best (smallest spread about their own
        median, with enough bursts): candidates to measure the radar's phase
        from. The worker's own reference aircraft is marked."""
        by_icao: dict[int, list[float]] = {}
        for b in bursts:
            if b[4] is not None:
                by_icao.setdefault(b[3], []).append(b[4])
        candidates = []
        for icao, misses in by_icao.items():
            if len(misses) < ANCHOR_MIN_BURSTS:
                continue
            centre = statistics.median(misses)
            candidates.append({
                "icao": f"{icao:06X}", "n": len(misses), "median_deg": centre, "mad_deg": _mad(misses, centre),
            })
        candidates.sort(key=lambda c: (c["mad_deg"], -c["n"]))
        top = candidates[:ANCHOR_CANDIDATES]
        for c in top:
            c["reference"] = c["icao"] == ref_icao
        return {"ref_icao": ref_icao, "aircraft": len(by_icao), "candidates": top}

    def stats(self) -> dict:
        with self._lock:
            return {
                "radars": len(self._radars),
                "bursts_kept": sum(len(r.bursts) for r in self._radars.values()),
                "frames_kept": sum(len(r.frames) for r in self._radars.values()),
                **self.counts,
            }
