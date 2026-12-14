"""The radar change history: the changes to each radar that matter, worked out by comparing snapshots.

Once a minute the radar loop hands ``RadarHistory.observe`` the radar list (``RadarTracks.overview``)
and the radar each code's timing follows (``OriginUpdates.following``). Each difference that meets a
rule below becomes an event; the caller stores them (``radar_events``). Only firm changes are kept,
so a week of history reads in a minute:

- ``found``: a radar is confirmed (its third usable fit);
- ``dropped``: a radar leaves the list;
- ``pin``: its pin is set, moved, renamed or cleared (old and new);
- ``fits_left_pin`` / ``fits_back_on_pin``: its fits start, or stop, sitting clear of the pin;
- ``place_moved``: its fitted place moves more than max(1 km, 3 x spread) from where it last stood,
  at most once every 6 h;
- ``gone_quiet`` / ``fitting_again``: no usable fit for a day, and the first fit after that;
- ``timing_switch``: a code's timing moves from one radar to another;
- ``restarted``: the first snapshot after a start. It is only the baseline, so the restart itself
  fires nothing else, and changes while the backend was down are not reconstructed.

Sync is not recorded: it changes thousands of times a day with traffic (owner decision, 14 Dec 2026).
Events hold figures, not text; the page writes the words.
"""

from __future__ import annotations

import math
from typing import NamedTuple

QUIET_S = 24 * 3600
MOVE_MIN_KM = 1.0
MOVE_SPREADS = 3.0
MOVE_EVERY_S = 6 * 3600


def _distance_km(lat1: float, lon1: float, lat2: float, lon2: float) -> float:
    """Great-circle distance; small distances are all this needs."""
    p1, p2 = math.radians(lat1), math.radians(lat2)
    dp, dl = p2 - p1, math.radians(lon2 - lon1)
    a = math.sin(dp / 2) ** 2 + math.cos(p1) * math.cos(p2) * math.sin(dl / 2) ** 2
    return 2 * 6371.0088 * math.asin(min(1.0, math.sqrt(a)))


class _State(NamedTuple):
    iid: int
    number: int | None
    confirmed: bool
    pin: tuple | None  # (lat, lon, note)
    clear: bool        # fits sitting clear of the pin (fits_elsewhere or overridden)
    lat: float
    lon: float
    spread_km: float | None
    last_seen: float


def _state(row: dict) -> _State:
    pin = row.get("pin")
    return _State(
        iid=row["iid"], number=row.get("number"), confirmed=bool(row.get("confirmed")),
        pin=None if pin is None else (pin["lat"], pin["lon"], pin.get("note")),
        clear=bool(pin and (pin.get("fits_elsewhere") or pin.get("overridden"))),
        lat=row["lat"], lon=row["lon"], spread_km=row.get("spread_km"), last_seen=row["last_seen"],
    )


def _pin(pin: tuple | None) -> dict | None:
    return None if pin is None else {"lat": pin[0], "lon": pin[1], "note": pin[2]}


class RadarHistory:
    """Remembers the last snapshot and turns differences into events. One caller, the radar loop."""

    def __init__(self) -> None:
        self._last: dict[int, _State] | None = None
        self._following: dict[int, int] = {}
        self._anchor: dict[int, tuple[float, float, float]] = {}  # id -> (lat, lon, when) of its place as last recorded
        self._quiet: set[int] = set()  # ids already reported gone quiet

    def observe(self, rows: list[dict], following: dict[int, int | None], now: float) -> list[dict]:
        """Events since the last call, oldest rules first. Radars not saved yet (no id) wait."""
        current = {row["id"]: _state(row) for row in rows if row.get("id") is not None}
        timed = {iid: rid for iid, rid in following.items() if rid is not None}
        if self._last is None:
            self._last, self._following = current, timed
            for rid, s in current.items():
                self._anchor[rid] = (s.lat, s.lon, now)
                if s.confirmed and now - s.last_seen > QUIET_S:
                    self._quiet.add(rid)
            return [self._event(now, "restarted", None, None, None, {"radars": len(current)})]

        events: list[dict] = []
        for rid, s in current.items():
            before = self._last.get(rid)
            if before is None:
                self._anchor[rid] = (s.lat, s.lon, now)
            if s.confirmed and (before is None or not before.confirmed):
                events.append(self._event(now, "found", rid, s.iid, s.number, {
                    "lat": s.lat, "lon": s.lon, "spread_km": s.spread_km,
                }))
            if before is not None and before.pin != s.pin:
                moved = None if before.pin is None or s.pin is None else _distance_km(before.pin[0], before.pin[1], s.pin[0], s.pin[1])
                events.append(self._event(now, "pin", rid, s.iid, s.number, {
                    "old": _pin(before.pin), "new": _pin(s.pin), "moved_km": moved,
                }))
            if s.confirmed and s.pin is not None and before is not None and before.pin is not None and before.clear != s.clear:
                events.append(self._event(now, "fits_left_pin" if s.clear else "fits_back_on_pin", rid, s.iid, s.number, {
                    "distance_km": _distance_km(s.pin[0], s.pin[1], s.lat, s.lon), "spread_km": s.spread_km,
                }))
            events += self._moved(rid, s, now)
            events += self._quietness(rid, s, before, now)
        for rid, before in self._last.items():
            if rid not in current:
                events.append(self._event(now, "dropped", rid, before.iid, before.number, {"confirmed": before.confirmed}))
                self._anchor.pop(rid, None)
                self._quiet.discard(rid)
        for iid, rid in timed.items():
            was = self._following.get(iid)
            if was is not None and was != rid:
                old, new = current.get(was) or self._last.get(was), current.get(rid)
                events.append(self._event(now, "timing_switch", rid, iid, None if new is None else new.number, {
                    "from_id": was, "from_number": None if old is None else old.number,
                }))
        self._last, self._following = current, {**self._following, **timed}
        return events

    def _moved(self, rid: int, s: _State, now: float) -> list[dict]:
        lat, lon, when = self._anchor[rid]
        if not s.confirmed or now - when < MOVE_EVERY_S:
            return []
        moved = _distance_km(lat, lon, s.lat, s.lon)
        if moved <= max(MOVE_MIN_KM, MOVE_SPREADS * (s.spread_km or 0)):
            return []
        self._anchor[rid] = (s.lat, s.lon, now)
        return [self._event(now, "place_moved", rid, s.iid, s.number, {
            "from": {"lat": lat, "lon": lon}, "to": {"lat": s.lat, "lon": s.lon}, "moved_km": moved, "spread_km": s.spread_km,
        })]

    def _quietness(self, rid: int, s: _State, before: _State | None, now: float) -> list[dict]:
        if not s.confirmed:
            return []
        if rid not in self._quiet and now - s.last_seen > QUIET_S:
            self._quiet.add(rid)
            return [self._event(now, "gone_quiet", rid, s.iid, s.number, {"last_fit": s.last_seen})]
        if rid in self._quiet and now - s.last_seen <= QUIET_S:
            self._quiet.discard(rid)
            gap = None if before is None else s.last_seen - before.last_seen
            return [self._event(now, "fitting_again", rid, s.iid, s.number, {
                "last_fit_before": None if before is None else before.last_seen, "quiet_s": gap,
            })]
        return []

    @staticmethod
    def _event(ts: float, kind: str, rid: int | None, iid: int | None, number: int | None, detail: dict) -> dict:
        return {"ts": ts, "radar_id": rid, "iid": iid, "number": number, "kind": kind, "detail": detail}
