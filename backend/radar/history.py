"""The radar change history: the changes to each radar that matter, worked out by comparing snapshots.

Once a minute the radar loop hands ``RadarHistory.observe`` the radar list (``RadarTracks.overview``).
Each difference that meets a
rule below becomes an event; the caller stores them (``radar_events``). Only firm changes are kept,
so a week of history reads in a minute:

- ``found``: a radar is confirmed (its third usable fit);
- ``dropped``: a radar leaves the list;
- ``merged``: a radar leaves the list because it was one radar with another (``RadarTracks.merge_splits``):
  which, how it was told (``beam`` or ``site``), how far apart their places were and how many fits moved;
- ``code_changed``: a radar changed the code it uses (``RadarTracks.follow_code_changes``): the code and number
  it had, its last fit there and its first on the new code. The entry the new code had for it leaves the list;
- ``pin``: its pin is set, moved, renamed or cleared (old and new, and how the fits sit against the new pin);
- ``fits_left_pin`` / ``fits_back_on_pin``: with the pin unchanged, its fits move clear of the pin, or come back
  within the pin check's distance after being clear. Fits that stop being clear only because their spread
  grew, still beyond that distance, are neither: nothing is recorded until they settle one way;
- ``place_moved``: its fitted place moves more than max(1 km, 3 x spread) from where it last stood,
  at most once every 6 h;
- ``gone_quiet`` / ``fitting_again``: no usable fit for a day, and the first fit after that;
- ``timing_switch`` (recorded until 15 Dec 2026, while each code's timing followed one of its radars,
  from ``OriginUpdates.following``): a code's timing moved from one radar to another. Each radar now
  has its own sync, so there is nothing to switch; stored events of this kind are kept and still read;
- ``restarted``: the first snapshot after a start. It is only the baseline, so the restart itself
  fires nothing else, and changes while the backend was down are not reconstructed.

Sync is not recorded: it changes thousands of times a day with traffic (owner decision, 14 Dec 2026).
Events hold figures, not text; the page writes the words. Events are kept until the caller says they
are stored (``saved``), so a failed write is retried with the next snapshot instead of lost.
"""

from __future__ import annotations

import math
from typing import NamedTuple

QUIET_S = 24 * 3600
MOVE_MIN_KM = 1.0
MOVE_SPREADS = 3.0
MOVE_EVERY_S = 6 * 3600
UNSAVED_MAX = 1000  # events held while writes fail; the oldest go first beyond this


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
    fits: str | None   # how the fits sit against the pin: "clear" (fits_elsewhere or overridden), "on" (within the
                       # pin check's distance, not clear) or None (neither, or no pin)
    lat: float
    lon: float
    spread_km: float | None
    last_seen: float


def _state(row: dict) -> _State:
    pin = row.get("pin")
    return _State(
        iid=row["iid"], number=row.get("number"), confirmed=bool(row.get("confirmed")),
        pin=None if pin is None else (pin["lat"], pin["lon"], pin.get("note")),
        fits=_fits_against(pin),
        lat=row["lat"], lon=row["lon"], spread_km=row.get("spread_km"), last_seen=row["last_seen"],
    )


def _fits_against(pin: dict | None) -> str | None:
    if not pin:
        return None
    if pin.get("fits_elsewhere") or pin.get("overridden"):
        return "clear"
    return "on" if pin.get("agrees") else None


def _pin(pin: tuple | None) -> dict | None:
    return None if pin is None else {"lat": pin[0], "lon": pin[1], "note": pin[2]}


class RadarHistory:
    """Remembers the last snapshot and turns differences into events. One caller, the radar loop."""

    def __init__(self) -> None:
        self._last: dict[int, _State] | None = None
        self._anchor: dict[int, tuple[float, float, float]] = {}  # id -> (lat, lon, when) of its place as last recorded
        self._quiet: set[int] = set()  # ids already reported gone quiet
        self._fits: dict[int, str | None] = {}  # id -> how its fits last settled against its pin ("clear" or "on")
        self._unsaved: list[dict] = []  # events not yet stored by the caller
        self._merged: set[int] = set()  # ids merged into another radar, so their leaving is not "dropped"

    def observe(self, rows: list[dict], now: float) -> list[dict]:
        """Events not yet stored: those left from a failed write, then this snapshot's, oldest rules first.
        Radars not saved yet (no id) wait. Call ``saved`` once they are stored."""
        self._unsaved += self._observe(rows, now)
        if len(self._unsaved) > UNSAVED_MAX:
            del self._unsaved[:len(self._unsaved) - UNSAVED_MAX]
        return list(self._unsaved)

    def merged(self, merges: list[dict]) -> None:
        """Record radars merged into another (``RadarTracks.merge_splits``), before the next ``observe``."""
        for m in merges:
            self._merged.add(m["gone"])
            self._unsaved.append(self._event(m["ts"], "merged", m["gone"], m["iid"], m["gone_number"], {
                "into": m["kept"], "into_number": m["kept_number"], "how": m["how"], "km": m["km"], "fits": m["gone_fits"],
            }))

    def code_changed(self, changes: list[dict]) -> None:
        """Record radars that changed code (``RadarTracks.follow_code_changes``), before the next ``observe``."""
        for c in changes:
            self._merged.add(c["gone"])
            # Quiet on the code it left says nothing now: it is as quiet as the entry whose fits it took.
            if c["gone"] in self._quiet:
                self._quiet.add(c["radar"])
            else:
                self._quiet.discard(c["radar"])
            self._unsaved.append(self._event(c["ts"], "code_changed", c["radar"], c["iid"], c["number"], {
                "from_iid": c["from_iid"], "from_number": c["from_number"], "km": c["km"],
                "last_fit_before": c["last_fit_before"], "first_fit": c["first_fit"], "joined": c["gone"], "fits": c["gone_fits"],
            }))

    def saved(self, count: int) -> None:
        """The first ``count`` events ``observe`` returned are stored."""
        del self._unsaved[:count]

    def _observe(self, rows: list[dict], now: float) -> list[dict]:
        current = {row["id"]: _state(row) for row in rows if row.get("id") is not None}
        if self._last is None:
            self._last = current
            for rid, s in current.items():
                self._anchor[rid] = (s.lat, s.lon, now)
                self._fits[rid] = s.fits
                if s.confirmed and now - s.last_seen > QUIET_S:
                    self._quiet.add(rid)
            return [self._event(now, "restarted", None, None, None, {"radars": len(current)})]

        events: list[dict] = []
        for rid, s in current.items():
            before = self._last.get(rid)
            if before is None:
                self._anchor[rid] = (s.lat, s.lon, now)
                self._fits[rid] = s.fits
            if s.confirmed and (before is None or not before.confirmed):
                events.append(self._event(now, "found", rid, s.iid, s.number, {
                    "lat": s.lat, "lon": s.lon, "spread_km": s.spread_km,
                }))
            if before is not None and before.pin != s.pin:
                moved = None if before.pin is None or s.pin is None else _distance_km(before.pin[0], before.pin[1], s.pin[0], s.pin[1])
                events.append(self._event(now, "pin", rid, s.iid, s.number, {
                    "old": _pin(before.pin), "new": _pin(s.pin), "moved_km": moved,
                    "fits": s.fits if s.confirmed else None,
                }))
                # A new pin is a new comparison, not a movement of the fits.
                self._fits[rid] = s.fits
            elif before is not None:
                events += self._fits_moved(rid, s, now)
            events += self._moved(rid, s, now)
            events += self._quietness(rid, s, before, now)
        for rid, before in self._last.items():
            if rid not in current:
                if rid in self._merged:
                    self._merged.discard(rid)
                else:
                    events.append(self._event(now, "dropped", rid, before.iid, before.number, {"confirmed": before.confirmed}))
                self._anchor.pop(rid, None)
                self._quiet.discard(rid)
                self._fits.pop(rid, None)
        self._last = current
        return events

    def _fits_moved(self, rid: int, s: _State, now: float) -> list[dict]:
        """With the pin unchanged: the fits moving clear of it, or back within the check after being clear."""
        if not s.confirmed or s.pin is None or s.fits is None or s.fits == self._fits.get(rid):
            return []
        was, self._fits[rid] = self._fits.get(rid), s.fits
        if s.fits == "on" and was != "clear":
            return []  # settling on the pin without having left it
        kind = "fits_left_pin" if s.fits == "clear" else "fits_back_on_pin"
        return [self._event(now, kind, rid, s.iid, s.number, {
            "distance_km": _distance_km(s.pin[0], s.pin[1], s.lat, s.lon), "spread_km": s.spread_km,
        })]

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
