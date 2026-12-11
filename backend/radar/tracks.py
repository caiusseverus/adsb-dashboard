"""The list of radars, several of which can share one interrogator code (IID).

The worker fits a site for each rotation it finds on a code. A fit that repeats
the code, period and place of a known radar belongs to that radar; any other
starts a new one. Nothing here feeds the operational solver.
"""

from __future__ import annotations

import json
import math
import threading
from collections.abc import Callable
from dataclasses import dataclass, field
from statistics import median
from typing import NamedTuple

from .geo import _haversine_nm_simple

_SAME_PERIOD = 0.01   # relative; one radar's period wanders by up to 0.5 %
_SAME_SITE_KM = 12.0
_KEPT_FITS = 20       # the site is the median of these
_CONFIRMED_FITS = 3
_PIN_AGREES_KM = 5.0
_PIN_SHOWN_KM = 25.0  # further away, the pin is probably another radar's
_TENTATIVE_MAX_AGE_S = 14 * 86400.0


def _distance_km(lat1: float, lon1: float, lat2: float, lon2: float) -> float:
    return 1.852 * _haversine_nm_simple(lat1, lon1, lat2, lon2)


class Fit(NamedTuple):
    ts: float
    period_s: float
    lat: float
    lon: float
    bursts: int


class Pin(NamedTuple):
    """A place the operator has checked."""
    lat: float
    lon: float
    note: str | None = None


@dataclass(eq=False)
class RadarTrack:
    iid: int
    id: int | None = None  # permanent once saved, never reused
    number: int | None = None  # 1, 2... on its code, given once confirmed and then kept
    fits: int = 0          # all fits ever, of which the newest are in `recent`
    first_seen: float = 0.0
    last_seen: float = 0.0
    recent: list[Fit] = field(default_factory=list)
    pin: Pin | None = None  # this radar's own; the code's pin is kept with the code

    @property
    def confirmed(self) -> bool:
        return self.fits >= _CONFIRMED_FITS

    @property
    def period_s(self) -> float:
        return self.recent[-1].period_s

    @property
    def site(self) -> tuple[float, float]:
        return median(f.lat for f in self.recent), median(f.lon for f in self.recent)

    @property
    def spread_km(self) -> float | None:
        """Median distance of the recent fits from the site, once there are enough."""
        if not self.confirmed:
            return None
        site = self.site
        return median(_distance_km(*site, f.lat, f.lon) for f in self.recent)

    def distance_km(self, fit: Fit) -> float:
        return _distance_km(*self.site, fit.lat, fit.lon)

    def add(self, fit: Fit) -> None:
        self.first_seen = self.first_seen or fit.ts
        self.last_seen = fit.ts
        self.fits += 1
        self.recent = [*self.recent, fit][-_KEPT_FITS:]

    def to_row(self) -> dict:
        lat, lon = self.site
        pin = self.pin or Pin(None, None)
        return {
            "id": self.id, "iid": self.iid, "number": self.number, "period_s": self.period_s, "lat": lat, "lon": lon,
            "spread_km": self.spread_km, "fits": self.fits, "first_seen": self.first_seen,
            "last_seen": self.last_seen, "recent_fits": json.dumps(self.recent),
            "pin_lat": pin.lat, "pin_lon": pin.lon, "pin_note": pin.note,
        }

    @classmethod
    def from_row(cls, row: dict) -> RadarTrack:
        return cls(
            iid=row["iid"], id=row["id"], number=row["number"], fits=row["fits"], first_seen=row["first_seen"],
            last_seen=row["last_seen"], recent=[Fit(*f) for f in json.loads(row["recent_fits"])],
            pin=None if row["pin_lat"] is None else Pin(row["pin_lat"], row["pin_lon"], row["pin_note"]),
        )


def _compare(pin: Pin, row: dict, *, of_code: bool) -> dict:
    distance = _distance_km(pin.lat, pin.lon, row["lat"], row["lon"])
    return {**pin._asdict(), "distance_km": distance, "agrees": distance < _PIN_AGREES_KM, "of_code": of_code}


class RadarTracks:
    """All known radars. Safe to use from several threads."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._save_lock = threading.Lock()  # so that an older row is never written last
        self._tracks: list[RadarTrack] = []
        self._unsaved: set[RadarTrack] = set()
        self._dropped: set[int] = set()

    def load(self, rows: list[dict]) -> None:
        with self._lock:
            self._tracks = [RadarTrack.from_row(row) for row in rows]

    def snapshot(self) -> list[dict]:
        with self._lock:
            return [{**track.to_row(), "confirmed": track.confirmed} for track in self._tracks]

    def set_pin(self, track_id: int, pin: Pin | None) -> bool:
        """Set or clear one radar's own pin. False if there is no such radar."""
        with self._lock:
            track = next((t for t in self._tracks if t.id == track_id), None)
            if track is None:
                return False
            track.pin = pin
            self._unsaved.add(track)
            return True

    def overview(self, code_pins: dict[int, Pin]) -> list[dict]:
        """Every radar for display, by code.

        ``pin`` is the radar's own, else its code's if this is the confirmed radar nearest to it.
        ``also_on`` lists other codes with a confirmed radar of the same period and place.
        """
        rows = sorted(self.snapshot(), key=lambda row: (row["iid"], row["number"] or math.inf, row["first_seen"]))
        confirmed = [row for row in rows if row["confirmed"]]
        for row in rows:
            del row["recent_fits"]
            own = Pin(row.pop("pin_lat"), row.pop("pin_lon"), row.pop("pin_note"))
            row["pin"] = None if own.lat is None else _compare(own, row, of_code=False)
            row["also_on"] = sorted({
                other["iid"] for other in confirmed
                if other["iid"] != row["iid"]
                and abs(other["period_s"] / row["period_s"] - 1) < _SAME_PERIOD
                and _distance_km(row["lat"], row["lon"], other["lat"], other["lon"]) < _SAME_SITE_KM
            })
        for iid, pin in code_pins.items():
            near = [
                (_distance_km(pin.lat, pin.lon, row["lat"], row["lon"]), index)
                for index, row in enumerate(confirmed) if row["iid"] == iid
            ]
            distance, index = min(near, default=(math.inf, -1))
            if distance < _PIN_SHOWN_KM and confirmed[index]["pin"] is None:
                confirmed[index]["pin"] = _compare(pin, confirmed[index], of_code=True)
        return rows

    def on_site_fit(self, message: dict) -> None:
        """Take a SITE_FIT message from the worker."""
        fit = Fit(
            float(message["ts"]), float(message["p"]), float(message["la"]), float(message["lo"]), int(message["n"]),
        )
        if not all(map(math.isfinite, fit)) or fit.period_s <= 0 or abs(fit.lat) > 90 or abs(fit.lon) > 180:
            raise ValueError(f"impossible site fit {fit}")
        self.add(int(message["i"]), fit)

    def add(self, iid: int, fit: Fit) -> RadarTrack:
        with self._lock:
            self._drop_old_tentative(fit.ts)
            near = [
                (track.distance_km(fit), index) for index, track in enumerate(self._tracks)
                if track.iid == iid and abs(fit.period_s / track.period_s - 1) < _SAME_PERIOD
            ]
            distance, index = min(near, default=(math.inf, -1))
            if distance < _SAME_SITE_KM:
                track = self._tracks[index]
            else:
                track = RadarTrack(iid)
                self._tracks.append(track)
            track.add(fit)
            if track.confirmed and track.number is None:
                track.number = 1 + max((t.number or 0 for t in self._tracks if t.iid == iid), default=0)
            self._unsaved.add(track)
            return track

    def _drop_old_tentative(self, now: float) -> None:
        old = [t for t in self._tracks if not t.confirmed and t.pin is None and now - t.last_seen > _TENTATIVE_MAX_AGE_S]
        for track in old:
            self._tracks.remove(track)
            self._unsaved.discard(track)
            if track.id is not None:
                self._dropped.add(track.id)

    def save(self, write: Callable[[list[dict], list[int]], list[int]]) -> int:
        """Pass changed rows and dropped ids to ``write``, which returns the rows' ids.

        Returns how many rows were written.
        """
        with self._save_lock:
            return self._save(write)

    def _save(self, write: Callable[[list[dict], list[int]], list[int]]) -> int:
        with self._lock:
            tracks = [track for track in self._tracks if track in self._unsaved]
            dropped = self._dropped
            rows = [track.to_row() for track in tracks]
            self._unsaved, self._dropped = set(), set()
        if not rows and not dropped:
            return 0
        try:
            ids = write(rows, sorted(dropped))
        except Exception:
            with self._lock:
                self._unsaved.update(track for track in tracks if track in self._tracks)
                self._dropped |= dropped
            raise
        with self._lock:
            for track, row_id in zip(tracks, ids, strict=True):
                track.id = row_id
        return len(rows)
