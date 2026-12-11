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


@dataclass(eq=False)
class RadarTrack:
    iid: int
    id: int | None = None  # permanent once saved, never reused
    number: int | None = None  # 1, 2... on its code, given once confirmed and then kept
    fits: int = 0          # all fits ever, of which the newest are in `recent`
    first_seen: float = 0.0
    last_seen: float = 0.0
    recent: list[Fit] = field(default_factory=list)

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
        return {
            "id": self.id, "iid": self.iid, "number": self.number, "period_s": self.period_s, "lat": lat, "lon": lon,
            "spread_km": self.spread_km, "fits": self.fits, "first_seen": self.first_seen,
            "last_seen": self.last_seen, "recent_fits": json.dumps(self.recent),
        }

    @classmethod
    def from_row(cls, row: dict) -> RadarTrack:
        return cls(
            iid=row["iid"], id=row["id"], number=row["number"], fits=row["fits"], first_seen=row["first_seen"],
            last_seen=row["last_seen"], recent=[Fit(*f) for f in json.loads(row["recent_fits"])],
        )


class RadarTracks:
    """All known radars. Safe to use from several threads."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._tracks: list[RadarTrack] = []
        self._unsaved: set[RadarTrack] = set()
        self._dropped: set[int] = set()

    def load(self, rows: list[dict]) -> None:
        with self._lock:
            self._tracks = [RadarTrack.from_row(row) for row in rows]

    def snapshot(self) -> list[dict]:
        with self._lock:
            return [{**track.to_row(), "confirmed": track.confirmed} for track in self._tracks]

    def overview(self, pins: dict[int, tuple[float, float, str | None]]) -> list[dict]:
        """Every radar for display, by code.

        ``pin`` compares a code's pin with the confirmed radar nearest to it.
        ``also_on`` lists other codes with a confirmed radar of the same period and place.
        """
        rows = sorted(self.snapshot(), key=lambda row: (row["iid"], row["number"] or math.inf, row["first_seen"]))
        confirmed = [row for row in rows if row["confirmed"]]
        for row in rows:
            del row["recent_fits"]
            row["pin"] = None
            row["also_on"] = sorted({
                other["iid"] for other in confirmed
                if other["iid"] != row["iid"]
                and abs(other["period_s"] / row["period_s"] - 1) < _SAME_PERIOD
                and _distance_km(row["lat"], row["lon"], other["lat"], other["lon"]) < _SAME_SITE_KM
            })
        for iid, (lat, lon, note) in pins.items():
            near = [
                (_distance_km(lat, lon, row["lat"], row["lon"]), index)
                for index, row in enumerate(confirmed) if row["iid"] == iid
            ]
            distance, index = min(near, default=(math.inf, -1))
            if distance < _PIN_SHOWN_KM:
                confirmed[index]["pin"] = {"note": note, "distance_km": distance, "agrees": distance < _PIN_AGREES_KM}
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
        old = [t for t in self._tracks if not t.confirmed and now - t.last_seen > _TENTATIVE_MAX_AGE_S]
        for track in old:
            self._tracks.remove(track)
            self._unsaved.discard(track)
            if track.id is not None:
                self._dropped.add(track.id)

    def save(self, write: Callable[[list[dict], list[int]], list[int]]) -> int:
        """Pass changed rows and dropped ids to ``write``, which returns the rows' ids.

        Call from one thread at a time. Returns how many rows were written.
        """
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
