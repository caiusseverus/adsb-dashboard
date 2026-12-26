"""Aircraft that lose their GPS, and whether several near each other do so at once.

An ADS-B position message says in its type how sure the aircraft is of its place. One aircraft that goes from
sure to unsure has a fault; three near each other within a few minutes suggest that something disturbs GPS there.
Aircraft that were never sure while heard here are left out: that is their equipment.
"""
from __future__ import annotations

from dataclasses import dataclass, field

from utils_geo import haversine_nm

SAMPLE_S = 60
_SURE_MINUTES = 3        # an aircraft must have been sure for this long before a loss counts
_SURE_AGE_S = 300        # and that recently
_SILENT_MESSAGES = 10    # other ADS-B messages in a minute without a position: heard well enough to miss it
_SILENT_MINUTES = 2      # so long before that counts as a loss
_QUIET_S = 300           # a loss not heard of for this long is over
EVENT_AIRCRAFT = 3
EVENT_S = 300
EVENT_NM = 60

GOOD, POOR, SURFACE, OTHER = range(4)
# By message type. Sure means a place known within about 0.2 nm. Type 0 is a position message without a position.
KIND = bytes(POOR if t in (0, 22) or 13 <= t <= 18 else GOOD if 9 <= t <= 12 or t in (20, 21)
             else SURFACE if 5 <= t <= 8 else OTHER for t in range(32))


@dataclass
class Drop:
    icao: int
    ts: int
    ts_last: int
    kind: str                 # "poor": says it is unsure; "lost": sends no position any more
    lat: float                # where it was last sure
    lon: float
    altitude: int | None
    recovered: bool = False   # sure again; else it landed or went out of range
    over: bool = False
    event: int | None = None


@dataclass
class _Aircraft:
    sure: int = 0
    sure_ts: float = 0.0
    place: tuple | None = None
    silent: int = 0
    seen: float = 0.0
    drop: Drop | None = None


@dataclass
class Watch:
    aircraft: dict[int, _Aircraft] = field(default_factory=dict)
    recent: list[Drop] = field(default_factory=list)      # open, or begun in the last EVENT_S, or of an open event
    changed: dict[tuple[int, int], Drop] = field(default_factory=dict)  # to be saved
    hours: dict[int, list[int]] = field(default_factory=dict)  # to be added: minutes of aircraft sure, unsure, lost
    last_event: int = 0

    def resume(self, drops: list[Drop], last_event: int, now: float) -> None:
        """After a restart: go on with the losses that were open a moment ago."""
        self.last_event = last_event
        for drop in drops:
            self.recent.append(drop)
            if not drop.over:
                self.aircraft[drop.icao] = _Aircraft(seen=now, drop=drop)

    def step(self, now: float, values: list[tuple]) -> None:
        """One minute: address, numbers of messages of each kind, and latitude, longitude, altitude or None."""
        now = int(now)
        total = self.hours.setdefault(now // 3600 * 3600, [0, 0, 0])
        begun = []
        for icao, counts, *place in values:
            known = self.aircraft.setdefault(icao, _Aircraft())
            known.seen = now
            if counts[SURFACE]:
                self._end(known.drop)
                del self.aircraft[icao]
            elif counts[GOOD] or counts[POOR]:
                known.silent = 0
                if counts[GOOD] >= counts[POOR]:
                    total[0] += 1
                    self._sure(known, now, place)
                else:
                    total[1] += 1
                    begun += self._unsure(known, icao, now, "poor")
            elif counts[OTHER] >= _SILENT_MESSAGES:
                known.silent += 1
                if known.drop or known.silent >= _SILENT_MINUTES and known.sure:
                    total[2] += 1
                    begun += self._unsure(known, icao, now, "lost")
            else:
                known.silent = 0
        for icao, known in list(self.aircraft.items()):
            if known.drop and now - known.drop.ts_last > _QUIET_S:
                self._end(known.drop)
                known.drop = None
            if now - known.seen > 2 * _QUIET_S:
                del self.aircraft[icao]
        for drop in begun:
            self.recent.append(drop)
            self._join(drop)
        live = {d.event for d in self.recent if d.event and not d.over}
        self.recent = [d for d in self.recent if not d.over or now - d.ts <= EVENT_S + SAMPLE_S or d.event in live]

    def _sure(self, known: _Aircraft, now: int, place: list) -> None:
        if known.drop:
            known.drop.recovered = True
            self._end(known.drop)
            known.drop = None
        known.sure = known.sure + 1 if 0 <= now - known.sure_ts <= _SURE_AGE_S else 1
        known.sure_ts = now
        if place[0] is not None:
            known.place = tuple(place)

    def _unsure(self, known: _Aircraft, icao: int, now: int, kind: str) -> list[Drop]:
        if known.drop:
            known.drop.ts_last = now
            self._change(known.drop)
            return []
        if known.sure < _SURE_MINUTES or known.place is None or not 0 <= now - known.sure_ts <= _SURE_AGE_S:
            return []
        begin = now - SAMPLE_S * (_SILENT_MINUTES if kind == "lost" else 1)
        known.drop = Drop(icao, begin, now, kind, *known.place)
        known.sure = 0
        self._change(known.drop)
        return [known.drop]

    def _change(self, drop: Drop) -> None:
        self.changed[drop.icao, drop.ts] = drop

    def _end(self, drop: Drop | None) -> None:
        if drop:
            drop.over = True
            self._change(drop)

    def _join(self, drop: Drop) -> None:
        """Put a new loss with an event that is still on, or begin one with the others near it."""
        near = [d for d in self.recent if d.icao != drop.icao and _near(d, drop)]
        live = {d.event for d in self.recent if d.event and not d.over}
        event = next((d.event for d in near if d.event in live or d.event and abs(d.ts - drop.ts) <= EVENT_S), None)
        members = [drop]
        if event is None:
            for other in near:
                if (abs(other.ts - drop.ts) <= EVENT_S and all(_near(other, m) for m in members)
                        and all(other.icao != m.icao for m in members)):
                    members.append(other)
            if len(members) < EVENT_AIRCRAFT:
                return
            self.last_event = event = self.last_event + 1
        for member in members:
            member.event = event
            self._change(member)


def _near(a: Drop, b: Drop) -> bool:
    return haversine_nm(a.lat, a.lon, b.lat, b.lon) <= EVENT_NM


watch = Watch()
