"""Path lengths to aircraft from replies to the same radar pulse.

Every aircraft in a radar's beam hears the same interrogation. Each reply reaches our receiver after the
pulse has travelled radar -> aircraft -> receiver, so two replies to one pulse arrive apart by the difference
of those paths alone. When one of the two aircraft sends its position its path is known, and with it the
other's: a range, good to some tens of metres, from ordinary replies at one receiver.

Two replies on one code within PAIR_US of each other can only be to one pulse of a radar whose beam is on the
partner. Which radar that is, the partner's position and the radars' beams say.

All times are the receiver's clock in µs. Nothing here reads a position of the aircraft being located.
"""
from __future__ import annotations

import math
from bisect import bisect_left, bisect_right, insort
from dataclasses import dataclass
from statistics import median

import numpy as np

C_KM_PER_US = 0.299792458
AIR, AIR_KM = 315e-6, 7.35   # how much air slows a signal at the ground, and the height by which that falls to 1/e (ITU-R P.453)
USUAL_HEIGHT_KM = 7.0      # of an aircraft whose height is not known
PAIR_US = 3000.0          # path lengths differ by at most MAX_PATH_KM, or 3 ms
MAX_PATH_KM = 900.0
BEAM_DEG = 4.0            # how far from the beam's centre a partner may be
BEAM_WIDEST_DEG = BEAM_DEG + 1.0  # with what its height and the curve of the earth add
BEAM_AGE_US = 20e6        # how old a beam report may be
BEAM_TRUST_US = 60e6      # how long a beam is used after the last burst that agreed with it
POSITION_GAP_US = 6e6     # longest gap a partner's position is interpolated across
MAX_RANGE_KM = 700.0
BEYOND_HORIZON_KM = 50.0  # for the antenna's own height and bending; 3 in 100,000 ADS-B positions lie over 32 km beyond
STRAY_US = 70e3           # a reply this far from the rest of its burst was mostly asked for by another radar: 13 of 19
RADAR_HIGHER_KM = 150.0   # how much further a radar on a mountain sees than a receiver hears
AGREE_KM = 1.0            # partners that heard the same pulse agree far better than this
_A, _E2 = 6378.137, 6.69437999014e-3


def ecef(lat, lon, height_km):
    """WGS84 to earth-centred km. Takes numbers or arrays."""
    la, lo = np.radians(lat), np.radians(lon)
    n = _A / np.sqrt(1 - _E2 * np.sin(la) ** 2)
    return np.stack([(n + height_km) * np.cos(la) * np.cos(lo), (n + height_km) * np.cos(la) * np.sin(lo),
                     (n * (1 - _E2) + height_km) * np.sin(la)], -1)


def ecef_point(lat: float, lon: float, height_km: float) -> tuple[float, float, float]:
    """The same for one place, many times faster."""
    la, lo = math.radians(lat), math.radians(lon)
    sin = math.sin(la)
    n = _A / math.sqrt(1 - _E2 * sin * sin)
    out = (n + height_km) * math.cos(la)
    return out * math.cos(lo), out * math.sin(lo), (n * (1 - _E2) + height_km) * sin


def slowed(height_km):
    """How much longer than in a vacuum a signal takes between the ground and this height, as a factor: the same for
    radar to aircraft as for aircraft to receiver. Takes a number or an array."""
    h = np.maximum(height_km, 0.01) / AIR_KM
    return 1 + AIR * -np.expm1(-h) / h


def slowed_point(height_km: float) -> float:
    """The same for one height."""
    h = max(height_km, 0.01) / AIR_KM
    return 1 + AIR * -math.expm1(-h) / h


def azimuth(lat, lon, to_lat, to_lon):
    """Initial great-circle bearing in degrees, -180 to 180. Takes numbers or arrays."""
    a, b, d = np.radians(lat), np.radians(to_lat), np.radians(np.subtract(to_lon, lon))
    return np.degrees(np.arctan2(np.sin(d) * np.cos(b), np.cos(a) * np.sin(b) - np.sin(a) * np.cos(b) * np.cos(d)))


def azimuth_point(lat: float, lon: float, to_lat: float, to_lon: float) -> float:
    """The same for one place."""
    a, b, d = math.radians(lat), math.radians(to_lat), math.radians(to_lon - lon)
    return math.degrees(math.atan2(math.sin(d) * math.cos(b),
                                   math.cos(a) * math.sin(b) - math.sin(a) * math.cos(b) * math.cos(d)))


def wrap(deg):
    return (deg + 180) % 360 - 180


def hearing_km(height_km: float | None) -> float:
    """How far off an aircraft at this height can be heard: radio reaches a little past the horizon."""
    if height_km is None:
        return MAX_RANGE_KM
    return min(MAX_RANGE_KM, 4.12 * math.sqrt(max(height_km, 0.0) * 1000) + BEYOND_HORIZON_KM)


def arrivals(event: dict) -> list[float]:
    """When each reply of a burst came, without those far from all others of it. Where all are, a slow radar's beam with
    most replies missed, nothing tells which are astray."""
    us = event.get("first_us")
    if not us:
        return []
    times, gaps = [us], event.get("gaps_us")
    if not gaps:
        return times
    for gap in gaps:
        times.append(times[-1] + gap)
    gaps = [math.inf, *gaps, math.inf]
    return [t for t, before, after in zip(times, gaps, gaps[1:]) if min(before, after) <= STRAY_US] or times


class PositionLog:
    """Recent positions of the aircraft that send them."""

    def __init__(self, gap_us: float = POSITION_GAP_US):
        self._tracks: dict[int, list[tuple]] = {}
        self._gap_us = gap_us

    def add(self, icao: int, us: float, lat: float, lon: float, height_km: float) -> None:
        track = self._tracks.setdefault(icao, [])
        if not track or us > track[-1][0]:
            track.append((us, lat, lon, height_km))
        elif us != track[bisect_left(track, (us,))][0]:
            insort(track, (us, lat, lon, height_km))

    def has(self, icao: int) -> bool:
        return icao in self._tracks

    def at(self, icao: int, us: float):
        """(lat, lon, height km) between two reports, or None. Never extrapolates."""
        track = self._tracks.get(icao)
        if not track:
            return None
        i = bisect_left(track, (us,))
        if i < len(track) and track[i][0] == us:
            return track[i][1:]
        if not 0 < i < len(track):
            return None
        a, b = track[i - 1], track[i]
        if b[0] - a[0] > self._gap_us:
            return None
        f = (us - a[0]) / (b[0] - a[0])
        return a[1] + f * (b[1] - a[1]), a[2] + f * wrap(b[2] - a[2]), a[3] + f * (b[3] - a[3])

    def speed_km_s(self, icao: int, us: float, around_us: float = 15e6) -> float | None:
        """How fast it went about then, from the first and last report near it; None if those are too close together."""
        near = [r for r in self._tracks.get(icao, ()) if abs(r[0] - us) <= around_us]
        if len(near) < 2 or near[-1][0] - near[0][0] < around_us / 4:
            return None
        (first, lat, lon, _), (last, lat2, lon2, _) = near[0], near[-1]
        return 111.2 * math.hypot(lat2 - lat, wrap(lon2 - lon) * math.cos(math.radians(lat))) / (last - first) * 1e6

    def all_at(self, us: float) -> dict[int, tuple[float, float, float]]:
        return {icao: at for icao in self._tracks if (at := self.at(icao, us)) is not None}

    def prune(self, before_us: float) -> None:
        for icao, track in list(self._tracks.items()):
            del track[:bisect_left(track, (before_us,))]
            if not track:
                del self._tracks[icao]

    def clear(self) -> None:
        self._tracks.clear()

    def __len__(self):
        return len(self._tracks)


class ReplyLog:
    """Recent all-call replies of every aircraft, by code: when, whose, and the radar answered (0: not known)."""

    def __init__(self):
        self._codes: dict[int, list[tuple[float, int, int]]] = {}

    def add(self, event: dict) -> None:
        times = arrivals(event)
        if not times:
            return  # contract 1: no arrival times
        log = self._codes.setdefault(event["code"], [])
        radar = event["radar_id"] if event.get("usable") else 0
        for us in times:
            if not log or us >= log[-1][0]:
                log.append((us, event["icao"], radar))
            else:
                insort(log, (us, event["icao"], radar))

    def near(self, code: int, us: float, span_us: float = PAIR_US):
        log = self._codes.get(code, [])
        return log[bisect_left(log, (us - span_us,)):bisect_right(log, (us + span_us, 1 << 24))]

    def prune(self, before_us: float) -> None:
        for log in self._codes.values():
            del log[:bisect_left(log, (before_us,))]

    def clear(self) -> None:
        self._codes.clear()


def beam_at(reports, us: float):
    """The report in force at us: the latest not after it, else the first soon after. None if its radar was not heard
    where it says for BEAM_TRUST_US: the worker sends a beam for half an hour after the last burst that agreed."""
    if not reports:
        return None
    i = bisect_right(reports, us, key=lambda b: b.at_us)
    beam = reports[i - 1] if i else reports[0]
    if abs(us - beam.at_us) > BEAM_AGE_US or beam.agreed_us is not None and us - beam.agreed_us > BEAM_TRUST_US:
        return None
    return beam


@dataclass(frozen=True, slots=True)
class Path:
    """Radar -> aircraft -> receiver, in km, and where the radar pointed then."""
    us: float
    radar_id: int
    km: float
    beam_deg: float
    partners: int
    guess: bool = False       # which radar it is of was read from its pulses alone


def _can_be(km: float, site, beam, us: float, receiver_xyz, farthest: float) -> bool:
    """Whether a path is that long to a place in the beam that both the radar and the receiver can hear."""
    base = math.dist(receiver_xyz, site)
    if not base < km <= MAX_PATH_KM:
        return False
    la, lo, t = math.radians(beam.lat), math.radians(beam.lon), math.radians(beam.azimuth(us))
    x, y, z = (r - s for r, s in zip(receiver_xyz, site))
    north = -math.sin(la) * (x * math.cos(lo) + y * math.sin(lo)) + z * math.cos(la)
    east = y * math.cos(lo) - x * math.sin(lo)
    # Near the line to the receiver a degree moves the place by many km, so all of the beam's width counts.
    off = math.degrees(math.acos(max(-1.0, min(1.0, (north * math.cos(t) + east * math.sin(t)) / max(base, 1e-6)))))
    far, near = ((km * km - base * base) / (2 * (km - base * math.cos(math.radians(deg))))
                 for deg in (max(0.0, off - BEAM_WIDEST_DEG), min(180.0, off + BEAM_WIDEST_DEG)))
    return max(near, km - farthest) <= min(far, farthest + RADAR_HIGHER_KM)


def path_lengths(event: dict, replies: ReplyLog, beams: dict, positions: PositionLog, receiver_xyz,
                 height_km: float | None = None) -> list[Path]:
    """One burst's path lengths, a Path per reply that has a partner. The aircraft's own position is never
    used, even if known; its height is, for the air on the way. A reply that fits pulses of two radars at once is dropped.
    """
    code = event["code"]
    answered = event["radar_id"] if event.get("usable") else 0
    radars = [r for i, r in beams.items() if r and r[-1].code == code and answered in (0, i)]
    own = slowed_point(USUAL_HEIGHT_KM if height_km is None else height_km)
    farthest = hearing_km(height_km)
    out = []
    for us in arrivals(event):
        found: dict[int, list[float]] = {}
        for partner_us, icao, theirs in replies.near(code, us):
            if icao == event["icao"] or answered and theirs not in (0, answered):
                continue
            place = positions.at(icao, partner_us)
            if place is None:
                continue
            xyz = ecef_point(*place)
            for reports in radars:
                beam = beam_at(reports, partner_us)
                if beam is None or theirs not in (0, beam.radar_id) or abs(wrap(
                        azimuth_point(beam.lat, beam.lon, place[0], place[1]) - beam.azimuth(partner_us))) > BEAM_DEG:
                    continue
                site = ecef_point(beam.lat, beam.lon, 0.05)
                km = ((math.dist(xyz, site) + math.dist(xyz, receiver_xyz)) * slowed_point(place[2])
                      + (us - partner_us) * C_KM_PER_US) / own
                if _can_be(km, site, beam, partner_us, receiver_xyz, farthest):
                    found.setdefault(beam.radar_id, []).append(km)
        if len(found) == 1:
            (radar_id, km), = found.items()
            # One that heard another pulse, where a radar sends two within PAIR_US, is hundreds of km out.
            usual = median(km)
            km = [x for x in km if abs(x - usual) <= AGREE_KM]
            if km and (beam := beam_at(beams[radar_id], us)):  # the partner's reply can be the last one it covers
                out.append(Path(us, radar_id, median(km), beam.azimuth(us), len(km)))
    return out
