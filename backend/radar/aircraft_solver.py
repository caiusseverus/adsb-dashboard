"""One aircraft's position from the bearings and path lengths of the last WINDOW_US.

A bearing comes from when a radar's turning beam was on the aircraft; a path length (aircraft_ranging.py) puts
the aircraft on an ellipse with that radar and our receiver at its foci. One radar giving both is enough for a
place. The fit solves position and velocity together, so half a minute of measurements can be used, and height
where the aircraft reports none.

Most bursts do not show which of the radars on their code they answer. Such a Hint counts only where one of those
radars was pointing at the place; enough of them agreeing from enough radars can make a place on their own.

Every answer says how far wrong it is likely to be instead of passing or failing. No radar is treated
specially, and a measurement that disagrees with the rest loses its weight whoever it came from.

A place found before (Earlier) can stand in for what the last WINDOW_US lacks: follow() takes it as one more
measurement, carry() moves it on with nothing new.
"""
from __future__ import annotations

import math
from collections import defaultdict
from dataclasses import dataclass, field, replace
from functools import partial
from itertools import combinations

import numpy as np

from .aircraft_ranging import MAX_RANGE_KM, Path, azimuth, ecef, ecef_point, hearing_km, wrap

WINDOW_US = 30e6
KM_PER_DEG = 111.195

# How far measurements usually miss. A radar's own repeat with much the same error (its place, its sync), so
# repeats count for less than independent ones would.
BEARING_DEG = 1.5         # a burst's centre
BEAM_ONLY_DEG = 2.5       # one reply somewhere in the beam
# 68 % of 25,000 path lengths on five recordings missed by under 0.08 km from pinned radars and 0.09 from fitted ones,
# 90 % by under 0.15 and 0.17. With the room left here, 93 % of good places were within their expected error by day.
PATH_KM = 0.1
PATH_FITTED_KM = 0.25     # from a radar placed by our own fit, not a pin: a new one may be further off
REPEAT_SHARE = 0.5
SPEED_KM_S = 0.25
HEIGHT_KNOWN_KM, HEIGHT_USUAL_KM, HEIGHT_SPREAD_KM = 0.1, 7.0, 3.5

ONE_PLACE_KM = 2.0        # radars nearer than this stand on one airfield: seen from the aircraft they are one place
GOOD_KM, ROUGH_KM = 2.0, 15.0
MAX_MISS_BEARING, MAX_MISS_PATH = 3.0, 4.0   # in usual misses: past this a measurement disagrees
MIN_AGREE, MIN_TURNS = 0.65, 2               # share, and number, of radar turns that must agree
RIVAL_KM, RIVAL_COST = 10.0, 1.5             # a second place this far off fitting nearly as well
MIN_CROSSING_DEG = 15.0
_SEEDS, _REFINED = 12, 3
# Bursts whose radar is not known (Hint).
HINT_FIRST_DEG, HINT_DEG = 8.0, 5.0          # how far off a radar may point, before and after a first fit
HINT_APART_US = 0.3e6                        # nearer in time than this, two bursts are one turn's
HINT_TURNS, HINT_SHARE = 5, 0.4              # hints that must agree, and their share, to make a place on their own
HINT_SITES = 5                               # and from this many places, unless there is a range as well
HINT_LEAD, HINT_PLACES = 2, 4                # and by how many hints they must beat a place elsewhere
FASTEST_M_S = 400.0       # over the ground: every place on recordings that seemed faster was over 2.5 km off
# Earlier places. True tracks carried straight on for 30, 60 and 120 s were 0.3, 1.3 and 5 km off at 90 %: as if
# speeding up, or turning, this much all the time.
TURN_KM_S2 = 0.33e-3
# On recordings (13,000 tries) counting this much of what leaving a turn out shows took the good places over 2 km off
# from 43 to 26, and those over 10 km off a minute later from 85 to 45; 6 in 100 good ones, half of them under 0.4 km
# off, became rough.
SWAY_SHARE = 0.5
ROBUST = 1.5              # a miss this many times the usual one counts less, and ever less beyond
DOUBT = 2.0               # how much more to doubt an earlier place (variance): a radar's errors last, so it shares some
AGREE_SQ = 9.0            # two places agree within three of their joint spreads
_STEP = np.array([1e-3, 1e-3, 1e-5, 1e-5, 1e-3])
_TRIES = np.hstack([np.zeros((5, 1)), np.diag(_STEP)])[..., None]  # the place itself, and a step along each unknown
LOOKS = 200               # at most, at the misses, per fit; seven do mostly, but one with a bad measurement can creep on
DONE_KM = 0.002           # a step this short that gains next to nothing is the last


@dataclass(frozen=True, slots=True)
class Bearing:
    us: float
    radar_id: int
    deg: float
    usual_deg: float = BEARING_DEG
    hint: bool = False        # which radar it is was read from the place, not known beforehand


@dataclass(frozen=True, slots=True)
class Hint:
    """A burst whose code several radars use: one of them, or none we know, was pointing at the aircraft."""
    us: float
    options: tuple[tuple[int, float], ...]   # (radar id, where it pointed)
    usual_deg: float = BEAM_ONLY_DEG


@dataclass(frozen=True, slots=True)
class Radar:
    lat: float
    lon: float
    pinned: bool = True
    period_s: float = 4.0


@dataclass(slots=True)
class Fix:
    grade: str                    # good, rough, direction, none
    reason: str = ""
    us: float | None = None       # the time the place is for: the newest measurement's
    lat: float | None = None
    lon: float | None = None
    height_km: float | None = None
    height_reported: bool = False
    east_m_s: float | None = None
    north_m_s: float | None = None
    error_km: float | None = None  # the ellipse's half-length: in replays about nine in ten are within it
    minor_km: float | None = None
    major_deg: float | None = None
    range_radars: int = 0
    bearing_radars: int = 0
    reply_radars: int = 0          # of these, those known by the times of individual replies alone
    doubted: bool = False          # good but for what one turn does to it, or where its track leads
    tracked: bool = False          # a combined fit that used an earlier place
    evidence: list[dict] = field(default_factory=list)
    basis: str = "measured"        # or followed, with an earlier place, or carried on from one; clusters, combined
    carried_s: float | None = None
    spread: np.ndarray | None = field(default=None, repr=False, compare=False)  # covariance of east, north km and km/s


@dataclass(frozen=True, slots=True)
class Earlier:
    """A place found before, to go on from."""
    us: float
    lat: float
    lon: float
    east: float               # km/s
    north: float
    spread: np.ndarray
    confirmed: bool = False   # good, or an independent place agreed: only then may others build on it
    radars: frozenset = frozenset()

    @classmethod
    def of(cls, fix: Fix, confirmed: bool, radars=frozenset()) -> Earlier:
        return cls(fix.us, fix.lat, fix.lon, fix.east_m_s / 1000, fix.north_m_s / 1000, fix.spread, confirmed, radars)

    def at(self, us: float) -> Earlier:
        """Where it would be by then, and how far that is to be trusted."""
        s = (us - self.us) / 1e6
        move, turn = np.eye(4), np.zeros((4, 4))
        for i in (0, 1):
            move[i, i + 2] = s
            gain = np.zeros(4)
            gain[[i, i + 2]] = TURN_KM_S2 * s * s / 2, TURN_KM_S2 * s
            turn += np.outer(gain, gain)
        lat = self.lat + self.north * s / KM_PER_DEG
        lon = float(wrap(self.lon + self.east * s / (KM_PER_DEG * math.cos(math.radians(self.lat)))))
        spread = move @ (DOUBT * self.spread) @ move.T + turn + 1e-10 * np.eye(4)
        return replace(self, us=us, lat=lat, lon=lon, spread=spread)

    def agrees(self, fix: Fix) -> bool:
        """Whether a place found without this one is where this one leads."""
        here = self.at(fix.us)
        off = np.array([wrap(fix.lon - here.lon) * math.cos(math.radians(fix.lat)), fix.lat - here.lat]) * KM_PER_DEG
        return bool(off @ np.linalg.solve(here.spread[:2, :2] + fix.spread[:2, :2], off) < AGREE_SQ)


def _travel(lat, lon, deg, km):
    """The place km along a bearing. Takes numbers or arrays."""
    a, b, k = math.radians(lat), np.radians(deg), km / 6371.0
    p = np.arcsin(math.sin(a) * np.cos(k) + math.cos(a) * np.sin(k) * np.cos(b))
    q = np.arctan2(np.sin(b) * np.sin(k) * math.cos(a), np.cos(k) - math.sin(a) * np.sin(p))
    return np.degrees(p), wrap(lon + np.degrees(q))


def ray(radar: Radar, deg: float, km: float, steps: int = 8):
    """Points along a bearing, for a map."""
    return np.stack(_travel(radar.lat, radar.lon, deg, np.linspace(0, km, steps + 1)), -1).tolist()


def path_outline(radar: Radar, receiver, km: float, height_km: float, points: int = 72):
    """The places at a height whose path length is km: a closed line round radar and receiver, for a map."""
    site, rx = ecef(radar.lat, radar.lon, 0.05), ecef(*receiver, 0.05)
    deg = np.linspace(0, 360, points + 1)
    near, far = np.zeros(points + 1), np.full(points + 1, km)
    for _ in range(18):
        mid = (near + far) / 2
        xyz = ecef(*_travel(radar.lat, radar.lon, deg, mid), height_km)
        short = np.linalg.norm(xyz - site, axis=1) + np.linalg.norm(xyz - rx, axis=1) < km
        near, far = np.where(short, mid, near), np.where(short, far, mid)
    return np.stack(_travel(radar.lat, radar.lon, deg, near), -1).tolist()


def _on_path(radar: Radar, receiver, deg, km):
    """Where the ray from the radar meets the ellipse."""
    base = math.dist(ecef(radar.lat, radar.lon, 0.05), ecef(*receiver, 0.05))
    angle = math.radians(deg - float(azimuth(radar.lat, radar.lon, *receiver)))
    return _travel(radar.lat, radar.lon, deg, (km * km - base * base) / (2 * (km - base * math.cos(angle))))


def _cross(a, b):
    return a[1] * b[2] - a[2] * b[1], a[2] * b[0] - a[0] * b[2], a[0] * b[1] - a[1] * b[0]


def _crossing(a: Radar, deg_a, b: Radar, deg_b):
    """Where two bearings cross ahead of both radars, or None if they run too nearly alike."""
    def plane(r, deg):
        la, lo, t = map(math.radians, (r.lat, r.lon, deg))
        up = math.cos(la) * math.cos(lo), math.cos(la) * math.sin(lo), math.sin(la)
        north, east = (-math.sin(la) * math.cos(lo), -math.sin(la) * math.sin(lo), math.cos(la)), (-math.sin(lo), math.cos(lo), 0.0)
        ahead = tuple(n * math.cos(t) + e * math.sin(t) for n, e in zip(north, east))
        return up, ahead, _cross(up, ahead)
    (ua, aa, na), (ub, ab, nb) = plane(a, deg_a), plane(b, deg_b)
    line = _cross(na, nb)
    size = math.hypot(*line)
    if size < math.sin(math.radians(MIN_CROSSING_DEG)):
        return None
    size = math.copysign(size, math.sumprod(line, ua))
    p = tuple(x / size for x in line)
    if any(math.sumprod(p, way) <= 1e-9 for way in (ub, aa, ab)):  # 0 but for rounding: both radars at one place
        return None
    return math.degrees(math.asin(p[2])), math.degrees(math.atan2(p[1], p[0]))


def _per_turn(paths, radars):
    """One path length per radar and turn: a burst's replies all measure the same thing."""
    turns = defaultdict(list)
    for p in sorted(paths, key=lambda p: p.us):
        group = turns[p.radar_id]
        if group and p.us - group[-1][-1].us < radars[p.radar_id].period_s * 0.5e6:
            group[-1].append(p)
        else:
            group.append([p])
    out = []
    for groups in turns.values():
        for g in groups:
            mid = sorted(g, key=lambda p: p.km)[len(g) // 2]
            out.append(Path(mid.us, mid.radar_id, mid.km, mid.beam_deg, sum(p.partners for p in g)))
    return sorted(out, key=lambda p: p.us)


def solve(bearings, paths, radars: dict[int, Radar], receiver, height_km: float | None = None, hints=()) -> Fix:
    """receiver: (lat, lon). Measurements older than WINDOW_US before the newest are ignored.

    Hints are first left out. Then those that agree with the place join the fit; with no place, the hints
    that agree best with each other and the rest propose one.
    """
    bearings, paths = ([m for m in kind if m.radar_id in radars] for kind in (bearings, paths))
    fix = _solve(bearings, paths, radars, receiver, height_km)
    if fix.grade == "good":
        return fix
    hints = _new_hints(hints, bearings, paths, radars)
    if not hints:
        return fix
    newest = max(m.us for m in (*bearings, *paths, *hints))
    hints = [h for h in hints if newest - h.us <= WINDOW_US]
    if fix.lat is not None:
        better = _with_hints(fix, hints, bearings, paths, radars, receiver, height_km)
        return better if better is not None and better.lat is not None else fix
    bearings = [b for b in bearings if newest - b.us <= WINDOW_US]
    paths = [p for p in paths if newest - p.us <= WINDOW_US]
    ids = {i for h in hints for i, _ in h.options} | {b.radar_id for b in bearings}
    if len(hints) < HINT_TURNS or (not paths and len({(radars[i].lat, radars[i].lon) for i in ids}) < HINT_SITES):
        return fix
    found = []
    for lat, lon in _proposals(bearings, paths, hints, radars, receiver):
        start = Fix("rough", us=newest, lat=lat, lon=lon, east_m_s=0.0, north_m_s=0.0)
        for reach in (HINT_FIRST_DEG, HINT_DEG):
            start = _with_hints(start, hints, bearings, paths, radars, receiver, height_km, reach)
            if start is None or start.lat is None:
                break
        else:
            found.append((_hint_turns(start), start))
    if not found:
        return fix
    found.sort(key=lambda f: (-f[0], f[1].error_km))
    most, best = found[0]
    if most < HINT_TURNS or most < HINT_SHARE * len(hints):
        return fix
    # Few radars share few codes, so a wrong set of them can agree as well as the right one.
    sites = {(radars[e["radar_id"]].lat, radars[e["radar_id"]].lon) for e in best.evidence if e["agrees"]}
    if not best.range_radars and len(sites) < HINT_SITES:
        return fix
    if any(most - n < HINT_LEAD and _apart((f.lat, f.lon), (best.lat, best.lon)) > RIVAL_KM for n, f in found[1:]):
        return fix
    return best


def solve_with(guesses, fix: Fix, bearings, paths, radars, receiver, height_km: float | None = None, hints=()) -> Fix:
    """The place with those guessed path lengths that fit in, or fix, the one without any, if none does.

    A place found without them tells which are right. With none, all are tried together with the rest, and those that
    disagree with what comes out are left out. The last search looks for other places again: going on from the known one
    alone is no quicker once it has to be safe, and otherwise takes a wrong place where two fit."""
    if fix.grade == "good" or not guesses:
        return fix
    place = fix if fix.lat is not None else _solve(bearings, [*paths, *guesses], radars, receiver, height_km)
    chosen = borne_out(guesses, place, radars, receiver, height_km) if place.lat is not None else []
    if not chosen:
        return fix
    better = solve(bearings, [*paths, *chosen], radars, receiver, height_km, hints)
    return better if better.lat is not None else fix


def follow(bearings, paths, radars, receiver, earlier: Earlier, height_km: float | None = None, hints=()) -> Fix:
    """The place with an earlier one as one more measurement: one radar turn is then enough.

    Only what was measured after the earlier place counts, so nothing is used twice.
    """
    bearings, paths, hints = ([m for m in kind if m.us > earlier.us] for kind in (bearings, paths, hints))
    fix = _solve(bearings, paths, radars, receiver, height_km, earlier=earlier)
    if fix.lat is None:
        return fix
    hints = [h for h in _new_hints(hints, bearings, paths, radars) if 0 <= fix.us - h.us <= WINDOW_US]
    if hints:
        better = _with_hints(fix, hints, bearings, paths, radars, receiver, height_km, earlier=earlier)
        if better is not None and better.lat is not None:
            fix = better
    fix.basis = "followed"
    return fix


def borne_out(guesses, place: Fix | Earlier, radars, receiver, height_km: float | None = None) -> list[Path]:
    """The guessed path lengths that a place found without them agrees with, in length and in where the beam was."""
    if isinstance(place, Fix):
        place = Earlier.of(place, False)
    height, height_spread = (HEIGHT_USUAL_KM, HEIGHT_SPREAD_KM) if height_km is None else (height_km, HEIGHT_KNOWN_KM)
    rx, out = ecef(*receiver, 0.05), []
    for p in guesses:
        radar, here = radars[p.radar_id], place.at(p.us)
        per_lon = KM_PER_DEG * math.cos(math.radians(here.lat))
        # There, and 1 km east, north and up of it: how much its own uncertainty changes the length and the direction.
        lat = here.lat + np.array([0, 0, 1, 0]) / KM_PER_DEG
        lon = here.lon + np.array([0, 1, 0, 0]) / per_lon
        xyz = ecef(lat, lon, height + np.array([0, 0, 0, 1]))
        km = np.linalg.norm(xyz - ecef(radar.lat, radar.lon, 0.05), axis=1) + np.linalg.norm(xyz - rx, axis=1)
        deg = azimuth(radar.lat, radar.lon, lat, lon)
        spread = np.zeros((3, 3))
        spread[:2, :2], spread[2, 2] = here.spread[:2, :2], height_spread ** 2
        for off, each, usual in ((km[0] - p.km, km[1:] - km[0], PATH_KM if radar.pinned else PATH_FITTED_KM),
                                 (wrap(deg[0] - p.beam_deg), wrap(deg[1:] - deg[0]), BEAM_ONLY_DEG)):
            if off ** 2 > AGREE_SQ * (each @ spread @ each + usual ** 2):
                break
        else:
            out.append(p)
    return out


def carry(earlier: Earlier, us: float) -> Fix | None:
    """The earlier place moved on with nothing new, or None once that says too little."""
    here = earlier.at(us)
    minor, major, deg = _ellipse(here.spread)
    if major > ROUGH_KM:
        return None
    return Fix("rough", us=us, lat=here.lat, lon=here.lon, east_m_s=here.east * 1000, north_m_s=here.north * 1000,
               error_km=major, minor_km=minor, major_deg=deg, basis="carried", carried_s=(us - earlier.us) / 1e6)


def _ellipse(spread):
    """Half-width, half-length in km, and which way it is long, of a place's spread."""
    sizes, axes = np.linalg.eigh(spread[:2, :2])
    if not np.isfinite(sizes).all() or sizes[0] <= 0:
        raise np.linalg.LinAlgError("unbounded")
    minor, major = map(float, np.sqrt(sizes))
    return minor, major, math.degrees(math.atan2(axes[0, 1], axes[1, 1])) % 180


def _new_hints(hints, bearings, paths, radars):
    """The hints of turns nothing else was measured in, one per code and turn."""
    known = defaultdict(list)
    for m in (*bearings, *paths):
        known[m.radar_id].append(m.us)
    out, last = [], {}
    for h in sorted(hints, key=lambda h: h.us):
        options = tuple(o for o in h.options if o[0] in radars)
        ids = tuple(i for i, _ in options)
        if not ids or any(abs(h.us - us) < HINT_APART_US for i in ids for us in known[i]):
            continue
        if ids not in last or h.us - last[ids] >= HINT_APART_US:
            out.append(Hint(h.us, options, h.usual_deg))
        last[ids] = h.us
    return out


def _with_hints(fix, hints, bearings, paths, radars, receiver, height_km, reach=None, earlier=None):
    """Solve again from fix, with each hint that has a radar pointing within reach of it. None if no hint has."""
    per_lon = KM_PER_DEG * math.cos(math.radians(fix.lat))
    rows = [(n, h.us, i, deg) for n, h in enumerate(hints) for i, deg in h.options]
    s = (np.array([us for _, us, _, _ in rows]) - fix.us) / 1e9
    off = np.abs(wrap(np.array([deg for *_, deg in rows])
                      - azimuth(np.array([radars[i].lat for _, _, i, _ in rows]),
                                np.array([radars[i].lon for _, _, i, _ in rows]),
                                fix.lat + fix.north_m_s * s / KM_PER_DEG, fix.lon + fix.east_m_s * s / per_lon)))
    nearest = {}
    for (n, us, i, deg), miss in zip(rows, off.tolist()):
        if miss <= min(reach or HINT_DEG, nearest.get(n, (math.inf,))[0]):
            nearest[n] = miss, Bearing(us, i, deg, hints[n].usual_deg, True)
    chosen = [bearing for _, bearing in nearest.values()]
    if not chosen:
        return None
    return _solve([*bearings, *chosen], paths, radars, receiver, height_km, (fix.lat, fix.lon), earlier)


def _hint_turns(fix):
    return sum(e["kind"] == "bearing" and e["hint"] and e["agrees"] for e in fix.evidence)


def _proposals(bearings, paths, hints, radars, receiver):
    """The places most measurements point at: up to _REFINED, well apart. Motion is left to the fit."""
    lines = [(b.radar_id, b.deg, -1 - n) for n, b in enumerate(bearings)]
    lines += [(p.radar_id, p.beam_deg, -1 - len(bearings) - n) for n, p in enumerate(paths)]
    lines += [(i, deg, n) for n, h in enumerate(hints) for i, deg in h.options]
    lat, lon = (np.array([getattr(radars[i], k) for i, *_ in lines]) for k in ("lat", "lon"))
    deg, source = np.array([d for _, d, _ in lines]), np.array([n for *_, n in lines])
    la, lo, t = np.radians(lat), np.radians(lon), np.radians(deg)
    up = np.stack([np.cos(la) * np.cos(lo), np.cos(la) * np.sin(lo), np.sin(la)], -1)
    east = np.stack([-np.sin(lo), np.cos(lo), np.zeros_like(lo)], -1)
    ahead = np.cross(up, east) * np.cos(t)[:, None] + east * np.sin(t)[:, None]
    normal = np.cross(up, ahead)
    i, j = np.triu_indices(len(lines), 1)
    keep = (source[i] != source[j]) & ((lat[i] != lat[j]) | (lon[i] != lon[j]))
    i, j = i[keep], j[keep]
    line = np.cross(normal[i], normal[j])
    size = np.linalg.norm(line, axis=1)
    keep = size >= math.sin(math.radians(MIN_CROSSING_DEG))
    i, j, p = i[keep], j[keep], line[keep] / size[keep, None]
    p *= np.where((p * up[i]).sum(1) < 0, -1.0, 1.0)[:, None]
    ok = ((p * up[j]).sum(1) > 0) & ((p * ahead[i]).sum(1) > 0) & ((p * ahead[j]).sum(1) > 0)
    places = np.stack([np.degrees(np.arcsin(p[ok, 2])), np.degrees(np.arctan2(p[ok, 1], p[ok, 0]))], -1)
    ranged = [_on_path(radars[q.radar_id], receiver, q.beam_deg, q.km) for q in paths]
    places = np.concatenate([places, np.array(ranged, float).reshape(-1, 2)])
    near = np.linalg.norm(ecef(places[:, 0], places[:, 1], 0.0) - ecef(*receiver, 0.0), axis=-1) < MAX_RANGE_KM
    places = places[near]
    if not len(places):
        return []
    off = np.abs(wrap(deg - azimuth(lat, lon, places[:, :1], places[:, 1:])))
    fits = np.maximum(0, 1 - (off / HINT_FIRST_DEG) ** 2)
    score = np.zeros(len(places))
    for n in np.unique(source):
        score += fits[:, source == n].max(1) * (1 if n >= 0 else 2)
    out = []
    for k in np.argsort(-score):
        if all(_apart(places[k], o) > RIVAL_KM for o in out):
            out.append((float(places[k, 0]), float(places[k, 1])))
            if len(out) == HINT_PLACES:
                break
    return out


@dataclass(slots=True)
class _Fitted:
    x: np.ndarray
    cost: float
    miss: np.ndarray          # each measurement's, scaled by its usual miss
    slope: np.ndarray         # of the misses, a column per unknown
    settled: bool = False     # False: it was still getting better when it was stopped

    def curvature(self):
        """What the measurements say about x, those that disagree counting for less."""
        off = (self.miss / ROBUST) ** 2
        slope = self.slope * np.sqrt(np.maximum((1 - off) / (1 + off) ** 2, np.finfo(float).eps))[:, None]
        return slope.T @ slope


def _fit(residuals) -> _Fitted:
    """The x near 0 with the least misses, large ones counting ever less (Cauchy). residuals takes columns of tries.

    scipy's least_squares gives the same places, but for five unknowns and a few dozen measurements nearly all its
    time went into its own upkeep: this takes a quarter of it."""
    def look(x):
        rows = residuals(x[:, None, None] + _TRIES)
        off = (rows[0] / ROBUST) ** 2
        return (_Fitted(x, 0.5 * ROBUST ** 2 * float(np.log1p(off).sum()), rows[0], ((rows[1:] - rows[0]) / _STEP[:, None]).T),
                1 / (1 + off))

    (now, weight), damp, looks = look(np.zeros(5)), 1e-3, 1
    while looks < LOOKS:
        each = now.slope * weight[:, None]
        pull, held = each.T @ now.miss, each.T @ now.slope
        while looks < LOOKS:
            # What no measurement says anything about stays where it is.
            step = -np.linalg.solve(held + damp * np.diag(np.maximum(held.diagonal(), 1e-9)), pull)
            tried, its_weight = look(now.x + step)
            looks += 1
            if tried.cost < now.cost:
                break
            if np.abs(step[:2]).max() < DONE_KM / 20:
                now.settled = True
                return now
            damp = max(damp * 8, 1e-3)
        else:
            return now
        gain, now, weight, damp = now.cost - tried.cost, tried, its_weight, damp * 0.2
        if gain < 1e-5 * now.cost + 1e-9 and np.abs(step[:2]).max() < DONE_KM:
            now.settled = True
            break
    return now


def _solve(bearings, paths, radars, receiver, height_km, start=None, earlier: Earlier | None = None) -> Fix:
    """start: the place to refine, instead of looking for one. earlier: a place from before all of these."""
    bearings = [b for b in bearings if b.radar_id in radars]
    paths = [p for p in paths if p.radar_id in radars]
    if not bearings and not paths:
        return Fix("none", "no_measurement")
    newest = max(m.us for m in (*bearings, *paths))
    bearings = sorted((b for b in bearings if newest - b.us <= WINDOW_US), key=lambda b: b.us)
    paths = _per_turn([p for p in paths if newest - p.us <= WINDOW_US], radars)

    # A path also says roughly where the beam was, if no burst of that turn gave a better bearing.
    taken = defaultdict(list)
    for b in bearings:
        taken[b.radar_id].append(b.us)
    for p in paths:
        if all(abs(p.us - us) > radars[p.radar_id].period_s * 0.5e6 for us in taken[p.radar_id]):
            bearings.append(Bearing(p.us, p.radar_id, p.beam_deg, BEAM_ONLY_DEG))

    latest = {b.radar_id: b for b in sorted(bearings, key=lambda b: b.us)}
    if start:
        seeds = [start]
    else:
        seeds = [_on_path(radars[p.radar_id], receiver, p.beam_deg, p.km) for p in paths[-_SEEDS:]]
        for a, b in combinations(sorted(latest.values(), key=lambda b: -b.us)[:6], 2):
            place = _crossing(radars[a.radar_id], a.deg, radars[b.radar_id], b.deg)
            if place is not None:
                seeds.append(place)
    if earlier is not None:
        earlier = earlier.at(newest)
        whiten = np.linalg.cholesky(np.linalg.inv(earlier.spread))
        seeds.append((earlier.lat, earlier.lon))
    if not seeds:
        reason = "one_radar" if len(latest) == 1 else "no_crossing"
        return Fix("direction", reason, us=newest, bearing_radars=len(latest),
                   evidence=_evidence(bearings, paths, None, None, radars))

    known = height_km is not None
    height = height_km if known else HEIGHT_USUAL_KM
    place = places({m.radar_id for m in (*bearings, *paths)}, radars)
    rx = ecef(*receiver, 0.05)
    bt = np.array([(b.us - newest) / 1e6 for b in bearings])
    bdeg = np.array([b.deg for b in bearings])
    usual_b = np.array([b.usual_deg for b in bearings]) * _repeats([(place[b.radar_id], b.hint) for b in bearings])
    blat = np.array([radars[b.radar_id].lat for b in bearings])
    blon = np.array([radars[b.radar_id].lon for b in bearings])
    if paths:
        pt = np.array([(p.us - newest) / 1e6 for p in paths])
        pkm = np.array([p.km for p in paths])
        usual_p = (np.array([PATH_KM if radars[p.radar_id].pinned else PATH_FITTED_KM for p in paths])
                   * _repeats([place[p.radar_id] for p in paths]))
        sites = np.array([ecef(radars[p.radar_id].lat, radars[p.radar_id].lon, 0.05) for p in paths])

    def misses(x, at):
        """Degrees and km, for x = east, north km from at; east, north km/s; height km above the start.
        x may hold columns of several tries: a row of misses each."""
        per_lon = KM_PER_DEG * math.cos(math.radians(at[0]))
        b = wrap(bdeg - azimuth(blat, blon, at[0] + (x[1] + x[3] * bt) / KM_PER_DEG, at[1] + (x[0] + x[2] * bt) / per_lon))
        if not paths:
            return b, b[..., :0]
        xyz = ecef(at[0] + (x[1] + x[3] * pt) / KM_PER_DEG, at[1] + (x[0] + x[2] * pt) / per_lon, height + x[4])
        return b, np.sqrt(((xyz - sites) ** 2).sum(-1)) + np.sqrt(((xyz - rx) ** 2).sum(-1)) - pkm

    height_spread = HEIGHT_KNOWN_KM if known else HEIGHT_SPREAD_KM

    def usual(x, at):
        """What is known before measuring: the usual speeds, or where the earlier place leads."""
        if earlier is None:
            return np.stack([x[2] / SPEED_KM_S, x[3] / SPEED_KM_S], -1)
        per_lon = KM_PER_DEG * math.cos(math.radians(at[0]))
        return np.stack([x[0] - wrap(earlier.lon - at[1]) * per_lon, x[1] - (earlier.lat - at[0]) * KM_PER_DEG,
                         x[2] - earlier.east, x[3] - earlier.north], -1) @ whiten

    def residuals(x, at):
        b, p = misses(x, at)
        known_before = np.concatenate([usual(x, at), (x[4] / height_spread)[..., None]], -1)
        return np.concatenate([b / usual_b, p / usual_p if paths else p,
                               known_before.reshape(*b.shape[:-1], known_before.shape[-1])], -1)

    def support(at):
        b, p = misses(np.zeros(5), at)
        score = np.maximum(0, 1 - (b / 6) ** 2).sum()
        if paths:
            score += 2 * np.maximum(0, 1 - (p / (6 - 0.25 * pt)) ** 2).sum()
        return score

    starts = []
    for at in sorted(seeds, key=support, reverse=True):
        if all(_apart(at, other) > 5 for other in starts):
            starts.append(at)
        if len(starts) == _REFINED:
            break
    fits = []
    for at in starts:
        fit = _fit(partial(residuals, at=at))
        if fit.settled and math.isfinite(fit.cost):
            fits.append((fit.cost, at, fit))
    if not fits:
        return Fix("none", "no_convergence", us=newest)
    fits.sort(key=lambda f: f[0])
    cost, at, fit = fits[0]
    lat, lon = _place(at, fit.x)
    miss_b, miss_p = misses(fit.x, at)
    ok_b = np.abs(miss_b) <= MAX_MISS_BEARING * np.array([b.usual_deg for b in bearings])
    ok_p = (np.abs(miss_p) <= MAX_MISS_PATH * usual_p) if paths else np.empty(0, bool)
    turns = _turns([b for b in bearings if not b.hint], [ok for b, ok in zip(bearings, ok_b) if not b.hint],
                   paths, ok_p, radars)
    hinted = {b.radar_id for b, ok in zip(bearings, ok_b) if b.hint and ok}
    hint_turns = sum(bool(ok) for b, ok in zip(bearings, ok_b) if b.hint)
    ranges = {radar_id for radar_id, ok, ranged in turns if ok and ranged}
    pointing = {radar_id for radar_id, ok, _ in turns if ok} | hinted
    ranging, seeing = (len({place[i] for i in ids}) for ids in (ranges, pointing))
    result = Fix("rough", us=newest, lat=float(lat), lon=float(lon), height_km=float(height + fit.x[4]), height_reported=known,
                 east_m_s=float(fit.x[2] * 1000), north_m_s=float(fit.x[3] * 1000),
                 range_radars=len(ranges), bearing_radars=len(pointing),
                 evidence=_evidence(bearings, paths, (miss_b, ok_b), (miss_p, ok_p), radars))

    def refuse(reason):
        result.grade, result.reason = "direction", reason
        result.lat = result.lon = result.height_km = result.east_m_s = result.north_m_s = None
        return result

    agree = sum(ok for _, ok, _ in turns)
    if agree + hint_turns < (MIN_TURNS if earlier is None else 1):
        return refuse("too_few_turns")
    if agree < MIN_AGREE * len(turns) or (earlier is None and not ranges and seeing < 2):
        return refuse("measurements_disagree")
    if _apart((lat, lon), receiver) > hearing_km(height_km):
        return refuse("out_of_range")
    if math.hypot(result.east_m_s, result.north_m_s) > FASTEST_M_S:
        return refuse("too_fast")
    if any(c - cost < RIVAL_COST and _apart(_place(a, f.x), (lat, lon)) > RIVAL_KM for c, a, f in fits[1:]):
        return refuse("two_places_fit")
    turn = np.full(len(fit.miss), -1)
    turn[:len(bearings) + len(paths)] = _turn_numbers([*bearings, *paths], radars)
    try:
        result.spread = np.linalg.inv(fit.curvature())[:4, :4]
        close = ranging >= 2 and _ellipse(result.spread)[1] <= GOOD_KM
        result.spread = _widened(result.spread, _swayed(fit.slope, fit.miss, turn)[:, :4])
        result.minor_km, result.error_km, result.major_deg = _ellipse(result.spread)
    except np.linalg.LinAlgError:
        return refuse("unbounded")
    if result.error_km > ROUGH_KM:
        return refuse("too_uncertain")
    if close:
        result.grade, result.doubted = ("good", False) if result.error_km <= GOOD_KM else ("rough", True)
    return result


def _swayed(slope, miss, turn):
    """How a fit's place and speed move when one radar turn is left out: a row per turn, in the units of x.

    slope and miss are the fit's, each measurement scaled by its usual miss; turn numbers them, below 0 for what is
    known beforehand, which is never left out. Worked out from the slopes at the answer, so nothing is solved again."""
    weight = 1 / (1 + (miss / ROBUST) ** 2)
    n = int(turn.max()) + 1
    pull, held = np.zeros((n, slope.shape[1])), np.zeros((n, slope.shape[1], slope.shape[1]))
    each = slope * weight[:, None]
    ours = turn >= 0
    np.add.at(pull, turn[ours], each[ours] * miss[ours, None])
    np.add.at(held, turn[ours], each[ours, :, None] * slope[ours, None, :])
    return np.linalg.solve(each.T @ slope - held, pull[..., None])[..., 0]


def _widened(spread, sway):
    """The spread, made larger in the directions where leaving a turn out moves the answer further than it says.

    The spread supposes that every measurement misses by its usual amount. One that does not, a reply timed wrongly
    say, can bend place and speed to suit itself where there are few others, and then it seems to agree."""
    n = len(sway)
    root = np.linalg.cholesky(spread)
    seen = np.linalg.solve(root, sway.T) * math.sqrt((n - 1) / n * SWAY_SHARE)
    sizes, axes = np.linalg.eigh(seen @ seen.T)
    out = root @ axes
    return out * np.maximum(1.0, sizes) @ out.T


def _place(at, x):
    return (at[0] + float(x[1]) / KM_PER_DEG,
            float(wrap(at[1] + float(x[0]) / (KM_PER_DEG * math.cos(math.radians(at[0]))))))


def _apart(a, b):
    return math.dist(ecef_point(*a, 0.0), ecef_point(*b, 0.0))


def _turn_numbers(measured, radars):
    """Which turn of which radar each belongs to, numbered from 0."""
    order = sorted(range(len(measured)), key=lambda i: (measured[i].radar_id, measured[i].us))
    out, last, n = np.zeros(len(measured), int), None, -1
    for i in order:
        m = measured[i]
        if last is None or last.radar_id != m.radar_id or m.us - last.us >= radars[m.radar_id].period_s * 0.5e6:
            n += 1
        out[i], last = n, m
    return out


def places(ids, radars) -> dict:
    """For each of these radars, the one that stands for its place."""
    out, first = {}, []
    for i in sorted(ids):
        at = radars[i].lat, radars[i].lon
        out[i] = next((j for j, there in first if _apart(at, there) < ONE_PLACE_KM), i)
        if out[i] == i:
            first.append((i, at))
    return out


def _repeats(ids):
    """How much wider to take each measurement when its place gave several."""
    count = defaultdict(int)
    for i in ids:
        count[i] += 1
    return np.array([math.sqrt(1 + (count[i] - 1) * REPEAT_SHARE) for i in ids])


def _turns(bearings, ok_b, paths, ok_p, radars):
    """(radar, agrees, gave a range) for each turn of each radar. A turn agrees when all it measured does: a
    path length whose radar was pointing elsewhere is some other radar's."""
    turns = []
    rows = [(b.radar_id, b.us, ok, False) for b, ok in zip(bearings, ok_b)]
    rows += [(p.radar_id, p.us, ok, True) for p, ok in zip(paths, ok_p)]
    last = None
    for radar_id, us, ok, ranged in sorted(rows, key=lambda r: r[:2]):
        if last and last[0] == radar_id and us - last[1] < radars[radar_id].period_s * 0.5e6:
            turns[-1] = radar_id, turns[-1][1] and bool(ok), turns[-1][2] or ranged
        else:
            turns.append((radar_id, bool(ok), ranged))
        last = radar_id, us
    return turns


def _evidence(bearings, paths, miss_b, miss_p, radars):
    rows = []
    for kind, items, found in (("bearing", bearings, miss_b), ("path", paths, miss_p)):
        for i, m in enumerate(items):
            row = {"kind": kind, "us": m.us, "radar_id": m.radar_id,
                   "value": m.deg if kind == "bearing" else m.km}
            if found is not None:
                row["hint"] = kind == "bearing" and m.hint
                row["miss"], row["agrees"] = float(found[0][i]), bool(found[1][i])
            rows.append(row)
    return sorted(rows, key=lambda r: r["us"])
