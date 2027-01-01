"""Where a radar is, from its pulses alone: no beam, no turn rate, no pin.

A pulse travels radar -> aircraft -> receiver. Where an aircraft sends its position, a wrong place for the radar
makes that way too long on one side and too short on the other. Radars that repeat their pulses (aircraft_pulses.py)
send the same one again and again, so replies of aircraft all around can be compared: PlaceBlocks collects them by
the half hour, and one fit finds the moment of each pulse, our clock and the radar's place together.

Of each block only the equations left for the few unknowns that matter are kept. places() puts the blocks of all
radars together: they share one receiver, and what its own place is off shows in all of them.

The radar list shows the places (tracks.py, use_pulse_places).
"""
from __future__ import annotations

import logging
import math
import time
from array import array
from collections import deque

import numpy as np

from .aircraft_pulses import Clock, PulseSequences
from .aircraft_ranging import C_KM_PER_US, azimuth, ecef, ecef_point, slowed_point

log = logging.getLogger(__name__)

# Collecting
BLOCK_US, BLOCK_MOST_US, BLOCK_LEAST_US = 1800e6, 5400e6, 600e6  # longer than the first only while replies are few
REPLIES, REPLIES_LEAST = 5000, 300       # more tell nothing new
WINDOW_US = 60e6                         # our clock runs evenly for so long
NEAR_US = 60.0                           # a reply this close to a known pulse answers it
WINDOW_LEAST, IN_STEP = 8, 0.45          # replies to judge a window by, and the share that must answer known pulses
WAITING = 20                             # blocks to be solved or saved; the oldest goes
_COLUMNS = 8                             # of a block: received µs, aircraft, lat, lon, height, pulse, late µs, window

# Solving. The unknowns, in km but for LAG (s) and HEIGHT (share of the height, times 11):
EAST, NORTH, LAG, HEIGHT, RX_EAST, RX_NORTH, SITE_HEIGHT = range(7)
FREE = (EAST, NORTH, LAG, HEIGHT)
_SIZE = 8                                # and what is left over, as the last column
ONE_PULSE_US = 100.0
SITE_KM = 0.05                           # height of radar and receiver, as the pulses are learnt with
RADAR_LEAST_KM, RECEIVER_LEAST_KM = 15.0, 5.0  # nearer aircraft: a small error of theirs turns the whole way
ROUNDS, WEIGH, NEAR_KM, LOST_KM = 4, 14, 0.05, 40.0
LEAST_LEFT_US = 0.3

# Putting blocks together. All were set on recordings of two stations and held on others (24 and 25 Dec 2026).
BLOCKS, TOGETHER_S = 2, 3400             # two do: 40 radars of other stations placed so were within 0.14 km (30 Dec 2026)
WINDOWS_IN_STEP, AIRCRAFT, DIRECTIONS_DEG = 0.9, 20, 40
WEAK_KM, HALVES_KM = 0.15, 0.40          # of a block: how well it tells its worst direction; its halves apart
AGREE_KM, FAR_KM, TURN_OFF = 1.0, 25.0, 0.005
NEWEST, NEWEST_OFF = 4, 2.0              # the newest blocks may be off all together by so many stated errors, or the radar moved
FLOOR_KM, TIMES = 0.10, 2.0              # of the stated error: what stays however steady, and times the scatter
STEADY_KM, RADARS = 0.15, 3              # radars that tell of the receiver, and how many it takes
RECEIVER_KM, RECEIVER_UNKNOWN_KM = 0.03, 0.20


class _Block:
    """One radar's replies while its sequence stays as it was learnt."""

    def __init__(self, train, code: int, site: tuple[float, float], us: float):
        self.train, self.learnt, self.code = train, train.learnt, code
        self.site = site                     # where the radar is listed; the way to an aircraft is counted from here
        self.cycle_us = train.cycle_us       # the train may have dropped it by the time this is solved
        self.first_us = self.last_us = us
        self.turn_s = 0.0
        self.replies = 0                     # that answered a known pulse
        self.rows = array("d")
        self.every = 1                       # of those, one in so many is kept
        self.aircraft: set[int] = set()
        self.windows: list[list[int]] = []   # replies, and those that answered a known pulse
        self._clock: Clock | None = None
        self._window_us = 0.0

    def add(self, site, sent_us: float, icao: int, place, us: float, clock: Clock) -> None:
        self.last_us = us
        if site != self.site:                # listed elsewhere since: one block, one place to count from
            at = ecef_point(*place)
            further = math.dist(at, ecef_point(*site, SITE_KM)) - math.dist(at, ecef_point(*self.site, SITE_KM))
            sent_us += further * slowed_point(place[2]) / C_KM_PER_US
        held = self._clock
        if held is None or (held.start, held.cycle_us) != (clock.start, clock.cycle_us) or us - self._window_us > WINDOW_US:
            self._clock = held = clock       # followed no further, so that nothing of its fit enters this one
            self._window_us = us
            self.windows.append([0, 0])
        window = self.windows[-1]
        window[0] += 1
        phase, off = self.train.nearest(sent_us)
        if phase is None or abs(off) > NEAR_US:
            return
        window[1] += 1
        self.aircraft.add(icao)
        self.replies += 1
        if self.replies % self.every:
            return
        half = held.cycle_us / 2
        late = (sent_us - held.start - held.offset(sent_us) - phase + half) % held.cycle_us - half
        self.rows.extend((us, icao, *place, phase, late, len(self.windows) - 1))
        if len(self.rows) >= 2 * REPLIES * _COLUMNS:
            self.rows = array("d", self.table()[1::2].tobytes())
            self.every *= 2

    def table(self) -> np.ndarray:
        return np.array(self.rows).reshape(-1, _COLUMNS)

    def full(self, us: float) -> bool:
        return us - self.first_us >= (BLOCK_US if self.replies >= REPLIES else BLOCK_MOST_US)

    def in_step(self) -> float:
        """The share of its windows whose replies answered known pulses."""
        judged = [known / heard >= IN_STEP for heard, known in self.windows if heard >= WINDOW_LEAST]
        return sum(judged) / len(judged) if judged else 0.0


class PlaceBlocks:
    """Collects the blocks of all radars and solves them one at a time. Used by the solving thread alone, but for
    take(), which another may call."""

    def __init__(self, receiver: tuple[float, float]):
        self.receiver = receiver
        self._open: dict[int, _Block] = {}
        self._ready: deque[tuple[int, _Block]] = deque(maxlen=WAITING)
        self._solved: deque[dict] = deque(maxlen=10 * WAITING)

    def add(self, replies, sequences: PulseSequences) -> None:
        """(radar id, code, where it is listed, when the pulse left as told from there, aircraft, its (lat, lon,
        height), received, turn period) of each reply, in order, after the sequences have learnt from them."""
        clocks: dict[int, tuple] = {}
        for radar_id, code, site, sent_us, icao, place, us, turn_s in replies:
            if radar_id not in clocks:
                train = sequences.train(radar_id)
                clocks[radar_id] = train, train.clock() if train else None
            train, clock = clocks[radar_id]
            block = self._open.get(radar_id)
            if block and (block.train is not train or block.learnt != train.learnt or block.full(us)):
                self._close(radar_id)
                block = None
            if clock is None:
                continue
            if block is None:
                block = self._open[radar_id] = _Block(train, code, site, us)
            block.turn_s = turn_s
            block.add(site, sent_us, icao, place, us, clock)

    def _close(self, radar_id: int) -> None:
        block = self._open.pop(radar_id)
        if block.replies >= REPLIES_LEAST and block.last_us - block.first_us >= BLOCK_LEAST_US:
            self._ready.append((radar_id, block))

    def finish(self) -> None:
        """At the end of a recording."""
        for radar_id in list(self._open):
            self._close(radar_id)

    def solve_next(self) -> bool:
        """The oldest finished block. False if there is none."""
        if not self._ready:
            return False
        radar_id, block = self._ready.popleft()
        found = solve(block.table(), block.site, self.receiver, block.turn_s)
        if found:
            self._solved.append({
                "ts": int(time.time()), "radar_id": radar_id, "code": block.code,
                "length_s": round((block.last_us - block.first_us) / 1e6), "turn_s": block.turn_s,
                "cycle_us": block.cycle_us, "replies": block.replies, "aircraft": len(block.aircraft),
                "in_step": block.in_step(), "rx_lat": self.receiver[0], "rx_lon": self.receiver[1], **found})
        return True

    def take(self, save) -> None:
        """Hand the solved blocks to save(rows). They are kept for the next time if it fails."""
        rows = list(self._solved)
        if rows:
            save(rows)
            for _ in range(min(len(rows), len(self._solved))):
                self._solved.popleft()

    def status(self) -> dict:
        return {"open": len(self._open), "to_solve": len(self._ready), "to_save": len(self._solved)}


def _enu(lat: float, lon: float) -> np.ndarray:
    """Unit vectors east and north."""
    a, b = math.radians(lat), math.radians(lon)
    return np.array([[-math.sin(b), math.cos(b), 0.0],
                     [-math.sin(a) * math.cos(b), -math.sin(a) * math.sin(b), math.cos(a)]])


def moved(place: tuple[float, float], east: float, north: float) -> tuple[float, float]:
    return place[0] + north / 111.2, place[1] + east / (111.32 * math.cos(math.radians(place[0])))


def apart(a: tuple[float, float], b: tuple[float, float]) -> np.ndarray:
    """East and north of b from a, km."""
    return np.array([(b[1] - a[1]) * 111.32 * math.cos(math.radians(a[0])), (b[0] - a[0]) * 111.2])


def _speeds(icao: np.ndarray, us: np.ndarray, km: np.ndarray, reach_us=45e6) -> np.ndarray:
    """How fast each reply's way grows, km/s, from the same aircraft's others around it; 0 where there are none."""
    order = np.lexsort((us, icao))
    who = np.unique(icao, return_inverse=True)[1]
    key = (who * 1e12 + us - us.min())[order]
    a, b = np.searchsorted(key, key - reach_us), np.searchsorted(key, key + reach_us, "right") - 1
    seconds, grown = (us[order][b] - us[order][a]) / 1e6, km[order][b] - km[order][a]
    out = np.empty(len(us))
    out[order] = np.clip(np.where(seconds > 3, grown / np.maximum(seconds, 3), 0), -0.7, 0.7)
    return out


def _turn_off(icao: np.ndarray, us: np.ndarray, bearing: np.ndarray, turn_s: float) -> float | None:
    """How far the radar's turn is from the one listed, as a share of it: by aircraft its beam met twice running."""
    order = np.lexsort((us, icao))
    icao, us, bearing = icao[order], us[order], bearing[order]
    first = np.append(True, (np.diff(icao) != 0) | (np.diff(us) > turn_s * 0.5e6))
    icao, us, bearing = icao[first], us[first], bearing[first]
    turned = 1 + ((np.diff(bearing) + 180) % 360 - 180) / 360
    off = np.diff(us) / 1e6 / turned / turn_s - 1
    off = off[(np.diff(icao) == 0) & (np.abs(off) < 0.2)]
    return float(np.median(off)) if len(off) >= 20 else None


def _reduced(slot, window, x, columns, weight) -> np.ndarray:
    """The equations left for the columns once the moment of every pulse, and our clock's offset and rate in every
    window, are taken out. The pulses go first: there can be a thousand, but none has to do with another."""
    windows, wide = int(window.max()) + 1, columns.shape[1]
    total = np.bincount(slot, weight)
    clocks, rest = 2 * windows, slice(2 * windows, None)
    by_pulse = np.zeros((len(total), clocks + wide))
    np.add.at(by_pulse, (slot, 2 * window), weight)
    np.add.at(by_pulse, (slot, 2 * window + 1), weight * x)
    whole = np.zeros((clocks + wide, clocks + wide))
    i = 2 * np.arange(windows)
    whole[i, i] = np.bincount(window, weight, windows)
    whole[i + 1, i + 1] = np.bincount(window, weight * x * x, windows)
    whole[i, i + 1] = whole[i + 1, i] = np.bincount(window, weight * x, windows)
    for k in range(wide):
        value = weight * columns[:, k]
        by_pulse[:, clocks + k] = np.bincount(slot, value, len(total))
        whole[i, clocks + k] = whole[clocks + k, i] = np.bincount(window, value, windows)
        whole[i + 1, clocks + k] = whole[clocks + k, i + 1] = np.bincount(window, value * x, windows)
    whole[rest, rest] = (columns * weight[:, None]).T @ columns
    whole -= (by_pulse / np.maximum(total, 1e-9)[:, None]).T @ by_pulse
    cross = whole[:clocks, rest]
    return whole[rest, rest] - cross.T @ np.linalg.pinv(whole[:clocks, :clocks], rcond=1e-9, hermitian=True) @ cross


def _answer(equations: np.ndarray, free=FREE, fixed: dict[int, float] | None = None) -> np.ndarray:
    """The free unknowns; the others are nothing, or as fixed. Of one set of equations, or of each in a stack."""
    free = list(free)
    right = equations[..., free, -1].copy()
    for i, value in (fixed or {}).items():
        right -= equations[..., free, i] * value
    return np.einsum("...ij,...j", np.linalg.pinv(equations[(..., *np.ix_(free, free))], rcond=1e-10), right)


def solve(rows: np.ndarray, site: tuple[float, float], receiver: tuple[float, float], turn_s: float = 0.0) -> dict | None:
    """One block, begun from the radar's listed place. None if it leads nowhere."""
    aircraft, rx = ecef(rows[:, 2], rows[:, 3], rows[:, 4]), ecef(*receiver, SITE_KM)
    from_rx = aircraft - rx
    down = np.linalg.norm(from_rx, axis=1)

    def ways(place):
        out = aircraft - ecef(*place, SITE_KM)
        return out, np.linalg.norm(out, axis=1)

    _, up = ways(site)
    ok = (up > RADAR_LEAST_KM) & (down > RECEIVER_LEAST_KM)
    if ok.sum() < REPLIES_LEAST:
        return None
    rows, aircraft, from_rx, down, listed = rows[ok], aircraft[ok], from_rx[ok], down[ok], up[ok]
    us, icao, lat, lon, high, phase, late, window = rows.T
    icao, window = icao.astype(int), np.unique(window, return_inverse=True)[1]
    phases, which = np.unique(phase, return_inverse=True)
    pulse = np.cumsum(np.append(0, np.diff(phases) > ONE_PULSE_US))  # one may be stored as several places
    middle = np.bincount(pulse, phases) / np.bincount(pulse)
    slot = pulse[which]
    late = late + phase - middle[slot]
    start = (np.bincount(window, us) / np.bincount(window))[window]
    x, speed = (us - start) / WINDOW_US, _speeds(icao, us, listed + down)
    to_rx = from_rx / down[:, None] @ _enu(*receiver).T
    place = site
    for _ in range(ROUNDS):
        out, up = ways(place)
        if up.min() < 1.0:
            return None
        steep = high / up + high / down
        columns = np.column_stack([-np.column_stack([out / up[:, None] @ _enu(*place).T, speed, steep * high / 11,
                                                     to_rx, steep]) / C_KM_PER_US,
                                   late - (up - listed) / C_KM_PER_US])
        weight = np.ones(len(us))
        for _ in range(WEIGH):
            equations = _reduced(slot, window, x, columns, weight)
            found = _answer(equations)
            left = _left(columns[:, -1] - columns[:, FREE] @ found, slot, window, x, weight)
            usual = max(1.4826 * float(np.median(np.abs(left))), LEAST_LEFT_US)
            weight = 1 / (1 + (left / (1.5 * usual)) ** 2)
        step = math.hypot(found[EAST], found[NORTH])
        if step > LOST_KM:
            return None
        if step < NEAR_KM:
            break
        place = moved(place, found[EAST], found[NORTH])
    else:                                    # the equations are for the place before the last step
        place = moved(place, -found[EAST], -found[NORTH])
    halves = [_reduced(slot, window, x, columns, weight * (icao % 2 == half)) for half in (0, 1)]
    bearing = azimuth(*place, lat, lon) % 360
    directions = np.bincount((bearing // 5).astype(int), minlength=72)
    return {"lat": place[0], "lon": place[1], "equations": np.stack([equations, *halves]), "left_us": usual,
            "directions_deg": int((directions > 0.002 * len(us)).sum() * 5), "pulses": len(middle),
            "from_listed_km": float(np.hypot(*apart(site, place))),
            "turn_off": _turn_off(icao, us, bearing, turn_s) if turn_s else None}


def _left(late, slot, window, x, weight, rounds=6) -> np.ndarray:
    """What the pulses' moments and our clock leave over, taken out in turn: near enough to weigh the replies by."""
    n, sx, sxx = (np.bincount(window, v) for v in (weight, weight * x, weight * x * x))
    apart_ = np.maximum(n * sxx - sx * sx, 1e-12)
    total, moment = np.maximum(np.bincount(slot, weight), 1e-9), 0.0
    for _ in range(rounds):
        now = weight * (late - moment)
        a, b = np.bincount(window, now), np.bincount(window, now * x)
        clock = ((sxx * a - sx * b) / apart_)[window] + ((n * b - sx * a) / apart_)[window] * x
        moment = (np.bincount(slot, weight * (late - clock)) / total)[slot]
    return late - clock - moment


# -- putting blocks together

def places(blocks: list[dict]) -> tuple[dict, dict]:
    """The place of each radar that has one, with its error; and why the others have none. All blocks are of one
    receiver position, oldest first. Second: how far off that is, and by how many radars.
    Blocks are worked out together where they can be: one by one they hold up everything else in Python for long."""
    radars: dict[int, list[dict]] = {}
    for block, tells in zip(blocks, _tells(blocks)):
        radars.setdefault(block["radar_id"], []).append((block, tells))
    answers, chosen, newest = {}, {}, {}
    for radar_id, own in radars.items():
        good = [block for block, tells in own if tells]
        equations = _around(good)
        refused = _refused(good, equations)
        if refused:
            answers[radar_id] = {"refused": refused, "blocks": len(good), "of": len(own)}
        else:
            chosen[radar_id] = (good[0]["lat"], good[0]["lon"]), equations
            newest[radar_id] = good[-1]["ts"]
    found = []
    for _, equations in chosen.values():
        if _scatter(_answer(equations[:, 0])[:, :2]) < STEADY_KM:
            found.append(np.median(_answer(equations[:, 0], (RX_EAST, RX_NORTH, *FREE))[:, :2], 0))
    if len(found) >= RADARS:
        found = np.array(found)
        off = np.median(found, 0)
        unsure = np.maximum(RECEIVER_KM, 1.4826 * np.median(np.abs(found - off), 0) * 1.25 / math.sqrt(len(found)))
    else:
        off, unsure = np.zeros(2), np.full(2, RECEIVER_UNKNOWN_KM)
    for radar_id, (centre, equations) in chosen.items():
        at = _answer(equations[:, 0], fixed={RX_EAST: off[0], RX_NORTH: off[1]})[:, :2]
        place, scatter = np.median(at, 0), _scatter(at)
        # How far the place goes for each km the receiver is off, east and north.
        goes = np.array([(_answer(equations[:, 0], fixed={i: 1.0}) - _answer(equations[:, 0]))[:, :2].mean(0)
                         for i in (RX_EAST, RX_NORTH)])
        by_receiver = float(np.sqrt(((goes * unsure[:, None]) ** 2).sum()))
        error = math.sqrt(FLOOR_KM ** 2 + (TIMES * scatter) ** 2 + by_receiver ** 2
                          + np.median(_halves_km(equations)) ** 2)
        counts = {"blocks": len(equations), "of": len(radars[radar_id])}
        if np.hypot(*(np.median(at[-NEWEST:], 0) - place)) > NEWEST_OFF * error:
            answers[radar_id] = {"refused": "moved", **counts}
            continue
        lat, lon = moved(centre, *place)
        answers[radar_id] = {"lat": float(lat), "lon": float(lon), "error_km": error, "ts": newest[radar_id], **counts}
    return answers, {"east_km": float(off[0]), "north_km": float(off[1]), "radars": len(found)}


def _tells(blocks: list[dict]) -> np.ndarray:
    """Which blocks can be trusted with a place: few aircraft can, if well spread and of one mind."""
    if not blocks:
        return np.empty(0, bool)
    weak = _weak_km(blocks)
    return (np.array([b["in_step"] >= WINDOWS_IN_STEP and b["aircraft"] >= AIRCRAFT
                      and b["directions_deg"] >= DIRECTIONS_DEG for b in blocks])
            & (weak[:, 0] <= WEAK_KM) & (_halves_km(np.array([b["equations"] for b in blocks])) <= HALVES_KM)
            & (weak[:, 1:] <= HALVES_KM).all(1))  # one that tells nothing seems to agree


def _weak_km(blocks: list[dict]) -> np.ndarray:
    """How far off the place may be in the direction told least, by what the replies leave over. Not all of its error:
    replies of one aircraft go wrong together. Per block by all its aircraft, and by each half."""
    east_north, others = [EAST, NORTH], [LAG, HEIGHT]
    whole = np.array([b["equations"] for b in blocks])
    cross = whole[(..., *np.ix_(east_north, others))]
    told = (whole[(..., *np.ix_(east_north, east_north))]
            - cross @ np.linalg.pinv(whole[(..., *np.ix_(others, others))]) @ cross.swapaxes(-1, -2))
    left_us = np.array([b["left_us"] for b in blocks])[:, None]
    return left_us / np.sqrt(np.maximum(np.linalg.eigvalsh(told)[..., 0], 1e-20))


def _halves_km(equations: np.ndarray) -> np.ndarray:
    """Per block how far apart the even and the odd aircraft put the radar."""
    even, odd = (_answer(equations[:, half])[:, :2] for half in (1, 2))
    return np.hypot(*(even - odd).T)


def _scatter(at: np.ndarray) -> float:
    return float(np.median(np.hypot(*(at - np.median(at, 0)).T)))


def _around(blocks: list[dict]) -> np.ndarray:
    """The blocks' equations, for a place counted from that of the first."""
    out = np.array([b["equations"] for b in blocks]).reshape(-1, 3, _SIZE, _SIZE)
    for equations, b in zip(out, blocks):
        east, north = apart((blocks[0]["lat"], blocks[0]["lon"]), (b["lat"], b["lon"]))
        equations[:, :, -1] += equations[:, :, EAST] * east + equations[:, :, NORTH] * north
    return out


def _refused(good: list[dict], equations: np.ndarray) -> str | None:
    if len(good) < BLOCKS or sum(b["length_s"] for b in good) < TOGETHER_S:
        return "too_little"
    turns = [b["turn_off"] for b in good if b["turn_off"] is not None]
    if not turns or abs(np.median(turns)) > TURN_OFF:
        return "turn"                        # not the radar it is listed as
    if _scatter(_answer(equations[:, 0])[:, :2]) > AGREE_KM:
        return "blocks_disagree"
    return "far" if np.median([b["from_listed_km"] for b in good]) > FAR_KM else None
