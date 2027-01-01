"""Where a radar is, from aircraft that answer the same pulse. Which of these places are used: tracks.py, bears_out.

pulse_place.py needs a radar that repeats a sequence of pulses. Here none is needed: two aircraft in the beam at once
answer one pulse, and what is left between their replies, once the ways there and back are taken out, tells how far
out the radar's listed place is. No clock is needed either.

PairBlocks keeps two minutes of all replies on each code, then picks each listed radar's by its turning beam, not by
the worker's sorting: that leaves out every burst of one reply, and its strays moved places by a kilometre and more.
Replies whose pulse nobody else answered are dropped. A block of them is reduced to the equations for the few
unknowns, and places() puts a radar's blocks together, with the receiver's own place shared by all.

It tells that a radar of this code and turn stands there. Where another listed on the code turns alike, it cannot tell
which of the two it is: such a block names the other (alike).

Limits were set on one recording and held on four others (28 Dec 2026).
"""
from __future__ import annotations

import logging
import math
import time
from array import array
from collections import deque
from itertools import chain

import numpy as np

from .aircraft_ranging import C_KM_PER_US, ecef, slowed
from .pulse_place import RADAR_LEAST_KM, RECEIVER_LEAST_KM, SITE_KM, TURN_OFF, _enu, _turn_off, apart, moved

log = logging.getLogger(__name__)

# Picking a radar's replies
WINDOW_US = 120e6                       # the turn is taken as even for so long
TURNS = 1 + np.arange(-0.008, 0.0081, 0.0002)  # tried, times the listed one
BEAM_S = 0.07                           # a reply this near the beam's middle is the radar's
WINDOW_LEAST = 40                       # replies on the code
ONE_PULSE_US = 4.0                      # replies sent within this of the next answered one pulse
SAME_US, SAME_DEG = 0.4, 6.0            # as near as this, and in one direction, they surely did

# Blocks
BLOCK_US, BLOCK_MOST_US = 1800e6, 5400e6  # longer than the first only while pairs are few
PAIRS_FULL, PAIRS_LEAST, PAIRS_KEPT = 4000, 1000, 10000  # more than the last tell nothing new
LISTED_KM = 3.0                         # listed further off than this since: another block. Less, as when its place is
                                        # taken from here, and the block goes on from where it began
WAITING = 20                            # blocks to be saved; the oldest goes
WAITING_WINDOWS = 2                     # not yet picked from; then the oldest goes
_COLUMNS = 6                            # of a reply: received µs, aircraft, lat, lon, height, code or pulse

# Solving. The unknowns, in km but for HEIGHT (share of the height, times 5); what is left over is the last column.
EAST, NORTH, HEIGHT, RX_EAST, RX_NORTH = range(5)
FREE, SHARED = [EAST, NORTH, HEIGHT], [RX_EAST, RX_NORTH]
_SIZE = 6
ROUNDS, WEIGH, NEAR_KM, LOST_KM, LEAST_LEFT_KM = 6, 12, 0.005, 40.0, 0.005

# Putting blocks together
PAIRS, ERROR_KM, FLOOR_KM, FAR_KM = 4000, 0.5, 0.20, 15.0
LEFT_KM, SHARE = 0.05, 0.8              # what pairs may leave over; and of the pairs on the code, how many are in the beam
ALIKE = 0.005                           # turns this near each other, as a share, cannot be told apart
AIRCRAFT, WEAK_KM, WEAK_HALF_KM = 20, 0.15, 0.40  # how well the direction told least is told, by all and by each half
RADARS = 3                              # it takes to find the receiver
RECEIVER_WEAK_KM = 0.10                 # how well the direction told least of its place must be told
NEWEST, NEWEST_OFF = 4, 2.0             # blocks, and stated errors they may be off all together, or the radar moved


def in_beam(sent_us: np.ndarray, bearing: np.ndarray, turn_s: float) -> np.ndarray:
    """Which replies of one window came as the radar's beam passed: the turn and direction that most of them fit.
    bearing: of the aircraft from the radar, as a share of a turn."""
    out = np.zeros(len(sent_us), bool)
    if len(sent_us) < WINDOW_LEAST:
        return out
    at = (sent_us - sent_us.min()) / 1e6 - WINDOW_US / 2e6
    most, turn, first = 0, 0.0, 0.0
    for tried in turn_s * TURNS:
        counts = np.bincount((np.mod(at / tried - bearing, 1) * 60).astype(int) % 60, minlength=60)
        counts = counts + np.roll(counts, 1)
        if counts.max() > most:
            most, turn, first = counts.max(), tried, counts.argmax() / 60
    if most < max(15, 0.05 * len(at)):    # chance puts a thirtieth there
        return out

    def off():
        late = at / turn - bearing - first
        return late - np.round(late)
    for _ in range(4):
        late = off()
        near = np.abs(late) * turn < 0.12
        if near.sum() < 10:
            break
        slope, level = np.polyfit(at[near] / turn, late[near] * turn, 1)
        turn += 0.8 * slope
        first += 0.8 * level / turn
    return np.abs(off()) * turn < BEAM_S


class _Block:
    """The replies of one radar that share a pulse with another aircraft's."""

    def __init__(self, radar: dict, code: int, us: float):
        self.radar, self.code, self.first_us = radar, code, us
        self.site = radar["lat"], radar["lon"]
        self.rows: list[np.ndarray] = []
        self.visits: list[np.ndarray] = []   # aircraft, µs, bearing: as the beam met each
        self.pairs = self.kept = self.pulses = 0
        self.every = 1                       # of the pulses, one in so many is kept
        self.near = self.near_mine = 0       # replies on the code that surely share a pulse, and those in the beam
        self.aircraft: set[int] = set()
        self.alike: int | None = None

    def add(self, window: np.ndarray, receiver_xyz: np.ndarray) -> None:
        """What is this radar's of all replies on its code in one window."""
        us, icao, lat, lon, high = window.T[:5]
        at = ecef(lat, lon, high)
        out, back = at - ecef(*self.site, SITE_KM), np.linalg.norm(at - receiver_xyz, axis=1)
        up = np.linalg.norm(out, axis=1)
        ok = (up > RADAR_LEAST_KM) & (back > RECEIVER_LEAST_KM)
        window, us, icao, out, up, back, high = (v[ok] for v in (window, us, icao, out, up, back, high))
        sent = us - (up + back) * slowed(high) / C_KM_PER_US
        order = np.argsort(sent)
        window, us, icao, out, sent = window[order], us[order], icao[order], out[order], sent[order]
        east, north = (out @ _enu(*self.site).T).T
        bearing = np.arctan2(east, north) / (2 * math.pi)
        mine = in_beam(sent, bearing, self.radar["period_s"])
        turned = (np.diff(bearing) + 0.5) % 1 - 0.5
        together = (np.diff(sent) < SAME_US) & (np.abs(turned) < SAME_DEG / 360) & (np.diff(icao) != 0)
        near = np.append(together, False) | np.append(False, together)
        self.near += int(near.sum())
        self.near_mine += int((near & mine).sum())
        if not mine.any():
            return
        window, us, icao, sent, bearing = window[mine], us[mine], icao[mine], sent[mine], bearing[mine]
        self._meet(us, icao, bearing)
        pulse = np.cumsum(np.append(0, np.diff(sent) > ONE_PULSE_US))
        lowest, highest = np.full(pulse[-1] + 1, np.inf), np.zeros(pulse[-1] + 1)
        np.minimum.at(lowest, pulse, icao)
        np.maximum.at(highest, pulse, icao)
        shared = (lowest < highest)[pulse]   # by two aircraft: one heard twice tells nothing
        pulse = np.unique(pulse[shared], return_inverse=True)[1]
        if not len(pulse):
            return
        self.pairs += len(pulse)
        self.aircraft.update(icao[shared].astype(int).tolist())
        rows = np.column_stack([window[shared][:, :5], pulse + self.pulses])
        self.pulses += int(pulse[-1]) + 1
        rows = rows[rows[:, 5] % self.every == 0]
        self.rows.append(rows)
        self.kept += len(rows)
        while self.kept >= 2 * PAIRS_KEPT:
            self.every *= 2
            self.rows = [r[r[:, 5] % self.every == 0] for r in self.rows]
            self.kept = sum(map(len, self.rows))

    def _meet(self, us, icao, bearing) -> None:
        order = np.lexsort((us, icao))
        us, icao, bearing = us[order], icao[order], bearing[order]
        first = np.append(True, (np.diff(icao) != 0) | (np.diff(us) > self.radar["period_s"] * 0.5e6))
        self.visits.append(np.column_stack([icao, us, bearing * 360])[first])

    def due(self, us: float) -> bool:
        return us - self.first_us >= (BLOCK_US if self.pairs >= PAIRS_FULL else BLOCK_MOST_US)

    def solved(self, receiver: tuple[float, float]) -> dict | None:
        if self.pairs < PAIRS_LEAST:
            return None
        found = solve(np.concatenate(self.rows), self.site, receiver)
        if found is None:
            return None
        icao, us, bearing = np.concatenate(self.visits).T
        return {**found, "radar_id": self.radar["id"], "code": self.code, "pairs": self.pairs,
                "aircraft": len(self.aircraft), "turn_s": self.radar["period_s"],
                "turn_off": _turn_off(icao.astype(int), us, bearing, self.radar["period_s"]),
                "near": self.near, "near_mine": self.near_mine, "alike": self.alike}


class PairBlocks:
    """Collects the blocks of all listed radars and solves them, a little at a time. Used by the solving thread alone,
    but for take(), which another may call. radars() gives the list, by code: id, lat, lon, period_s."""

    def __init__(self, receiver: tuple[float, float], radars):
        self.receiver = receiver
        self._receiver_xyz = ecef(*receiver, SITE_KM)
        self._radars = radars
        self._heard = array("d")
        self._since: float | None = None
        self._windows: deque[tuple[float, dict[int, np.ndarray], deque]] = deque()
        self._open: dict[int, _Block] = {}
        self._solved: deque[dict] = deque(maxlen=10 * WAITING)
        self.missed = 0                      # windows of a radar for which there was no time

    def add(self, replies) -> None:
        """(received µs, aircraft, lat, lon, height, code) of each reply with a known position, sorted or not by the
        worker, in order but for a few from before the last call."""
        if replies and self._since is not None and replies[-1][0] - self._since < WINDOW_US:
            self._heard.extend(chain.from_iterable(replies))
            return
        for reply in replies:
            if self._since is None:
                self._since = reply[0]
            elif reply[0] - self._since >= WINDOW_US:
                self._end_window(reply[0])
            self._heard.extend(reply)

    def _end_window(self, us: float) -> None:
        rows = np.array(self._heard).reshape(-1, _COLUMNS)
        self._heard, self._since = array("d"), us
        order = np.argsort(rows[:, 5], kind="stable")
        rows = rows[order]
        codes, first = np.unique(rows[:, 5], return_index=True)
        by_code = {int(code): part for code, part in zip(codes, np.split(rows, first[1:]))}
        listed = self._radars()
        todo = deque((code, radar, _alike(radar, listed[code])) for code in listed for radar in listed[code])
        here = {radar["id"] for _, radar, _ in todo}
        for radar_id in self._open.keys() - here:
            del self._open[radar_id]         # taken off the list, or joined to another
        self._windows.append((us, by_code, todo))
        while len(self._windows) > WAITING_WINDOWS:
            self.missed += len(self._windows.popleft()[2])

    def work(self, seconds: float) -> None:
        """Pick and solve for so long, one radar at a time. At least one, so that it gets somewhere."""
        until = time.perf_counter() + seconds
        while self._windows:
            us, by_code, todo = self._windows[0]
            if not todo:
                self._windows.popleft()
                continue
            self._pick(us, by_code, *todo.popleft())
            if time.perf_counter() >= until:
                return

    def _pick(self, us: float, by_code, code: int, radar: dict, alike: int | None) -> None:
        block = self._open.get(radar["id"])
        if block and (block.code != code or np.hypot(*apart(block.site, (radar["lat"], radar["lon"]))) > LISTED_KM
                      or abs(radar["period_s"] / block.radar["period_s"] - 1) > TURN_OFF):
            self._close(radar["id"], us)
            block = None
        if block is None:
            block = self._open[radar["id"]] = _Block(radar, code, us - WINDOW_US)
        block.alike = alike or block.alike
        if code in by_code:
            block.add(by_code[code], self._receiver_xyz)
        if block.due(us):
            self._close(radar["id"], us)

    def _close(self, radar_id: int, us: float) -> None:
        block = self._open.pop(radar_id)
        found = block.solved(self.receiver)
        if found:
            self._solved.append({"ts": int(time.time()), "length_s": round((us - block.first_us) / 1e6),
                                 "rx_lat": self.receiver[0], "rx_lon": self.receiver[1], **found})

    def stop(self) -> None:
        """The receiver's clock started again: no block may have both times in it."""
        self._heard, self._since = array("d"), None
        self._windows.clear()
        self._open.clear()

    def finish(self) -> None:
        """At the end of a recording."""
        if self._heard:
            self._end_window(self._since + WINDOW_US)
        self.work(math.inf)
        for radar_id, block in list(self._open.items()):
            self._close(radar_id, self._since)

    def take(self, save) -> None:
        """Hand the solved blocks to save(rows). They are kept for the next time if it fails."""
        rows = list(self._solved)
        if rows:
            save(rows)
            saved = {id(row) for row in rows}
            while self._solved and id(self._solved[0]) in saved:  # some may have gone, and others come, since
                self._solved.popleft()


def _alike(radar: dict, listed: list[dict]) -> int | None:
    """The listed radar of the same code whose turn is nearest to this one's, if it cannot be told apart by it."""
    others = [(abs(r["period_s"] / radar["period_s"] - 1), r["id"]) for r in listed if r["id"] != radar["id"]]
    return min(others)[1] if others and min(others)[0] <= ALIKE else None


def solve(rows: np.ndarray, site: tuple[float, float], receiver: tuple[float, float]) -> dict | None:
    """One block, begun from the radar's listed place. None if it leads nowhere."""
    rows = rows[np.argsort(rows[:, 5], kind="stable")]
    us, icao, lat, lon, high = rows.T[:5]
    pulse = np.unique(rows[:, 5], return_inverse=True)[1]
    aircraft = ecef(lat, lon, high)
    from_rx = aircraft - ecef(*receiver, SITE_KM)
    down = np.linalg.norm(from_rx, axis=1)
    to_rx = from_rx / down[:, None] @ _enu(*receiver).T
    way, received = slowed(high), (us - us[0]) * C_KM_PER_US

    def less_pulse(columns, weight):
        """The columns once the moment of every pulse is taken out."""
        total = np.maximum(np.bincount(pulse, weight), 1e-12)
        return columns - np.column_stack([np.bincount(pulse, weight * c) / total for c in columns.T])[pulse]

    def look(place):
        out = aircraft - ecef(*place, SITE_KM)
        up = np.linalg.norm(out, axis=1)
        columns = np.column_stack([out / up[:, None] @ _enu(*place).T, 5 * high / up + 5 * high / down, to_rx,
                                   received - (up + down) * way])
        weight = np.ones(len(us))
        for _ in range(WEIGH):
            even = less_pulse(columns, weight)
            root = np.sqrt(weight)[:, None]
            # The receiver is left free here: held where it was entered wrongly, the pairs that tell so would be
            # taken for strays.
            found = np.linalg.lstsq(even[:, :-1] * root, -even[:, -1] * root[:, 0], rcond=None)[0]
            left = even[:, -1] + even[:, :-1] @ found
            usual = max(1.4826 * float(np.median(np.abs(left))), LEAST_LEFT_KM)
            weight = 1 / (1 + (left / (1.5 * usual)) ** 2)
        even = less_pulse(columns, weight)
        root = np.sqrt(weight)[:, None]
        return columns, weight, usual, np.linalg.lstsq(even[:, FREE] * root, -even[:, -1] * root[:, 0], rcond=None)[0]
    place = site
    for _ in range(ROUNDS):
        columns, weight, usual, found = look(place)
        step = math.hypot(*found[:2])
        if not math.isfinite(step) or step > LOST_KM:
            return None
        if step < NEAR_KM:
            break
        place = moved(place, *found[:2])
    else:
        columns, weight, usual, found = look(place)
    # Halves by aircraft, but whole pulses: by the lowest address that answered
    first = np.unique(pulse, return_index=True)[1]
    half = ((np.minimum.reduceat(icao.astype(np.int64), first) * 2654435761 >> 7) % 2)[pulse]
    equations = []
    for part in (1, half == 0, half == 1):
        share = weight * part
        even = less_pulse(columns, share)
        equations.append((even * share[:, None]).T @ even / usual ** 2)
    return {"lat": float(place[0]), "lon": float(place[1]), "equations": np.stack(equations), "left_km": usual,
            "kept": len(rows), "from_listed_km": float(np.hypot(*apart(site, place)))}


# -- putting blocks together

def places(blocks: list[dict]) -> tuple[dict, dict]:
    """The place of each radar that has one, with its error; and why the others have none. All blocks are of one
    receiver position, oldest first. Second: how far off that is, and by how many radars. A place with alike may be
    that of the radar named there."""
    radars: dict[int, list[dict]] = {}
    for block in blocks:
        radars.setdefault(block["radar_id"], []).append(block)
    # Blocks of another turn than the newest are of a radar that stood there before.
    radars = {i: [b for b in own if abs(b["turn_s"] / own[-1]["turn_s"] - 1) <= ALIKE] for i, own in radars.items()}
    around = {}
    for radar_id, own in radars.items():
        middle = own[len(own) // 2]
        centre = middle["lat"], middle["lon"]
        around[radar_id] = centre, _around(centre, own)
    enough = {i for i, own in radars.items() if sum(b["pairs"] for b in own) >= PAIRS}
    # Those whose pairs may be another radar's tell nothing of the receiver either.
    others = {i: why for i, own in radars.items() if (why := _not_its_own(own))}
    strong = {i for i in enough if i not in others and _tells(radars[i], around[i][1])}

    def doubt(radar_id: int, off: np.ndarray) -> str | None:
        """Why its place is not to be trusted with the receiver there; None if it is."""
        own, equations = radars[radar_id], around[radar_id][1]
        error = _error_km(own, equations, off)
        found, newest = (_answer(part[:, 0].sum(0), off) for part in (equations, equations[-NEWEST:]))
        return ("unsure" if error > ERROR_KM
                else "loose" if np.median(_left_km(own, equations, off)) > LEFT_KM
                else "moved" if np.hypot(*(newest - found)[:2]) > NEWEST_OFF * error
                else None)

    # The first look is with all, for while the receiver is thought elsewhere the good ones seem unsure too.
    off, told = _receiver_off([around[i][1] for i in strong])
    for _ in range(6):
        new, told = _receiver_off([around[i][1] for i in strong if doubt(i, off) is None])
        still = np.hypot(*(new - off)) < 0.002
        off = new
        if still:
            break
    else:
        told = 0                             # they do not agree on who is to be trusted

    answers = {}
    for radar_id, own in radars.items():
        centre, equations = around[radar_id]
        found = _answer(equations[:, 0].sum(0), off)
        answer = {"blocks": len(own), "pairs": sum(b["pairs"] for b in own),
                  "alike": own[-1]["alike"], "named": sorted({b["alike"] for b in own if b["alike"] is not None}),
                  "code": own[-1]["code"], "turn_s": own[-1]["turn_s"]}
        refused = (
            "too_little" if radar_id not in enough
            else others[radar_id] if radar_id in others
            else "weak" if radar_id not in strong
            else doubt(radar_id, off))
        if refused:
            answers[radar_id] = {"refused": refused, **answer}
        else:
            lat, lon = moved(centre, *found[:2])
            answers[radar_id] = {"lat": float(lat), "lon": float(lon), "error_km": _error_km(own, equations, off),
                                 "ts": own[-1]["ts"], **answer}
    return answers, {"east_km": float(off[0]), "north_km": float(off[1]), "radars": told}


def _not_its_own(own: list[dict]) -> str | None:
    """Why a radar's pairs may be those of another one; None if nothing says so."""
    turns = [b["turn_off"] for b in own if b["turn_off"] is not None]
    return ("far" if np.median([b["from_listed_km"] for b in own]) > FAR_KM
            else "turn" if not turns or abs(np.median(turns)) > TURN_OFF      # not the radar it is listed as
            else "another" if sum(b["near_mine"] for b in own) < SHARE * sum(b["near"] for b in own)  # most are not
            else None)


def _around(centre: tuple[float, float], blocks: list[dict]) -> np.ndarray:
    """The blocks' equations, for a place counted from the centre."""
    shift = np.tile(np.eye(_SIZE), (len(blocks), 1, 1, 1))
    shift[:, 0, [EAST, NORTH], -1] = [-apart(centre, (b["lat"], b["lon"])) for b in blocks]
    return shift.swapaxes(-1, -2) @ np.array([b["equations"] for b in blocks]) @ shift


def _answer(equations: np.ndarray, off: np.ndarray) -> np.ndarray:
    """The radar's unknowns, with the receiver off by so much. Of one set of equations, or of each in a stack."""
    right = -equations[..., FREE, -1] - equations[(..., *np.ix_(FREE, SHARED))] @ off
    return _solved(equations[(..., *np.ix_(FREE, FREE))], right)


def _solved(left: np.ndarray, right: np.ndarray) -> np.ndarray:
    return np.einsum("...ij,...j", np.linalg.pinv(left, rcond=1e-12), right)


def _tells(blocks: list[dict], equations: np.ndarray) -> bool:
    """Whether its aircraft were enough and spread enough. If not the place may slide along a line, and halves that tell
    nothing seem to agree."""
    def weak_km(part):
        return 1 / math.sqrt(max(np.linalg.eigvalsh(_told_of_place(equations[:, part].sum(0)))[0], 1e-20))
    return (max(b["aircraft"] for b in blocks) >= AIRCRAFT and weak_km(0) <= WEAK_KM
            and max(weak_km(1), weak_km(2)) <= WEAK_HALF_KM)


def _told_of_place(whole: np.ndarray) -> np.ndarray:
    """What the equations tell of east and north, the height taken out. Of one set, or of each in a stack."""
    place = [EAST, NORTH]
    by_height = whole[..., place, HEIGHT, None]
    return (whole[(..., *np.ix_(place, place))]
            - by_height @ by_height.swapaxes(-1, -2) / np.maximum(whole[..., HEIGHT, HEIGHT, None, None], 1e-9))


def _receiver_off(radars: list[np.ndarray]) -> tuple[np.ndarray, int]:
    """How far off the receiver is, as all these radars tell together, each one's own unknowns taken out; and how many
    told something of it. Nothing and 0 if those are too few, or leave a direction open."""
    count = 0
    left, right, known = np.zeros((2, 2)), np.zeros(2), np.zeros((2, 2))
    for equations in radars:
        whole = equations[:, 0].sum(0)
        by_own = whole[np.ix_(SHARED, FREE)] @ np.linalg.pinv(whole[np.ix_(FREE, FREE)])
        told = whole[np.ix_(SHARED, SHARED)] - by_own @ whole[np.ix_(FREE, SHARED)]
        if np.linalg.eigvalsh(told)[1] < RECEIVER_WEAK_KM ** -2:
            continue
        count += 1
        known += told
        weight = 1 / math.sqrt(np.trace(told))   # else one busy radar would decide
        left += weight * told
        right += weight * (by_own @ whole[FREE, -1] - whole[SHARED, -1])
    if count < RADARS or np.linalg.eigvalsh(known)[0] < RECEIVER_WEAK_KM ** -2:
        return np.zeros(2), 0
    return np.linalg.lstsq(left, right, rcond=None)[0], count


def _error_km(blocks: list[dict], equations: np.ndarray, off: np.ndarray) -> float:
    """Half of how far apart the halves put the radar, by aircraft and by time, and what stays however well they agree.
    Not less than its blocks scatter: two halves can agree by chance. On 28 Dec 2026 they said 0.20 km of a radar that
    was 0.89 km off, whose four blocks lay up to 1.8 km apart."""
    def apart_km(a, b):
        return float(np.hypot(*(_answer(a, off) - _answer(b, off))[:2]))
    by_aircraft = by_time = apart_km(equations[:, 1].sum(0), equations[:, 2].sum(0))
    if len(blocks) > 1:
        kept = np.cumsum([b["kept"] for b in blocks])
        cut = min(len(blocks) - 1, int(np.searchsorted(kept, kept[-1] / 2)) + 1)
        by_time = apart_km(equations[:cut, 0].sum(0), equations[cut:, 0].sum(0))
    return max(math.sqrt(FLOOR_KM ** 2 + (by_aircraft / 2) ** 2 + (by_time / 2) ** 2), _scatter_km(blocks, equations, off))


def _scatter_km(blocks: list[dict], equations: np.ndarray, off: np.ndarray) -> float:
    """How well the mean of the places the blocks give, each alone, is known by how they scatter; 0 for one block. By
    their pairs and by how much each tells, as a few may weigh most; and not less than the mean by pairs is from the
    place of all together."""
    if len(blocks) < 2:
        return 0.0
    each = _answer(equations[:, 0], off)[:, :2]

    def scatter(weights):
        share = np.array(weights, float) / sum(weights)
        squares = share @ ((each - share @ each) ** 2).sum(axis=1)
        alike = share @ share                # one over how many blocks there would be, were all alike
        return share @ each, math.sqrt(squares * alike / max(1 - alike, 1e-9))
    mean, by_pairs = scatter([b["pairs"] for b in blocks])
    by_told = scatter(np.maximum(np.trace(_told_of_place(equations[:, 0]), axis1=-2, axis2=-1), 1e-9))[1]
    from_mean = np.hypot(*(mean - _answer(equations[:, 0].sum(0), off)[:2]))
    return float(max(by_pairs, by_told, from_mean))


def _left_km(blocks: list[dict], equations: np.ndarray, off: np.ndarray) -> np.ndarray:
    """Per block what its pairs leave over with the receiver where all radars put it. Its own figure is for the receiver where
    these pairs alone would have it."""
    whole = equations[:, 0]

    def left(*unknowns):
        x = np.column_stack([*unknowns, np.ones(len(whole))])
        return np.einsum("ni,nij,nj->n", x, whole, x)
    there, free = left(_answer(whole, off), np.tile(off, (len(whole), 1))), left(_solved(whole[:, :-1, :-1], -whole[:, :-1, -1]))
    return np.array([b["left_km"] for b in blocks]) * np.sqrt(np.maximum(there / np.maximum(free, 1e-9), 1.0))
