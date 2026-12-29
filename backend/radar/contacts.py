"""Which radars ask an aircraft questions of its own, by when its answers come.

A radar tells an aircraft it knows to leave its general calls unanswered, and asks it by its address instead. Those
answers (DF4, 5, 20 and 21) do not say who asked. But a radar can ask only while its beam is on the aircraft, so one
that asks on every turn gets an answer on every turn: a contact. With some ninety beams turning, any single answer falls
in one by chance. So a radar's share of turns with an answer is held against that of the same beam turned to directions
where the aircraft is not.

For the live map only. Nothing here goes back to placing aircraft or radars. It works only while a page asks.
"""
from __future__ import annotations

import threading
import time
from collections import Counter
from dataclasses import dataclass, field
from typing import NamedTuple

import numpy as np

from .aircraft_ranging import azimuth, hearing_km, wrap

WINDOW_US, TURNS = 120e6, 15          # looked at: so long, or for a slow radar so many turns if that is more
FIRST_DEG, STEP_DEG, ANGLES = 36.0, 16.0, 20   # the beam as it is, and turned by 36, 52 ... 324 degrees to see what comes by chance
# A narrow window, as many other answers come: wider ones let more in by chance than they find. Radars ask a little before
# the middle of the beam (0.3 to 0.8 degrees, 21 and 29 Dec 2026).
HALF_DEG, LATE_DEG = 1.5, 0.5
FAR_KM = 463.0                        # 250 nautical miles, as on the map; for a low aircraft its horizon is nearer
NEAR_KM = 4.0                         # so near, where the radar is matters more than where its beam points
LEAST_US, LEAST_TURNS = 45e6, 6       # to listen before anything is said of a radar and an aircraft
SHARE, OVER, SPREAD = 0.6, 3.5, 0.05  # of its turns; and more than by chance, by OVER spreads of at least SPREAD
KEEP_SHARE, KEEP_OVER = 0.45, 2.5     # once a contact, it stays down to these
USUAL_SHARE = 0.85                    # of its turns that bring an answer, for a radar that does ask
LOST_US = 20e6                        # an aircraft without a position so long starts again
WANTED_S = 180.0                      # without a request for so long, it stops
GAP_US = 10e3                         # answers nearer in time than this count as one
AT_ONCE = 512                         # answers worked on together
_ONE = np.uint64(1)


class Followed(NamedTuple):
    """A radar whose beam is known."""
    place: tuple[float, float]
    listened_s: int                       # without a break
    window_s: int                         # after so long, all that is looked at is there
    without: dict[int, tuple[float, float, float]]   # aircraft it has no contact with, though it would have been found


@dataclass(frozen=True)
class Said:
    """What was found, all of one moment. Never changed once made."""
    since_s: float | None = None          # listened for so long; None before the first answers
    places: dict = field(default_factory=dict)
    rows: dict = field(default_factory=dict)
    radars: dict = field(default_factory=dict)   # number: column, latitude, longitude, period and time followed (s)
    held: np.ndarray = field(default_factory=lambda: np.zeros((0, 0), bool))
    heard: np.ndarray = field(default_factory=lambda: np.zeros((0, 0), bool))

    @property
    def listened_s(self) -> int | None:
        return None if self.since_s is None else round(self.since_s)

    def contacts(self) -> dict[int, list[int]]:
        """The radars in contact with each aircraft that has any."""
        radars = {column: radar for radar, (column, *_) in self.radars.items()}
        found = {icao: [radars[c] for c in np.flatnonzero(self.held[row]) if c in radars] for icao, row in self.rows.items()}
        return {icao: numbers for icao, numbers in found.items() if numbers}

    def radar(self, number: int) -> Followed | None:
        if number not in self.radars:
            return None
        column, lat, lon, period_s, followed_s = self.radars[number]
        return Followed((lat, lon), round(followed_s), round(max(WINDOW_US / 1e6, TURNS * period_s)), {
            icao: self.places[icao] for icao, row in self.rows.items()
            if icao in self.places and self.heard[row, column] and not self.held[row, column]})


class Contacts:
    """Per aircraft, radar and angle: the turns with an answer, as bits (the latest is bit 0), and when that one was."""

    def __init__(self, clock=time.monotonic):
        self._clock = clock
        self._asked: float | None = None
        self._lock = threading.Lock()         # for the two below; all else is the locator thread's own
        self._clears = 0
        self._said = Said()
        self._replies: list[tuple[float, int]] = []
        self._replies_of = 0                  # how often it had been cleared when these came
        self._reset()

    def _reset(self) -> None:
        self._cleared = self._clears
        self._since: float | None = None      # receiver time at which this began, and to which it has come
        self._until = 0.0
        self._rows: dict[int, int] = {}       # by aircraft
        self._columns: dict[int, int] = {}    # by radar
        self._turns = np.zeros((0, 0, ANGLES), np.uint64)
        self._last = np.zeros((0, 0, ANGLES))
        self._row_since, self._row_seen = np.zeros(0), np.zeros(0)
        self._unplaced = np.zeros(0)          # how much of the time an aircraft's place was not known, averaged
        self._column_since, self._period, self._column_on = np.zeros(0), np.ones(0), np.zeros(0, bool)
        self._held = np.zeros((0, 0), bool)
        self._centre = np.zeros((0, 0))       # how far past the aircraft the beam was at its answers, averaged
        self._heard = np.zeros((0, 0), bool)  # well enough that a radar that asks would be found
        self._out = np.zeros((0, 0))          # when the aircraft was last too near or too far for its answers to count

    # -- for any thread

    @property
    def wanted(self) -> bool:
        return self._asked is not None and self._clock() - self._asked < WANTED_S

    def ask(self) -> Said:
        """What is known now, and that it is wanted."""
        self._asked = self._clock()
        return self._said

    def clear(self) -> None:
        """The receiver's clock started again, or the radars did. Work under way is not waited for, and not published."""
        with self._lock:
            self._clears += 1
            self._said = Said()

    # -- for the locator thread

    @property
    def clears(self) -> int:
        """How often it was cleared: to be read before answers are looked through, and given with them."""
        return self._clears

    def add(self, replies, clears: int | None = None) -> None:
        """replies: (receiver time in µs, address). Not taken if it was cleared since clears was read."""
        self._drop_old()
        if self.wanted and clears in (None, self._replies_of):
            self._replies.extend(replies)

    def _drop_old(self) -> None:
        """Answers from before the last clear are by another clock."""
        if self._replies_of != self._clears:
            self._replies_of = self._clears
            self._replies = []

    def work(self, until: float, positions, position_at, beams, moved) -> None:
        """Take in the answers up to until. positions: {address: (lat, lon, height km)} then; position_at(address, us);
        beams: one per radar in force then; moved: {radar: when it last changed place}."""
        if not self.wanted:
            if self._since is not None or self._replies:
                self._replies = []
                self._reset()
                self.clear()
            return
        try:
            self._work(until, positions, position_at, beams, moved)
        except Exception:
            self.clear()                       # half done: begin again
            raise
        with self._lock:
            if self._clears == self._cleared:
                self._said = Said((until - self._since) / 1e6, positions, dict(self._rows), {
                    beam.radar_id: (self._columns[beam.radar_id], beam.lat, beam.lon, beam.period_s,
                                    (until - self._column_since[self._columns[beam.radar_id]]) / 1e6)
                    for beam in beams}, self._held.copy(), self._heard.copy())

    def _work(self, until, positions, position_at, beams, moved) -> None:
        self._drop_old()
        # After a gap, or with the time gone back, what is kept says nothing about now.
        if self._clears != self._cleared or not 0 <= until - self._until <= LOST_US:
            self._reset()
        if self._since is None:
            self._since = until                # answers from before may be only part of a turn's
            self._replies = [r for r in self._replies if until < r[0] <= until + LOST_US]
        replies = sorted(r for r in self._replies if r[0] <= until)
        self._replies = [r for r in self._replies if r[0] > until]
        self._until = until
        self._see(until, positions)
        self._turning(until, beams, moved)
        if not beams or not self._rows:
            self._held[:] = self._heard[:] = False
            return
        self._reach(until, positions, beams)
        answers = self._answers(replies, positions, position_at)
        for start in range(0, len(answers), AT_ONCE):
            self._take(answers[start:start + AT_ONCE], beams)
        self._judge(until)

    # -- the work

    def _see(self, until, positions) -> None:
        for icao, row in list(self._rows.items()):
            if until - self._row_seen[row] > LOST_US:
                del self._rows[icao]
                self._held[row] = self._heard[row] = False
        new = [icao for icao in positions if icao not in self._rows]
        if new:
            free = sorted(set(range(len(self._row_since))) - set(self._rows.values()))
            if len(free) < len(new):
                free += range(len(self._row_since), len(self._row_since) + 64 + len(new))
                self._grow(rows=free[-1] + 1)
            for icao, row in zip(new, free):
                self._rows[icao] = row
                self._turns[row] = 0
                self._centre[row] = 0
                self._row_since[row] = until
                self._unplaced[row] = 0
        here = [self._rows[icao] for icao in positions]
        self._row_seen[here] = until

    def _turning(self, until, beams, moved) -> None:
        now = {beam.radar_id for beam in beams}
        for radar, column in list(self._columns.items()):
            if radar not in now or moved.get(radar, 0) > self._column_since[column]:
                del self._columns[radar]
                self._column_on[column] = False
                self._held[:, column] = self._heard[:, column] = False
        for beam in beams:
            column = self._columns.get(beam.radar_id)
            if column is None:
                off = np.flatnonzero(~self._column_on)
                if not len(off):
                    self._grow(columns=len(self._column_on) + 32)
                    off = np.flatnonzero(~self._column_on)
                column = self._columns[beam.radar_id] = int(off[0])
                self._column_on[column] = True
                self._column_since[column] = until
                self._turns[:, column] = 0
                self._centre[:, column] = 0
            self._period[column] = beam.period_s * 1e6

    def _grow(self, rows=None, columns=None) -> None:
        shape = rows or self._turns.shape[0], columns or self._turns.shape[1]

        def larger(old, new_shape, fill=0):
            new = np.full(new_shape, fill, old.dtype)
            new[tuple(slice(n) for n in old.shape)] = old
            return new

        self._turns, self._last = (larger(a, (*shape, ANGLES)) for a in (self._turns, self._last))
        self._held, self._heard, self._centre, self._out = (larger(a, shape) for a in (self._held, self._heard, self._centre, self._out))
        self._row_since, self._row_seen, self._unplaced = (larger(a, shape[:1]) for a in (self._row_since, self._row_seen, self._unplaced))
        self._column_since, self._column_on = larger(self._column_since, shape[1:]), larger(self._column_on, shape[1:])
        self._period = larger(self._period, shape[1:], 1)

    def _reach(self, until, positions, beams) -> None:
        if not positions:
            return
        lat, lon, far = np.array([(at[0], at[1], min(FAR_KM, hearing_km(at[2]))) for at in positions.values()]).T[:, :, None]
        km = np.hypot(*_flat_km(np.array([b.lat for b in beams]), np.array([b.lon for b in beams]), lat, lon))
        row, beam = np.nonzero((km < NEAR_KM) | (km > far))
        rows, columns = (np.array(x) for x in ([self._rows[i] for i in positions], [self._columns[b.radar_id] for b in beams]))
        self._out[rows[row], columns[beam]] = until

    def _answers(self, replies, positions, position_at) -> np.ndarray:
        """One row per aircraft and moment, as a radar may ask several things in one pass: µs, its row, lat, lon,
        and how far off a radar can be. Also takes in how often a place was not known: now, or at its answers."""
        out, latest = [], {}
        came, lost = Counter(), Counter()
        for us, icao in replies:
            row = self._rows.get(icao)
            if row is None:
                continue
            if us - latest.get(icao, -GAP_US) < GAP_US:
                continue
            latest[icao] = us
            came[icao] += 1
            if (at := position_at(icao, us)) is not None:
                out.append((us, row, at[0], at[1], min(FAR_KM, hearing_km(at[2]))))
            else:
                lost[icao] += 1
        self._unplaced *= 0.95                 # over some twenty times, or 100 s
        for icao, row in self._rows.items():
            self._unplaced[row] += 0.05 * (1 if icao not in positions else lost[icao] / came[icao] if lost[icao] else 0)
        return np.array(out).reshape(-1, 5)

    def _take(self, answers, beams) -> None:
        lat, lon = np.array([b.lat for b in beams]), np.array([b.lon for b in beams])
        period = np.array([b.period_s * 1e6 for b in beams])
        epoch, offset = np.array([b.epoch_us for b in beams]), np.array([b.offset_deg for b in beams])
        column = np.array([self._columns[b.radar_id] for b in beams])
        us, to_lat, to_lon = answers[:, 0, None], answers[:, 2, None], answers[:, 3, None]
        km = np.hypot(*_flat_km(lat, lon, to_lat, to_lon))
        # How far the beam was past the aircraft.
        past = wrap(offset + 360 * (us - epoch) / period + LATE_DEG - azimuth(lat, lon, to_lat, to_lon))
        round_ = past % 360
        angle = np.clip(np.rint((round_ - FIRST_DEG) / STEP_DEG), 0, ANGLES - 2)
        apart = round_ - FIRST_DEG - STEP_DEG * angle
        straight = np.abs(past) <= HALF_DEG
        apart, angle = np.where(straight, past, apart), np.where(straight, 0, angle + 1).astype(int)
        at, beam = np.nonzero((np.abs(apart) <= HALF_DEG) & (km <= answers[:, 4, None]) & (km >= NEAR_KM))
        apart, angle = apart[at, beam], angle[at, beam]
        passed = answers[at, 0] - apart / 360 * period[beam]
        key = np.ravel_multi_index((answers[at, 1].astype(int), column[beam], angle), self._turns.shape)
        order = np.lexsort((passed, key))
        key, passed, period, off = key[order], passed[order], period[beam][order], apart[order]
        # The first answer of every pair, then the second, and so on: within one go each has its own place.
        starts = np.flatnonzero(np.diff(key, prepend=-1))
        nth = np.arange(len(key)) - np.repeat(starts, np.diff(starts, append=len(key)))
        turns, last, centre = self._turns.reshape(-1), self._last.reshape(-1), self._centre.reshape(-1)
        for n in range(nth.max(initial=-1) + 1):
            now = nth == n
            k, when = key[now], passed[now]
            turns[k] = turns[k] << _turns_since(last[k], when, period[now]) | _ONE
            last[k] = when
            own = k % ANGLES == 0
            pair = k[own] // ANGLES
            centre[pair] += 0.2 * (off[now][own] - centre[pair])

    def _judge(self, until) -> None:
        looked_at = np.maximum(WINDOW_US, TURNS * self._period)
        span = np.minimum(until - np.maximum(self._row_since[:, None], self._column_since), looked_at)
        count = np.floor(span / self._period + 1e-6)
        # The latest turn with an answer is some turns old, so fewer of the bits are of the time looked at.
        ago = np.clip(np.floor((until - self._last) / self._period[:, None]), 0, 63)
        looked = np.clip(count[:, :, None] - ago, 0, 63).astype(np.uint64)
        hits = np.bitwise_count(self._turns & ((_ONE << looked) - _ONE))
        share = np.minimum(1, hits / np.maximum(count, 1)[:, :, None])
        chance = share[:, :, 1:]
        usual = chance.mean(2)
        # Nineteen angles give a rough spread only, so it is taken as no less than that of as many draws by chance.
        spread = np.maximum(np.maximum(chance.std(2), np.sqrt(usual * (1 - usual) / np.maximum(count, 1))), SPREAD)
        over = (share[:, :, 0] - usual) / spread
        used = np.zeros(self._held.shape, bool)
        used[list(self._rows.values())] = True
        used &= self._column_on
        listened = used & (span >= LEAST_US) & (count >= LEAST_TURNS)
        # With many other answers about, even a radar that asks would not stand out: then there is nothing to say. Nor is
        # there if some of its answers could not count, as the aircraft was out of reach or its place was not known.
        self._heard = (listened & (usual + OVER * spread <= USUAL_SHARE) & (self._out <= until - span)
                       & (self._unplaced[:, None] <= 1 - USUAL_SHARE))
        found = listened & np.where(self._held, (share[:, :, 0] >= KEEP_SHARE) & (over >= KEEP_OVER),
                                         (share[:, :, 0] >= SHARE) & (over >= OVER))
        fits = share[:, :, 0] - 0.1 * np.abs(self._centre) + 0.1 * self._held
        explained = self._explained(found, fits)
        self._held = found & ~explained
        self._heard &= ~explained             # it may ask as well: there is no telling

    def _explained(self, found, fits) -> np.ndarray:
        """The contacts whose answers another one explains. Two radars that turn in step, or one twice as fast, can point
        at an aircraft together turn after turn; the answers to one then seem to be to both. The better fit has them."""
        ratio = self._period[:, None] / self._period
        times = np.rint(ratio)                # how often the other turns meanwhile
        turned = 360 * np.maximum(WINDOW_US, TURNS * self._period)[:, None] / self._period  # by the other, all the time looked at
        step = (times >= 1) & (times <= 3) & (np.abs(ratio / np.maximum(times, 1) - 1) * turned <= 2 * HALF_DEG)
        np.fill_diagonal(step, False)
        out = np.zeros(found.shape, bool)
        for row in np.flatnonzero(found.sum(1) > 1):
            c = np.flatnonzero(found[row])
            near = step[np.ix_(c, c)]
            if not near.any():
                continue
            last, period = self._last[row, c, 0], self._period[c]
            apart = np.abs(wrap((last[:, None] - last) / period * 360))
            fit = fits[row, c]
            out[row, c] = (near & (apart <= 2 * HALF_DEG) & ((times[np.ix_(c, c)] > 1) | (fit[:, None] < fit))).any(1)
        return out


def _flat_km(lat, lon, to_lat, to_lon):
    return (to_lat - lat) * 111.2, wrap(to_lon - lon) * 111.2 * np.cos(np.radians((to_lat + lat) / 2))


def _turns_since(last, when, period):
    return np.clip(np.rint((when - last) / period), 0, 63).astype(np.uint64)
