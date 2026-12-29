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


class Contacts:
    """Per aircraft, radar and angle: the turns with an answer, as bits (the latest is bit 0), and when that one was."""

    def __init__(self, clock=time.monotonic):
        self._clock = clock
        self._lock = threading.Lock()
        self._asked: float | None = None
        self._replies: list[tuple[float, int]] = []
        self._reset()

    def _reset(self) -> None:
        self._replies.clear()
        self._since: float | None = None      # receiver time at which this began, and to which it has come
        self._until = 0.0
        self._rows: dict[int, int] = {}       # by aircraft
        self._columns: dict[int, int] = {}    # by radar
        self._turns = np.zeros((0, 0, ANGLES), np.uint64)
        self._last = np.zeros((0, 0, ANGLES))
        self._row_since, self._row_seen = np.zeros(0), np.zeros(0)
        self._column_since, self._period, self._column_on = np.zeros(0), np.ones(0), np.zeros(0, bool)
        self._held = np.zeros((0, 0), bool)
        self._centre = np.zeros((0, 0))       # how far past the aircraft the beam was at its answers, averaged
        self._heard = np.zeros((0, 0), bool)  # well enough that a radar that asks would be found
        self._places: dict[int, tuple] = {}

    # -- asked for

    @property
    def wanted(self) -> bool:
        return self._asked is not None and self._clock() - self._asked < WANTED_S

    def ask(self) -> dict:
        """The contacts now, and that they are wanted. listened_s: for how long, None before the first answers."""
        self._asked = self._clock()
        with self._lock:
            radars = {column: radar for radar, column in self._columns.items()}
            found = {icao: [radars[c] for c in np.flatnonzero(self._held[row]) if c in radars]
                     for icao, row in self._rows.items()}
            return {"listened_s": None if self._since is None else round((self._until - self._since) / 1e6),
                    "window_s": round(WINDOW_US / 1e6), "contacts": {i: r for i, r in found.items() if r}}

    def without(self, radar: int) -> dict[int, tuple[float, float, float]] | None:
        """The aircraft that this radar has no contact with, though it would have been found, and where they are.
        None for a radar whose beam is not known."""
        with self._lock:
            column = self._columns.get(radar)
            if column is None:
                return None
            return {icao: self._places[icao] for icao, row in self._rows.items()
                    if self._heard[row, column] and not self._held[row, column] and icao in self._places}

    def listened_to(self, radar: int) -> int | None:
        """For how many seconds its beam has been followed without a break. None if it is not now."""
        with self._lock:
            column = self._columns.get(radar)
            return None if column is None else round((self._until - self._column_since[column]) / 1e6)

    # -- inputs

    def clear(self) -> None:
        """The receiver's clock started again, or the radars did."""
        with self._lock:
            self._reset()

    def add(self, replies) -> None:
        """replies: (receiver time in µs, address)."""
        if self.wanted:
            with self._lock:
                self._replies.extend(replies)

    def work(self, until: float, positions, position_at, beams, moved) -> None:
        """Take in the answers up to until. positions: {address: (lat, lon, height km)} then; position_at(address, us);
        beams: one per radar in force then; moved: {radar: when it last changed place}."""
        with self._lock:
            if not self.wanted:
                if self._since is not None or self._replies:
                    self._reset()
                return
            if self._since is None:
                self._since = until            # answers from before may be only part of a turn's
                self._replies = [r for r in self._replies if r[0] > until]
            replies = sorted(r for r in self._replies if r[0] <= until)
            self._replies = [r for r in self._replies if r[0] > until]
            self._until = until
            self._places = positions
            self._see(until, positions)
            self._turning(until, beams, moved)
            if not beams or not self._rows:
                self._held[:] = self._heard[:] = False
                return
            answers = self._answers(replies, position_at)
            for start in range(0, len(answers), AT_ONCE):
                self._take(answers[start:start + AT_ONCE], beams)
            self._judge(until)

    # -- the work

    def _see(self, until, positions) -> None:
        for icao, row in list(self._rows.items()):
            if icao not in positions and until - self._row_seen[row] > LOST_US:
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
        for icao in positions:
            self._row_seen[self._rows[icao]] = until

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
        self._held, self._heard, self._centre = (larger(a, shape) for a in (self._held, self._heard, self._centre))
        self._row_since, self._row_seen = larger(self._row_since, shape[:1]), larger(self._row_seen, shape[:1])
        self._column_since, self._column_on = larger(self._column_since, shape[1:]), larger(self._column_on, shape[1:])
        self._period = larger(self._period, shape[1:], 1)

    def _answers(self, replies, position_at) -> np.ndarray:
        """One row per aircraft and moment, as a radar may ask several things in one pass: µs, its row, lat, lon,
        and how far off a radar can be."""
        out, latest = [], {}
        for us, icao in replies:
            row = self._rows.get(icao)
            if row is None:
                continue
            if us - latest.get(icao, -GAP_US) < GAP_US:
                continue
            latest[icao] = us
            if (at := position_at(icao, us)) is not None:
                out.append((us, row, at[0], at[1], min(FAR_KM, hearing_km(at[2]))))
        return np.array(out).reshape(-1, 5)

    def _take(self, answers, beams) -> None:
        lat, lon = np.array([b.lat for b in beams]), np.array([b.lon for b in beams])
        period = np.array([b.period_s * 1e6 for b in beams])
        epoch, offset = np.array([b.epoch_us for b in beams]), np.array([b.offset_deg for b in beams])
        column = np.array([self._columns[b.radar_id] for b in beams])
        us, to_lat, to_lon = answers[:, 0, None], answers[:, 2, None], answers[:, 3, None]
        north = (to_lat - lat) * 111.2
        east = wrap(to_lon - lon) * 111.2 * np.cos(np.radians((to_lat + lat) / 2))
        km = np.hypot(north, east)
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
        own = angle == 0
        pair = answers[at[own], 1].astype(int), column[beam[own]]
        self._centre[pair] += 0.2 * (past[at[own], beam[own]] - self._centre[pair])
        key = np.ravel_multi_index((answers[at, 1].astype(int), column[beam], angle), self._turns.shape)
        order = np.lexsort((passed, key))
        key, passed, period = key[order], passed[order], period[beam][order]
        # The first answer of every pair, then the second, and so on: within one go each has its own place.
        starts = np.flatnonzero(np.diff(key, prepend=-1))
        nth = np.arange(len(key)) - np.repeat(starts, np.diff(starts, append=len(key)))
        turns, last = self._turns.reshape(-1), self._last.reshape(-1)
        for n in range(nth.max(initial=-1) + 1):
            now = nth == n
            k, when = key[now], passed[now]
            turns[k] = turns[k] << _turns_since(last[k], when, period[now]) | _ONE
            last[k] = when

    def _judge(self, until) -> None:
        looked_at = np.maximum(WINDOW_US, TURNS * self._period)
        since = np.maximum(np.maximum(self._row_since[:, None], self._column_since), until - looked_at)
        count = np.floor((until - since) / self._period)
        # The latest turn with an answer is some turns old, so fewer of the bits are of the time looked at.
        ago = _turns_since(self._last, until, self._period[:, None])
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
        listened = used & (until - since >= LEAST_US) & (count >= LEAST_TURNS)
        # With many other answers about, even a radar that asks would not stand out: then there is nothing to say.
        self._heard = listened & (usual + OVER * spread <= USUAL_SHARE)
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


def _turns_since(last, when, period):
    return np.clip(np.rint((when - last) / period), 0, 63).astype(np.uint64)
