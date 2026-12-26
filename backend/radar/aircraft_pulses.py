"""Path lengths from a radar's own pulse sequence, for replies no other aircraft answered with.

Many radars vary the time between their pulses, but by a fixed sequence that they repeat for ever: 64 to 256
pulses in 0.4 to 1.7 s for the usual ones, the same from day to day. Replies of aircraft that send their position
give the moments the pulses left (aircraft_ranging.py explains the path), and so the sequence. After that a single
reply shows which pulse it answers, and how far the pulse and the reply travelled.

The radar finder has already said which radar a burst answers and where that radar is. Its own clock follows the
turning beam, to some ms. The pulses need µs, so each sequence has its own clock here.

A radar goes through three stages: its cycle is unknown and looked for; the cycle is known but not the clock, as
after a restart; or both are, and its pulses can be told in advance. Radars that never repeat stay at the first, or
are sent back to it: some shift each pulse by up to 18 µs about an even beat, near enough to look like a repeat.

One thread does all the learning. All times are the receiver's clock in µs.
"""
from __future__ import annotations

import logging
import math
import time
from bisect import bisect_left, insort
from collections import deque
from typing import NamedTuple

import numpy as np

from .aircraft_ranging import C_KM_PER_US, MAX_PATH_KM, USUAL_HEIGHT_KM, Path, beam_at, ecef, slowed
from .pulse_cycle import cycle_from_beat, merge_copies

log = logging.getLogger(__name__)

PULSES_KEPT, KEPT_US = 2500, 600e6
SAME_PULSE_US = 100.0

# Looking for the cycle: the shortest lag at which about every pulse comes back.
CYCLE_US = 100e3, 12e6
FIRST_PULSES, FIRST_US = 40, 60e6        # before the first try, by the beat alone
SEARCH_PULSES, SEARCH_US = 150, 180e6    # before pulses that come back are looked for too
SEARCH_AGAIN_US, SEARCH_LATEST_US = 120e6, 600e6  # twice as long after each full try, up to the second
TURN_S = 0.02                            # no other radar is begun after this
MERGE_US = 60e6
CAME_BACK, REPEATS = 0.45, 6
BACK_US = 8.0
AS_OFTEN = 0.6                           # as the longer cycle, for a part of it to be the true one

# Finding the clock: how fast it runs against ours, then, for a sequence known before, where in it we are.
LOCK_PULSES, LOCK_US = 40, 60e6
LOCK_LATEST = 600
CLOCK_PPM, CLOCK_STEP_PPM = 4.0, 0.02
LOCK_PAIRS = 8
HOPELESS_PULSES = 300                    # this many without a clock, or poorly foretold: not its sequence

# Following it, as a Kalman filter of its offset (µs) and rate.
NOISE_US2 = 1.0
WANDER = 2.5e-23                         # of the rate, per µs: 0.05 ppm in 100 s
FIT_US, FIT_MOST_US = 2.0, 40.0
SURE_US = 7.0                            # an offset less certain than this tells no distance
JUDGED = 40                              # the latest pulses it is judged by
# Whether pulses close together come back alike a cycle later. What is wrong with the radar's place or our clock moves
# both the same. In a true sequence they differ by 0.1 to 2 µs, in the false ones found by 12 or more (26 Dec 2026).
ALIKE_US, ALIKE_LEAST = 5.0, 20
CLOSE_US = 50e3
LOST = 0.4                               # share of its best score below which it has lost the clock

# No radar sends two pulses this close, so of two such places in a sequence one is a stray, or from before the radar
# changed that pulse. A reply then fits both, and tells no distance: the one hardly seen any more goes.
PULSES_APART_US = 1000.0
RIVALS_US, RIVAL_SEEN, RIVAL_TIMES = 600e6, 10, 10
SEEN = 2                                 # a place in the sequence counts once this many replies showed it
ONCE_KEPT_US, SLOTS = 3600e6, 4000
MOVED_KM = 0.3                           # a radar put elsewhere by more than this starts again


class Clock(NamedTuple):
    """A sequence's clock as it stood at one moment."""
    start: float
    cycle_us: float
    at: float
    off: float
    rate: float

    def offset(self, us: float) -> float:
        return self.off + self.rate * (us - self.at)


def find_cycle(pulses: np.ndarray, refused=()) -> float | None:
    """The length of the sequence in µs, from the times pulses left the radar. refused: lengths found wrong before."""
    t = pulses
    gaps = np.diff(t)
    gaps = gaps[(gaps > 1500) & (gaps < 40e3)]
    if len(gaps) < 20:
        return None
    gap = np.percentile(gaps, 20)            # about the time from one pulse to the next
    lags = []
    for k in range(1, len(t)):
        lag = t[k:] - t[:-k]
        inside = lag < CYCLE_US[1]
        if not inside.any():
            break
        lags.append(lag[inside & (lag > CYCLE_US[0])])
    lag = np.sort(np.concatenate(lags)) if lags else np.array([])
    if not len(lag):
        return None
    def came_back(length, leave_out=0):
        """Which share of the pulses came back after this length and its multiples, and by how much they missed.
        Every leave_out-th multiple is not looked at."""
        n = np.arange(1, int(CYCLE_US[1] / length) + 1)
        if leave_out:
            n = n[n % leave_out > 0]
        first, last = np.searchsorted(lag, [n * length - BACK_US, n * length + BACK_US])
        near = np.subtract(*np.searchsorted(lag, [n * length + 40e3, n * length - 40e3]))
        misses = np.concatenate([(lag[a:b] - k * length) / k for k, a, b in zip(n, first, last)] or [lag[:0]])
        return len(misses) / max(near.sum() / 80e3 * gap, 1.0), misses

    def exactly(length):
        for _ in range(4):
            misses = came_back(length)[1]
            if len(misses):
                length += float(np.median(misses))
        return length

    count = np.searchsorted(lag, lag + BACK_US) - np.arange(len(lag))
    tried, found = [], []
    for i in np.argsort(-count, kind="stable")[:3000]:
        if count[i] < REPEATS or len(tried) == 60:
            break
        length = float(np.median(lag[i:i + count[i]]))
        if any(abs(length - t) < 40 for t in tried):
            continue
        tried.append(length)
        length = exactly(length)
        share = came_back(length)[0]
        if share > CAME_BACK and all(abs(length - wrong) > SAME_PULSE_US for wrong in refused):
            found.append((length, share))
    if not found:
        return None
    cycle, share = min(found)
    # Too few pulses may be this far apart to show the cycle itself, only some multiple of it.
    for part in range(int(cycle / CYCLE_US[0]), 1, -1):
        length = exactly(cycle / part)
        own_share, own = came_back(length, leave_out=part)  # what the longer cycle does not explain
        if (own_share > AS_OFTEN * share and len(own) >= REPEATS
                and all(abs(length - wrong) > SAME_PULSE_US for wrong in refused)):
            return length
    return cycle


class PulseTrain:
    """One radar's sequence and its clock: a pulse leaves at start + off(us) + phase + a whole number of cycles."""

    def __init__(self, code: int, site: tuple[float, float], cycle_us: float | None = None, slots=()):
        self.code, self.site = code, site
        self.cycle_us = cycle_us
        self._slots = sorted([float(phase), int(seen), -math.inf] for phase, seen in slots)
        self._pulses: deque[float] = deque()  # each once, however many aircraft answered it
        self._refused: list[float] = []
        self._wait_us = SEARCH_AGAIN_US
        self.learnt = 0                      # goes up when the places of its pulses no longer hold
        self.stop_clock()
        self._merge()

    def of(self, code: int, site: tuple[float, float]) -> bool:
        """Whether it was learnt from the radar where it is listed now."""
        return self.code == code and math.dist(ecef(*self.site, 0), ecef(*site, 0)) <= MOVED_KM

    def stop_clock(self) -> None:
        """The receiver's clock began again: only the sequence still holds."""
        self.learnt += 1
        self._pulses.clear()
        self._unlock()
        self.slow_next = False               # no beat was found: the slower search is due
        self._next_us = self._merge_us = -math.inf
        self._rivals_us = -math.inf          # when to compare places too close together next,
        self._counted: list[tuple[list, int]] = []  # and how often each was seen before
        self._check_us = -math.inf           # when to see next whether the cycle is a part of the true one

    def _unlock(self) -> None:
        self.locked = False
        self._due = LOCK_PULSES
        self._fits: deque[bool] = deque(maxlen=JUDGED)
        self._best = 0.0
        self._tried = 0
        self._apart: deque[float] = deque(maxlen=200)  # by how much pulses close together came back differently
        self._apart_us = -math.inf           # compared up to this one

    # -- learning

    def add(self, us: float) -> None:
        if not self._pulses or us - self._pulses[-1] > SAME_PULSE_US:
            self._pulses.append(us)
        while len(self._pulses) > PULSES_KEPT or us - self._pulses[0] > KEPT_US:
            self._pulses.popleft()
        if not self.locked:
            return
        self._fits.append(self._take(us))
        self._tried += 1
        if self._tried == HOPELESS_PULSES and not self.trusted():
            self._refuse()
        elif len(self._fits) == JUDGED:
            score = sum(self._fits)
            if score < LOST * self._best:
                self._unlock()
                self._pulses.clear()         # already taken in: they would vouch for themselves
            else:
                self._best = max(0.999 * self._best, score)

    def study(self) -> bool:
        """The slower work, when there is reason to try again. True if it did any."""
        if not self._pulses:
            return False
        newest = self._pulses[-1]
        if self.locked:
            if newest >= self._merge_us and self.trusted():
                self._merge_us = newest + MERGE_US
                if self._false():
                    self._refuse(newest + SEARCH_LATEST_US)
                    return True
                if newest >= self._rivals_us:
                    self._rivals_us = newest + RIVALS_US
                    self._drop_rivals()
                self._merge()
                if newest >= self._check_us and len(self._pulses) >= HOPELESS_PULSES:
                    self._check_us = newest + KEPT_US if self._lengthen() is None else math.inf
                    return True
            return False
        heard_us = newest - self._pulses[0]
        if self.cycle_us is None:
            enough = len(self._pulses) == PULSES_KEPT or len(self._pulses) >= FIRST_PULSES and heard_us >= FIRST_US
            if not enough or newest < self._next_us:
                return False
            pulses, again_us = np.array(self._pulses), SEARCH_AGAIN_US
            if not self.slow_next:
                self.cycle_us = cycle_from_beat(pulses)
                if any(abs((self.cycle_us or 0) - wrong) <= SAME_PULSE_US for wrong in self._refused):
                    self.cycle_us = None
                self.slow_next = self.cycle_us is None and (
                    len(pulses) == PULSES_KEPT or len(pulses) >= SEARCH_PULSES and heard_us >= SEARCH_US)
                if self.slow_next:
                    return True              # the other search has its turn next time: both at once take too long
            else:
                self.slow_next = False
                self.cycle_us = find_cycle(pulses, self._refused)
                if self.cycle_us is None:
                    again_us, self._wait_us = self._wait_us, min(2 * self._wait_us, SEARCH_LATEST_US)
            self._next_us = newest + again_us
            if self.cycle_us is None:
                self._refused = []           # next time with other pulses
                return True
        elif len(self._pulses) < self._due or heard_us < LOCK_US:
            return False
        self._lock()
        return True

    def _merge(self) -> None:
        """The cycle found may hold several copies of the true one, each learnt on its own."""
        if self.cycle_us is not None:
            before = self.cycle_us
            self._slots, self.cycle_us = merge_copies(self._slots, self.cycle_us)
            self.learnt += self.cycle_us != before

    def _drop_rivals(self) -> None:
        """Of places closer together than two pulses can be, keep those seen since the last time."""
        before, slots, n = {id(slot): seen for slot, seen in self._counted}, self._slots, len(self._slots)
        lately = [slot[1] - before.get(id(slot), 0) for slot in slots]
        beaten = set()
        for i in range(n):
            for k in range(1, n):
                j = (i + k) % n
                if (slots[j][0] - slots[i][0]) % self.cycle_us >= PULSES_APART_US:
                    break
                less, more = sorted((i, j), key=lately.__getitem__)
                if lately[more] >= max(RIVAL_SEEN, RIVAL_TIMES * lately[less]):
                    beaten.add(less)
        self._slots = [slot for i, slot in enumerate(slots) if i not in beaten]
        self._counted = [(slot, slot[1]) for slot in self._slots]

    def _lengthen(self) -> float | None:
        """The cycle may be a part of the true one, its halves nearly alike: then its pulses are learnt again.
        The length the beat gives now, or None if it tells nothing."""
        pulses = np.array(self._pulses)
        length = cycle_from_beat(pulses)
        times = round((length or 0) / self.cycle_us)
        if times > 1 and abs(length / times - self.cycle_us) <= SAME_PULSE_US:
            slots, short = self._slots, self.cycle_us
            self._slots, self.cycle_us = [], length
            self.learnt += 1
            self._unlock()
            self._lock()
            # Copies all the same, or no clock for it: what was known still serves.
            if not self.locked or merge_copies(self._slots, length)[1] < length:
                self._slots, self.cycle_us = slots, short
                self._unlock()
                self._lock()
        return length

    def _refuse(self, again_us: float = -math.inf) -> None:
        """This is not its sequence, or no longer. Another is looked for from again_us on."""
        self._refused.append(self.cycle_us)
        self.learnt += 1
        self.cycle_us, self._slots, self._next_us, self._wait_us = None, [], again_us, SEARCH_AGAIN_US
        self._unlock()

    def _lock(self) -> None:
        t = np.array(self._pulses)[-LOCK_LATEST:]
        rate = self._rate(t)
        start = float(t[0])
        if rate is not None and self._slots:
            shift = self._shift((t - start - rate * (t - start)) % self.cycle_us)
            if shift is not None:
                start += shift
            elif len(self._pulses) >= HOPELESS_PULSES:
                # The length holds, though it may be that of several copies: learn the pulses again.
                self._slots, length = [], cycle_from_beat(np.array(self._pulses))
                self.learnt += 1
                if length is not None:
                    self.cycle_us = length
                    rate = self._rate(t)
            else:
                rate = None
        if rate is None:
            if len(self._pulses) >= HOPELESS_PULSES:
                self._refuse()
            else:
                self._due = int(1.25 * len(self._pulses)) + 1
            return
        self._start, self._at, self._off, self._rate_now = start, float(t[0]), 0.0, rate
        self._var = 1.0, 0.0, (5e-8) ** 2    # offset, both, rate
        self._fits.clear()
        self._best = 0.0
        self._tried = 0
        self.locked = True
        for us in t:
            self._fits.append(self._take(float(us)))
        if self._false():
            self._refuse(float(t[-1]) + SEARCH_LATEST_US)  # it will hardly have another

    def _false(self) -> bool:
        """Whether its pulses only seem to come back."""
        t = np.array(self._pulses)
        for lag in np.arange(1, max(CYCLE_US[1] // self.cycle_us, 1) + 1) * self.cycle_us:
            again = np.searchsorted(t, t + lag - SAME_PULSE_US)
            first = np.flatnonzero(again < len(t))
            miss = t[again[first]] - t[first] - lag
            back = np.abs(miss) < SAME_PULSE_US
            later, miss = t[again[first[back]]], miss[back]
            new = (np.diff(later) < CLOSE_US) & (later[1:] > self._apart_us)
            self._apart.extend(np.abs(np.diff(miss)[new]).tolist())
        self._apart_us = float(t[-1])
        return len(self._apart) >= ALIKE_LEAST and float(np.median(self._apart)) > ALIKE_US

    def _rate(self, t: np.ndarray) -> float | None:
        """How much faster our clock runs, as pulses a whole number of cycles apart show it."""
        spans, misses = [], []
        for k in range(1, len(t)):
            lag = t[k:] - t[:-k]
            span = np.round(lag / self.cycle_us) * self.cycle_us
            miss = lag - span
            near = (span > 0) & (np.abs(miss) < 5 + CLOCK_PPM * 1e-6 * lag)
            spans.append(span[near])
            misses.append(miss[near])
        spans, misses = np.concatenate(spans), np.concatenate(misses)
        rates = np.arange(-CLOCK_PPM, CLOCK_PPM + CLOCK_STEP_PPM / 2, CLOCK_STEP_PPM) * 1e-6
        agree = np.array([np.count_nonzero(np.abs(misses - spans * r) < 3) for r in rates])
        best, usual = int(np.argmax(agree)), float(np.median(agree))
        if agree[best] < max(LOCK_PAIRS, usual + 5 * math.sqrt(usual + 1)):
            return None
        near = np.abs(misses - spans * rates[best]) < 4
        return float(np.sum(spans[near] * misses[near]) / np.sum(spans[near] ** 2))

    def _shift(self, phases: np.ndarray) -> float | None:
        """How far the known sequence lies from these phases: the one shift that most pulses agree on."""
        known = np.array([slot[0] for slot in self._slots if slot[1] >= SEEN])
        if not len(known):
            return None
        shifts = np.sort(np.subtract.outer(phases, known).ravel() % self.cycle_us)
        shifts = np.concatenate([shifts, shifts[shifts < 12] + self.cycle_us])
        votes = np.searchsorted(shifts, shifts + 12) - np.arange(len(shifts))
        best = int(np.argmax(votes))
        apart = np.abs((shifts - shifts[best] + self.cycle_us / 2) % self.cycle_us - self.cycle_us / 2) > 24
        rival = int(votes[apart].max(initial=0))
        if votes[best] < max(LOCK_PAIRS, 2 * rival):
            return None
        return float(np.median(shifts[best:best + votes[best]]))

    def _take(self, us: float) -> bool:
        """Fit one pulse into the sequence. False if nothing was known there."""
        phase = (us - self._start - self._offset(us)) % self.cycle_us
        reach = min(FIT_MOST_US, 3 * math.sqrt(self._variance(us) + NOISE_US2) + FIT_US)
        slot, miss = self._nearest(phase)
        if slot is None or abs(miss) > reach:
            if len(self._slots) >= SLOTS:
                self._slots = [s for s in self._slots if s[1] >= SEEN or us - s[2] < ONCE_KEPT_US][:SLOTS - 1]
            insort(self._slots, [phase, 1, us])
            return False
        self._follow(us, miss)
        slot[1] += 1
        slot[2] = us
        return True

    def _nearest(self, phase: float):
        if not self._slots:
            return None, 0.0
        i, half = bisect_left(self._slots, [phase]), self.cycle_us / 2
        near = (self._slots[j % len(self._slots)] for j in (i - 1, i))
        return min(((s, (phase - s[0] + half) % self.cycle_us - half) for s in near), key=lambda m: abs(m[1]))

    # -- the clock

    def _offset(self, us: float) -> float:
        return self._off + self._rate_now * (us - self._at)

    def _variance(self, us: float) -> float:
        dt = max(us - self._at, 0.0)
        off, both, rate = self._var
        return off + 2 * dt * both + dt * dt * rate + WANDER * dt ** 3 / 3

    def _follow(self, us: float, miss: float) -> None:
        dt = max(us - self._at, 0.0)
        expected = self._off + self._rate_now * dt
        off = self._variance(us)
        _, both, rate = self._var
        both += dt * rate + WANDER * dt ** 2 / 2
        rate += WANDER * dt
        gain, rate_gain = off / (off + NOISE_US2), both / (off + NOISE_US2)
        self._off, self._rate_now, self._at = expected + gain * miss, self._rate_now + rate_gain * miss, self._at + dt
        self._var = off * (1 - gain), both * (1 - gain), rate - rate_gain * both

    def clock(self) -> Clock | None:
        """Its clock now, if the pulses keep to it."""
        return Clock(self._start, self.cycle_us, self._at, self._off, self._rate_now) if self.trusted() else None

    # -- answers

    def nearest(self, us: float) -> tuple[float | None, float]:
        """The known pulse nearest to one that left at us: its place in the sequence, and how much later us is."""
        phase, half = (us - self._start - self._offset(us)) % self.cycle_us, self.cycle_us / 2
        i, n = bisect_left(self._slots, [phase]), len(self._slots)
        near = [s[0] for j in range(i - 3, i + 3) if (s := self._slots[j % n])[1] >= SEEN] if n else []
        off, place = min((((phase - p + half) % self.cycle_us - half, p) for p in near),
                         key=lambda m: abs(m[0]), default=(math.inf, None))
        return place, off

    def trusted(self) -> bool:
        """Its latest pulses came when expected, far more often than any would by chance."""
        if not self.locked or len(self._fits) < JUDGED / 2:
            return False
        chance = len(self._slots) * 2 * (3 + FIT_US) / self.cycle_us
        return sum(self._fits) >= max(JUDGED / 4, 10 * chance * len(self._fits))

    def expected(self, since: float, until: float, us: float) -> list[float]:
        """The pulses known to leave from since to until, as told at us, or none if the clock is unsure."""
        if not self.trusted() or self._variance(us) > SURE_US ** 2:
            return []
        first = (since - self._start - self._offset(us)) % self.cycle_us
        i, out = bisect_left(self._slots, [first]), []
        for j in range(len(self._slots)):
            phase, seen, _ = self._slots[(i + j) % len(self._slots)]
            later = (phase - first) % self.cycle_us
            if later > until - since:
                break
            if seen >= SEEN:
                out.append(since + later)
        return out

    def record(self) -> dict | None:
        """The sequence, to be saved. The cycle is by our clock now, which may have drifted since it was found."""
        slots = [[round(phase, 1), seen] for phase, seen, _ in self._slots if seen >= SEEN]
        if self.cycle_us is None or not slots or self.locked and not self.trusted():
            return None
        return {"code": self.code, "lat": self.site[0], "lon": self.site[1], "cycle_us": self.cycle_us, "slots": slots}


class PulseSequences:
    """The sequences of all radars."""

    def __init__(self, receiver_xyz):
        self._receiver_xyz = receiver_xyz
        self._trains: dict[int, PulseTrain] = {}
        self._studied: dict[int, int] = {}   # radar id: its last turn
        self._turn = 0

    def load(self, rows: list[dict]) -> None:
        for row in rows:
            self._trains[row["radar_id"]] = PulseTrain(row["code"], (row["lat"], row["lon"]), row["cycle_us"], row["slots"])

    def records(self) -> list[dict]:
        return [{"radar_id": i, **record} for i, train in self._trains.items() if (record := train.record())]

    def without(self) -> list[int]:
        """The radars with no sequence now: one saved before was refused, or is of where the radar was listed then."""
        return [i for i, train in self._trains.items() if train.cycle_us is None]

    def train(self, radar_id: int) -> PulseTrain | None:
        return self._trains.get(radar_id)

    def stop_clocks(self) -> None:
        for train in self._trains.values():
            train.stop_clock()

    def learn(self, pulses: list[tuple]) -> None:
        """(radar id, code, site, when it left) of each pulse answered by an aircraft whose place is known, in order."""
        for radar_id, code, site, us in pulses:
            train = self._trains.get(radar_id)
            if train is None or not train.of(code, site):
                train = self._trains[radar_id] = PulseTrain(code, site)
            train.add(us)
        # The slow part, for a few radars a time: it shares the interpreter with the decoder. Those with a sequence come
        # first, then those that have waited longest.
        began = time.perf_counter()
        for radar_id in sorted(self._trains, key=lambda i: (self._trains[i].cycle_us is None, self._studied.get(i, 0))):
            train = self._trains[radar_id]
            if train.slow_next and time.perf_counter() - began > TURN_S / 10:
                break                        # first thing next time
            if train.study():
                self._turn += 1
                self._studied[radar_id] = self._turn
                if train.locked:
                    log.info("Radar %d: pulse sequence of %.3f ms in step", radar_id, train.cycle_us / 1000)
                if time.perf_counter() - began > TURN_S:
                    break

    def path_lengths(self, event: dict, radar_id: int, reports, measured: set[float],
                     height_km: float | None = None) -> list[Path]:
        """A Path for each reply of a burst that is not in measured and that exactly one known pulse explains."""
        train, us = self._trains.get(radar_id), event.get("first_us")
        if train is None or not train.locked or not us:
            return []
        speed = C_KM_PER_US / slowed(USUAL_HEIGHT_KM if height_km is None else height_km)
        out = []
        for gap in (0.0, *event.get("gaps_us", ())):
            us += gap
            beam = beam_at(reports, us) if us not in measured else None
            if beam is None or not train.of(beam.code, (beam.lat, beam.lon)):
                continue                     # its sequence can be from before it changed place or code
            least = math.dist(ecef(beam.lat, beam.lon, 0.05), self._receiver_xyz)
            left = train.expected(us - MAX_PATH_KM / speed, us - least / speed, us)
            if len(left) == 1:
                out.append(Path(us, radar_id, (us - left[0]) * speed, beam.azimuth(us), 1))
        return out

    def status(self) -> dict:
        trains = list(self._trains.values())
        return {"known": sum(t.cycle_us is not None for t in trains), "in_step": sum(t.trusted() for t in trains)}
