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
from dataclasses import replace
from typing import NamedTuple

import numpy as np

from .aircraft_ranging import (C_KM_PER_US, MAX_PATH_KM, USUAL_HEIGHT_KM, Path, arrivals, beam_at, ecef, ecef_point,
                               slowed_point)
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
LOCK_AGAIN_US = KEPT_US / 2              # after this even without more pulses: seldom heard, a radar never has many
CLOCK_PPM, CLOCK_STEP_PPM = 4.0, 0.02
LOCK_PAIRS = 8
HOPELESS_PULSES = 300                    # this many without a clock, or poorly foretold: not its sequence
AMBIGUOUS_TRIES, MOST_FIT = 12, 0.5      # its pulses fit, but where in it we are stays open: an hour of such tries

# Following it, as a Kalman filter of its offset (µs) and rate.
NOISE_US2 = 1.0
WANDER = 2.5e-23                         # of the rate, per µs: 0.05 ppm in 100 s
FIT_US, FIT_MOST_US = 2.0, 40.0
SURE_US = 7.0                            # an offset less certain than this tells no distance
JUDGED = 40                              # the latest pulses it is judged by
# Whether the pulses do come back a cycle later: in a true sequence to 0.1 to 2 µs, in the false ones found to 10 or
# more (26 Dec 2026). Pulses close together tell it even of a radar listed some km off, which moves both the same: then
# by how differently they come back. A new sequence must prove itself before it is used.
ALIKE_US, ALIKE_LEAST = 5.0, 20
PROOF_US, PROOF_LEAST, PROOF_SHARE = 4.0, 8, 0.75
PROOF_LATER_US, PROOF_CYCLES = 60e6, 120 # so much later at most, and after so many cycles, or CYCLE_US's longest
PROOF_AGAIN_US = 15e6                    # looked at so often until then, and each MERGE_US after
CLOSE_US = 50e3
LOST = 0.4                               # share of its best score below which it has lost the clock

SEEN = 2                                 # a place in the sequence counts once this many replies showed it
SLOTS, ONCE_KEPT = 4000, 5000            # when there are too many, those seen once go after this many pulses
GONE = 20                                # a place is forgotten once the others came this often without it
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
        self._listed = site, True            # where the radar was listed when last asked, and whether that is here
        self.cycle_us = cycle_us
        # Where in the cycle, how often seen, and at which pulse of all those heard last and first.
        self._slots = sorted([float(phase), int(seen), 0, -math.inf] for phase, seen in slots)
        self._heard = 0
        self._pulses: deque[float] = deque()  # each once, however many aircraft answered it
        self._refused: list[float] = []
        self.proven = cycle_us is not None   # those saved had proved themselves
        self._wait_us = SEARCH_AGAIN_US
        self.none_found = False              # looked for in full, and there was none
        self.learnt = 0                      # goes up when the places of its pulses no longer hold
        self.stop_clock()
        self._merge()

    def of(self, code: int, site: tuple[float, float]) -> bool:
        """Whether it was learnt from the radar where it is listed now."""
        listed, here = self._listed
        if site != listed:
            here = math.dist(ecef_point(*self.site, 0), ecef_point(*site, 0)) <= MOVED_KM
            self._listed = site, here
        return here and self.code == code

    def stop_clock(self) -> None:
        """The receiver's clock began again: only the sequence still holds."""
        self.learnt += 1
        self._pulses.clear()
        self._unlock()
        self._ambiguous, self._ambiguous_us = 0, -math.inf   # tries since its clock was found, and the last
        self._new_length()
        self.slow_next = False               # no beat was found: the slower search is due
        self._next_us = self._merge_us = self._judge_us = -math.inf
        self._check_us = -math.inf           # when to see next whether the cycle is a part of the true one

    def _new_length(self) -> None:
        """What was seen of the last one says nothing about this."""
        self._missed: deque[float] = deque(maxlen=200)  # by how much pulses came back too early or late,
        self._apart: deque[float] = deque(maxlen=200)   # and how differently those close together did
        self._apart_us = -math.inf           # compared up to this one

    def _unlock(self) -> None:
        self.locked = False
        self._due, self._due_us = LOCK_PULSES, math.inf
        self._fits: deque[bool] = deque(maxlen=JUDGED)
        self._best = 0.0
        self._tried = 0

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
        if self._tried == HOPELESS_PULSES and not self._foretold():
            self._refuse()
        elif len(self._fits) == JUDGED:
            score = sum(self._fits)
            if score < LOST * self._best:
                # Some radars' clocks jump by 0.2 ms or so. What was learnt since is the same sequence a second time.
                self._slots = [s for s in self._slots if self._established(s)]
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
            if newest >= self._judge_us:
                if self._false():
                    self._refuse(newest + SEARCH_LATEST_US)
                    return True
                self._judge_us = newest + (MERGE_US if self.proven else PROOF_AGAIN_US)
            if newest >= self._merge_us and self.trusted():
                self._merge_us = newest + MERGE_US
                self._forget()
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
                self.none_found = self.cycle_us is None
                if self.cycle_us is None:
                    again_us, self._wait_us = self._wait_us, min(2 * self._wait_us, SEARCH_LATEST_US)
            self._next_us = newest + again_us
            if self.cycle_us is None:
                self._refused = []           # next time with other pulses
                return True
        elif (len(self._pulses) < self._due and newest < self._due_us
              or len(self._pulses) < LOCK_PULSES or heard_us < LOCK_US):
            return False
        self._lock()
        return True

    def _merge(self) -> None:
        """The cycle found may hold several copies of the true one, each learnt on its own."""
        if self.cycle_us is not None:
            before = self.cycle_us
            self._slots, self.cycle_us = merge_copies(self._slots, self.cycle_us)
            self.learnt += self.cycle_us != before

    def _forget(self) -> None:
        """Places that no longer come back: strays, and those from before the radar's clock jumped."""
        usual = sum(s[1] >= SEEN for s in self._slots)
        self._slots = [s for s in self._slots if self._heard - s[2] <= GONE * usual]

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
            self._new_length()
            self._unlock()
            self._lock()
            # Copies all the same, or no clock for it: what was known still serves.
            if not self.locked or merge_copies(self._slots, length)[1] < length:
                self._slots, self.cycle_us = slots, short
                self._new_length()
                self._unlock()
                self._lock()
        return length

    def _refuse(self, again_us: float = -math.inf) -> None:
        """This is not its sequence, or no longer. Another is looked for from again_us on."""
        self._refused.append(self.cycle_us)
        self.proven = False
        self.none_found = again_us > -math.inf
        self.learnt += 1
        self.cycle_us, self._slots, self._next_us, self._wait_us = None, [], again_us, SEARCH_AGAIN_US
        self._new_length()
        self._unlock()

    def _lock(self) -> None:
        t = np.array(self._pulses)[-LOCK_LATEST:]
        rate = self._rate(t)
        start, newest = float(t[0]), float(t[-1])
        hopeless = len(self._pulses) >= HOPELESS_PULSES
        if rate is not None and self._slots:
            shift = self._shift((t - start - rate * (t - start)) % self.cycle_us)
            if shift is not None:
                start += shift
            elif hopeless or self._still_ambiguous(newest):
                # The length holds, though it may be that of several copies: learn the pulses again.
                self._slots, length = [], cycle_from_beat(np.array(self._pulses))
                self.learnt += 1
                if length is not None:
                    if abs(length - self.cycle_us) > SAME_PULSE_US:
                        self._new_length()
                    self.cycle_us = length
                    rate = self._rate(t)
            else:
                rate = None
        if rate is None:
            if hopeless:
                self._refuse()
                return
            self._due, self._due_us = int(1.25 * len(self._pulses)) + 1, newest + LOCK_AGAIN_US
            return
        self._ambiguous = 0
        self._start, self._at, self._off, self._rate_now = start, float(t[0]), 0.0, rate
        self._var = 1.0, 0.0, (5e-8) ** 2    # offset, both, rate
        self._fits.clear()
        self._best = 0.0
        self._tried = 0
        self.locked, self._found = True, math.inf
        for us in t:
            self._fits.append(self._take(float(us)))
        self._found = self._heard
        if self._false():
            self._refuse(float(t[-1]) + SEARCH_LATEST_US)  # it will hardly have another

    def _still_ambiguous(self, us: float) -> bool:
        """Most pulses fit, but in more than one way, and that for long: it was saved in several copies."""
        if self._votes < MOST_FIT * min(len(self._pulses), LOCK_LATEST):
            return False
        if us >= self._ambiguous_us + LOCK_AGAIN_US:
            self._ambiguous, self._ambiguous_us = self._ambiguous + 1, us
        return self._ambiguous >= AMBIGUOUS_TRIES

    def _false(self) -> bool:
        """Whether its pulses only seem to come back. Sees too whether they have proved that they do."""
        t = np.array(self._pulses)
        cycles = max(CYCLE_US[1] // self.cycle_us, min(PROOF_LATER_US // self.cycle_us, PROOF_CYCLES), 1)
        for lag in np.arange(1, cycles + 1) * self.cycle_us:
            again = np.searchsorted(t, t + lag - SAME_PULSE_US)
            first = np.flatnonzero(again < len(t))
            miss = t[again[first]] - t[first] - lag
            back = np.abs(miss) < SAME_PULSE_US
            later, miss = t[again[first[back]]], miss[back]
            new = later > self._apart_us
            self._missed.extend(np.abs(miss - self._rate_now * lag)[new].tolist())
            new = (np.diff(later) < CLOSE_US) & new[1:]
            self._apart.extend(np.abs(np.diff(miss)[new]).tolist())
        self._apart_us = float(t[-1])

        def wrong(misses):
            return len(misses) >= ALIKE_LEAST and float(np.median(misses)) > ALIKE_US
        if any(len(m) >= PROOF_LEAST and np.mean(np.array(m) <= PROOF_US) >= PROOF_SHARE for m in (self._missed, self._apart)):
            self.proven = True
        elif wrong(self._missed):
            self.proven = False              # or it is listed far off: the others will tell
        return wrong(self._apart)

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
        self._votes = 0
        if not len(known):
            return None
        shifts = np.sort(np.subtract.outer(phases, known).ravel() % self.cycle_us)
        shifts = np.concatenate([shifts, shifts[shifts < 12] + self.cycle_us])
        votes = np.searchsorted(shifts, shifts + 12) - np.arange(len(shifts))
        best = int(np.argmax(votes))
        self._votes = int(votes[best])
        apart = np.abs((shifts - shifts[best] + self.cycle_us / 2) % self.cycle_us - self.cycle_us / 2) > 24
        rival = int(votes[apart].max(initial=0))
        if votes[best] < max(LOCK_PAIRS, 2 * rival):
            return None
        return float(np.median(shifts[best:best + votes[best]]))

    def _take(self, us: float) -> bool:
        """Fit one pulse into the sequence. False if nothing was established there."""
        self._heard += 1
        phase, off = (us - self._start - self._offset(us)) % self.cycle_us, self._variance(us)
        reach = min(FIT_MOST_US, 3 * math.sqrt(off + NOISE_US2) + FIT_US)
        slot, miss = self._nearest(phase)
        if slot is None or abs(miss) > reach:
            if len(self._slots) >= SLOTS:
                self._slots = [s for s in self._slots if s[1] >= SEEN or self._heard - s[2] < ONCE_KEPT][:SLOTS - 1]
            insort(self._slots, [phase, 1, self._heard, self._heard])
            return False
        self._follow(us, miss, off)
        slot[1] += 1
        slot[2] = self._heard
        return self._established(slot)

    def _established(self, slot: list) -> bool:
        """Whether this place was known when the clock was found, or before the pulses it is now judged by. A short
        sequence is learnt anew within a second of a jump: without this it would never seem lost."""
        return slot[3] <= max(self._found, self._heard - JUDGED)

    def _nearest(self, phase: float):
        if not self._slots:
            return None, 0.0
        slots, cycle = self._slots, self.cycle_us
        i, half = bisect_left(slots, [phase]), cycle / 2
        before, after = slots[i - 1], slots[i if i < len(slots) else 0]
        late, early = (phase - before[0] + half) % cycle - half, (phase - after[0] + half) % cycle - half
        return (before, late) if abs(late) <= abs(early) else (after, early)

    # -- the clock

    def _offset(self, us: float) -> float:
        return self._off + self._rate_now * (us - self._at)

    def _variance(self, us: float) -> float:
        dt = max(us - self._at, 0.0)
        off, both, rate = self._var
        return off + 2 * dt * both + dt * dt * rate + WANDER * dt ** 3 / 3

    def _follow(self, us: float, miss: float, off: float) -> None:
        """off: the variance at us."""
        dt = max(us - self._at, 0.0)
        expected = self._off + self._rate_now * dt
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

    def latest(self) -> np.ndarray:
        """When its latest pulses left. Any thread may ask."""
        return np.array(list(self._pulses))

    def nearest(self, us: float) -> tuple[float | None, float]:
        """The known pulse nearest to one that left at us: its place in the sequence, and how much later us is."""
        slots, cycle = self._slots, self.cycle_us
        phase, half = (us - self._start - self._offset(us)) % cycle, cycle / 2
        i, n, place, off = bisect_left(slots, [phase]), len(slots), None, math.inf
        for j in range(i - 3, i + 3) if n else ():
            slot = slots[j % n]
            if slot[1] >= SEEN:
                late = (phase - slot[0] + half) % cycle - half
                if abs(late) < abs(off):
                    place, off = slot[0], late
        return place, off

    def trusted(self) -> bool:
        """It has proved itself, and its latest pulses came when expected."""
        return self.proven and self._foretold()

    def _foretold(self) -> bool:
        """Far more of its latest pulses came when expected than would by chance."""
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
            phase, seen, *_ = self._slots[(i + j) % len(self._slots)]
            later = (phase - first) % self.cycle_us
            if later > until - since:
                break
            if seen >= SEEN:
                out.append(since + later)
        return out

    def record(self) -> dict | None:
        """The sequence, to be saved. The cycle is by our clock now, which may have drifted since it was found."""
        slots = [[round(phase, 1), seen] for phase, seen, *_ in self._slots if seen >= SEEN]
        if self.cycle_us is None or not slots or not self.proven or self.locked and not self.trusted():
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
        """The radars with no proven sequence now: one saved before was found wrong, or is of where the radar was listed
        then."""
        return [i for i, train in self._trains.items() if not train.proven]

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

    def study(self) -> None:
        """The slow part, for a few radars a time: it shares the interpreter with the decoder. Those with a sequence come
        first, then those that have waited longest."""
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
        train = self._trains.get(radar_id)
        if train is None or not train.locked:
            return []
        speed = C_KM_PER_US / slowed_point(USUAL_HEIGHT_KM if height_km is None else height_km)
        out = []
        for us in arrivals(event):
            beam = beam_at(reports, us) if us not in measured else None
            if beam is None or not train.of(beam.code, (beam.lat, beam.lon)):
                continue                     # its sequence can be from before it changed place or code
            least = math.dist(ecef_point(beam.lat, beam.lon, 0.05), self._receiver_xyz)
            left = train.expected(us - MAX_PATH_KM / speed, us - least / speed, us)
            if len(left) == 1:
                out.append(Path(us, radar_id, (us - left[0]) * speed, beam.azimuth(us), 1))
        return out

    def guesses(self, event: dict, beams: dict, measured: set[float], height_km: float | None = None) -> list[Path]:
        """The same for a burst that several radars of beams may have asked for: those of the one radar whose pulses
        explain the most of its replies. Often right, but a pulse of another radar can fit by chance."""
        found = {}
        for radar_id, reports in beams.items():
            if reports and reports[-1].code == event["code"]:
                paths = self.path_lengths(event, radar_id, reports, measured, height_km)
                if paths:
                    found[radar_id] = paths
        most = max(map(len, found.values()), default=0)
        best = [paths for paths in found.values() if len(paths) == most]
        return [replace(p, guess=True) for p in best[0]] if len(best) == 1 else []

    def status(self) -> dict:
        trains = list(self._trains.values())
        return {"known": sum(t.cycle_us is not None for t in trains), "in_step": sum(t.trusted() for t in trains)}
