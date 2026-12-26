"""How long a radar's pulse sequence is, from the times its pulses left, and whether it holds copies of a shorter one.

Most radars that repeat their pulses keep to an even beat and shift each pulse a little from it, by a table. So the
beat is found first, which takes seconds; every pulse then has a number, and the shifts show after how many beats
they come again. A radar that draws each wait at random keeps no beat for long.
"""
from __future__ import annotations

import numpy as np

SHORTEST_US = 100e3                      # a sequence, even if a shorter one would do

# The beat, looked for in the moments with most pulses and then followed over all of them.
BEAT_US = 2.5e3, 30e3
MOMENT_US, MOMENTS, BEATS_TRIED = 0.5e6, 12, 6
KEEPS_BEAT = 0.85                        # 1 if every pulse is on the beat

# After how many beats the shifts come again.
LONGEST_BEATS = 600
PAIRS, ALIKE, SURE = 12, 0.7, 7.0
AS_ALIKE = 0.93                          # as the best, for a shorter count to be the true one
NOISE_US = 4.0                           # left over once the sequence is taken out,
EXPLAINED = 0.7                          # for at least so many of the pulses
EXACT_US = 1.0                           # no better can be told: a longer sequence is not looked for
CLEARER = 0.7                            # what a longer sequence leaves over, as a share of what a part of it does
CLOCK_US, CLOCK_PULSES = 40e6, 21        # the receiver's clock is followed over at least so long and so many pulses

# Copies of one sequence
COPIES = 2, 3, 5, 7, 11
ONE_PLACE_US, APART_US = 6.0, 1000.0     # two pulses are never less than this apart
AGREE, COMPARED = 0.8, 8                 # true copies agree in 96 to 100 %, others in under 10 %
ONE_STEP = 0.95                          # of the pulses, on every second, third or fifth beat only


def merge_copies(slots: list, cycle_us: float) -> tuple[list, float]:
    """The slots [phase, seen, ...] and the cycle, or those of the shortest sequence they hold several copies of."""
    for copies in COPIES:
        while (length := cycle_us / copies) >= SHORTEST_US and _agree(slots, length):
            slots, cycle_us = _merged(slots, length), length
    return slots, cycle_us


def _agree(slots: list, length: float) -> bool:
    """Whether places come together when the cycle is cut to this length, and exactly so. That none come apart is not
    enough: a radar that sends every third entry of a table fits, without one meeting another, in a third of its cycle."""
    if len(slots) < COMPARED:
        return False
    phase, seen = np.array([slot[:2] for slot in slots], float).T
    # Strays are not pulses. The usual count is that of the middle reply: strays can outnumber the pulses.
    counts = np.sort(seen)
    usual = counts[np.searchsorted(np.cumsum(counts), counts.sum() / 2)]
    copy, folded = np.divmod(phase[seen >= max(2, 0.15 * usual)], length)
    if len(folded) < COMPARED:
        return False
    order = np.argsort(folded)
    copy, folded = copy[order], folded[order]
    apart = np.diff(folded, append=folded[0] + length)
    # Two places of one copy say nothing: a pulse can be stored as two places some µs apart.
    near = (apart < APART_US) & (copy != np.roll(copy, -1))
    return near.sum() >= COMPARED and (apart[near] <= ONE_PLACE_US).mean() >= AGREE


def _merged(slots: list, length: float) -> list:
    out: list = []
    for slot in sorted([slot[0] % length, *slot[1:]] for slot in slots):
        if out and slot[0] - out[-1][0] <= ONE_PLACE_US:
            _join(out[-1], slot)
        else:
            out.append(slot)
    if len(out) > 1 and out[0][0] + length - out[-1][0] <= ONE_PLACE_US:
        first = out.pop(0)
        first[0] += length
        _join(out[-1], first)
        out[-1][0] %= length
        out.sort()
    return out


def _join(into: list, slot: list) -> None:
    seen = into[1] + slot[1]
    into[0] += (slot[0] - into[0]) * slot[1] / seen
    into[1] = seen
    into[2:3], into[3:] = map(max, into[2:3], slot[2:3]), map(min, into[3:], slot[3:])     # last and first seen


def _on_beat(times: np.ndarray, rates: np.ndarray) -> np.ndarray:
    """How well the times keep to an even beat, for each rate (beats per µs)."""
    return np.abs(np.exp(2j * np.pi * np.outer(rates, times - times[0])).mean(1))


def find_beat(times: np.ndarray) -> float | None:
    """Beats per µs, if the pulses keep to an even beat all the time."""
    span = times[-1] - times[0]
    heard = np.searchsorted(times, times + MOMENT_US) - np.arange(len(times))
    moments: list[int] = []
    for i in np.argsort(-heard, kind="stable"):
        if heard[i] < 4 or len(moments) == MOMENTS:
            break
        if all(abs(times[i] - times[j]) > MOMENT_US for j in moments):
            moments.append(i)
    if not moments:
        return None
    rates = np.arange(1 / BEAT_US[1], 1 / BEAT_US[0], 1 / MOMENT_US / 5)
    fit = np.mean([_on_beat(times[i:i + heard[i]], rates) ** 2 - 1 / heard[i] for i in moments], 0)
    first: list[float] = []
    for i in np.argsort(-fit):
        if all(abs(rates[i] - rate) > 1 / MOMENT_US for rate in first):
            first.append(rates[i])
            if len(first) == BEATS_TRIED:
                break
    found = []
    for rate in first:
        long, keeps = MOMENT_US, 1.0
        while long < span and keeps >= KEEPS_BEAT:           # one that is lost is not followed any further
            near = rate + np.arange(-1.2, 1.21, 0.1) / long
            long = min(3 * long, span)
            edges = np.searchsorted(times, np.linspace(times[0], times[-1] + 1, max(1, int(span / long)) + 1))
            parts = sorted(((b - a, a, b) for a, b in zip(edges, edges[1:]) if b - a >= 6), reverse=True)[:MOMENTS]
            if parts:
                fits = np.mean([_on_beat(times[a:b], near) for _, a, b in parts], 0)
                rate, keeps = near[int(np.argmax(fits))], fits.max()
        if keeps >= KEEPS_BEAT:
            found.append((float(_on_beat(times, np.array([rate]))[0]), rate))
    best = max(found, default=(0.0, 0.0))
    # Of beats about as good the slowest: a pulse is then least likely to be given its neighbour's number.
    return min(rate for fit, rate in found if fit >= best[0] - 0.02) if best[0] >= KEEPS_BEAT else None


def _come_again(number: np.ndarray, shift: np.ndarray) -> int | None:
    """After how many beats the shifts come again: for each count, how alike the pulses are that would then be the same
    one, over all pairs of them."""
    square, fits = shift ** 2, []
    for count in range(1, min(LONGEST_BEATS, int(number[-1])) + 1):
        place = number % count
        n = np.bincount(place)
        pairs = (n * (n - 1)).sum() / 2
        if pairs < PAIRS:
            continue
        product = ((np.bincount(place, shift) ** 2).sum() - square.sum()) / 2
        fit = product / max(((n[place] - 1) * square).sum() / 2, 1e-9)
        if fit > ALIKE and fit * np.sqrt(pairs) > SURE:
            fits.append((fit, count))
    return next(count for fit, count in fits if fit >= AS_ALIKE * max(fits)[0]) if fits else None


def cycle_from_beat(times: np.ndarray) -> float | None:
    """The length of the sequence in µs, or None if the pulses keep no beat or their shifts do not come again."""
    rate = find_beat(times)
    if rate is None:
        return None
    beats = (times - times[0]) * rate
    beats -= np.angle(np.exp(2j * np.pi * beats).mean()) / 2 / np.pi
    number = np.round(beats).astype(int)
    order = np.append(True, np.diff(number) > 0)             # one pulse for a beat
    number, at = number[order] - number[0], times[order] - times[0]
    for step in 2, 3, 5:                                     # the beat found may be a part of the real one
        while (same := number % step == np.bincount(number % step).argmax()).mean() >= ONE_STEP:
            number, at = number[same] // step, at[same]
    count, good = 1, None                                    # good: the last length to explain the pulses, what it left
    for _ in range(5):
        # Shorter ones first: some multiple of the count may have come out.
        for shorter in (n for n in range(1, count + 1) if count % n == 0):
            if good and shorter % good[0]:
                continue
            beat, left, told = _fit(number, at, shorter)
            repeats = told.sum() - len(np.unique(number[told] % shorter))
            over = _spread(left[told]) * np.sqrt(told.sum() / max(repeats, 1))
            if (repeats >= PAIRS and _spread(left[told]) <= NOISE_US
                    and (np.abs(left[told]) <= 3 * NOISE_US).mean() >= EXPLAINED
                    and (good is None or shorter > good[0] and over <= CLEARER * good[1])):
                good, count = (shorter, over, shorter * beat), shorter
                break
        if good and (good[0] != count or good[1] <= EXACT_US):
            break
        # Now the last one: what is left may come again after some multiple of it. So it may where a part of the
        # sequence did explain the pulses: the halves of some differ by a few µs only.
        _, left, _ = _fit(number, at, count)
        longer = _come_again(number, np.clip(left, *np.percentile(left, [2, 98])))
        if longer is None or (longer := int(np.lcm(count, longer))) == count or longer > LONGEST_BEATS:
            break
        count = longer
    if good is None:
        return None
    cycle = good[2]
    return cycle * max(1, int(np.ceil(SHORTEST_US / cycle)))


def _spread(values: np.ndarray) -> float:
    return 1.4826 * float(np.median(np.abs(values)))


def _fit(number: np.ndarray, at: np.ndarray, count: int) -> tuple[float, np.ndarray, np.ndarray]:
    """The length of a beat, how far each pulse is from the mean place of its like, and which have others to tell by.
    The receiver's clock wanders by tens of µs in some minutes: that is taken out."""
    place, x, use = number % count, number.astype(float), np.ones(len(at), bool)
    slow = np.zeros(len(at))
    for _ in range(3):
        n = np.bincount(place[use], minlength=count)
        x_off = x - (np.bincount(place[use], x[use], count) / np.maximum(n, 1))[place]
        at_off = at - slow - (np.bincount(place[use], (at - slow)[use], count) / np.maximum(n, 1))[place]
        beat = float(x_off[use] @ at_off[use] / max(x_off[use] @ x_off[use], 1e-9))
        left = at_off - beat * x_off
        told = (n[place] > use) & (n[place] > 0)             # another pulse than itself is in the mean
        if told.sum() < PAIRS:
            break
        wander = _smooth(at, left, told)
        slow, left = slow + wander, left - wander
        use = np.abs(left) <= max(5 * _spread(left[told]), 3.0)
    return beat, left, told


def _smooth(at: np.ndarray, values: np.ndarray, told: np.ndarray) -> np.ndarray:
    """The median of the pulses heard around each one, or nothing where there are too few to tell drift from shift."""
    known = values[told]
    half = int(max(CLOCK_PULSES, len(known) * CLOCK_US / (at[-1] - at[0]))) // 2
    if len(known) < 4 * half:
        return np.zeros(len(values))
    around = np.lib.stride_tricks.sliding_window_view(np.pad(known, half, mode="reflect"), 2 * half + 1)
    step = max(1, half // 5)
    return np.interp(np.arange(len(values)), np.flatnonzero(told)[::step], np.median(around[::step], 1))
