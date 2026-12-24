"""A radar's learned pulse sequence (aircraft_pulses.py) made fit to show, and which radars share one.

Many radars shift each pulse a little from an even beat, by a fixed table. The same table turns up in radars that
send at quite different rates, always as the same share of the average wait, so shares are what is compared.

A sequence is saved as places: when in the repeat a pulse was seen, and how often. Some places are strays, some
pulses have not been seen yet, and the repeat found can hold several copies of a shorter one.
"""
from __future__ import annotations

from dataclasses import dataclass

import numpy as np

SEEN, STRAY = 2, .15          # a place counts once seen this often, and at least this share of the usual
LEAST_WAIT_US = 1000.0        # places closer than this are not two pulses,
ONE_PULSE_US = 100.0          # but one, if all of them are this close
LONGEST_WAIT_US = 60e3        # no radar sends less often
MISSED = 1.3                  # a wait this much longer than the usual long one has a pulse missing
LEARNING = .8                 # of the repeat has its pulses
ON_BEAT = .97                 # how well pulses must keep to an even beat to be numbered with some missing
COPIES_AGREE_US = 6.0
STRAYS = .05                  # share of the places that may be wrong
LEAST_PULSES = 8              # to say anything
LEAST_REPEAT = 16             # pulses in the shortest repeat looked for within one
STEADY_US = 100.0
VARIES = .002                 # share of the average wait: less than this is no sequence to compare
ALIKE, NEXT_BEST = .98, .8    # correlation at the alignment that fits, and at any other
COMPARED = 40                 # places both radars must have

# pulses: how many the repeat has, known before each of them has been seen.
NOTHING = {"state": "none", "kind": None, "cycle_ms": None, "pulses": None, "gaps_ms": [], "same": [], "mixes": [], "mixed_into": []}


@dataclass
class _Sequence:
    radar_id: int
    length: int           # pulses in the repeat
    wait_us: float        # on average
    shift: np.ndarray     # of each pulse from the even beat, µs; NaN where not seen yet

    def views(self) -> tuple[np.ndarray, list[np.ndarray]]:
        """The shifts as a share of the average wait: of every pulse, and of every second one."""
        whole = self.shift / self.wait_us
        if self.length % 2:
            return whole - np.nanmean(whole), []
        halves = [h - np.nanmean(h) if np.isfinite(h).any() else h for h in (whole[0::2], whole[1::2])]
        # Without the plain alternation, or any two alternating radars would look alike.
        whole = np.empty(self.length)
        whole[0::2], whole[1::2] = halves
        return whole, [h / 2 for h in halves]


def _places(row: dict) -> np.ndarray | None:
    """[when, how often seen] of each pulse; None if they run into each other, which is no pattern."""
    slots = np.array(row["slots"], float).reshape(-1, 2)
    if not len(slots):
        return None
    slots = slots[slots[:, 1] >= max(SEEN, STRAY * np.median(slots[:, 1]))]
    if len(slots) < LEAST_PULSES:
        return None
    slots = slots[np.argsort(slots[:, 0])]
    # One pulse can be saved as several places some µs apart. Begin after the longest wait, so none is cut in two.
    longest = int(np.argmax(_waits(slots[:, 0], row["cycle_us"])))
    slots = np.concatenate([slots[longest + 1:] - [row["cycle_us"], 0], slots[:longest + 1]])
    new = np.diff(slots[:, 0], prepend=-np.inf) >= LEAST_WAIT_US
    first, which = np.flatnonzero(new), np.cumsum(new) - 1
    last = np.append(first[1:], len(slots)) - 1
    wide = slots[last, 0] - slots[first, 0] > ONE_PULSE_US
    if len(first) < LEAST_PULSES or wide.mean() > STRAYS:
        return None
    seen = np.bincount(which, slots[:, 1])
    when = np.bincount(which, slots[:, 0] * slots[:, 1]) / seen
    for k in np.flatnonzero(wide):                           # a stray beside a pulse: the one seen most is it
        when[k] = max(slots[first[k]:last[k] + 1].tolist(), key=lambda s: s[1])[0]
    return np.column_stack([when, seen])


def _waits(times: np.ndarray, cycle: float) -> np.ndarray:
    return np.diff(np.append(times, times[0] + cycle))


def _usual(waits: np.ndarray) -> float:
    return MISSED * float(np.percentile(waits, 90))


def _number(slots: np.ndarray, cycle: float) -> tuple[int, np.ndarray, np.ndarray] | None:
    """How many pulses the repeat has, when they came, and which of them each is."""
    times = slots[:, 0]
    waits = _waits(times, cycle)
    if waits.max() <= min(_usual(waits), LONGEST_WAIT_US):
        return len(times), times, np.arange(len(times))
    most = int(cycle / LEAST_WAIT_US)
    if most <= len(times):
        return None
    # How well n even beats would fit, for every n at once.
    bins = 16 * most
    fit = np.abs(np.fft.rfft(np.bincount((times / cycle * bins).astype(int) % bins, minlength=bins)))
    n = LEAST_REPEAT + int(np.argmax(fit[LEAST_REPEAT:most + 1]))
    turned = np.exp(2j * np.pi * n / cycle * times).mean()
    if abs(turned) < ON_BEAT:
        return None
    number = np.round(times * n / cycle - np.angle(turned) / 2 / np.pi).astype(int)
    times, number = times - number // n * cycle, number % n
    order = np.argsort(-slots[:, 1], kind="stable")          # a stray beside a pulse: the one seen more is it
    number, first = np.unique(number[order], return_index=True)
    return (n, times[order][first], number) if len(number) >= (1 - STRAYS) * len(times) else None


def _sequence(row: dict) -> _Sequence | None:
    slots, cycle = _places(row), row["cycle_us"]
    if slots is None or (numbered := _number(slots, cycle)) is None:
        return None
    n, times, number = numbered
    wait = cycle / n
    shift = times - number * wait
    for length in range(LEAST_REPEAT, n // 2 + 1):           # is it several copies of a shorter one?
        if n % length:
            continue
        of = number % length
        copies = np.bincount(of, minlength=length)
        middle = np.bincount(of, shift, length) / np.maximum(copies, 1)
        off = np.abs(shift - middle[of])[copies[of] > 1]
        if (copies > 1).sum() >= length / 2 and (off <= COPIES_AGREE_US).mean() >= 1 - STRAYS:
            middle = [np.median(shift[of == k]) if copies[k] else np.nan for k in range(length)]
            return _Sequence(row["radar_id"], length, wait, np.array(middle))
    whole = np.full(n, np.nan)
    whole[number] = shift
    return _Sequence(row["radar_id"], n, wait, whole)


def _alike(a: np.ndarray, b: np.ndarray) -> int | None:
    """Where in ``b`` the first pulse of ``a`` is, if they are one table of shifts begun at different places."""
    if len(a) < len(b):
        start = _alike(b, a)
        return None if start is None else -start % len(a)
    if len(a) % len(b):
        return None
    at = np.flatnonzero(np.isfinite(a))
    x = a[at]
    y = b[(at + np.arange(len(b))[:, None]) % len(b)]        # one row for each alignment
    both = np.isfinite(y)
    n = both.sum(1)
    if n.max() < COMPARED:
        return None
    x, y = np.where(both, x, 0), np.where(both, y, 0)
    m = np.maximum(n, 1)[:, None]
    x, y = np.where(both, x - x.sum(1)[:, None] / m, 0), np.where(both, y - y.sum(1)[:, None] / m, 0)
    xx, yy = (x * x).sum(1), (y * y).sum(1)
    if not (np.sqrt(xx.max() / n.max()) > VARIES and np.sqrt(yy.max() / n.max()) > VARIES):
        return None
    match = np.where(n >= COMPARED, (x * y).sum(1) / np.sqrt(np.maximum(xx * yy, 1e-30)), 0)
    best = int(np.argmax(match))
    size = np.sqrt(xx[best] / yy[best])
    return best if match[best] >= ALIKE and np.delete(match, best).max() < NEXT_BEST and .9 < size < 1.1 else None


def _kind(waits: np.ndarray) -> str:
    if np.ptp(waits) <= STEADY_US:
        return "steady"
    ordered = np.sort(waits)
    split = int(np.argmax(np.diff(ordered))) + 1
    short, long = ordered[:split], ordered[split:]
    if long[0] - short[-1] <= 2 * max(np.ptp(short), np.ptp(long), STEADY_US):
        return "irregular"
    is_long = waits >= long[0]
    return "alternating" if (is_long != np.roll(is_long, 1)).all() else "two_waits"


def _shown(row: dict, sequence: _Sequence | None) -> dict:
    if sequence is not None and np.isfinite(sequence.shift).all():
        cycle = sequence.length * sequence.wait_us
        waits = _waits(np.arange(sequence.length) * sequence.wait_us + sequence.shift, cycle)
        return {"state": "complete", "kind": _kind(waits), "cycle_ms": round(cycle / 1e3, 3),
                "pulses": sequence.length, "gaps_ms": np.round(waits / 1e3, 3).tolist()}
    slots = _places(row)
    if slots is None:
        return {}
    if sequence is not None:
        cycle, found = sequence.length * sequence.wait_us, np.isfinite(sequence.shift).mean()
    else:
        cycle, waits = row["cycle_us"], _waits(slots[:, 0], row["cycle_us"])
        found = waits[waits <= min(_usual(waits), LONGEST_WAIT_US)].sum() / cycle
    pulses = sequence.length if sequence is not None else None
    return {"state": "learning", "cycle_ms": round(cycle / 1e3, 3), "pulses": pulses} if found >= LEARNING else {}


def describe(rows: list[dict], radar_id: int) -> dict:
    """One radar's pattern, and the radars that share it. ``rows``: every saved sequence.

    same: radars with this sequence. mixed_into: radars that use it for every second pulse. mixes: where this radar
    itself does that, the radars that share each of its two. Radars with one sequence all begin at the same pulse of it."""
    row = next((r for r in rows if r["radar_id"] == radar_id), None)
    if row is None:
        return dict(NOTHING)
    own = _sequence(row)
    out = {**NOTHING, **_shown(row, own)}
    if own is None:
        return out
    whole, halves = own.views()
    same, mixed_into, mixes = {}, [], [[] for _ in halves]      # same: and where in theirs this one begins
    for other in (_sequence(r) for r in rows if r["radar_id"] != radar_id):
        if other is None:
            continue
        theirs, their_halves = other.views()
        if (start := _alike(whole, theirs)) is not None:
            same[other.radar_id] = start
        elif any(_alike(whole, h) is not None for h in their_halves):
            mixed_into.append(other.radar_id)
        else:
            for shared, half in zip(mixes, halves):
                if _alike(half, theirs) is not None:
                    shared.append(other.radar_id)
    first = min(same, default=radar_id)
    if first < radar_id and out["gaps_ms"]:
        out["gaps_ms"] = np.roll(out["gaps_ms"], same[first]).tolist()
    return {**out, "same": sorted(same), "mixed_into": mixed_into, "mixes": mixes if any(mixes) else []}
