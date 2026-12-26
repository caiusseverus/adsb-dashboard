"""A radar's learned pulse sequence (aircraft_pulses.py) made fit to show, and which radars share one.

Many radars shift each pulse a little from an even beat, by a fixed table. The same table turns up in radars that
send at quite different rates. Some go through it in steps: every third entry, for one. Others take turns between
two tables, a pulse from each. Two of the tables are kept here, so that a radar taking turns between them is known
for that even where no radar with one of them alone is heard.

A sequence is saved as places: when in the repeat a pulse was seen, and how often. Some places are strays, some
pulses have not been seen yet, and the repeat found can hold several copies of a shorter one.
"""
from __future__ import annotations

import math
from dataclasses import dataclass

import numpy as np

from .pulse_cycle import merge_copies

SEEN, STRAY = 2, .15          # a place counts once seen this often, and at least this share of the usual
LEAST_WAIT_US = 1000.0        # places closer than this are not two pulses,
ONE_PULSE_US = 100.0          # but one, if all of them are this close
LONGEST_WAIT_US = 60e3        # no radar sends less often
MISSED = 1.3                  # a wait this much longer than the usual long one has a pulse missing
LEARNING = .8                 # of the repeat has its pulses
ON_BEAT = .97                 # how well pulses must keep to an even beat to be numbered with some missing
STRAYS = .05                  # share of the places that may be wrong
LEAST_PULSES = 8              # to say anything
LEAST_REPEAT = 16             # pulses in the shortest repeat looked for within one
STEADY_US = 100.0
VARIES = .0003                # share of the average wait: less than this is no table to compare
ALIKE, NEXT_BEST = .98, .9    # correlation at the alignment that fits, and at any other
COMPARED = 40                 # places both radars must have
LONGEST_STEPPED = 256         # longer tables are only compared pulse by pulse
NAMED_STEP = 16               # a longer step is only "another order"
TURNS = 6                     # the most plain waits that are said to take turns

# The shifts of radars heard in Europe and America in 2026, as 1/10000 of the wait of a radar that sends every entry.
KNOWN = tuple(np.array(table) / 1e4 for table in (
    # Alone at Gatwick and Stansted, for example.
    (385, -202, -14, 385, -107, -318, -107, 149, -200, 57, 56, 360, 220, 33, -177, -319, -365, -341, -37, 244, 198, -271,
     -295, -83, 80, 174, 174, -61, -248, 128, 103, 385, 103, 80, 291, 127, 104, 385, -107, -224, 220, -272, -178, -201,
     314, 174, -224, -248, 361, 291, -341, -341, -366, 244, 33, -14, 361, -107, -37, -154, -14, -131, -271, 267, 127, 244,
     -341, -318, 243, -293, 58, -178, -177, 244, 361, -108, -224, -365, -130, -294, 291, 198, 339, 197, 221, 315, -107,
     -271, -295, 33, -365, 127, -85, -341, -107, -365, -130, -130, 244, 174, 57, -59, 197, -13, 128, 80, -60, 174, 338,
     315, 198, -130, -318, 80, -272, 80, -60, 267, -60, 126, 290, 104, -83, -272, 338, -341, 265, -270),
    # Alone at Debden. Lakenheath, Ramstein and Aviano take turns between the two.
    (365, 365, 16, 225, -387, -55, -175, 131, 85, 200, 37, 61, -314, -337, -174, -57, -314, -222, 154, -195, 84, -197, 344,
     -56, -266, -103, 319, -244, 296, 13, -242, -152, 106, -243, 291, 36, -174, 37, 130, 13, 202, 201, -33, 318, -199, -58,
     367, -33, -221, 202, 340, 271, -175, 60, 294, 157, -56, 130, -152, 271, -174, -81, 84, -149, 177, 248, -269, -103,
     -80, -102, 317, -339, -195, -267, 247, -360, -315, 202, 224, -103, -268, 247, -337, 342, -289, -245, -385, -266, 269,
     -79, 38, 248, -103, -127, 177, 83, 316, 13, -338, 133, -220, -245, -35, -221, 319, 340, 293, 247, -313, -364, 130,
     -220, -268, -34, 132, 365, -385, -176, 271, -175, -58, 129, 294, 178, 107, 13, 60, 155),
))

# pulses: how many the repeat has, known before each of them has been seen.
NOTHING = {"state": "none", "kind": None, "cycle_ms": None, "pulses": None, "gaps_ms": [], "turns_ms": [], "parts": [], "mixes": []}


@dataclass
class _Sequence:
    radar_id: int
    length: int           # pulses in the repeat
    wait_us: float        # on average
    shift: np.ndarray     # of each pulse from the even beat, µs; NaN where not seen yet

    def __post_init__(self):
        """The shifts as a share of the average wait: of every pulse, and of every second one."""
        share = self.shift / self.wait_us
        self.whole = _varying(share)
        self.halves = [] if self.length % 2 else [_varying(share[0::2]), _varying(share[1::2])]


def _varying(shares: np.ndarray) -> np.ndarray:
    """Without what every second or every third pulse has in common, or any two alternating radars would look alike.
    Along the last axis."""
    out = shares.copy()
    for turns in (1, 2, 3):
        if out.shape[-1] % turns == 0:
            for k in range(turns):
                of = out[..., k::turns]
                of -= (np.nansum(of, -1) / np.maximum(np.isfinite(of).sum(-1), 1))[..., None]
    return out


def _places(row: dict) -> np.ndarray | None:
    """[when, how often seen] of each pulse; None if they run into each other, which is no pattern."""
    slots = np.array(row["slots"], float).reshape(-1, 2)
    if not len(slots):
        return None
    # The usual count is that of the middle reply, not the middle place: strays can outnumber the pulses.
    counts = np.sort(slots[:, 1])
    usual = counts[np.searchsorted(np.cumsum(counts), counts.sum() / 2)]
    slots = slots[slots[:, 1] >= max(SEEN, STRAY * usual)]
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
        # With many pulses missing the long waits look usual too. Only a table known before tells that apart.
        if waits.max() > MISSED * np.median(waits) and (found := _on_beat(slots, cycle)) and found[0] > len(times):
            sequence = _shifted(0, cycle, *found)
            if any(_known(part) for part in (sequence.whole, *sequence.halves)):
                return found
        return len(times), times, np.arange(len(times))
    return _on_beat(slots, cycle)


def _on_beat(slots: np.ndarray, cycle: float) -> tuple[int, np.ndarray, np.ndarray] | None:
    """The same, for pulses that keep near an even beat, some of them missing."""
    times = slots[:, 0]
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


def _shifted(radar_id: int, cycle: float, n: int, times: np.ndarray, number: np.ndarray) -> _Sequence:
    wait = cycle / n
    whole = np.full(n, np.nan)
    whole[number] = times - number * wait
    return _Sequence(radar_id, n, wait, whole)


def _sequence(row: dict) -> _Sequence | None:
    merged, cycle = merge_copies(row["slots"], row["cycle_us"])      # first: a pulse is seen often in all copies together
    slots = _places({**row, "slots": merged, "cycle_us": cycle})
    if slots is None or (numbered := _number(slots, cycle)) is None:
        return None
    return _shifted(row["radar_id"], cycle, *numbered)


@dataclass
class _Match:
    every: int      # 1: the same order; 3: a takes every third pulse of b; -3: b takes every third of a; 0: another order
    start: int      # the pulse of a that is the first of b (or, of every second one of b, the first or second)


def _match(a: np.ndarray, b: np.ndarray) -> _Match | None:
    """Whether a goes through the same table of shifts as b, in steps of one or more pulses."""
    if len(a) > len(b):
        turned = _match(b, a)
        return turned and _Match(-turned.every, 0)
    size, apart = len(b), len(b) // len(a)
    if size % len(a) or apart > 2 or np.isfinite(a).sum() < COMPARED:
        return None
    steps = np.array([m for m in range(1, size) if math.gcd(m, size) == apart] if size <= LONGEST_STEPPED else [apart])
    rows = [(m, first) for m in steps for first in range(apart)]
    y = np.array([b[(first + m * np.arange(len(a))) % size] for m, first in rows])
    if apart > 1:
        y = _varying(y)                     # of these entries only, as a was
    # Every step and every alignment at once: sums over the pulses that both have.
    has_x, has_y = np.isfinite(a), np.isfinite(y)
    x, y = np.where(has_x, a, 0), np.where(has_y, y, 0)

    def total(p, q):
        return np.fft.irfft(np.conj(np.fft.rfft(p)) * np.fft.rfft(q), len(a))
    n = np.round(total(has_x.astype(float), has_y.astype(float)))
    enough = n >= COMPARED
    n = np.maximum(n, 1)
    sum_x, sum_y = total(x, has_y.astype(float)), total(has_x.astype(float), y)
    var_x = total(x * x, has_y.astype(float)) / n - (sum_x / n) ** 2
    var_y = total(has_x.astype(float), y * y) / n - (sum_y / n) ** 2
    varies = enough & (var_x > VARIES ** 2) & (var_y > VARIES ** 2)
    fit = np.where(varies, (total(x, y) / n - sum_x * sum_y / n ** 2) / np.sqrt(np.where(varies, var_x * var_y, 1)), 0)
    row, shift = np.unravel_index(int(np.argmax(fit)), fit.shape)
    best = fit[row, shift]
    fit[row, shift] = 0
    if best < ALIKE or fit.max() >= NEXT_BEST:
        return None
    every = int(rows[row][0])
    back = -pow(every, -1, size) if apart == 1 else every
    every = min(every, back, key=abs)
    return _Match(every if abs(every) <= NAMED_STEP else 0, int(-shift % len(a)))


def _known(part: np.ndarray) -> tuple[int, int] | None:
    """Which of the known tables this is, and the pulse to begin at so that all radars with it begin alike."""
    for i, table in enumerate(KNOWN):
        if len(part) <= len(table) and (match := _match(part, _varying(table))):
            return i, match.start
    return None


def _parts(own: _Sequence, others: list[_Sequence]) -> list[np.ndarray]:
    """The tables a radar goes through: one, or two that take turns. Two only if one of them is found by itself."""
    if not own.halves or _known(own.whole):
        return [own.whole]
    if any(_known(half) for half in own.halves):
        return own.halves
    for other in others:                     # one at least as long can have the whole of it, and so its halves too
        if any(_match(half, other.whole) for half in own.halves) and (
                other.length < own.length or not _match(own.whole, other.whole)):
            return own.halves
    return [own.whole]


def _kind(waits: np.ndarray) -> tuple[str, np.ndarray]:
    """In words, and the waits that take turns, if they do."""
    if np.ptp(waits) <= STEADY_US:
        return "steady", waits[:0]
    for turns in range(2, TURNS + 1):
        if len(waits) % turns == 0:
            each = waits.reshape(-1, turns)
            middle = each.mean(0)
            if np.ptp(middle) > 4 * max(np.ptp(each, axis=0).max(), STEADY_US / 2):
                return "turns", np.roll(middle, -int(np.argmin(middle)))
    ordered = np.sort(waits)
    split = int(np.argmax(np.diff(ordered))) + 1
    short, long = ordered[:split], ordered[split:]
    apart = long[0] - short[-1] > 2 * max(np.ptp(short), np.ptp(long), STEADY_US)
    return "two_waits" if apart else "irregular", waits[:0]


def _shown(row: dict, sequence: _Sequence | None) -> dict:
    if sequence is not None and np.isfinite(sequence.shift).all():
        cycle = sequence.length * sequence.wait_us
        waits = _waits(np.arange(sequence.length) * sequence.wait_us + sequence.shift, cycle)
        kind, turns = _kind(waits)
        return {"state": "complete", "kind": kind, "cycle_ms": round(cycle / 1e3, 3), "pulses": sequence.length,
                "gaps_ms": np.round(waits / 1e3, 3).tolist(), "turns_ms": np.round(turns / 1e3, 3).tolist()}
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

    parts: the tables it goes through, two if they take turns. Each has the pulse it begins at (all radars with one
    table begin alike) and the radars that go through this table alone: ``every`` as in _Match. mixes: the radars that
    take turns between tables of which this radar has at least one, or, if it takes turns itself, both."""
    row = next((r for r in rows if r["radar_id"] == radar_id), None)
    if row is None:
        return dict(NOTHING)
    own = _sequence(row)
    out = {**NOTHING, **_shown(row, own)}
    if own is None:
        return out
    others = [s for r in rows if r["radar_id"] != radar_id and (s := _sequence(r))]
    parts = _parts(own, others)
    found = [{"table": _known(part), "start": 0, "shared": []} for part in parts]
    mixes = []
    for other in others:
        theirs = _parts(other, [own, *(o for o in others if o is not other)])
        if len(theirs) == 1:
            for part, mine in zip(parts, found):
                if match := _match(part, theirs[0]):
                    mine["shared"].append({"id": other.radar_id, "every": match.every})
                    if match.every == 1 and other.radar_id < min(radar_id, mine.get("as", radar_id)):
                        mine["as"], mine["start"] = other.radar_id, match.start
        else:
            matches = [next((m for t in theirs if (m := _match(part, t))), None) for part in parts]
            if all(matches):
                mixes.append({"id": other.radar_id, "every": matches[0].every})
    for k, mine in enumerate(found):
        if mine["table"]:
            mine["start"] = mine["table"][1]
        mine["start"] = len(parts) * mine["start"] + k
    found.sort(key=lambda mine: mine["table"] or (len(KNOWN), 0))
    first = found[0]["start"]
    tables = any(mine["shared"] or mine["table"] for mine in found)
    turns = out["turns_ms"]
    if out["kind"] == "steady" and tables:
        out["kind"] = "irregular"           # hardly, but its pattern is known
    if turns and not tables and np.ptp(np.reshape(out["gaps_ms"], (-1, len(turns))), axis=0).max() <= STEADY_US / 1e3:
        out.update(gaps_ms=turns, pulses=len(turns), cycle_ms=round(sum(turns), 3))      # these waits are all there is
    else:
        out["gaps_ms"] = np.roll(out["gaps_ms"], -first).tolist()
    out["parts"] = [{"start": (mine["start"] - first) % own.length, "shared": sorted(mine["shared"], key=lambda s: s["id"])}
                    for mine in found]
    return {**out, "mixes": mixes}
