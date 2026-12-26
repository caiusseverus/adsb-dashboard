"""How a radar whose pulses never repeat exactly spaces them, from the times its pulses left (aircraft_pulses.py).

Such a radar still keeps an order. Some send evenly, others a short wait and then three long ones, over and over. But
each time a random amount is added, so no stretch ever comes back exactly. There are two sorts:

* the amount is added to the wait. The next pulse starts from there, so the amounts add up and no beat is kept;
* the amount is added to the pulse only. The beat behind it goes on evenly.

What shows it all is how long after a pulse the later ones come: those times bunch where the order says they should,
and the bunches widen with each wait in the first sort, but not in the second.
"""
from __future__ import annotations

from itertools import combinations, product

import numpy as np

LEAST_PULSES = 300            # fewer tell nothing
LATEST_US = 80e3              # later pulses looked at: a beam is seldom over an aircraft for longer
SHORTEST_US = 1e3
BIN_US = 20.0
BUNCH_US = 300.0              # half as wide as a bunch at most
BUNCHES = 12                  # the largest ones, from which the waits are chosen
LONGEST_WAIT_US = 40e3
WAITS = 6                     # in an order, of two lengths. Of three lengths: three
CLEAR = 0.5                   # how much of all that is seen the order must explain
AS_CLEAR = 0.03               # an order this little better than a shorter one is not better
WORTH = 20                    # pulses in a bunch, for its width to be told
MULTIPLE_US = 50.0            # a wait this near a multiple of another is that one with pulses missed
FOLLOWS = 0.05                # of the largest bunch: fewer pulses than this, and two waits do not follow each other
ALIKE, SURER = 0.15, 2.0      # how well the bunches must agree on the amount, and how much worse in the other sort
SHOWN_US, SHOWN_BIN_US = 40e3, 100.0
# Half the width within which half a bunch lies, k waits on, for amounts spread evenly up to 1 either way.
ADDED_UP = np.array([.5, .586, .686, .789, .879, .961, 1.037, 1.108])
NOT_ADDED_UP = .586


def describe(pulses: np.ndarray) -> dict | None:
    """None if too few pulses were heard. Otherwise order_ms: the waits in turn, from the shortest; empty if no order is
    clear. adds_up: which sort it is, None if that is not clear, and up_to_us: the random amount, up to so much either
    way. explained: the share of what is seen that the order explains. later: how many pulses came so long after
    another, in steps of bin_ms."""
    if len(pulses) < LEAST_PULSES:
        return None
    lags = _lags(pulses)
    counts = np.histogram(lags, np.arange(0, LATEST_US + BIN_US, BIN_US))[0]
    order, explained = _order(counts)
    adds_up, amount = _amount(lags, order) if order else (None, None)
    shown = np.histogram(lags, np.arange(0, SHOWN_US + SHOWN_BIN_US / 2, SHOWN_BIN_US))[0]
    return {"pulses": len(pulses), "order_ms": [round(wait / 1e3, 3) for wait in order], "explained": round(explained, 2),
            "adds_up": adds_up, "up_to_us": amount, "bin_ms": SHOWN_BIN_US / 1e3, "later": shown.tolist()}


def _lags(pulses: np.ndarray) -> np.ndarray:
    found = []
    for k in range(1, len(pulses)):
        lag = pulses[k:] - pulses[:-k]
        near = lag < LATEST_US
        if not near.any():
            break
        found.append(lag[near & (lag > SHORTEST_US)])
    return np.sort(np.concatenate(found)) if found else np.empty(0)


def _bunches(counts: np.ndarray) -> list[float]:
    """Where the largest ones are, in µs."""
    smooth = np.convolve(counts[:int(LONGEST_WAIT_US / BIN_US)], np.ones(9), "same")
    half, found = int(BUNCH_US / BIN_US), []
    while len(found) < BUNCHES and smooth.max() > 0:
        at = int(np.argmax(smooth))
        near = slice(max(at - half, 0), at + half + 1)
        weight = counts[:len(smooth)][near]
        found.append(float((np.arange(len(smooth))[near] + .5) @ weight / max(weight.sum(), 1)) * BIN_US)
        smooth[max(at - 2 * half, 0):at + 2 * half + 1] = 0      # none may count for two
    return sorted(found)


def _orders(waits: list[float], follow):
    """Every order of these waits, each once: not begun at another wait, nor several times over. follow(a, b): whether
    pulses are seen a + b after others."""
    for wait in waits:
        yield wait,
    pairs = {(a, b) for a, b in combinations(waits, 2) if follow(a, b) and abs(b - round(b / a) * a) > MULTIPLE_US}
    for pair in sorted(pairs):
        for n in range(2, WAITS + 1):
            for order in product(pair, repeat=n):
                turned = [order[k:] + order[:k] for k in range(1, n)]
                if len(set(order)) == 2 and all(order < other for other in turned):
                    yield order
    for a, b, c in combinations(waits, 3):
        if {(a, b), (a, c), (b, c)} <= pairs:
            yield from ((a, b, c), (a, c, b))


def _expected(order: tuple[float, ...]) -> tuple[np.ndarray, np.ndarray]:
    """How long after a pulse others come, and after which share of the pulses."""
    n = len(order)
    times = np.cumsum(np.tile(order, int(LATEST_US / sum(order)) + 2))
    begins = np.append(0, times[:n - 1])
    later = np.sort(np.concatenate([times[k:] - begin for k, begin in enumerate(begins)]))
    later = later[later < LATEST_US - BUNCH_US]
    first = np.flatnonzero(np.diff(later, prepend=-np.inf) > 2 * BUNCH_US)
    many = np.diff(np.append(first, len(later)))
    return np.add.reduceat(later, first) / many, many / n


def _order(counts: np.ndarray) -> tuple[list[float], float]:
    before = np.append(0, np.cumsum(counts))
    total = before[-1]
    if not total:
        return [], 0.0
    half = int(BUNCH_US / BIN_US)

    def seen_at(at):
        i = (np.asarray(at) / BIN_US).astype(int)
        return before[np.minimum(i + half + 1, len(counts))] - before[np.maximum(i - half, 0)]
    waits = _bunches(counts)
    largest = seen_at(waits).max()
    best: tuple[float, ...] = ()
    clear = 0.0
    for order in sorted(_orders(waits, lambda a, b: seen_at(a + b) > FOLLOWS * largest), key=len):
        at, share = _expected(order)
        if len(at) < 2:
            continue
        seen = seen_at(at)
        # The beam leaves an aircraft: the later, the fewer. A straight line says that well enough.
        falls = np.column_stack([share, share * at / LATEST_US])
        should = np.maximum(falls @ np.linalg.lstsq(falls, seen, rcond=None)[0], 0)
        explained = 1 - (total - seen.sum() + np.abs(seen - should).sum()) / total
        if explained > clear + AS_CLEAR * (len(order) > len(best)):
            best, clear = order, float(explained)
    return (list(best), clear) if clear >= CLEAR else ([], max(clear, 0.0))


def _amount(lags: np.ndarray, order: list[float]) -> tuple[bool | None, int | None]:
    """Whether the random amounts add up, and how large they are."""
    n, widths, waits = len(order), [], []
    at, _ = _expected(tuple(order))
    for k in range(1, len(ADDED_UP) + 1):
        for i in range(n):
            time = sum(order[(i + j) % n] for j in range(k))
            if time > LATEST_US - BUNCH_US or (np.abs(at - time) < 2 * BUNCH_US).sum() > 1:
                continue
            bunch = lags[np.searchsorted(lags, time - BUNCH_US):np.searchsorted(lags, time + BUNCH_US)]
            if len(bunch) >= WORTH:
                widths.append(np.subtract(*np.percentile(bunch, [75, 25])) / 2)
                waits.append(k)
    if len(set(waits)) < 3:
        return None, None
    # The amount as each bunch gives it. In the right sort they all give the same one.
    both = {True: np.log(widths / ADDED_UP[np.array(waits) - 1]), False: np.log(np.array(widths) / NOT_ADDED_UP)}
    spread = {adds_up: np.median(np.abs(told - np.median(told))) for adds_up, told in both.items()}
    adds_up = bool(spread[True] < spread[False])
    if spread[adds_up] > ALIKE or spread[not adds_up] < SURER * spread[adds_up]:
        return None, None
    return adds_up, round(float(np.exp(np.median(both[adds_up]))))
