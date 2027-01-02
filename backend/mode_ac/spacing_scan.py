"""Blind search for repeated interrogation spacings in a disposable analysis process.

No aircraft coordinates enter the scan. A candidate still needs independent
geometric tests before it can describe a rotating radar.
"""
import time

import numpy as np
from scipy.ndimage import gaussian_filter1d, uniform_filter1d

_TICKS_MS = 12_000
_MAX_GAP = 100 * _TICKS_MS
_STEP = 120  # 10 microseconds
_RADIUS = 144  # +/-12 microseconds
_MIN_PASSES = 80
_MAX_SPACINGS = 480
_MAX_PAIRS = 2_500_000
_MAX_PER_PEAK = 100_000
_BATCH = 65536


def _pairs(ticks, addr, order, deadline):
    """Bound temporary memory even if one aircraft supplies every reply."""
    for start in range(0, len(order), _BATCH):
        stop = min(start + _BATCH, len(order))
        # A dense run beyond 128 replies in 100 ms is outside this worker's
        # analysis budget. Never combine addresses at the batch boundary.
        ix = order[start:stop + 128]
        t, a = ticks[ix], addr[ix]
        for offset in range(1, min(129, len(ix))):
            if time.process_time() >= deadline:
                return
            n = min(stop - start, len(ix) - offset)
            gap = t[offset:offset + n] - t[:n]
            near = (gap <= _MAX_GAP) & (a[offset:offset + n] == a[:n])
            if not near.any():
                break
            hit = np.flatnonzero(near & (gap >= _TICKS_MS))
            if len(hit):
                yield gap[hit], hit + start


def _peaks(ticks, addr, order, deadline):
    """Rank non-overlapping windows by excess over the local spacing density."""
    counts = np.zeros(_MAX_GAP + 1, dtype=np.int32)
    for gap, _ in _pairs(ticks, addr, order, deadline):
        np.add.at(counts, gap, 1)
    np.cumsum(counts, out=counts)
    centers = np.arange(_TICKS_MS + _STEP // 2, _MAX_GAP, _STEP)
    size = counts[np.minimum(centers + _RADIUS, _MAX_GAP)] - counts[centers - _RADIUS - 1]
    background = uniform_filter1d(size.astype(float), 101)
    rank = (size - background) / np.sqrt(np.maximum(1, background))
    selected = []
    budget = _MAX_PAIRS
    covered = np.zeros(len(rank), dtype=bool)
    for j in np.argsort(-rank):
        if covered[j] or size[j] < _MIN_PASSES or size[j] > min(budget, _MAX_PER_PEAK):
            continue
        covered[max(0, j - 2):j + 3] = True
        selected.append(j)
        budget -= int(size[j])
        if len(selected) == _MAX_SPACINGS:
            break
    return centers[selected], size[selected]


def _passes(ticks, addr, deadline):
    """Count first and allocate one bounded array of starting indices per peak."""
    order = np.argsort(addr, kind="stable").astype(np.int32)
    centers, sizes = _peaks(ticks, addr, order, deadline)
    if not len(centers) or time.process_time() >= deadline:
        return
    which = np.full(_MAX_GAP + 1, -1, dtype=np.int16)
    for j, center in enumerate(centers):
        which[center - _RADIUS:center + _RADIUS + 1] = j
    buckets = [np.empty(n, dtype=np.int32) for n in sizes]
    filled = np.zeros(len(buckets), dtype=int)
    for gap, first in _pairs(ticks, addr, order, deadline):
        label = which[gap]
        hit = np.flatnonzero(label >= 0)
        if not len(hit):
            continue
        ix = hit[label[hit].argsort()]
        ids, starts = np.unique(label[ix], return_index=True)
        for k, lo, hi in zip(ids, starts, [*starts[1:], len(ix)]):
            buckets[k][filled[k]:filled[k] + hi - lo] = first[ix[lo:hi]]
            filled[k] += hi - lo
    for center, indices in zip(centers, buckets):
        if time.process_time() >= deadline:
            return
        indices.sort()
        ix = order[indices]
        start = np.r_[True, (np.diff(ticks[ix]) > 150 * _TICKS_MS) | (np.diff(addr[ix]) != 0)]
        if start.sum() >= _MIN_PASSES:
            yield center / _TICKS_MS, ix[start]


def _periods(t, a):
    """Find four coherent returns. t is ordered by address then time, in ticks."""
    hist = np.zeros(53000)
    for lag in range(1, min(len(t), 80)):
        diff = t[lag:] - t[:-lag]
        keep = (a[lag:] == a[:-lag]) & (diff < 52999 * _TICKS_MS)
        if not keep.any():
            break
        np.add.at(hist, (diff[keep] + _TICKS_MS // 2) // _TICKS_MS, 1)
    # Three box filters of width 301 approximate a Gaussian with sigma 150 ms.
    background = hist
    for _ in range(3):
        background = uniform_filter1d(background, 301)
    excess = gaussian_filter1d(hist, 7) - background
    z = excess * np.sqrt(25 / np.maximum(background, .04))
    p = np.arange(2000, 13001)
    peaks = np.stack([np.maximum.reduce([z[p * n + e] for e in range(-n, n + 1)])
                      for n in range(1, 5)])
    score = peaks.sum(axis=0) / 2
    score[(peaks.min(axis=0) <= 3) | ((peaks > 4).sum(axis=0) < 3)] = 0
    for _ in range(4):
        i = score.argmax()
        if score[i] < 12:
            break
        for factor in (4, 3, 2):
            group = np.flatnonzero(abs(p - p[i] / factor) < 8)
            if len(group) and score[group].max() > .5 * score[i]:
                i = group[score[group].argmax()]
                break
        # Staggered calls can split each turn into several peaks and put
        # the strongest one 10+ ms off the average sweep period. Centre
        # the seed using the excess across all four returns.
        period = float(p[i])
        turns = np.arange(1, 5)[:, None]
        for _ in range(2):
            bins = np.rint(turns * period).astype(int) + np.arange(-80, 81)
            weights = np.maximum(excess[bins], 0)
            period = np.sum(weights * bins * turns) / np.sum(weights * turns**2)
        yield float(np.clip(period, 2000, 13000)) / 1000, float(score[i])
        for factor in (1, 2, 3, 4, 1.5, 4 / 3, .5):
            score[abs(p - factor * p[i]) < 30 * max(1, factor)] = 0


def candidates(ticks, addr, deadline):
    """Return (rotation seconds, spacing ms, original pass indices, strength).

    Inputs are chronological integer 12 MHz timestamps and aircraft IDs.
    The absolute process CPU deadline also applies while yielding results.
    """
    if len(ticks) < _MIN_PASSES or time.process_time() >= deadline:
        return
    ranked = []
    for spacing, ix in _passes(ticks, addr, deadline):
        for period, strength in _periods(ticks[ix], addr[ix]):
            ranked.append((strength, period, float(spacing), ix))
    groups = {}
    for strength, period, spacing, ix in sorted(ranked, reverse=True, key=lambda x: x[0]):
        if time.process_time() >= deadline:
            return
        group = groups.setdefault(round(period / .012), [])
        # Include the 10.08 s family where Doullens and Metz overlap.
        crowded = any(abs(period - p) < .06 for p in (4, 4.8, 5, 6, 10.08, 12))
        if len(group) >= (24 if crowded else 4) or any(abs(spacing - ms) <= .06 for ms in group):
            continue
        group.append(spacing)
        yield period, spacing, np.sort(ix), strength
