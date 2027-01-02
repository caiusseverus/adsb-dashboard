"""Blind, delayed Mode A/C radar discovery. Run only in the analysis worker.

Each input row is a provisional squawk match with an independently observed
aircraft position. Times and gaps are seconds, angles degrees, distances km.
No catalogue coordinates, pins, Mode S fits or past solutions enter the search.
"""

import numpy as np
from scipy.ndimage import gaussian_filter1d
from scipy.optimize import differential_evolution, minimize


def _periods(x):
    """Rank same-aircraft lag peaks and their next four multiples."""
    hist = np.zeros(65001)
    for offset in range(1, min(len(x), 200)):
        dt = x[offset:] - x[:-offset]
        dt = dt[dt < 65]
        if not len(dt):
            break
        hist += np.bincount(np.rint(1000 * dt).astype(int), minlength=len(hist))
    excess = gaussian_filter1d(hist, 10) - gaussian_filter1d(hist, 130)
    p = np.arange(2000, 13000)
    rank = excess[p] + np.mean([excess[p * j] for j in range(1, 6)], axis=0)
    peaks = []
    for _ in range(20):
        i = rank.argmax()
        if rank[i] <= 0:
            break
        rank[max(i - 34, 0) : i + 35] = -np.inf
        # Suppress subharmonics with little evidence at their own frequency.
        if excess[p[i]] > 0 and excess[p[i]] >= 0.5 * max(
            excess[p[i] * j] for j in range(1, 6)
        ):
            peaks.append(float(p[i]) / 1000)
        if len(peaks) == 10:
            break
    # A strong neighbour can lift the 130 ms background above a weaker
    # fundamental. At longer lags the two peaks separate. Reserve at most
    # one search slot for a consistent excess at all five later turns.
    if peaks:
        short = np.arange(2000, len(hist) // 8)
        distance = np.min(abs(short[:, None] - np.rint(np.array(peaks) * 1000)), axis=1)
        late = np.min([excess[short * n] for n in range(4, 9)], axis=0)
        hidden = (distance >= 35) & (distance <= 130) & (excess[short] < 0)
        candidate = np.argmax(np.where(hidden, late, -np.inf))
        if hidden[candidate] and late[candidate] > 2 * np.median(abs(excess)):
            peaks[9:] = [float(short[candidate]) / 1000]
    return peaks


def _matches(x, index, delay):
    target = x[index] + delay
    j = np.searchsorted(x, target - 0.04)
    return (j < len(x)) & (x[j.clip(max=len(x) - 1)] < target + 0.04)


def _pairs(t, a, span, limit, phase=None):
    """Sample edges before expanding the time neighbourhood (possibly quadratic)."""
    if phase is None:
        key = t
        low = t
    else:
        # For refinement the seed predicts phase. Only adjacent 8-degree bins
        # can contribute a pair within 7 degrees. Sample these directly to keep
        # weak heads visible even in very dense traffic.
        sector = np.floor((phase % 360) / 8)
        key = sector * 1e5 + t
        low = np.concatenate([((sector + k) % 45) * 1e5 + t for k in (-1, 0, 1)])
    order = key.argsort()
    sorted_key = key[order]
    starts = np.searchsorted(sorted_key, low, side="right")
    ends = np.searchsorted(sorted_key, low + span)
    offsets = np.cumsum(ends - starts, dtype=np.int64)
    size = offsets[-1] if len(offsets) else 0
    if size > limit:
        edge = np.random.default_rng(31).choice(size, limit, replace=False)
    else:
        edge = np.arange(size)
    row = np.searchsorted(offsets, edge, side="right")
    i, j = row % max(len(t), 1), order[ends[row] - (offsets[row] - edge)]
    other = a[i] != a[j]
    return i[other], j[other]


def _xyz(lat, lon):
    phi, lam = np.deg2rad(lat), np.deg2rad(lon)
    e2 = 0.0066943799901413165
    radius = 6378.137 / np.sqrt(1 - e2 * np.sin(phi) ** 2)
    return np.array(
        [
            radius * np.cos(phi) * np.cos(lam),
            radius * np.cos(phi) * np.sin(lam),
            radius * (1 - e2) * np.sin(phi),
        ]
    )


def _geometry(data, idx):
    """WGS84 local bearing including radar-aircraft-receiver path delay."""
    points = _xyz(data["ilat"][idx], data["ilon"][idx])
    distance = np.linalg.norm(points - _xyz(*data["rx"])[:, None], axis=0)

    def bearings(site, period):
        x, y, z = points - _xyz(*site)[:, None]
        phi, lam = np.deg2rad(site)
        east = y * np.cos(lam) - x * np.sin(lam)
        north = z * np.cos(phi) - np.sin(phi) * (x * np.cos(lam) + y * np.sin(lam))
        path = np.sqrt(x * x + y * y + z * z) + distance
        return np.rad2deg(np.arctan2(east, north)) + 360 * path / (299792.458 * period)

    return bearings


def _wrap(angle):
    return angle - 360 * np.rint(angle / 360)


def _search(data, idx, period, step):
    t, a = data["t"][idx], data["a"][idx]
    i, j = _pairs(t, a, 3 * period, 300_000)
    if len(i) < 100:
        return None
    sub = np.random.default_rng(33 + step).choice(
        len(i), min(12000, len(i)), replace=False
    )
    unique, rows = np.unique(np.r_[i[sub], j[sub]], return_inverse=True)
    left, right = np.split(rows, 2)
    bearings = _geometry(data, idx[unique])
    dt = t[j[sub]] - t[i[sub]]

    def cost(s, width=3):
        b = bearings(s[:2], s[2])
        err = _wrap(b[right] - b[left] - 360 * dt / s[2])
        return -np.mean(1 / (1 + (err / width) ** 2))

    y, x = data["rx"]
    bounds = [
        (max(-89.9, y - 5), min(89.9, y + 5)),
        (x - 8, x + 8),
        (period - 0.018, period + 0.018),
    ]
    sol = differential_evolution(
        cost,
        bounds,
        seed=99 + step,
        tol=0.001,
        maxiter=45,
        popsize=10,
        polish=False,
    )
    fit = minimize(
        cost,
        sol.x,
        method="Nelder-Mead",
        args=(1.3,),
        bounds=bounds,
        options={
            "initial_simplex": np.vstack((sol.x, sol.x + np.diag([0.02, 0.02, 0.002])))
        },
    )
    return fit.x[:2], fit.x[2]


def _evidence(data, idx, site, period):
    t, a = data["t"][idx], data["a"][idx]
    i, j = _pairs(t, a, 3 * period, 300_000)
    b = _geometry(data, idx)(site, period)
    turn = 360 * (t[j] - t[i]) / period
    offset = b[j] - b[i]
    residual = abs(_wrap(offset - turn))
    good, reverse = residual < 2, abs(_wrap(offset + turn)) < 2
    supported = np.bincount(np.r_[i[good], j[good]], minlength=len(idx)) >= 2
    aircraft = len(np.unique(a[supported]))
    # Reject direction-neutral fits and isolated bursts of coincident traffic.
    if aircraft < 12 or good.sum() < max(120, 4 * reverse.sum()):
        return None
    midpoint = (data["t"].min() + data["t"].max()) / 2
    for half in (t[j] < midpoint, t[i] >= midpoint):
        if (half & good).sum() < max(20, 2 * (half & reverse).sum()):
            return None
    strong = residual < 1.5
    anchors = np.bincount(np.r_[i[strong], j[strong]], minlength=len(idx)) >= 2
    return anchors, dict(
        aircraft=aircraft,
        forward=int(good.sum()),
        reverse=int(reverse.sum()),
        last_t=float(t[supported].max()),
    )


def _pulse_mask(data, anchors, count):
    # Learn enriched inter-reply gaps from the geometrically consistent runs.
    gaps = (
        np.array([np.rint(data[k] * 1e5) for k in ("dt", "dt2")])
        .clip(0, 6000)
        .astype(np.int16)
    )

    def hist(values):
        return gaussian_filter1d(
            np.bincount(values.ravel(), minlength=6001).astype(float), 1
        )

    known = gaps[:, anchors]
    score = (hist(known) + 1) / (hist(gaps) + 1 + 10 * count / len(anchors))
    return np.max(score[gaps], axis=0) >= np.quantile(score[known], 0.25)


def _fit(bearings, t, site, period, i, j, weights):
    """Robust local fit with one nuisance rotation rate per five-minute block."""
    if len(i) < 20:
        raise ValueError("too few pairs")
    dt = t[j] - t[i]
    _, block = np.unique(np.floor((t[j] + t[i]) / 600), return_inverse=True)
    rate = np.zeros(block.max() + 1)
    scale = np.array([1 / 111, 1 / (111 * np.cos(np.deg2rad(site[0])))])
    move = np.zeros(2)
    for iteration in range(15):
        loc = site + move * scale
        b = bearings(loc, period)
        current = period + rate[block] / 1000
        r = _wrap(b[j] - b[i] - 360 * dt / current)
        w = weights / (1 + (r / (1.5 if iteration < 4 else 0.75)) ** 2) ** 2
        jac = []
        for shift in np.diag(0.001 * scale):
            delta = _wrap(bearings(loc + shift, period) - b) * 1000
            jac.append(delta[j] - delta[i])
        jac = np.array(jac)
        # Eliminate block rates from the normal equations before solving for km.
        speed = 0.36 * dt / current**2
        cross = np.array([np.bincount(block, w * speed * z) for z in jac])
        denom = np.maximum(np.bincount(block, w * speed**2), 1e-12)
        grad = np.bincount(block, w * speed * r)
        h = (jac * w) @ jac.T - (cross / denom) @ cross.T
        shift = np.linalg.solve(h, -jac @ (w * r) + cross @ (grad / denom))
        move += shift
        rate = np.clip(rate - (grad + shift @ cross) / denom, -8, 8)
        if not np.linalg.norm(move) <= 25:
            raise ValueError("outside local fit")
        if iteration >= 5 and np.linalg.norm(shift) < 0.0001:
            break
    return site + move * scale, period + np.median(rate) * 0.001


def _refine(data, order, x, site, period, anchors, count):
    recurrence = np.zeros(len(order), np.uint8)
    for j in (-3, -2, -1, 1, 2, 3):
        recurrence[order] += _matches(x, slice(None), j * period)
    pulse = (recurrence >= 1) & _pulse_mask(data, anchors, count)
    idx = np.flatnonzero(pulse | (recurrence >= 3))
    t, a = data["t"][idx], data["a"][idx]
    bearings = _geometry(data, idx)
    b = bearings(site, period)
    i, j = _pairs(t, a, 10 * period, 260_000, b - 360 * t / period)
    good = abs(_wrap(b[j] - b[i] - 360 * (t[j] - t[i]) / period)) < 7
    i, j = i[good], j[good]
    # For weak seeds the pulse distribution is itself uncertain. Retain
    # the original, broader random sample before testing for pulse support.
    weak = len(anchors) * 4 < count
    if weak and len(i) > 75_000:
        subset = np.random.default_rng(31).choice(len(i), 75_000, replace=False)
        i, j = i[subset], j[subset]
    primary = pulse[idx[i]] & pulse[idx[j]]
    u, v = i[primary], j[primary]
    # Select the strong pulse pairs before sampling, so unrelated traffic
    # cannot crowd them out. Keep the independent half-window checks.
    def solve(left, right, limit, weighted=False):
        if not weak and len(left) > limit:
            subset = np.random.default_rng(31).choice(len(left), limit, replace=False)
            left, right = left[subset], right[subset]
        # Recompute bearings only for observations used in this fit.
        used = np.zeros(len(t), bool)
        used[left] = used[right] = True
        remap = np.cumsum(used) - 1
        weights = 1
        if weighted:
            priority = 1 + pulse[idx].astype(np.int8)
            weights = priority[left] * priority[right]
        return _fit(_geometry(data, idx[used]), t[used], site, period,
                    remap[left], remap[right], weights)

    loc, fitted = solve(u, v, 24000)
    alt, _ = solve(i, j, 18000, weighted=True)
    midpoint = (data["t"].min() + data["t"].max()) / 2
    halves = []
    for half in (t[v] < midpoint, t[u] >= midpoint):
        center, _ = solve(u[half], v[half], 12000)
        halves.append(_xyz(*center))
    split = np.linalg.norm(halves[0] - halves[1])
    return loc, fitted, alt, split


def discover(data: dict) -> list[dict]:
    """Find candidate heads in one bounded, uninterrupted receiver window."""
    t, a = data["t"], data["a"]
    if len(t) < 100 or np.ptp(t) < 60:
        return []
    # A gap larger than the capture duration separates aircraft in sorted time.
    key = a.astype(float) * 1e5 + t
    order = key.argsort()
    x = key[order]
    del key
    results = []
    for period in _periods(x):
        # Strong runs can also repeat at every second or third turn.
        if any(
            abs(multiple * head["period_s"] - period) < 0.02
            for head in results
            for multiple in (2, 3, 4, 5, 6)
        ):
            continue
        runs = np.arange(len(x))
        for j in (1, 2, 3):
            runs = runs[_matches(x, runs, period * j)]
        idx = order[runs]
        # A shared scan period can represent several physically distinct heads.
        for step in range(2):
            seed = _search(data, idx, period, step)
            if seed is None:
                break
            support = _evidence(data, idx, *seed)
            if support is None:
                break
            anchors, _ = support
            if anchors.sum() < 3:
                break
            try:
                site, fitted, alt, split = _refine(
                    data, order, x, *seed, idx[anchors], len(idx)
                )
            except (ValueError, np.linalg.LinAlgError):
                break
            final = _evidence(data, idx, site, fitted)
            if final is None or split > 10:
                break
            if any(
                abs(fitted - other["period_s"]) < 0.02
                and np.linalg.norm(_xyz(*site) - _xyz(other["lat"], other["lon"])) < 5
                for other in results
            ):
                break
            results.append(
                dict(
                    lat=float(site[0]),
                    lon=float((site[1] + 180) % 360 - 180),
                    period_s=float(fitted),
                    alt_lat=float(alt[0]),
                    alt_lon=float((alt[1] + 180) % 360 - 180),
                    split_km=float(split),
                    **final[1],
                )
            )
            idx = idx[~anchors]
    return results
