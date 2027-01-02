"""Independent spacing discovery. Only validated sites may leave the fit process."""
import time

import numpy as np
from scipy.optimize import minimize

from .decoder import _TICKS, _km
from .solver import _pairs, _wrap
from .spacing_scan import candidates


def _returns(rows, ix, period):
    """One pass per aircraft in 150 ms. Retain either end of a 1–4 turn repeat."""
    t, a = rows["ticks"][ix], rows["a"][ix]
    order = np.argsort(a, kind="stable")
    take = order[np.r_[True, (np.diff(t[order]) > .15 * _TICKS) | (np.diff(a[order]) != 0)]]
    # Compact IDs and relative receiver ticks keep integer keys exact across days.
    stride = np.ptp(t) + 60 * _TICKS
    key = np.unique(a[take], return_inverse=True)[1] * stride + (t[take] - t.min())
    keep = np.zeros(len(key), bool)
    for turn in range(1, 5):
        target = key + round(turn * period * _TICKS)
        other = np.searchsorted(key, target - 480000).clip(max=len(key) - 1)
        match = key[other] <= target + 480000
        # Clipping the last index must not produce a spurious final match.
        match &= key[other] >= target - 480000
        keep |= match
        keep[other[match]] = True
    return ix[np.sort(take[keep])]


def _edges(rows, ix, period):
    t = rows["ticks"][ix] / _TICKS
    a = rows["a"][ix]
    i, j = _pairs(t, a, max(40, 6 * period), 60000)
    # Bearings depend on longitude difference and the tangent of latitude.
    lat = np.tan(np.radians(rows["lat"][ix] / 1e7))
    lon = np.radians(rows["lon"][ix] / 1e7)
    return t, a, i, j, lat, lon


def _objective(edges, select, limit):
    t, _, i, j, lat, lon = edges
    if len(select) > limit:
        select = np.random.default_rng(37).choice(select, limit, replace=False)
    i, j = i[select], j[select]
    dt = (t[j] - t[i]) * 360
    k, inverse = np.unique(np.r_[i, j], return_inverse=True)
    left, right = np.split(inverse, 2)
    lat, lon = lat[k], lon[k]

    def score(point, width=1.5):
        y, x, period = point
        dy, dx = np.radians(y), lon - np.radians(x)
        bearing = np.degrees(np.arctan2(np.sin(dx), np.cos(dy)*lat - np.sin(dy)*np.cos(dx)))
        err = _wrap(bearing[..., right] - bearing[..., left] - dt / period)
        return np.mean(1 / (1 + (err / width)**2), axis=-1)

    return score


def _refine(score, seed, step=.04):
    point = np.asarray(seed)
    for width in (4, 1.5):
        simple = np.vstack([point, point + np.diag([step, step*1.5, .001])])
        result = minimize(lambda q: -score(q, width), point, method="Nelder-Mead",
                          options=dict(initial_simplex=simple, maxiter=80, xatol=.0002))
        point = result.x
        step = .012
    return point


def _place(edges, rx, period):
    """Search a receiver-centred grid before refining each spacing independently."""
    select = np.arange(len(edges[2]))
    coarse = _objective(edges, select, 320)
    lat, lon = rx
    grid = np.mgrid[max(-89, lat-6):min(89, lat+6):.4, lon-10:lon+10:.6].reshape(2, -1)
    scores = np.concatenate([coarse((y[:, None], x[:, None], period), 9)
                             for y, x in np.array_split(grid, 10, axis=1)])
    loc = grid[:, scores.argmax()]
    score = _objective(edges, select, 4000)
    fit = _refine(score, (*loc, period), .2)
    if abs(fit[0]) >= 89.9 or not 2 <= fit[2] <= 13 or abs(fit[2] - period) > .018:
        return None
    if score(fit) < .33:
        return None
    return fit


def _controls(point):
    y, x, p = point
    for angle in np.arange(8)*np.pi/4:
        distance = 150 if np.cos(2*angle) > -.5 else 250
        yield (y + distance*np.cos(angle)/111.2,
               x + distance*np.sin(angle)/(111.2*np.cos(np.radians(y))), p)


def _validate(edges, seed, midpoint, deadline):
    t, a, i, j, _, _ = edges
    all_edges = np.arange(len(i))
    score = _objective(edges, all_edges, 18000)
    fit = _refine(score, seed)
    if (abs(fit[0]) >= 89.9 or not 2 <= fit[2] <= 13
            or abs(fit[2]-seed[2]) > .012 or score(fit) < .33):
        return None, "weak agreement"
    aircraft = np.unique(a[np.r_[i, j]])
    if len(aircraft) < 130:
        return None, "fewer than 130 aircraft"
    rng = np.random.default_rng(13)
    worst, far = 1., 0.
    for _ in range(8):
        if time.process_time() >= deadline:
            return None, "CPU budget"
        train = np.isin(a, rng.permutation(aircraft)[:len(aircraft)//2])
        use = np.flatnonzero(train[i] & train[j])
        test = np.flatnonzero(~train[i] & ~train[j])
        if min(len(use), len(test)) < 60:
            return None, "insufficient held-out pairs"
        trial = _refine(_objective(edges, use, 8000), fit)
        if _km(trial[:2], fit[:2]) > 5:
            return None, "half-aircraft fits differ by over 5 km"
        held = _objective(edges, test, 8000)
        worst = min(worst, held(trial))
        far = max(far, max(held(q) for q in _controls(trial)))
        if worst - far < .1:
            return None, "weak held-out separation"
    halves = []
    for mask in (t[j] < midpoint, t[i] >= midpoint):
        if mask.sum() < 60:
            return None, "insufficient time coverage"
        halves.append(_refine(_objective(edges, np.flatnonzero(mask), 8000), fit))
    split = _km(halves[0][:2], halves[1][:2])
    if split > 8:
        return None, "time halves differ by over 8 km"
    y, x, p = map(float, fit)
    lat, lon = edges[-2:]
    dx = lon - np.radians(x)
    b = np.degrees(np.arctan2(np.sin(dx), np.cos(np.radians(y))*lat - np.sin(np.radians(y))*np.cos(dx)))
    delta, turn = b[j]-b[i], 360*(t[j]-t[i])/p
    good = np.abs(_wrap(delta-turn)) < 2
    reverse = int(np.sum(np.abs(_wrap(delta+turn)) < 2))
    if good.sum() < max(120, 4*reverse):
        return None, "ambiguous rotation direction"
    return dict(lat=y, lon=(x+180)%360-180, period_s=p, aircraft=len(aircraft),
                split_km=split, forward=int(good.sum()), reverse=reverse,
                last_t=float(t[j[good]].max()), method="spacing-v1"), None


def discover_spacing(rows, rx, budget=24):
    """Bound discovery independently of rotation fits. Leads never enter the map."""
    deadline = time.process_time() + budget
    groups = []
    fits, leads = [], []
    examined = 0
    limited = False
    for period, ms, passes, _ in candidates(rows["ticks"], rows["a"], deadline):
        if time.process_time() >= deadline - budget*.3 or examined >= 160:
            limited = True
            break
        examined += 1
        ix = _returns(rows, passes, period)
        if len(ix) < 60:
            continue
        edges = _edges(rows, ix, period)
        if len(edges[2]) < 300:
            continue
        fit = _place(edges, rx, period)
        if fit is None:
            continue
        for seed, signatures, sets in groups:
            if abs(seed[2] - fit[2]) < .012 and _km(seed[:2], fit[:2]) < 20:
                signatures.append(ms)
                sets.append(passes)
                break
        else:
            groups.append((fit, [ms], [passes]))
    for seed, signatures, sets in groups:
        if time.process_time() >= deadline or len(fits) >= 32:
            limited = True
            break
        ix = _returns(rows, np.unique(np.concatenate(sets)), seed[2])
        if len(ix) < 60:
            continue
        edges = _edges(rows, ix, seed[2])
        if len(edges[2]) < 300:
            continue
        midpoint = (rows["ticks"][0]+rows["ticks"][-1]) / (2*_TICKS)
        fit, reason = _validate(edges, seed, midpoint, deadline)
        if fit:
            fits.append(dict(fit, spacings_ms=signatures[:24]))
        elif len(leads) < 16:
            leads.append(dict(lat=round(float(seed[0]), 4), lon=round(float((seed[1]+180)%360-180), 4),
                              period_s=round(float(seed[2]), 5), reason=reason))
    return dict(fits=fits, spacing_leads=leads, spacing_examined=examined,
                spacing_limited=limited or time.process_time() >= deadline)
