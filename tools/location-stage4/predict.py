"""Causal estimates. The only data dependency is fits.json."""

import json
import math
import sys
from itertools import groupby
from pathlib import Path

import numpy as np
from radar.fit_estimators import _geometric_median, estimate
from radar.hourly_medians import HourlyMedians


def spatial(a):
    return a[0] + _geometric_median(a - a[0])


def weighted(a, w):
    """Modified Weiszfeld. Treat exact ties and collinear intervals explicitly."""
    if np.ptp(w) < 1e-12:
        return spatial(a)
    x = a - a[0]
    v = x[np.argmax((x * x).sum(axis=1))]
    if np.max(abs(x[:, 0] * v[1] - x[:, 1] * v[0])) <= 1e-8:
        order = np.argsort(x[:, np.argmax(abs(v))])
        s = np.cumsum(w[order])
        j = np.searchsorted(s, s[-1] / 2 - 1e-12)
        if abs(s[j] - s[-1] / 2) < 1e-12:
            return a[order[j : j + 2]].mean(axis=0)
        return a[order[j]]
    c = np.average(a, axis=0, weights=w)
    for _ in range(2000):
        delta = a - c
        d = np.hypot(delta[:, 0], delta[:, 1])
        z = d <= 1e-8
        mass = w[z].sum()
        inv = np.divide(w, d, out=np.zeros_like(d), where=~z)
        grad = inv @ delta
        norm = math.hypot(*grad)
        if norm <= mass:
            return c
        step = grad * ((1 - mass / norm) / inv.sum())
        c = c + step
        if math.hypot(*step) < 1e-5:
            break
    return c


def quality(ev):
    fields = ("sweeps", "occurrences", "weak_us_m", "halves_km")
    if (
        any(ev.get(k) is None or not math.isfinite(ev[k]) or ev[k] < 0 for k in fields)
        or not ev["sweeps"]
    ):
        return None
    return [
        ev["occurrences"] / ev["sweeps"],
        max(1e-9, ev["weak_us_m"]),
        1 / max(0.001, ev["halves_km"]),
    ]


def weights(hourly):
    measured = [v for v in hourly if v is not None]
    out = np.ones(len(hourly))
    if measured:
        x = np.array(measured)
        ratios = np.clip(x / np.median(x, axis=0), 0.25, 4)
        out[[v is not None for v in hourly]] = np.prod(ratios, axis=1) ** (1 / 3)
    return out


def admit(ev, ends):
    clock = ev.get("clock")
    pair = ev.get("search_s")
    if not clock or not clock.get("src") or clock.get("epoch") is None or not pair:
        return False
    key = (clock["src"], clock["epoch"])
    lo, hi = pair
    if ends.get(key, -math.inf) < lo < hi:
        ends[key] = hi
        return True
    return False


def run(rows, mode):
    pts = []
    times = []
    previous = None
    buckets = HourlyMedians()
    stats = {}
    hourly_stats = {}
    accepted = []
    ends = {}
    last = None
    disjoint = None
    for n, r in enumerate(rows, 1):
        ts = r["ts"]
        ev = r["ev"]
        p = [r["lat"], r["lon"]]
        pts.append(p)
        times.append(ts)
        a = np.asarray(pts)
        assert np.ptp(a[:, 1]) < 180, "local study excludes antimeridian crossings"
        current = a[(np.array(times) > ts - 10800) & (np.array(times) <= ts)]
        est = {"three_hour": np.median(current, axis=0).tolist()}
        if mode == "native":
            est["roll20"] = np.median(a[-20:], axis=0).tolist()
            previous = estimate(pts, previous)
            est.update({k: previous[k] for k in ["roll100", "geomed", "kalman"]})
        buckets.add(ts, *p)
        hour = math.floor((ts - buckets.start) / 3600)
        stats.setdefault(hour, [])
        q = quality(ev)
        if q is not None:
            stats[hour].append(q)
            hourly_stats[hour] = np.median(stats[hour], axis=0).tolist()
        new = admit(ev, ends)

        def position(v):
            return (buckets.origin + v / buckets.scale).tolist()

        if new:
            # Both replay modes use the same projection for this identical subset.
            if not accepted:
                anchor = np.array(p)
                scale = (
                    math.radians(1)
                    * 6371000
                    * np.array([1.0, math.cos(math.radians(p[0]))])
                )
            accepted.append((np.array(p) - anchor) * scale)
            last = ts
            disjoint = (anchor + spatial(np.asarray(accepted)) / scale).tolist()
        est["disjoint"] = disjoint
        est["quality_hourly"] = None
        if hourly_stats:
            centre = buckets.position()
            if mode == "native":
                est["hourly"] = centre
            w = weights([hourly_stats.get(k) for k in stats])
            est["quality_hourly"] = position(
                weighted(np.asarray([buckets.centres[k] for k in stats]), w)
            )
        yield dict(
            i=r["track_id"],
            m=r["model"],
            s=r["seq"],
            ts=ts,
            n=n,
            origin=rows[0]["ts"],
            mode=mode,
            native=ev.get("v") == 1,
            est=est,
            new=new,
            retained=len(accepted),
            age_min=(ts - last) / 60 if last is not None else None,
            count3=len(current),
            hours=len(stats),
            measured=len(hourly_stats),
        )


if __name__ == "__main__":
    root = Path(sys.argv[1])
    rows = json.loads((root / "fits.json").read_text())
    with (root / "predictions.jsonl").open("w") as f:
        for key, g in groupby(rows, lambda v: (v["track_id"], v["model"])):
            a = list(g)
            assert all(x["seq"] < y["seq"] for x, y in zip(a, a[1:]))
            for mode, series in [
                ("recorded", a),
                ("native", [x for x in a if x["ev"].get("v") == 1]),
            ]:
                for r in run(series, mode):
                    print(json.dumps(r, allow_nan=False), file=f)
