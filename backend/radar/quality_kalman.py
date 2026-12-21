"""Per-site observing conditions and the experimental Stage 5 position filter.

Only used fits for one track and fit model enter here. The score compares the
current fit with earlier half-hour medians. It is not a probability or an
estimate of absolute accuracy.
"""

import math
from collections import defaultdict
from statistics import median

import numpy as np

BLOCK_SECONDS = 1800
LOOKBACK = 48
MIN_BLOCKS = 6


def _features(evidence):
    """Higher values are better. Reject incomplete legacy diagnostics as a unit."""
    if not evidence or evidence.get("v") != 1:
        return None
    fields = ("aircraft", "occurrences", "sweeps", "median_arc_deg", "weak_us_m",
              "strong_us_m", "halves_km", "p90_residual_s")
    values = [evidence.get(key) for key in fields]
    if any(type(v) not in (float, int) or not math.isfinite(v) or v < 0 for v in values):
        return None
    aircraft, observations, sweeps, arc, weak, strong, separation, residual = values
    if not aircraft or not observations or not sweeps or arc > 360 or weak > strong:
        return None
    return (aircraft, observations / sweeps, arc, weak, weak / max(1e-12, strong),
            -separation, -residual)


class QualityHistory:
    """One vote per occupied UTC half hour, even if a clock revisits a block."""

    def __init__(self):
        self.groups = defaultdict(list)
        self.medians = {}

    def add(self, ts, evidence):
        values = _features(evidence)
        if values is not None:
            block = int(ts // BLOCK_SECONDS)
            self.groups[block].append(values)
            self.medians.pop(block, None)
        return values

    def score(self, ts, evidence):
        values = self.add(ts, evidence)
        block = int(ts // BLOCK_SECONDS)
        prior = [b for b in range(block - LOOKBACK, block) if b in self.groups]
        result = dict(score=None, support=None, geometry=None, consistency=None,
                      blocks=len(prior), status="unavailable")
        if values is None:
            return result
        if len(prior) < MIN_BLOCKS:
            result["status"] = "warming"
            return result
        for b in prior:
            if b not in self.medians:
                self.medians[b] = np.median(self.groups[b], axis=0)
        ref = np.array([self.medians[b] for b in prior])
        ranks = 100 * ((ref < values) + .5 * (ref == values)).mean(axis=0)
        support, geometry, consistency = map(float, (ranks[:2].mean(), ranks[2:5].mean(), ranks[5:].mean()))
        result.update(status="ready", support=support, geometry=geometry, consistency=consistency,
                      score=(support + geometry + consistency) / 3)
        return result


def _response(x, count, site):
    """Slow on agreement. Restore gain only for persistent, aligned innovations."""
    if count < 40:
        return min(100, 20 + 4 * max(0, count - 20)), False
    groups = x[-40:].reshape(2, 20, 2)
    centres = np.median(groups, axis=1)
    scatter = max(1., np.median(np.linalg.norm(groups - centres[:, None], axis=2)))
    agreement = 1 / (1 + (np.linalg.norm(centres[0] - centres[1]) / scatter) ** 2)
    a, b = centres - site
    u, v = np.linalg.norm(a), np.linalg.norm(b)
    shift = min(u, v) > scatter and a @ b > .5 * u * v
    return 100 + min(100, count - 40) * agreement, bool(shift)


def _batch_noise(x, count):
    # Batches align with the first jump of the original series, including
    # after restart. The current partial batch is one of the five votes.
    jumps = np.sum(np.diff(x, axis=0) ** 2, axis=1)
    offset = count - len(x)
    first = max(0, ((count - 2) // 20 - 4) * 20)
    batches = [np.median(jumps[j-offset:j-offset+20]) for j in range(first, count-1, 20)]
    return max(1., float(np.median(batches)) / (4 * math.log(2)))


def quality_estimate(points, quality, previous):
    """Advance once, retaining the exact local position and variance for restart."""
    origin = np.array(points[0])
    scale = math.radians(1) * 6371000 * np.array([1., max(1e-9, math.cos(math.radians(origin[0])))])
    delta = np.asarray(points[-101:]) - origin
    wrap = np.abs(delta[:, 1]) > 180
    delta[wrap, 1] -= np.sign(delta[wrap, 1]) * 360
    x = delta * scale
    count = len(points)
    state = previous["quality_state"] if previous else None
    score = quality["score"]
    scores = []
    factor = 1.
    if score is not None:
        scores = (state["scores"][-19:] if state else []) + [score]
        factor = .1 + .9 * min(1., score / 50) ** 2

    site, variance, gain = x[0], 0., 1.
    boosted = blocked = False
    if state is not None:
        site = np.array(state["site"])
        span, shift = _response(x, count, site)
        blocked = shift and score is not None and (score < 50 or median(scores) < 50)
        boosted = shift and not blocked
        if boosted:
            span = 20
        noise = _batch_noise(x, count)
        process = 4 / (span * span - 1) * noise * factor
        prior = noise if count == 2 else max(state["variance"] + process, 2 * noise / 19 if boosted else 0.)
        innovation = x[-1] - site
        # Preserve the original adaptive suppression of large innovations.
        effective = max(noise, float(innovation @ innovation) / 9.21034 - prior)
        gain = factor * (prior / (prior + effective))
        site = site + gain * innovation
        variance = (1 - gain) * prior

    lat, lon = (origin + site / scale).tolist()
    quality.update(factor=factor, gain=float(gain), boosted=boosted, boostBlocked=blocked)
    return dict(qualityKalman=[lat, (lon + 180) % 360 - 180 if abs(lon) > 180 else lon],
                quality=quality, quality_state=dict(site=site.tolist(), variance=float(variance), scores=scores))
