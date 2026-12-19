"""Shadow position estimates from one radar's chronological, used fits.

Only the new fit is assimilated by the filter when the preceding state is
available. No pins, dashboard ellipses or results from other tracks enter here.
"""

import math

import numpy as np


def _geometric_median(x: np.ndarray) -> np.ndarray:
    """Modified Weiszfeld iteration in a fixed local frame, including ties."""
    if len(x) <= 2:
        return x.mean(axis=0)
    # On a straight line use the midpoint of the median interval. Iteration
    # would otherwise depend on its starting point for even sample counts.
    end = x[np.argmax(np.sum(x * x, axis=1))]
    if np.max(np.abs(x[:, 0] * end[1] - x[:, 1] * end[0])) <= 1e-8:
        return np.median(x, axis=0)
    # Use the benchmark's deterministic start and tolerance. Starting from
    # the previous median can stall near a sample in almost collinear data.
    centre = np.median(x, axis=0)
    for _ in range(2000):
        delta = x - centre
        distance = np.hypot(delta[:, 0], delta[:, 1])
        weights = np.divide(1., distance, out=np.zeros_like(distance), where=distance > 1e-8)
        direction = np.einsum("i,ij->j", weights, delta)
        size = math.hypot(*direction)
        coincident = len(x) - np.count_nonzero(weights)
        if size <= coincident:
            break
        step = direction * ((1 - coincident / size) / weights.sum())
        centre = centre + step
        if math.hypot(*step) < 1e-5:
            break
    return centre


def _kalman(x: np.ndarray, previous: dict | None) -> tuple[np.ndarray, float]:
    """Stationary site with adaptive isotropic measurement variance in m².

    Without native fit covariance, estimate R from recent first differences.
    For independent isotropic Gaussian noise their squared lengths have median
    4 log(2) R. Overlapping fits violate independence, so this is a weighting
    heuristic only. The posterior variance is internal, never a confidence bound.
    """
    if previous is None:
        site = x[0]
        variance = 0.
        first = 1
    else:
        site = previous["site_m"]
        variance = previous["kalman_p"]
        first = len(x) - 1
    for i in range(first, len(x)):
        differences = np.diff(x[max(0, i - 20):i + 1], axis=0)
        r = max(1., float(np.median(np.sum(differences ** 2, axis=1))) / (4 * math.log(2)))
        # Initialise both observations symmetrically. Thereafter Q/R = 4/399
        # gives a steady gain of 2/21 under constant noise, per fit.
        prior = r if i == 1 else variance + 4 / 399 * r
        innovation = x[i] - site
        # Inflate measurement noise for unexpectedly large innovations
        # (nominal 99% two-dimensional threshold), without rejecting a fit.
        r = max(r, float(innovation @ innovation) / 9.21034 - prior)
        gain = prior / (prior + r)
        site = site + gain * innovation
        variance = (1 - gain) * prior
    return site, variance


def estimate(points: list[tuple[float, float]], previous: dict | None = None) -> dict:
    """Estimate one prefix. Optional previous is the JSON result for points[:-1]."""
    coords = np.asarray(points, dtype=float)
    if not len(coords):
        raise ValueError("at least one used fit is required")
    origin = coords[0]
    scale = math.radians(1) * 6_371_000 * np.array([1., max(1e-9, math.cos(math.radians(origin[0])))])
    delta = coords - origin
    wrap = np.abs(delta[:, 1]) > 180
    delta[wrap, 1] -= np.sign(delta[wrap, 1]) * 360
    x = delta * scale
    centre = _geometric_median(x)
    site, variance = _kalman(x, previous)

    def position(offset: np.ndarray) -> list[float]:
        lat, lon = (origin + offset / scale).tolist()
        return [lat, (lon + 180) % 360 - 180 if abs(lon) > 180 else lon]

    return {
        "roll100": position(np.median(x[-100:], axis=0)),
        "geomed": position(centre),
        "kalman": position(site),
        "site_m": site.tolist(),
        "kalman_p": variance,
    }
