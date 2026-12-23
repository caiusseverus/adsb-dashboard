"""One radar's place from all its fits, each weighted by what it can resolve.

A fit resolves its place well along the bearing where aircraft timing is sensitive and badly across
it, better with more observations and smaller timing residuals. Its evidence gives that as a 2x2
information matrix in metres. The centre is the weighted mean under those matrices, with a cap on
fits far from it (Huber), so a bad fit cannot pull it away. An aircraft close to a trial place can
make a fit look thousands of times more exact than it is, so no fit counts for much more than the
radar's typical one. No pin enters here.
"""

import math

import numpy as np

_M_PER_DEG_LAT = 110_540.0
_M_PER_DEG_LON = 111_320.0  # at the equator
_CAP = 1.5                  # times the median information distance; fits beyond it count for less
_LIMIT = 3.0                # times the median information along a fit's weak and strong axes
RULE = 2                    # raise when the same fits would give another place, so stored ones are redone
# What _information reads. Fits over 90 days old keep only these (fit_comparison.thin), so a field
# added here is missing from them.
EVIDENCE_FIELDS = ("v", "weak_bearing_deg", "weak_us_m", "strong_us_m", "occurrences", "median_residual_s")
_ROUNDS = 100
_STEP_M = 0.001


def _information(evidence: dict | None) -> tuple[float, float, float, float] | None:
    """Information along a fit's weak and strong axes, and the weak axis's (east, north); None without
    usable evidence."""
    if not evidence or evidence.get("v") != 1:
        return None
    try:
        bearing = math.radians(float(evidence["weak_bearing_deg"]))
        weak, strong = float(evidence["weak_us_m"]), float(evidence["strong_us_m"])
        count, residual_us = float(evidence["occurrences"]), float(evidence["median_residual_s"]) * 1e6
    except (KeyError, TypeError, ValueError):
        return None
    if not all(math.isfinite(v) for v in (bearing, weak, strong, count, residual_us)):
        return None
    if min(weak, strong, count, residual_us) <= 0:
        return None
    scale = count / residual_us ** 2
    return weak ** 2 * scale, strong ** 2 * scale, math.sin(bearing), math.cos(bearing)


class InfoCentre:
    """Add one radar's fits of one fit model in sequence; ``position`` is [lat, lon]."""

    def __init__(self) -> None:
        self._origin: tuple[float, float] | None = None
        self._points: list[tuple[float, float]] = []
        self._info: list[tuple[float, float, float, float] | None] = []

    def add(self, lat: float, lon: float, evidence: dict | None) -> None:
        if self._origin is None:
            self._origin = lat, lon
            self._east_m = _M_PER_DEG_LON * max(1e-9, math.cos(math.radians(lat)))
        dlon = (lon - self._origin[1] + 180) % 360 - 180
        self._points.append((dlon * self._east_m, (lat - self._origin[0]) * _M_PER_DEG_LAT))
        self._info.append(_information(evidence))

    def _matrices(self) -> np.ndarray:
        """(east-east, north-north, east-north) information of each fit, within the limit.

        Fits without evidence count the same in every direction, with the median fit's weight."""
        known = np.array([i is not None for i in self._info])
        matrices = np.tile((0.5, 0.5, 0.0), (len(known), 1))
        if known.any():
            weak, strong, east, north = np.array([i for i in self._info if i is not None]).T
            weak = np.minimum(weak, _LIMIT * np.median(weak))
            strong = np.minimum(strong, _LIMIT * np.median(strong))
            matrices[:, :2] = np.median(weak + strong) / 2
            matrices[known] = np.column_stack((weak * east ** 2 + strong * north ** 2,
                                               weak * north ** 2 + strong * east ** 2,
                                               (weak - strong) * east * north))
        return matrices

    def position(self) -> list[float]:
        x = np.array(self._points)
        ee, nn, en = self._matrices().T
        # Always from the median, never the last answer: a handful of fits can have two resting
        # places, and the place must not depend on when the backend was restarted.
        centre = np.median(x, axis=0)
        pull_e, pull_n = ee * x[:, 0] + en * x[:, 1], en * x[:, 0] + nn * x[:, 1]
        for _ in range(_ROUNDS):
            e, n = (x - centre).T
            distance = np.sqrt(np.maximum(ee * e * e + 2 * en * e * n + nn * n * n, 1e-18))
            weight = np.minimum(1.0, _CAP * np.median(distance) / distance)
            a, b, c = weight @ ee, weight @ nn, weight @ en
            p, q = weight @ pull_e, weight @ pull_n
            det = a * b - c * c
            moved = np.array([(b * p - c * q) / det, (a * q - c * p) / det])
            step = math.hypot(*(moved - centre))
            centre = moved
            if step < _STEP_M:
                break
        lon = self._origin[1] + float(centre[0]) / self._east_m
        return [self._origin[0] + float(centre[1]) / _M_PER_DEG_LAT, (lon + 180) % 360 - 180]
