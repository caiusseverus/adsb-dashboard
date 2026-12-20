"""One vote per occupied elapsed hour, including the hour still in progress."""

import math

import numpy as np

from .fit_estimators import _geometric_median


def _centre(points):
    # The collinearity check in _geometric_median expects the first point at zero.
    x = np.asarray(points)
    return x[0] + _geometric_median(x - x[0])


class HourlyMedians:
    """Replay a track/model in fit sequence, even when timestamps move backwards."""

    def __init__(self):
        self.start = None
        self.groups = {}
        self.centres = {}

    def add(self, ts, lat, lon):
        if self.start is None:
            self.start = ts
            self.origin = np.array([lat, lon])
            self.scale = math.radians(1) * 6_371_000 * np.array(
                [1., max(1e-9, math.cos(math.radians(lat)))])
        hour = math.floor((ts - self.start) / 3600)
        delta = np.array([lat, lon]) - self.origin
        if abs(delta[1]) > 180:
            delta[1] -= math.copysign(360, delta[1])
        self.groups.setdefault(hour, []).append(delta * self.scale)
        self.centres.pop(hour, None)

    def position(self):
        # Loading a previous prefix needs just one calculation per populated
        # hour. During backfill only the newly changed hour is recomputed.
        for hour, points in self.groups.items():
            if hour not in self.centres:
                self.centres[hour] = _centre(points)
        centre = _centre([self.centres[h] for h in self.groups])
        lat, lon = (self.origin + centre / self.scale).tolist()
        return [lat, (lon + 180) % 360 - 180 if abs(lon) > 180 else lon]
