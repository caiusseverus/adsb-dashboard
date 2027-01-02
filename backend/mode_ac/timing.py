"""Experimental receive-time beam estimates. Only imported by the opt-in side worker."""
from collections import deque
import json
import math
import time

import numpy as np

from .decoder import _associate

_SLOPES = np.arange(-6, 7) * .02
_MAX_SLICE = 2048
_MAX_REPEATS = 1024


def _wrap(angle):
    return (angle + 180) % 360 - 180


def _repeat_indices(rows, end, period):
    # Keep the preceding two turns as context outside the 90-second fit.
    # Subtract end first so the address/time key works even on long connections.
    t = rows["t"] - end
    key = rows["a"].astype(float) * 256 + t
    order = key.argsort()
    key = key[order]
    take = np.flatnonzero(t[order] >= -90)
    for turns in (1, 2):
        target = key[take] - turns * period
        j = np.searchsorted(key, target - .055)
        take = take[key[j] <= target + .055]
    return order[take]


def _dominant(errors, ids, bearings):
    # Sparse counts for 6-degree windows. Each address must contribute twice.
    bins = np.floor(errors % 360).astype(int)
    votes = (bins[:, None] + np.arange(-2, 4)) % 360 + ids[:, None] * 360
    pairs, counts = np.unique(votes, return_counts=True)
    support = np.bincount(pairs[counts >= 2] % 360, minlength=360)
    if support[0] < 4 or support[0] < 2 * support[11:-10].max():
        return False
    angles = np.deg2rad(bearings[abs(errors) < 3])
    return bool(abs(np.exp(1j * angles).mean()) < .97)


def _estimate(rows, end, site):
    period = site["period_s"]
    idx = _repeat_indices(rows, end, period)
    if not 5 <= len(idx) <= _MAX_REPEATS:
        return None
    sample = rows[idx]
    _, ids, counts = np.unique(sample["a"], return_inverse=True, return_counts=True)
    if len(counts) < 3:
        return None
    t = sample["t"] - end
    lat = math.radians(site["lat"])
    dl = np.deg2rad(sample["ilon"] - site["lon"])
    bearings = np.degrees(np.arctan2(np.sin(dl), math.cos(lat) * np.tan(
        np.deg2rad(sample["ilat"])) - math.sin(lat) * np.cos(dl)))
    phase = _wrap(bearings - t * (360 / period))
    weights = 1 / np.maximum(2, counts[ids])
    x = phase[None, :] - _SLOPES[:, None] * t
    bins = np.floor(x % 360).astype(int) % 360 + 360 * np.arange(len(_SLOPES))[:, None]
    hist = np.bincount(bins.ravel(), np.broadcast_to(weights, x.shape).ravel(),
                       minlength=360 * len(_SLOPES)).reshape(-1, 360)
    total = np.cumsum(np.pad(hist, ((0, 0), (3, 3)), mode="wrap"), axis=1)
    score = total[:, 5:-1] - np.pad(total[:, :-7], ((0, 0), (1, 0)))
    row, center = np.unravel_index(np.argmax(score - .15 * abs(_SLOPES[:, None])), score.shape)
    use = abs(_wrap(x[row] - center)) <= 3
    if use.sum() < 5 or len(np.unique(ids[use])) < 3:
        return None
    w = weights[use] / weights[use].sum()
    times = t[use]
    angles = _wrap(phase[use] - center)
    dt = times - w @ times
    rate = np.clip((w @ (dt * (angles - w @ angles))) / (w @ (dt * dt) + 40), -.12, .12)
    azimuth = (center + w @ (angles - rate * times)) % 360
    errors = _wrap(phase - azimuth - rate * t)
    hit = abs(errors) < 3
    support = len(np.unique(ids[hit]))
    if support < 3 or hit.sum() < 5 or t[hit].max() < -20:
        return None
    return dict(azimuth_deg=float(azimuth), rate_deg_s=float(360 / period + rate),
                aircraft=support, last_hit_s=float(end + t[hit].max()),
                median_residual_deg=float(np.median(abs(errors[hit]))),
                dominant=support >= 5 and _dominant(errors, ids, bearings))


class ShadowTiming:
    def __init__(self, directory, rx):
        with (directory / "mode-ac-timing.json").open("rb") as stream:
            settings = json.loads(stream.read(8193))
        self.sites = settings["sites"]
        if tuple(settings["receiver"]) != tuple(rx) or not 1 <= len(self.sites) <= 4:
            raise ValueError("Expected matching receiver and one to four timing sites")
        for key, site in self.sites.items():
            if not (1 <= len(key) <= 64 and -90 < site["lat"] < 90
                    and -180 <= site["lon"] <= 180 and 2 <= site["period_s"] <= 13):
                raise ValueError("Invalid shadow site")
        self.slices = deque(maxlen=12)
        self.fits = deque(maxlen=3)
        self.end = self.generation = None

    def update(self, decoder):
        end = int((decoder.duration_s - .2) // 10) * 10
        if decoder.resets != self.generation or end != self.end + 10:
            self.slices.clear()
            self.fits.clear()
        self.end, self.generation = end, decoder.resets
        # On startup or buffer truncation wait for 30 s of complete lookbehind.
        if end < decoder._next + 10:
            self.slices.clear()
            self.fits.clear()
            return None
        data = _associate(decoder._replies[:decoder._nr], decoder._reports[:decoder._ns],
                          decoder._positions[:decoder._np], end - 10, past_only=True)
        if len(data) > _MAX_SLICE:
            self.slices.clear()
            self.fits.clear()
            return None
        self.slices.append(data)
        rows = np.concatenate(self.slices)
        previous = self.fits[0] if len(self.fits) == 3 else {}
        fits = {}
        beams = {}
        for key, site in self.sites.items():
            current = _estimate(rows, end, site)
            if current is None:
                continue
            fits[key] = current
            old = previous.get(key)
            if not current["dominant"] or not old:
                continue
            predicted = old["azimuth_deg"] + 30 * old["rate_deg_s"]
            if abs(_wrap(current["azimuth_deg"] - predicted)) <= 3:
                beams[key] = dict(current, nominal_period_s=site["period_s"])
        self.fits.append(fits)
        return dict(receiver_s=end, origin_ticks=decoder._origin, resets=decoder.resets,
                    beams=beams, measured_mono=time.monotonic(), age_s=decoder.duration_s - end)
