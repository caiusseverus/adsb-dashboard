"""Find which radar on a shared code stands at the operator's pin.

Seen from its own site, a radar's bursts follow one rotating beam: burst time,
less the light travel time, matches the aircraft's bearing at a steady turn
rate. Another radar's period, or the wrong site, scatters the bursts.
"""

from __future__ import annotations

import numpy as np

from .models import PinnedPeriod, RotationModel

_LIGHT_KM_S = 299_792.458
_BEAM_TURNS = 0.04       # width of the beam that bursts are counted in
_BLOCK_S = 60.0          # short enough that a period 0.1 % out still lines up
_MIN_BLOCK_BURSTS = 15
_MIN_SCORE = 0.30        # share of bursts in the beam; chance gives about 0.1
_MIN_LEAD = 1.5          # over the best period that is clearly a different one
_SAME_PERIOD = 0.01


def _distance_km(lat1, lon1, lat2, lon2):
    mid = np.radians((lat1 + lat2) / 2)
    return 111.195 * np.hypot(lat1 - lat2, (lon1 - lon2) * np.cos(mid))


def _bearing_turns(lat1, lon1, lat2, lon2):
    lat1, lon1, lat2, lon2 = map(np.radians, (lat1, lon1, lat2, lon2))
    east = np.sin(lon2 - lon1) * np.cos(lat2)
    north = np.cos(lat1) * np.sin(lat2) - np.sin(lat1) * np.cos(lat2) * np.cos(lon2 - lon1)
    return np.arctan2(east, north) / (2 * np.pi)


def _beam_share(sent_s, bearing, period_s: float) -> float:
    """Return the share of bursts inside the best-filled beam, block by block."""
    phase = (sent_s / period_s - bearing) % 1
    block = ((sent_s - sent_s[0]) // _BLOCK_S).astype(int)
    inside = total = 0
    for index in range(block[-1] + 1):
        turns = np.sort(phase[block == index])
        if len(turns) < _MIN_BLOCK_BURSTS:
            continue
        ends = np.searchsorted(np.r_[turns, turns + 1], turns + _BEAM_TURNS, "right")
        inside += int((ends - np.arange(len(turns))).max())
        total += len(turns)
    return inside / total if total else 0.0


def _candidate_periods(model: RotationModel, current_s: float | None) -> list[float]:
    """Return one period per group of aircraft that agree, and the one in use."""
    seen = sorted([entry["folded_period_s"] for entry in model.folded.values()] + list(model.residual.values()))
    groups: list[list[float]] = []
    for period in seen:
        if groups and period / groups[-1][-1] - 1 <= 0.004:
            groups[-1].append(period)
        else:
            groups.append([period])
    periods = [group[len(group) // 2] for group in groups]
    return periods + ([current_s] if current_s else [])


def pinned_period(
    bursts: list[tuple[float, float, float]],
    model: RotationModel,
    current_s: float | None,
    pin: tuple[float, float],
    receiver: tuple[float, float],
) -> PinnedPeriod | None:
    """Return the period that fits the pin best, or None if none fits clearly.

    ``bursts`` holds the arrival time in microseconds and the aircraft's
    latitude and longitude, for every radar on the code.

    This does not prove that the pin is right, or that its radar is on the air:
    a loud radar elsewhere can fit loosely. Compare ``beam_share`` between
    results before giving up a period that has fitted the pin.
    """
    if len(bursts) < _MIN_BLOCK_BURSTS:
        return None
    when, lat, lon = np.array(sorted(bursts)).T
    when = when / 1e6
    travel_km = _distance_km(lat, lon, *pin) + _distance_km(lat, lon, *receiver)
    sent_s, bearing = when - travel_km / _LIGHT_KM_S, _bearing_turns(*pin, lat, lon)
    scored = sorted(
        ((_beam_share(sent_s, bearing, p), p) for p in _candidate_periods(model, current_s)), reverse=True
    )
    if not scored or scored[0][0] < _MIN_SCORE:
        return None
    best, period = scored[0]
    rival = max((s for s, p in scored if abs(p - period) / period > _SAME_PERIOD), default=0.0)
    return PinnedPeriod(float(period), best, pin) if best >= _MIN_LEAD * rival else None
