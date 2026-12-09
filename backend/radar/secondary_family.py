"""Diagnostic secondary period search over bursts left unmatched by the primary."""

import math
from collections import defaultdict
from statistics import median

_CANDIDATE_BIN = math.log(1.025)
_MIN_AIRCRAFT = 3


def _primary_harmonic(period: float, primary: float) -> bool:
    ratio = max(period, primary) / min(period, primary)
    return abs(ratio - round(ratio)) / ratio <= 0.04


def _matches(arrivals: list[int], anchor: int, period_us: float) -> list[int]:
    matches: dict[int, tuple[float, int]] = {}
    for arrival in arrivals:
        cycle = round((arrival - anchor) / period_us)
        error = abs(arrival - anchor - cycle * period_us)
        if error > 0.04 * period_us:
            continue
        previous = matches.get(cycle)
        if previous is None or error < previous[0]:
            matches[cycle] = (error, arrival)
    return sorted(arrival for _, arrival in matches.values())


def detect_secondary_family(
    residuals: dict[str, list[int]], primary_s: float, split_us: int,
) -> tuple[dict | None, dict[str, list[int]]]:
    """Discover a period on early bursts and test its predictions on later bursts."""
    if not math.isfinite(primary_s) or primary_s <= 0:
        return None, {}

    # Bound work independently of the retained input size and give each
    # aircraft one vote per period bin.
    ranked = sorted(residuals.items(), key=lambda item: (-len(item[1]), item[0]))[:48]
    tracks = {icao: sorted(arrivals)[-96:] for icao, arrivals in ranked}
    training = {icao: [t for t in arrivals if t < split_us] for icao, arrivals in tracks.items()}
    votes: dict[int, dict[str, list[float]]] = defaultdict(lambda: defaultdict(list))
    for icao, arrivals in training.items():
        for start, end in zip(arrivals, arrivals[1:]):
            period = (end - start) / 1e6
            if 0.75 <= period <= 30 and not _primary_harmonic(period, primary_s):
                votes[round(math.log(period) / _CANDIDATE_BIN)][icao].append(period)
    if not votes:
        return None, {}
    best = max(votes.values(), key=lambda group: (len(group), sum(len(v) for v in group.values())))
    if len(best) < _MIN_AIRCRAFT:
        return None, {}
    period_s = median([median(intervals) for intervals in best.values()])
    period_us = period_s * 1e6
    if _primary_harmonic(period_s, primary_s):
        return None, {}

    assignments = {}
    held_out_count = 0
    for icao, early in training.items():
        if len(early) < 3:
            continue
        # Choose phase using training data only.
        fitted = max((_matches(early, anchor, period_us) for anchor in early), key=len)
        if len(fitted) < 3:
            continue
        late = [t for t in tracks[icao] if t >= split_us]
        predicted = _matches(late, fitted[0], period_us)
        if len(predicted) >= 2 and len(predicted) * 2 >= len(late):
            assignments[icao] = fitted + predicted
            held_out_count += len(predicted)
    if len(assignments) < _MIN_AIRCRAFT:
        return None, {}
    return {
        "period_s": period_s,
        "supporting_aircraft": len(assignments),
        "held_out_bursts": held_out_count,
    }, assignments
