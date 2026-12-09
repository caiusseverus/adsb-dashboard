"""Held-out validation for corrections too large for the fine refiner."""

from bisect import bisect_left
from collections import defaultdict
from math import isfinite
from statistics import median

from .geo import _bearing_deg_simple

# Keep in step with the Go fine-refinement bound and family agreement limit.
_FINE_BOUND = 0.005
_FAMILY_BOUND = 0.01
_TRIAL_RECOVERY_BOUND = 0.015
_TRIAL_COARSE_AGREEMENT = 0.005


def _track_pairs(tracks):
    for samples in tracks.values():
        points = sorted(samples.items())
        times = [point[0] for point in points]
        pairs = []
        for timestamp, bearing in points:
            # One later observation per starting burst keeps this linear in
            # pair count and avoids overweighting dense aircraft tracks.
            index = bisect_left(times, timestamp + 30_000_000)
            if index == len(points):
                continue
            end, end_bearing = points[index]
            elapsed = (end - timestamp) / 1e6
            if elapsed <= 60:
                pairs.append((elapsed, (end_bearing - bearing) / 360))
        if len(pairs) >= 5:
            yield pairs


def needs_base_reseed(base_s, observed_s, *, max_correction=_FAMILY_BOUND):
    if base_s is None or observed_s is None or not isfinite(base_s) or not isfinite(observed_s):
        return False
    if base_s <= 0 or observed_s <= 0:
        return False
    return _FINE_BOUND < abs(observed_s - base_s) / base_s <= max_correction


def needs_base_recovery_trial(base_s, observed_s):
    return needs_base_reseed(base_s, observed_s, max_correction=_TRIAL_RECOVERY_BOUND)


def verified_base_reseed(base_s, observed_s, frames, latitude, longitude):
    """Return a replacement only for a same-family, independently verified fit."""
    candidate, reason = _evaluate_base_reseed(
        base_s, observed_s, frames, latitude, longitude,
        max_correction=_FAMILY_BOUND, proposal_agreement=0.003,
    )
    return candidate if reason == "verified" else None


def evaluate_base_recovery_trial(base_s, observed_s, frames, latitude, longitude):
    """Fit a geometry-corrected replacement and report the trial decision."""
    return _evaluate_base_reseed(
        base_s, observed_s, frames, latitude, longitude,
        max_correction=_TRIAL_RECOVERY_BOUND, proposal_agreement=_TRIAL_COARSE_AGREEMENT,
    )


def _evaluate_base_reseed(
    base_s, observed_s, frames, latitude, longitude, *, max_correction, proposal_agreement,
):
    if not needs_base_reseed(base_s, observed_s, max_correction=max_correction):
        return None, "coarse_period_outside_recovery_range"
    if not all(isfinite(v) for v in (latitude, longitude)):
        return None, "invalid_site"

    frames = sorted((f for f in frames if f.quality == "good"), key=lambda f: f.ref_arrival_us)
    if len(frames) < 24:
        return None, "insufficient_frames"
    split_us = frames[len(frames) * 3 // 5].ref_arrival_us
    training, heldout = defaultdict(dict), defaultdict(dict)
    for frame in frames:
        for obs in frame.observations:
            if obs.lat is None or obs.lon is None or not all(
                isfinite(v) for v in (obs.lat, obs.lon, obs.arrival_us)
            ):
                continue
            partition = training if obs.arrival_us < split_us else heldout
            partition[obs.icao][obs.arrival_us] = _bearing_deg_simple(
                latitude, longitude, obs.lat, obs.lon
            )

    track_periods = []
    for pairs in _track_pairs(training):
        periods = []
        for elapsed, angle_turns in pairs:
            turns = round(elapsed / base_s - angle_turns) + angle_turns
            if turns > 0:
                periods.append(elapsed / turns)
        if len(periods) >= 5:
            track_periods.append(median(periods))
    if len(track_periods) < 8:
        return None, "insufficient_training_tracks"

    candidate = median(track_periods)
    correction = abs(candidate - base_s) / base_s
    if not _FINE_BOUND < correction <= max_correction:
        return candidate, "fit_outside_recovery_range"
    if abs(candidate - observed_s) > proposal_agreement * base_s:
        return candidate, "coarse_period_disagreement"
    if sum(abs(p - candidate) <= 0.002 * base_s for p in track_periods) * 3 < len(track_periods) * 2:
        return candidate, "training_track_disagreement"

    scores = []
    for pairs in _track_pairs(heldout):
        def score(period):
            return median(abs((turns - elapsed / period + 0.5) % 1 - 0.5) * 360 for elapsed, turns in pairs)

        scores.append((score(base_s), score(candidate)))
    if len(scores) < 8:
        return candidate, "insufficient_verification_tracks"
    wins = sum(candidate_error < base_error for base_error, candidate_error in scores)
    candidate_error = median([b for _, b in scores])
    if wins * 4 < len(scores) * 3 or candidate_error > min(5.0, median([a for a, _ in scores]) / 2):
        return candidate, "verification_did_not_improve"
    return candidate, "verified"
