"""Offline single-target, single-epoch estimator. No tracking or truth input."""
from itertools import combinations
import math

import numpy as np
from scipy.optimize import least_squares

from radar.localise_observations import _group_sites
from localise_bearing_report import residual
from localise_support import crossing

EARTH_M = 6371000
WINDOW_US = 5_000_000


def distance_m(a, b):
    y, x = map(math.radians, a)
    v, u = map(math.radians, b)
    h = math.sin((y-v)/2)**2 + math.cos(y)*math.cos(v)*math.sin((x-u)/2)**2
    return 2 * EARTH_M * math.asin(math.sqrt(min(1, h)))


def angular_scale(event, point, reference_us):
    distance = distance_m((event["lat"], event["lon"]), point)
    motion = 400 * abs(reference_us - event["centroid_us"]) / 1e6
    if distance <= motion + 1:
        return None
    # A provisional robust loss scale, not a calibrated standard deviation.
    return math.hypot(3, math.degrees(math.asin(motion / distance)))


def fit_rays(rays, reference_us):
    seeds = [p for a, b in combinations(rays, 2) if (p := crossing(a, b)) is not None]
    if not seeds:
        return {"reason": "no_forward_crossing"}

    def cost(point):
        errors = [residual(e, point) for e in rays]
        return sum(abs(v) if v is not None else 180 for v in errors)

    seed = min(seeds, key=cost)
    scales = [angular_scale(e, seed, reference_us) for e in rays]
    if any(s is None or s > 12 for s in scales):
        return {"reason": "motion_uncertain"}
    # Optimise in local kilometres, evaluating geographic angles on the sphere.
    km = math.degrees(1000 / EARTH_M)
    cosine = math.cos(math.radians(seed[0]))
    if cosine < 1e-5:
        return {"reason": "polar_geometry"}

    def point(x):
        return seed[0] + x[0]*km, (seed[1] + x[1]*km/cosine + 180) % 360 - 180

    def objective(x):
        values = [residual(e, point(x)) for e in rays]
        return np.array([v if v is not None else 180 for v in values]) / scales

    fit = least_squares(objective, [0., 0.], loss="huber", f_scale=1.5, max_nfev=50)
    if not fit.success or not np.isfinite(fit.x).all():
        return {"reason": "non_convergence"}
    estimate = point(fit.x)
    if abs(estimate[0]) >= 90:
        return {"reason": "polar_geometry"}
    errors = [residual(e, estimate) for e in rays]
    for e, error in zip(rays, errors):
        scale = angular_scale(e, estimate, reference_us)
        if scale is None or scale > 12:
            return {"reason": "motion_uncertain"}
        if error is None or abs(error) > min(30, 4 * scale):
            return {"reason": "contradiction"}
    if np.linalg.cond(fit.jac) > 30:
        return {"reason": "poor_conditioning"}
    return {"reason": "tentative", "point": estimate, "residuals_deg": errors}


def snapshot(events, end_us, decisions, *, baseline=False, sensitivity=False):
    """Decisions map sequence to the sealed support result for this replay."""
    if len({e["icao"] for e in events}) > 1:
        raise ValueError("Mixed targets")
    excluded, latest, checks = {}, {}, []
    result = dict(reference_us=None, inputs=[], excluded=excluded, checks=checks,
                  uncertainty="uncalibrated", reason="insufficient_sites")
    for e in sorted(events, key=lambda row: (row["centroid_us"], row["seq"])):
        seq, radar = e["seq"], e["radar_id"]
        if not 0 <= end_us - e["centroid_us"] <= WINDOW_US:
            excluded[seq] = "outside_window"
        elif not e["usable"] or e["reason"] != "used":
            excluded[seq] = e["reason"]
        else:
            if radar in latest:
                excluded[latest[radar]["seq"]] = "superseded"
            latest[radar] = e
    sites = _group_sites({r: (e["lat"], e["lon"]) for r, e in latest.items()}, {})
    selected = {}
    for e in sorted(latest.values(), key=lambda row: row["centroid_us"], reverse=True):
        seq, radar = e["seq"], e["radar_id"]
        evidence = decisions.get(seq, "missing")
        if not baseline and radar == 24:
            excluded[seq] = "agreement_" + evidence
            if evidence == "agree":
                checks.append(seq)
            continue
        if not baseline and radar == 25 and evidence != "supported":
            excluded[seq] = "phase_" + evidence
            continue
        if sites[radar] in selected:
            excluded[seq] = "duplicate_site"
            continue
        selected[sites[radar]] = e
    rays = list(selected.values())
    result["inputs"] = [e["seq"] for e in rays]
    if not rays:
        return result
    reference = rays[0]["centroid_us"]
    result.update(reference_us=reference, span_us=reference - rays[-1]["centroid_us"])
    if len(rays) < 2:
        return result
    result.update(fit_rays(rays, reference))
    if "point" not in result:
        return result
    if checks:
        error = residual(latest[24], result["point"])
        result["check_error_deg"] = error
        if error is None or abs(error) > 30:
            result.pop("point")
            result["reason"] = "check_contradiction"
            return result
    # A disputed lane must never create a fix or increase the site count.
    # Check stability against adding it back unless independently refuted.
    if not baseline and 24 in latest and sites[24] not in selected:
        probe = latest[24]
        if decisions.get(probe["seq"]) != "conflict":
            trial = fit_rays(rays + [probe], reference)
            result["probe_seq"] = probe["seq"]
            result["probe_reason"] = trial["reason"]
            shift = (distance_m(result["point"], trial["point"])
                     if "point" in trial else None)
            result["probe_shift_m"] = shift
            if shift is None or shift > 10000:
                result.pop("point")
                result["reason"] = "unstable_with_probe"
                return result
    if sensitivity and len(rays) >= 3:
        result["leave_out_m"] = {}
        for i, site in enumerate(selected):
            trial = fit_rays(rays[:i] + rays[i+1:], reference)
            result["leave_out_m"][site] = (distance_m(result["point"], trial["point"])
                                           if "point" in trial else None)
    return result
