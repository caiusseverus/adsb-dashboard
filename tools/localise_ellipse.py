"""Offline horizontal uncertainty. Axes are radii, heading clockwise from north."""
import math

import numpy as np

from localise_bearing_report import residual
from localise_snapshot import EARTH_M, angular_scale, distance_m, snapshot


def offset_m(origin, point):
    """Geodesic log map in local east, north metres."""
    if origin == point:
        return np.zeros(2)
    angle = residual(dict(lat=origin[0], lon=origin[1], bearing_deg=0), point)
    if angle is None:
        return None
    heading = math.radians(-angle)
    return distance_m(origin, point) * np.array([math.sin(heading), math.cos(heading)])


def bearing_gradient(ray, point):
    # Derivative of azimuth at the transmitter w.r.t. motion at the target.
    site = ray["lat"], ray["lon"]
    chord = EARTH_M * math.sin(distance_m(site, point) / EARTH_M)
    reverse = offset_m(point, site)
    if chord < 10 or reverse is None:
        return None
    east, north = -reverse / np.linalg.norm(reverse)
    return np.array([north, -east]) / chord


def raw_ellipse(rays, point, reference_us):
    if len(rays) < 2:
        return None
    gradients, variances, common = [], [], []
    for ray in rays:
        grad = bearing_gradient(ray, point)
        scale = angular_scale(ray, point, reference_us)
        error = residual(ray, point)
        if grad is None or scale is None or error is None:
            return None
        # Isotropic horizontal origin prior, explicit when measured, otherwise
        # a development assumption. Inflate large residuals as in the Huber fit.
        sigma = ray.get("origin_sigma_m")
        if sigma is None:
            sigma = 250 if ray.get("origin_source") == "pin" else 2000
        if not math.isfinite(sigma) or sigma < 0:
            return None
        variance = math.radians(scale)**2 + float(grad @ grad) * sigma**2
        variances.append(variance * max(1, abs(error) / (1.5 * scale)))
        gradients.append(grad)
        common.append(math.radians(1))
    jac = np.array(gradients)
    noise = np.diag(variances) + np.outer(common, common)
    info = jac.T @ np.linalg.solve(noise, jac)
    if not np.isfinite(info).all():
        return None
    values, vectors = np.linalg.eigh(info)
    if values[0] <= 0 or values[1] > 900 * values[0]:
        return None
    major, minor = 1 / np.sqrt(values)
    east, north = vectors[:, 0]
    heading = math.degrees(math.atan2(east, north)) % 180
    group = ("two" if len(rays) == 2 else "three_plus") + (
        "_elongated" if major / minor >= 3 else "_compact")
    return dict(major_m=float(major), minor_m=float(minor), heading_deg=heading, group=group)


def ellipse_radius(ellipse, point, truth):
    vector = offset_m(point, truth)
    if vector is None:
        return None
    east, north = vector
    angle = math.radians(ellipse["heading_deg"])
    along = east * math.sin(angle) + north * math.cos(angle)
    across = east * math.cos(angle) - north * math.sin(angle)
    return math.hypot(along / ellipse["major_m"], across / ellipse["minor_m"])


def estimate(events, end_us, decisions, calibration=None):
    result = snapshot(events, end_us, decisions)
    if "point" not in result:
        return result
    by_seq = {e["seq"]: e for e in events}
    rays = [by_seq[seq] for seq in result["inputs"]]
    ellipse = raw_ellipse(rays, result["point"], result["reference_us"])
    if ellipse is None:
        result["uncertainty"] = "unbounded"
        return result
    result["ellipse"] = ellipse
    if calibration is not None:
        if calibration["version"] != "stage44-v1":
            raise ValueError("Unknown calibration version")
        factor = calibration["scales"].get(ellipse["group"])
        if factor is not None:
            if not math.isfinite(factor) or factor <= 0:
                raise ValueError("Invalid ellipse scale")
            ellipse["major_m"] *= factor
            ellipse["minor_m"] *= factor
            result["uncertainty"] = "development_scaled"
            result["calibration_version"] = calibration["version"]
    return result
