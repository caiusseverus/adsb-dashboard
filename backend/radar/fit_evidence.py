"""Optional worker diagnostics. No input to assignment or any estimator."""

import math


def _number(value, lo=-math.inf, hi=math.inf):
    return type(value) in (float, int) and math.isfinite(value) and lo <= value <= hi


def _window(pair):
    if (not isinstance(pair, (tuple, list)) or len(pair) != 2 or
            not all(_number(v) for v in pair) or pair[0] > pair[1]):
        raise ValueError("invalid receiver-time bounds")
    return list(pair)


def _native(ev: dict) -> dict:
    """Allowlist measured values only. Bounds are raw centroid seconds, not wall time."""
    if type(ev["v"]) is not int or ev["v"] != 1:
        raise ValueError("unsupported evidence version")
    if ev["stage"] not in ("initial", "strict", "phase", "strict_phase"):
        raise ValueError("unknown fit selection")
    out = {"v": 1, "stage": ev["stage"]}
    for key in ("split_off", "far", "at_bound"):
        if type(ev[key]) is not bool:
            raise ValueError(key)
        out[key] = ev[key]
    for key in ("aircraft", "occurrences", "sweeps", "turns", "direction"):
        if type(ev[key]) is not int or (ev[key] <= 0 and key != "direction"):
            raise ValueError(key)
        out[key] = ev[key]
    if out["direction"] not in (-1, 1) or out["aircraft"] > out["occurrences"]:
        raise ValueError("invalid direction or aircraft count")
    for key, upper in (
        ("arc_deg", 360), ("median_arc_deg", 360), ("weak_bearing_deg", 180),
        ("weak_us_m", math.inf), ("strong_us_m", math.inf), ("timing_share", 1),
        ("first_loss_s", math.inf), ("second_loss_s", math.inf),
        ("median_residual_s", math.inf), ("p90_residual_s", math.inf), ("capped_fraction", 1),
    ):
        if not _number(ev[key], 0, upper):
            raise ValueError(key)
        out[key] = ev[key]
    out["support_s"] = _window(ev["support_s"])
    out["cohort_s"] = _window(ev["cohort_s"])
    out["search_s"] = None if ev.get("search_s") is None else _window(ev["search_s"])
    for inner, outer in (("support_s", "cohort_s"), ("cohort_s", "search_s")):
        if out[outer] and not out[outer][0] <= out[inner][0] <= out[inner][1] <= out[outer][1]:
            raise ValueError("inconsistent receiver windows")
    return out


def worker_evidence(message: dict) -> dict:
    """Never turn a malformed optional extension into a lost position."""
    result = {}
    clock = message.get("cg")
    if isinstance(clock, dict):
        source, epoch = clock.get("src"), clock.get("epoch")
        if isinstance(source, str) and source.strip() and type(epoch) is int and 0 <= epoch < 2**64:
            result["clock"] = {"src": source, "epoch": epoch, "hz": 12_000_000}
    if message.get("ev") is not None:
        try:
            result.update(_native(message["ev"]))
        except (KeyError, TypeError, ValueError, OverflowError):
            result["invalid_evidence"] = True
    return result
