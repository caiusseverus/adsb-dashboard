"""Post-gate analysis of unmodified v2 decisions and rolling five-second fits."""
from collections import Counter, defaultdict
from itertools import combinations
from pathlib import Path
import json
import math
import statistics

from localise_bearing_report import residual
from localise_holdout_score import qualified
from localise_holdout_seal import CALIBRATION
from localise_snapshot import snapshot, distance_m, WINDOW_US
from localise_support import decide, crossing
from localise_truth_audit import tracks_from, split


def rolling(previous, current, decisions, original):
    """One output per original bin, anchored to its last usable observation."""
    usable = [e for e in current if e["usable"] and e["reason"] == "used"]
    if not usable:
        return original
    anchor = max(e["centroid_us"] for e in usable)
    extra = [e for e in previous if e["usable"] and 0 < anchor-e["centroid_us"] <= WINDOW_US]
    if not extra:
        return original
    result = snapshot(extra + usable, anchor, decisions)
    if result["reference_us"] is None or result["reference_us"] < min(e["centroid_us"] for e in current):
        return original
    return result


def outcome(result, track, policy):
    if "point" not in result:
        return "no_fix", None
    truth, _ = qualified(*track, result["reference_us"], policy)
    if truth is None:
        return "unknown", None
    error = distance_m(result["point"], truth)
    return ("large" if error > 50000 else "within"), error


def geometry(rays, point):
    directions = [-residual(dict(lat=point[0], lon=point[1], bearing_deg=0),
                            (e["lat"], e["lon"])) for e in rays]
    return max(abs((a-b+90)%180-90) for a,b in combinations(directions, 2))


def diagnose(rays, truth, reference, track, policy, section, large, totals):
    geo = geometry(rays, truth)
    errors = [abs(residual(e, truth)) for e in rays]
    worst = rays[errors.index(max(errors))]
    key = "large" if large else "within"
    stats = totals[section + "/" + key]
    stats["n"] += 1
    stats["shallow_under_30"] += geo < 30
    stats["shallow_under_20"] += geo < 20
    stats["max_over_5"] += max(errors) > 5
    stats["max_over_10"] += max(errors) > 10
    stats["max_over_30"] += max(errors) > 30
    stats["shallow_and_max_under_10"] += geo < 30 and max(errors) <= 10
    stats["max_range_over_250km"] += max(distance_m((e["lat"], e["lon"]), truth) for e in rays) > 250000
    for ray, error in zip(rays, errors):
        radar = totals["radars"][str(ray["radar_id"])]
        radar["uses"] += 1
        radar["over_10"] += error > 10
        if large:
            radar["large"] += 1
            radar["worst"] += ray is worst
            radar["worst_over_10"] += ray is worst and error > 10
    if not large:
        return
    stats["worst_" + worst["method"]] += 1
    stats["worst_phase_" + worst["phase_source"]] += 1
    at_time, _ = qualified(*track, worst["centroid_us"], policy)
    if at_time is not None:
        stats["own_time_known"] += 1
        stats["own_time_over_10"] += abs(residual(worst, at_time)) > 10
    if len(rays) == 2:
        other = rays[1] if worst is rays[0] else rays[0]
        corrected = dict(worst, bearing_deg=worst["bearing_deg"] - residual(worst, truth))
        point = crossing(corrected, other)
        stats["oracle_worst_corrected_within_50"] += point is not None and distance_m(point, truth) <= 50000
        stats["oracle_worst_corrected_no_crossing"] += point is None
        stats["both_over_10"] += min(errors) > 10
        totals["pairs"]["/".join(map(str, sorted(e["radar_id"] for e in rays)))] += 1


def audit(folder, totals, errors):
    targets = set(map(int, (folder / "targets").read_text().split()))
    decisions = {e["seq"]: reason for e, reason, _ in decide(folder, "blind", targets, 5)}
    bins, by_seq = defaultdict(list), {}
    with (folder / "blind.ndjson").open() as stream:
        for line in stream:
            for e in json.loads(line)["events"]:
                if e["icao"] in targets:
                    bins[e["icao"], int(e["centroid_us"]//WINDOW_US)].append(e)
                    by_seq[e["seq"]] = e
                    totals["bursts"][e["reason"]] += 1
    attempts = []
    for a, i, fixed in json.loads((folder / "sealed.json").read_text()):
        current = bins[a,i]
        new = rolling(bins.get((a,i-1), []), current, decisions, fixed)
        attempts.append((a, fixed, new))
        for status in fixed["excluded"].values():
            totals["exclusions"][status] += 1
    # Only expose target positions to the external diagnostic pass.
    policy = json.loads((CALIBRATION / "evaluation-v1.json").read_text())["evaluation"]
    tracks = {a: split(rows) for a, rows in tracks_from(folder).items()}
    for a, fixed, new in attempts:
        old_n, new_n = len(fixed["inputs"]), len(new["inputs"])
        old, err = outcome(fixed, tracks[a], policy)
        after, new_err = outcome(new, tracks[a], policy)
        totals["paired"][old+"/"+after] += 1
        totals["fixed_"+str(old_n)][old] += 1
        totals["rolling_"+str(new_n)][after] += 1
        totals["session_"+folder.name][old+"/"+after] += 1
        if new_n > old_n:
            totals["added_site"][old+"/"+after] += 1
        if err is not None:
            errors["fixed"].append(err)
        if new_err is not None:
            errors["rolling"].append(new_err)
        if err is None:
            continue
        if new_err is not None and fixed["reference_us"] == new["reference_us"]:
            errors["paired_fixed"].append(err)
            errors["paired_rolling"].append(new_err)
        rays = [by_seq[seq] for seq in fixed["inputs"]]
        truth, _ = qualified(*tracks[a], fixed["reference_us"], policy)
        section = "two" if old_n == 2 else "multi"
        if old_n == 2:
            totals["two_transitions"][old+"/"+after] += 1
            if new_n > 2:
                totals["two_added"][old+"/"+after] += 1
        diagnose(rays, truth, fixed["reference_us"], tracks[a], policy, section, old == "large", totals)


if __name__ == "__main__":
    totals, errors = defaultdict(Counter), defaultdict(list)
    totals["radars"] = defaultdict(Counter)
    for folder in sorted(Path(".docs/localise-phase4/evaluation-v2").glob("session*")):
        audit(folder, totals, errors)
    totals["error_m"] = {k: dict(n=len(v), median=statistics.median(v),
                                  p95=sorted(v)[math.ceil(.95*len(v))-1]) for k,v in errors.items()}
    print(json.dumps(totals, indent=2, sort_keys=True))
