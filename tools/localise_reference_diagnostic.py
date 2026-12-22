"""Post-gate reference checks for the high-error lane, without changing any fix."""
from bisect import bisect_left
from collections import Counter, defaultdict
import json
from pathlib import Path
import statistics

from localise_bearing_report import interpolate, positions, residual
from localise_holdout_score import qualified
from localise_holdout_seal import CALIBRATION
from localise_snapshot import distance_m
from localise_truth_audit import tracks_from, split


def reference_check(event, previous, references):
    # Re-evaluate the current model at preceding reference times. No future
    # position, target coordinates or validation errors enter the warning.
    latest = {}
    for other in previous:
        a, t = other["icao"], other["centroid_us"]
        if (a == event["icao"] or a not in references or
                other["origin_generation"] != event["origin_generation"] or
                not 0 < event["centroid_us"]-t <= 16e6):
            continue
        track = references[a]
        i = bisect_left(track, (t,))
        if i >= len(track) or track[i][0] > event["centroid_us"]:
            continue
        point = interpolate(track, t)
        if point is None:
            continue
        bearing = event["phase_offset_deg"] + 360*(t-event["phase_epoch_us"])/(1e6*event["effective_period_s"])
        err = residual(dict(event, bearing_deg=bearing), point)
        if err is not None and (a not in latest or latest[a][0] < t):
            latest[a] = (t, abs(err))
    errors = [value for _, value in latest.values()]
    if any(value > 15 for value in errors):
        return "contradicted"
    return "supported" if sum(value <= 6 for value in errors) >= 2 else "insufficient"


def diagnostic(folder, counters):
    targets = set(map(int, (folder / "targets").read_text().split()))
    with (folder / "blind.ndjson").open() as source:
        events = [e for line in source for e in json.loads(line)["events"]
                  if e["usable"] and e["radar_id"] == 72]
    references = positions(folder / "blind.csv", {e["icao"] for e in events}-targets)
    decisions, prior = {}, []
    for e in events:
        prior = [p for p in prior if e["centroid_us"]-p["centroid_us"] <= 16e6]
        if e["icao"] in targets:
            decisions[e["seq"]] = e, reference_check(e, prior, references)
        else:
            prior.append(e)
    tracks = {a:split(rows) for a, rows in tracks_from(folder).items()}
    policy = json.loads((CALIBRATION / "evaluation-v1.json").read_text())["evaluation"]
    errors, bad_ranges = [], []
    for event, _ in decisions.values():
        truth, _ = qualified(*tracks[event["icao"]], event["centroid_us"], policy)
        if truth is None:
            continue
        err = residual(event, truth)
        errors.append(err)
        group = counters["burst_"+event["method"]]
        group["n"] += 1
        group["above_10"] += abs(err) > 10
        group["above_30"] += abs(err) > 30
    for a, _, fix in json.loads((folder / "sealed.json").read_text()):
        used = set(fix["inputs"]) & decisions.keys()
        if not used or "point" not in fix:
            continue
        truth, _ = qualified(*tracks[a], fix["reference_us"], policy)
        if truth is None:
            continue
        e, support = decisions[used.pop()]
        large = distance_m(fix["point"], truth) > 50000
        count = len(fix["inputs"])
        for key in ("all", folder.name, "sites_"+str(count), e["method"], support,
                    "jitter_10_plus" if e["jitter_deg"] >= 10 else "jitter_below_10"):
            counters[key]["n"] += 1
            counters[key]["large"] += large
        if large:
            bad_ranges.append(distance_m((e["lat"],e["lon"]),truth)/1000)
    return dict(median_signed_deg=statistics.median(errors), median_bad_range_km=statistics.median(bad_ranges))


if __name__ == "__main__":
    groups = defaultdict(Counter)
    root = CALIBRATION.parent / "evaluation-v2"
    summary = {folder.name:diagnostic(folder, groups) for folder in sorted(root.glob("session*"))}
    print(json.dumps(dict(groups=groups, summary=summary), indent=2))
