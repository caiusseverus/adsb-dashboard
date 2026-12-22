"""Stage 4.5 aggregate scorer. Refuse incomplete, overlapping or unsealed cohorts."""
from bisect import bisect_left
from collections import Counter, defaultdict
from datetime import datetime, timezone
from pathlib import Path
import argparse
import csv
import hashlib
import json
import math
import subprocess

import numpy as np

from localise_calibrate import quality_truth
from localise_ellipse import ellipse_radius
from localise_holdout_seal import CALIBRATION
from localise_snapshot import distance_m, WINDOW_US


def qualified(track, metadata, time, policy):
    point, reason = quality_truth(track, time)
    if point is None:
        return None, reason
    i = bisect_left(track, (time,))
    for nic, nac, _ in metadata[i-2:i+2]:
        if nic < policy["minimum_nic"] or nac < policy["minimum_nacp"]:
            return None, "quality"
    return point, "scored"


def categories(track, metadata, time, epoch, result):
    index = bisect_left(track, (time,))
    near = min(range(max(0, index-1), min(len(track), index+1)),
               key=lambda j: abs(track[j][0]-time), default=None)
    cell, band = "unknown", "unknown"
    if near is not None and abs(track[near][0]-time) <= 5e6:
        _, y, x = track[near]
        cell = f"{math.floor(y)}/{math.floor(x)}"
        altitude = metadata[near][2]
        if altitude is not None:
            band = "below_10000" if altitude < 10000 else "10000_24999" if altitude < 25000 else "25000_plus"
    hour = datetime.fromtimestamp(epoch+time/1e6, timezone.utc).strftime("%Y-%m-%dT%HZ")
    return dict(hour_utc=hour, geography=cell, altitude_ft=band,
                sites=str(len(result["inputs"])), geometry=result.get("ellipse", {}).get("group", "unresolved"))


def metrics(values):
    error, covered, major = values.T
    return np.array([np.median(error), *np.percentile(error, [90, 95, 99]),
                     covered.mean(), np.median(major)])


def stratum(rows, limits):
    if not rows:
        return dict(n=0, failed=["no_support"])
    grouped = defaultdict(list)
    sessions = set()
    for session, address, error, covered, major in rows:
        sessions.add(session)
        grouped[address].append((error, covered, major))
    samples = [np.asarray(grouped[a]) for a in sorted(grouped)]
    threshold = limits["large_error_above_m"]

    def summarize(data):
        return np.r_[metrics(data), (data[:, 0] > threshold).mean()]

    values = np.concatenate(samples)
    keys = ["median_m", "p90_m", "p95_m", "p99_m", "coverage", "median_major_m", "large_fraction"]
    stats = dict(zip(keys, summarize(values)))
    rng = np.random.default_rng(4401)
    replicates = [summarize(np.concatenate([samples[i] for i in indices]))
                  for indices in rng.integers(len(samples), size=(2000, len(samples)))]
    stats["intervals_95"] = dict(zip(keys, np.percentile(replicates, [2.5, 97.5], axis=0).T.tolist()))
    stats.update(n=len(rows), flights=len(samples), sessions=len(sessions),
                 covered=int(values[:, 1].sum()), large=int((values[:, 0] > threshold).sum()))
    checks = {
        "sessions": len(sessions) >= limits["min_sessions"],
        "flights": len(samples) >= limits["min_independent_flights"],
        "fixes": len(rows) >= limits["min_scorable_fixes"],
        "median": stats["median_m"] <= limits["max_median_error_m"],
        "p95": stats["p95_m"] <= limits["max_p95_error_m"],
        "tail": stats["large_fraction"] <= limits["max_large_error_fraction"],
        "coverage": abs(stats["coverage"]-limits["coverage_target"]) <= limits["coverage_absolute_tolerance"] + 1e-12,
        "size": stats["median_major_m"] <= limits["max_median_semimajor_m"],
    }
    stats["failed"] = [key for key, passed in checks.items() if not passed]
    return stats


def score(root):
    subprocess.run(["sha256sum", "-c", str(CALIBRATION / "freeze.sha256")],
                   check=True, stdout=subprocess.DEVNULL)
    manifest = json.loads((CALIBRATION / "evaluation-v1.json").read_text())
    gates = manifest["gates"]
    limits = gates["each_stratum"]
    cohorts = set(map(int, (CALIBRATION / "excluded").read_text().split()))
    sessions, groups = {}, defaultdict(list)
    breakdown = defaultdict(lambda: defaultdict(Counter))
    overall, outcomes = Counter(), Counter()
    parity = True
    last_end = 0
    for number in (1, 2, 3):
        folder = root / f"session{number}"
        subprocess.run(["sha256sum", "-c", str(folder / "manifest.sha256")],
                       check=True, stdout=subprocess.DEVNULL)
        capture = json.loads((folder / "capture.json").read_text())
        if capture["wall_start"] < last_end:
            raise ValueError("Overlapping receiver sessions")
        last_end = capture["wall_start"] + capture["duration_s"]
        targets = set(map(int, (folder / "targets").read_text().split()))
        if cohorts & targets:
            raise ValueError("Reused target")
        cohorts.update(targets)
        audit = json.loads((folder / "parity.json").read_text())
        parity &= audit["observations_equal"] and audit["estimates_equal"]
        sealed = (folder / "sealed.json").read_bytes()
        if hashlib.sha256(sealed).hexdigest() != audit["decisions_sha256"]:
            raise ValueError("Modified decisions")
        tracks, metadata = defaultdict(list), defaultdict(list)
        with (folder / "truth-quality.csv").open() as stream:
            for t, a, lat, lon, nic, nac, alt in csv.reader(stream):
                tracks[int(a)].append((float(t), float(lat), float(lon)))
                metadata[int(a)].append((int(nic), int(nac), int(alt) if alt else None))
        counts, fixed = Counter(), set()
        for address, index, result in json.loads(sealed):
            if address not in targets:
                raise ValueError("Unexpected target")
            counts["attempts"] += 1
            outcomes[result["reason"]] += 1
            time = result["reference_us"]
            if time is None:
                time = (index+.5)*WINDOW_US
            dims = categories(tracks[address], metadata[address], time, capture["wall_start"], result)
            status, large = "no_fix", False
            if "point" in result:
                if not 0 <= (index+1)*WINDOW_US-time <= WINDOW_US or result["span_us"] > WINDOW_US:
                    raise ValueError("Stale fix")
                counts["fixes"] += 1
                fixed.add(address)
                truth, status = qualified(tracks[address], metadata[address], time, manifest["evaluation"])
                if truth is not None:
                    error = distance_m(result["point"], truth)
                    large = error > limits["large_error_above_m"]
                    counts["large"] += large
                    ellipse = result.get("ellipse")
                    if ellipse is None:
                        counts["missing_ellipse"] += 1
                    else:
                        radius = ellipse_radius(ellipse, result["point"], truth)
                        covered = radius is not None and radius <= 1
                        counts["covered"] += covered
                        groups[ellipse["group"]].append((number, address, error, covered, ellipse["major_m"]))
            counts[status] += 1
            for dim, value in dims.items():
                cell = breakdown[dim][value]
                cell["attempts"] += 1
                cell[status] += 1
                cell["large"] += large
        counts.update(targets=len(targets), never_fixed=len(targets-fixed))
        sessions[folder.name] = dict(capture=capture, counts=counts, parity=audit)
        overall.update(counts)
    availability = overall["fixes"]/max(1, overall["attempts"])
    scorable = overall["scored"]/max(1, overall["fixes"])
    checks = dict(attempts=overall["attempts"] >= gates["min_overall_attempts"],
                  availability=availability >= gates["min_overall_tentative_fixes_per_attempt"],
                  scorable=scorable >= gates["min_scorable_fraction_of_fixes"],
                  parity=parity, complete_ellipses=not overall["missing_ellipse"],
                  production_decisions=None, cpu=None, rss=None, latency=None)
    strata = {key: stratum(groups[key], limits) for key in limits["keys"]}
    return dict(version=manifest["version"], sessions=sessions, overall=overall, outcomes=outcomes,
                availability=availability, scorable=scorable, checks=checks, strata=strata,
                dimensions=breakdown, publishable=[k for k, v in strata.items()
                                                    if not v["failed"] and all(checks.values())])


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("root", type=Path)
    print(json.dumps(score(parser.parse_args().root), sort_keys=True, indent=2, allow_nan=False))
