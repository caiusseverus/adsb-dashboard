"""Stage 4.4 development calibration. Only aggregate results leave the scorer."""
from bisect import bisect_left
from collections import Counter, defaultdict
from pathlib import Path
import argparse
import json
import math

import numpy as np

from localise_bearing_report import positions, interpolate
from localise_ellipse import ellipse_radius, estimate, offset_m
from localise_snapshot import WINDOW_US
from localise_support import decide


def quality_truth(track, time):
    i = bisect_left(track, (time,))
    if i < 2 or i + 1 >= len(track):
        return None, "missing_context"
    samples = track[i-2:i+2]
    velocities = []
    for a, b in zip(samples, samples[1:]):
        dt = (b[0] - a[0]) / 1e6
        if not 0 < dt <= 5:
            return None, "gap"
        if any(not (-90 <= y <= 90 and -180 <= x <= 180) for _, y, x in (a, b)):
            return None, "coordinates"
        delta = offset_m(a[1:], b[1:])
        if delta is None or np.linalg.norm(delta) > 400 * dt:
            return None, "speed"
        velocities.append(delta / dt)
    if any(np.linalg.norm(a-b) > 60 for a, b in zip(velocities, velocities[1:])):
        return None, "manoeuvre"
    truth = interpolate(track, time)
    return (truth, "ok") if truth is not None else (None, "speed")


def sealed_estimates(folder, targets):
    evidence = {e["seq"]: status for e, status, _ in decide(folder, "blind", targets, 5)}
    windows = defaultdict(list)
    with (folder / "blind.ndjson").open() as stream:
        for line in stream:
            for event in json.loads(line)["events"]:
                if event["icao"] in targets:
                    windows[event["icao"], int(event["centroid_us"] // WINDOW_US)].append(event)
    return [(address, estimate(events, (index + 1)*WINDOW_US, evidence))
            for (address, index), events in windows.items()]


def collect(folder, groups):
    targets = set(map(int, (folder / "targets").read_text().split()))
    sealed = sealed_estimates(folder, targets)
    tracks = positions(folder / "truth.csv", targets)
    for track in tracks.values():
        track.sort()
    counts = Counter(targets=len(targets), attempts=len(sealed))
    for address, result in sealed:
        if "point" not in result:
            counts["no_fix"] += 1
            continue
        if "ellipse" not in result:
            counts["unbounded"] += 1
            continue
        truth, reason = quality_truth(tracks[address], result["reference_us"])
        if truth is None:
            counts[reason] += 1
            continue
        ellipse = result["ellipse"]
        radius = ellipse_radius(ellipse, result["point"], truth)
        if radius is None or not math.isfinite(radius):
            counts["invalid_offset"] += 1
            continue
        counts["scored"] += 1
        groups[ellipse["group"]].append((folder.name, address, radius, ellipse["major_m"]))
    return counts


def scale(rows):
    # Give each address equal total mass within this geometry class.
    counts = Counter(a for _, a, _, _ in rows)
    cumulative = 0
    for _, address, radius, _ in sorted(rows, key=lambda r: r[2]):
        cumulative += 1 / counts[address]
        if cumulative >= .9 * len(counts):
            return max(1., radius)
    raise ValueError("Empty calibration class")


def calibrate(root):
    groups = defaultdict(list)
    sessions = {name: collect(root / name, groups) for name in ("cap1", "cap2")}
    output = dict(version="stage44-v1", sessions=sessions, scales={}, strata={})
    for name, rows in groups.items():
        addresses = {row[1] for row in rows}
        captures = {row[0] for row in rows}
        stats = dict(n=len(rows), targets=len(addresses), sessions=len(captures))
        output["strata"][name] = stats
        if len(rows) < 100 or len(addresses) < 10 or len(captures) < 2:
            stats["status"] = "insufficient"
            continue
        factor = scale(rows)
        output["scales"][name] = factor
        stats["median_major_m"] = float(np.median([row[3] * factor for row in rows]))
        stats["covered"] = sum(r <= factor for _, _, r, _ in rows)
        stats["transfer"] = {}
        for session in captures:
            other = [r for r in rows if r[0] != session]
            sample = [r for r in rows if r[0] == session]
            fitted = scale(other)
            stats["transfer"][session] = dict(n=len(sample), covered=sum(
                r[2] <= fitted for r in sample), scale=fitted)
    return output


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("root", type=Path)
    args = parser.parse_args()
    print(json.dumps(calibrate(args.root), sort_keys=True, indent=2, allow_nan=False))
