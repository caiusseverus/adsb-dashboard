"""Exploratory Stage 4 scorer for a single, sealed, position-stripped replay."""
import argparse
from bisect import bisect_left
from collections import Counter, defaultdict
import csv
import json
import math
from pathlib import Path


def positions(path, targets):
    tracks = defaultdict(list)
    with path.open() as source:
        for kind, _, time, _, address, _, lat, lon in csv.reader(source):
            if kind == "p" and int(address) in targets:
                tracks[int(address)].append((float(time), float(lat), float(lon)))
    return tracks


def interpolate(track, time):
    index = bisect_left(track, (time,))
    if not 0 < index < len(track):
        return None
    t0, y0, x0 = track[index - 1]
    t1, y1, x1 = track[index]
    if not 0 < t1 - t0 <= 5e6:
        return None
    dx = (x1 - x0 + 180) % 360 - 180
    distance = 111195 * math.hypot(y1 - y0, dx * math.cos(math.radians(y0)))
    if distance > 400 * (t1 - t0) / 1e6:
        return None
    fraction = (time - t0) / (t1 - t0)
    return y0 + fraction * (y1 - y0), x0 + fraction * dx


def residual(event, point):
    lat, lon = point
    a, b, delta = map(math.radians, (event["lat"], lat, lon - event["lon"]))
    east = math.sin(delta) * math.cos(b)
    north = math.cos(a) * math.sin(b) - math.sin(a) * math.cos(b) * math.cos(delta)
    if math.hypot(east, north) < 1e-12:
        return None
    return (event["bearing_deg"] - math.degrees(math.atan2(east, north)) + 180) % 360 - 180


def report(stream, tracks, targets):
    counts, reasons = Counter(), Counter()
    errors = defaultdict(list)
    sequence, identity = 0, None
    for line in stream:
        batch = json.loads(line)
        key = batch["receiver"], batch["session"], batch["epoch"]
        if batch["version"] != 1 or batch["dropped"] or identity not in (None, key):
            raise ValueError("Require one lossless v1 replay epoch")
        identity = key
        for event in batch["events"]:
            sequence += 1
            if event["seq"] != sequence:
                raise ValueError("Non-contiguous replay")
            address = event["icao"]
            if address not in targets:
                continue
            counts["heard"] += 1
            reasons[event["reason"]] += 1
            if event["radar_id"]:
                counts["assigned"] += 1
            if event["reason"] != "used" or not event["usable"]:
                continue
            counts["usable"] += 1
            point = interpolate(tracks.get(address, []), event["centroid_us"])
            error = residual(event, point) if point else None
            if error is None:
                counts["unscorable"] += 1
                continue
            counts["scored"] += 1
            gaps = event.get("gaps_us") or []
            replies = event["replies"]
            arc = 360 * event["duration_us"] / (1e6 * event["effective_period_s"])
            groups = ["all", "method/" + event["method"], f"radar/{event['radar_id']}",
                      "replies/<5" if replies < 5 else "replies/5+",
                      "arc/<3" if arc < 3 else "arc/3+"]
            if len(gaps) == replies - 1 and gaps and sum(gaps) > 0:
                ratio = max(gaps) / sum(gaps)
                groups.append("largest_gap/<half" if ratio < .5 else "largest_gap/half+")
                centre = sum(i * gap for i, gap in enumerate(gaps, 1)) / (replies * sum(gaps))
                groups.append("centre/near" if abs(centre - .5) <= .1 else "centre/skew")
            else:
                groups.append("gaps/incomplete")
            for group in groups:
                errors[group].append(abs(error))
    summary = {}
    for group, values in errors.items():
        values.sort()
        summary[group] = {"n": len(values), "over_30_deg": sum(v > 30 for v in values), **{
            f"p{p}": round(values[math.ceil(len(values) * p / 100) - 1], 3)
            for p in (50, 90, 95)}}
    return {"counts": counts, "reasons": reasons, "absolute_error_deg": summary}


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("targets", "blind", "observations", "truth"):
        parser.add_argument(name, type=Path)
    args = parser.parse_args()
    targets = set(map(int, args.targets.read_text().split()))
    if positions(args.blind, targets):
        parser.error("Target positions present in replay")
    tracks = positions(args.truth, targets)
    for track in tracks.values():
        track.sort()
    with args.observations.open() as stream:
        print(json.dumps(report(stream, tracks, targets), indent=2, sort_keys=True))
