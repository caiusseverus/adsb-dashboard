"""Stage 4 development replay only. Run with PYTHONPATH=backend:tools."""
from bisect import bisect_left
from collections import Counter, defaultdict
from itertools import combinations
from pathlib import Path
import argparse
import json
import math

import numpy as np

from radar.localise_observations import _group_sites
from localise_bearing_report import positions, interpolate, residual, report


def plane(event):
    lat, lon, angle = np.radians([event["lat"], event["lon"], event["bearing_deg"]])
    east = np.array([-math.sin(lon), math.cos(lon), 0])
    origin = np.array([math.cos(lat)*math.cos(lon), math.cos(lat)*math.sin(lon), math.sin(lat)])
    north = np.cross(origin, east)
    direction = north * math.cos(angle) + east * math.sin(angle)
    return origin, direction, np.cross(origin, direction)


def crossing(first, second):
    a, u, n = plane(first)
    b, v, m = plane(second)
    line = np.cross(n, m)
    length = np.linalg.norm(line)
    if length < math.sin(math.radians(20)):
        return None
    point = line / length
    if point @ a < 0:
        point = -point
    if point @ b <= 0 or point @ u <= 0 or point @ v <= 0:
        return None
    x, y, z = point
    return math.degrees(math.atan2(z, math.hypot(x, y))), math.degrees(math.atan2(y, x))


def separation(a, b):
    return abs((a - b + 180) % 360 - 180)


def agreement(event, previous, sites, window):
    latest = {}
    for other in previous:
        if other["icao"] != event["icao"] or other["code"] == event["code"] or other["radar_id"] == 25:
            continue
        site = sites[other["radar_id"]]
        if site == sites[event["radar_id"]] or other.get("jitter_deg", 99) >= 10:
            continue
        if site not in latest or other["centroid_us"] > latest[site]["centroid_us"]:
            latest[site] = other
    votes = []
    for a, b in combinations(latest.values(), 2):
        if a["code"] == b["code"]:
            continue
        point = crossing(a, b)
        if point is None:
            continue
        error = residual(event, point)
        if error is None:
            continue
        lat, lon = map(math.radians, point)
        origin = plane(event)[0]
        unit = [math.cos(lat)*math.cos(lon), math.cos(lat)*math.sin(lon), math.sin(lat)]
        distance = 6371000 * math.acos(np.clip(origin @ unit, -1, 1))
        if distance <= 400 * window:
            continue
        movement = math.degrees(math.asin(400 * window / distance))
        if movement > 10 or 12 + movement < abs(error) < 45:
            return "ambiguous"
        votes.append(abs(error) <= 12 + movement)
    if not votes:
        return "no_crossing"
    if all(votes):
        return "agree"
    return "conflict" if not any(votes) else "ambiguous"


def phase_support(event, previous, tracks):
    latest = {}
    for ref in previous:
        address = ref["icao"]
        if address == event["icao"] or ref["radar_id"] != 25 or ref["origin_generation"] != event["origin_generation"]:
            continue
        track = tracks.get(address, [])
        time = ref["centroid_us"]
        index = bisect_left(track, (time,))
        if index >= len(track) or track[index][0] > event["centroid_us"]:
            continue
        point = interpolate(track, time)
        if point is None:
            continue
        angle = event["phase_offset_deg"] + 360 * (time - event["phase_epoch_us"]) / (event["effective_period_s"] * 1e6)
        error = residual(dict(event, bearing_deg=angle), point)
        if error is not None and (address not in latest or time > latest[address][0]):
            latest[address] = time, abs(error)
    errors = [value for _, value in latest.values()]
    if any(value > 15 for value in errors):
        return "contradicted"
    if sum(value <= 6 for value in errors) < 2:
        return "insufficient"
    return "supported"


def decide(folder, stem, targets, window):
    blind = folder / f"{stem}.csv"
    if positions(blind, targets):
        raise ValueError("Target position present")
    path = folder / f"{stem}.ndjson"
    with path.open() as stream:
        report(stream, {}, targets)  # validate session, epoch, loss and sequence
    with path.open() as stream:
        events = [e for line in stream for e in json.loads(line)["events"]
                  if e["reason"] == "used" and e["usable"]]
    tracks = positions(blind, {e["icao"] for e in events} - targets)
    for track in tracks.values():
        track.sort()
    origins, history, decisions = {}, [], []
    for event in events:
        radar, time = event["radar_id"], event["centroid_us"]
        origins[radar] = event["lat"], event["lon"]
        history = [e for e in history if time - e["centroid_us"] <= 16e6]
        if event["icao"] in targets and radar in (24, 25):
            prior = [e for e in history if 0 < time - e["centroid_us"] <= (window if radar == 24 else 16) * 1e6]
            if radar == 24:
                result = agreement(event, prior, _group_sites(origins, {}), window)
                split = any(e["icao"] == event["icao"] and e["radar_id"] == 24
                            and e["origin_generation"] == event["origin_generation"]
                            and 0 < time - e["centroid_us"] <= 16e6
                            and separation(e["bearing_deg"], event["bearing_deg"]) > 45 for e in history)
            else:
                result, split = phase_support(event, prior, tracks), False
            decisions.append((event, result, split))
        history.append(event)
    return decisions


def score(decisions, truth):
    tracks = positions(truth, {e["icao"] for e, _, _ in decisions})
    for track in tracks.values():
        track.sort()
    rows = defaultdict(lambda: defaultdict(Counter))
    for event, result, split in decisions:
        point = interpolate(tracks[event["icao"]], event["centroid_us"])
        error = residual(event, point) if point else None
        label = "unscorable" if error is None else "over_30" if abs(error) > 30 else "within_30"
        rows[str(event["radar_id"])][result][label] += 1
        if split:
            rows["24_split"][result][label] += 1
    return rows


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    for arg in ("folder", "targets", "truth"):
        parser.add_argument(arg, type=Path)
    args = parser.parse_args()
    targets = set(map(int, args.targets.read_text().split()))
    output = {}
    for window in (5, 10):
        group = decide(args.folder, "blind", targets, window)
        singles = [row for a in sorted(targets) for row in decide(args.folder, str(a), {a}, window)]
        output[window] = {"group": score(group, args.truth), "individual": score(singles, args.truth)}
    print(json.dumps(output, indent=2, sort_keys=True))
