"""Compare sealed replays and evaluate two experimental, truth-blind warnings."""
from collections import Counter, defaultdict, deque
import argparse
import json
from pathlib import Path

from localise_bearing_report import interpolate, positions, report, residual


def warnings(event, history):
    flags = []
    if event.get("jitter_deg") is None or event["jitter_deg"] >= 10:
        flags.append("uncertain_phase")
    # Compare the same target and origin across phase updates. Never select a
    # winning branch from a split using truth or the number of preceding hits.
    for previous in history:
        elapsed = (event["centroid_us"] - previous["centroid_us"]) / 1e6
        if 0 < elapsed <= 4 * event["period_s"]:
            delta = abs((event["bearing_deg"] - previous["bearing_deg"] + 180) % 360 - 180)
            if delta > 45:
                flags.append("inconsistent_bearing")
                break
    history.append(event)
    return flags


def audit(folder, stem, targets, truth):
    if positions(folder / f"{stem}.csv", targets):
        raise ValueError("Position leakage in replay")
    path = folder / f"{stem}.ndjson"
    history = defaultdict(lambda: deque(maxlen=16))
    decisions = []
    with path.open() as stream:
        for line in stream:
            batch = json.loads(line)
            for event in batch["events"]:
                if event["icao"] not in targets or event["reason"] != "used" or not event["usable"]:
                    continue
                key = event["icao"], event["radar_id"], event["origin_generation"]
                decisions.append((event, warnings(event, history[key])))
    tracks = positions(truth, targets)
    for track in tracks.values():
        track.sort()
    with path.open() as stream:
        baseline = report(stream, tracks, targets)
    summaries = defaultdict(Counter)
    paired = {}
    for event, flags in decisions:
        address, radar, time = event["icao"], event["radar_id"], event["centroid_us"]
        point = interpolate(tracks.get(address, []), time)
        error = residual(event, point) if point else None
        if error is None:
            continue
        paired[address, radar, time] = error
        large = abs(error) > 30
        for label in ("all", f"radar/{radar}"):
            row = summaries[label]
            row["scored"] += 1
            row["over_30"] += large
            row["flagged"] += bool(flags)
            row["flagged_over_30"] += bool(flags) and large
            for flag in flags:
                row[flag] += 1
                row[flag + "_over_30"] += large
    if summaries["all"]["scored"] != baseline["counts"].get("scored", 0):
        raise ValueError("Scoring denominator mismatch")
    return summaries, paired


def compare(group, single, address):
    rows = defaultdict(Counter)
    for key in group.keys() | single.keys():
        if key[0] != address or key[1] not in (24, 25):
            continue
        row = rows[key[1]]
        if key not in group or key not in single:
            row["single_only" if key in single else "group_only"] += 1
            continue
        row["matched"] += 1
        row["group_over_30"] += abs(group[key]) > 30
        row["single_over_30"] += abs(single[key]) > 30
        row["shift_over_30"] += abs((group[key] - single[key] + 180) % 360 - 180) > 30
    return rows


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("folder", "targets", "truth"):
        parser.add_argument(name, type=Path)
    args = parser.parse_args()
    targets = set(map(int, args.targets.read_text().split()))
    summary, group = audit(args.folder, "blind", targets, args.truth)
    result = {"group": summary, "individual": []}
    for address in sorted(targets):
        if (args.folder / f"{address}.ndjson").exists():
            rows, single = audit(args.folder, str(address), {address}, args.truth)
            result["individual"].append({"paired": compare(group, single, address),
                                         "scores": rows})
    print(json.dumps(result, indent=2, sort_keys=True))
