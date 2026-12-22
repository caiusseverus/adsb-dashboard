"""Blind development comparison on the same receiver bins as the strict v2 gate."""
import argparse
from collections import Counter, defaultdict
import filecmp
import json
import math
import statistics
from pathlib import Path

from localise_holdout_seal import CALIBRATION
from localise_joint import joint_window, options
from localise_site_audit import rolling, outcome
from localise_snapshot import WINDOW_US
from localise_support import decide
from localise_truth_audit import tracks_from, split


def load(folder, root, counts):
    original = root / (folder.name+"-original.ndjson")
    if not filecmp.cmp(original, root / (folder.name+"-changed.ndjson"), shallow=False):
        raise ValueError("Hidden truth changed candidate observations")
    targets = set(map(int, (folder/"targets").read_text().split()))
    bins = defaultdict(list)
    with original.open() as stream, (folder/"blind.ndjson").open() as baseline:
        for line in baseline:
            for event in json.loads(line)["events"]:
                if event["icao"] not in targets:
                    continue
                record = json.loads(next(stream))
                if record["strict"] != event:
                    raise ValueError(f"Strict replay drift at {event['seq']}")
                bins[event["icao"], int(event["centroid_us"]//WINDOW_US)].append(record)
                counts["bursts"] += 1
                counts["multiple_rays"] += len(record["rays"]) > 1
                if not event["usable"]:
                    label = "single" if event["replies"] == 1 else "multiple"
                    counts[label+"_with_beam"] += bool(record["rays"])
                    candidates = options(record, True)
                    counts[label+"_eligible"] += bool(candidates)
                    counts[label+"_ambiguous"] += len(candidates) >= 2
        if next(stream, None) is not None:
            raise ValueError("Unexpected extra candidate observations")
    return bins, targets


def solve(folder, root, report):
    bins, targets = load(folder, root, report["evidence"])
    decisions = {e["seq"]: reason for e, reason, _ in decide(folder, "blind", targets, 5)}
    for a, index, fixed in json.loads((folder/"sealed.json").read_text()):
        current = bins[a, index]
        prior = bins.get((a, index-1), [])
        strict = rolling([e["strict"] for e in prior], [e["strict"] for e in current], decisions, fixed)
        results = {"fixed":fixed, "rolling":strict}
        for name, singles in (("multi",False), ("joint",True)):
            anchor = strict["reference_us"]
            if anchor is None:
                anchor = max((r["strict"]["centroid_us"] for r in current if options(r,singles)), default=None)
            if anchor is None:
                results[name] = strict
                report[name+"_selection"]["empty"] += 1
                continue
            result, status = joint_window(prior+current, strict, anchor, singles)
            report[name+"_selection"][status] += 1
            results[name] = result
        yield a, results


def compare(root):
    report = defaultdict(Counter)
    errors = defaultdict(list)
    policy = json.loads((CALIBRATION/"evaluation-v1.json").read_text())["evaluation"]
    for folder in sorted((CALIBRATION.parent/"evaluation-v2").glob("session*")):
        # Materialise all decisions before the scorer opens coordinates.
        sealed = list(solve(folder, root, report))
        tracks = {a: split(rows) for a,rows in tracks_from(folder).items()}
        for a, results in sealed:
            outcomes, distances = {}, {}
            for name, result in results.items():
                status, error = outcome(result, tracks[a], policy)
                outcomes[name] = status
                distances[name] = error
                report[name][status] += 1
                if error is not None:
                    errors[name].append(error)
                if name == "joint" and "assignments" in result:
                    report["strict_sites_"+str(result["strict_count"])][status] += 1
                    report["uses_single" if result["singles"] else "no_single"][status] += 1
                    report["assignments"]["rays"] += len(result["assignments"])
                    report["assignments"]["singles"] += result["singles"]
            for left,right in (("fixed","joint"),("rolling","joint"),("multi","joint"),("rolling","multi")):
                pair = left+"_vs_"+right
                report[pair][outcomes[left]+"/"+outcomes[right]] += 1
                if (distances[left] is not None and distances[right] is not None
                        and results[left]["reference_us"] == results[right]["reference_us"]):
                    errors[pair+"_before"].append(distances[left])
                    errors[pair+"_after"].append(distances[right])
                    report[pair+"_movement"]["improved"] += distances[left] > distances[right]+1
                    report[pair+"_movement"]["worsened"] += distances[right] > distances[left]+1
            report[folder.name][outcomes["joint"]] += 1
    for name, values in errors.items():
        values.sort()
        report[name].update(scorable=len(values), median_m=statistics.median(values), p95_m=values[math.ceil(.95*len(values))-1])
    return report


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("root", type=Path)
    args = parser.parse_args()
    print(json.dumps(compare(args.root), indent=2, sort_keys=True))
