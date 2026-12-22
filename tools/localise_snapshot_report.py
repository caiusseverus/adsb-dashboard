"""Compare gated and ungated snapshots on the same five-second attempt grid."""
import argparse
from collections import Counter, defaultdict
import json
from pathlib import Path

from localise_bearing_report import interpolate, positions
from localise_snapshot import WINDOW_US, distance_m, snapshot
from localise_support import decide


def attempts(folder):
    targets = set(map(int, (folder / "targets").read_text().split()))
    evidence = {e["seq"]: status for e, status, _ in decide(folder, "blind", targets, 5)}
    windows = defaultdict(list)
    with (folder / "blind.ndjson").open() as stream:
        for line in stream:
            for e in json.loads(line)["events"]:
                if e["icao"] in targets:
                    windows[e["icao"], int(e["centroid_us"] // WINDOW_US)].append(e)
    return [(a, snapshot(events, (index + 1)*WINDOW_US, evidence, baseline=True),
             snapshot(events, (index + 1)*WINDOW_US, evidence))
            for (a, index), events in windows.items()]


def evaluate(folder):
    sealed = attempts(folder)
    tracks = positions(folder / "truth.csv", {a for a, _, _ in sealed})
    for track in tracks.values():
        track.sort()
    counts = defaultdict(Counter)
    for address, before, after in sealed:
        outcomes = []
        for name, result in (("baseline", before), ("gated", after)):
            counts[name][result["reason"]] += 1
            if name == "gated":
                counts["exclusions"].update(result["excluded"].values())
            if "point" not in result:
                outcomes.append("no_fix")
                continue
            truth = interpolate(tracks[address], result["reference_us"])
            if truth is None:
                outcomes.append("unknown")
                counts[name]["unscorable"] += 1
            else:
                large = distance_m(result["point"], truth) > 50000
                counts[name]["over_50km"] += large
                outcomes.append("large" if large else "within")
        counts["paired"]["/".join(outcomes)] += 1
        if outcomes[1] == "large" and outcomes[0] != "large":
            counts["new_large"][before["reason"]] += 1
            counts["new_large"].update(v for v in after["excluded"].values()
                                       if v.startswith(("phase_", "agreement_")))
    return {"attempts": len(sealed), **counts}


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("root", type=Path)
    args = parser.parse_args()
    print(json.dumps({d.name: evaluate(d) for d in sorted(args.root.iterdir()) if d.is_dir()},
                     sort_keys=True, indent=2))
