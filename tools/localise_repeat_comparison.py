"""Post-gate diagnostics. Hold the decisions fixed when comparing scorer inputs."""
from collections import Counter, defaultdict
import csv
import json
from pathlib import Path
import sys

from localise_ellipse import ellipse_radius
from localise_holdout_score import qualified
from localise_repeat import CALIBRATION, V2
from localise_truth_audit import tracks_from, split


def comparison(root):
    policy = json.loads((CALIBRATION / "evaluation-v1.json").read_text())["evaluation"]
    old = json.loads((CALIBRATION / "model.json").read_text())
    revised = json.loads((V2 / "model.json").read_text())
    totals, sessions = Counter(), {}
    geometry = defaultdict(Counter)
    for folder in sorted(root.glob("session*")):
        causal = defaultdict(list)
        with (folder / "causal.csv").open() as source:
            for t, a, y, x, nic, nac, _ in csv.reader(source):
                causal[int(a)].append((float(t), float(y), float(x), int(nic), int(nac), None))
        tracks = tracks_from(folder)
        original = {a: split(points) for a, points in causal.items()}
        augmented = {a: split(points) for a, points in tracks.items()}
        counts = Counter(added_points=sum(map(len, tracks.values())) - sum(map(len, causal.values())))
        for address, _, result in json.loads((folder / "sealed.json").read_text()):
            if "point" not in result:
                continue
            time = result["reference_us"]
            _, before = qualified(*original[address], time, policy)
            point, after = qualified(*augmented[address], time, policy)
            counts["before_" + before] += 1
            counts["after_" + after] += 1
            if before != after:
                counts[before + "_to_" + after] += 1
            if point is None or "ellipse" not in result:
                continue
            ellipse = result["ellipse"]
            group = ellipse["group"]
            radius = ellipse_radius(ellipse, result["point"], point)
            geometry[group]["n"] += 1
            geometry[group]["old_covered"] += radius * revised["scales"][group] <= old["scales"][group]
            geometry[group]["new_covered"] += radius <= 1
        sessions[folder.name] = counts
        totals.update(counts)
    return {"geometry": geometry, "sessions": sessions, "total": totals}


if __name__ == "__main__":
    print(json.dumps(comparison(Path(sys.argv[1])), indent=2, sort_keys=True))
