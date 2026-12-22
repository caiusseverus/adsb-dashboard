"""Re-estimate two-site scales using consumed v1 sessions only."""
from collections import defaultdict
from pathlib import Path
import json
import statistics

from localise_calibrate import scale
from localise_ellipse import ellipse_radius
from localise_holdout_score import qualified
from localise_holdout_seal import CALIBRATION
from localise_truth_audit import tracks_from, split


def compare(rows, previous, new):
    return dict(n=len(rows), targets=len({r[1] for r in rows}),
                old_covered=sum(r[2] <= previous for r in rows),
                new_covered=sum(r[2] <= new for r in rows),
                new_scale=new, median_major_m=statistics.median(r[3]*new for r in rows))


def recalibrate(previous_root):
    policy = json.loads((CALIBRATION / "evaluation-v1.json").read_text())
    old = json.loads((CALIBRATION / "model.json").read_text())
    model = dict(version=old["version"], revision="two-site-v2", scales=old["scales"].copy(), development={})
    classes = defaultdict(list)
    for folder in sorted(previous_root.glob("session*")):
        tracks = {a:split(rows) for a, rows in tracks_from(folder).items()}
        for a, _, fix in json.loads((folder / "sealed.json").read_text()):
            if "ellipse" not in fix or len(fix["inputs"]) != 2:
                continue
            truth, _ = qualified(*tracks[a], fix["reference_us"], policy["evaluation"])
            if truth is None:
                continue
            e = fix["ellipse"]
            key = e["group"]
            factor = old["scales"][key]
            radius = ellipse_radius(e, fix["point"], truth)
            classes[key].append((folder.name, a, radius*factor, e["major_m"]/factor))
    for key in ("two_compact", "two_elongated"):
        rows = classes[key]
        previous = old["scales"][key]
        limits = policy["model"]
        if (len(rows) < limits["calibration_min_fixes"]
                or len({r[1] for r in rows}) < limits["calibration_min_targets"]
                or len({r[0] for r in rows}) < limits["calibration_min_sessions"]):
            raise ValueError("Insufficient calibration support")
        fitted = scale(rows)
        stats = compare(rows, previous, fitted)
        stats["transfer"] = {}
        for name in sorted({r[0] for r in rows}):
            other = [r for r in rows if r[0] != name]
            sample = [r for r in rows if r[0] == name]
            stats["transfer"][name] = compare(sample, previous, scale(other))
        model["development"][key] = stats
        # Keep the existing scale unless transfer moves aggregate coverage
        # closer to the target and never increases a session's shortfall.
        target = policy["gates"]["each_stratum"]["coverage_target"]
        transfer = list(stats["transfer"].values())
        old_error = abs(sum(r["old_covered"] for r in transfer) / len(rows) - target)
        new_error = abs(sum(r["new_covered"] for r in transfer) / len(rows) - target)
        adopt = new_error < old_error and all(
            min(target, r["new_covered"]/r["n"]) >= min(target, r["old_covered"]/r["n"])
            for r in transfer)
        stats["adopted"] = adopt
        if adopt:
            model["scales"][key] = fitted
    return model


if __name__ == "__main__":
    print(json.dumps(recalibrate(CALIBRATION.parent / "evaluation-v1"), indent=2, sort_keys=True))
