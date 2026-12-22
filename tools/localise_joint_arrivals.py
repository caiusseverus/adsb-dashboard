"""Causal rolling joint replay. Compare last eligible updates on identical bins."""
import argparse
from collections import Counter, defaultdict
import json
from pathlib import Path

from localise_holdout_seal import CALIBRATION, digest
from localise_joint import joint_window, options
from localise_joint_report import load
from localise_site_audit import outcome
from localise_snapshot import snapshot, WINDOW_US
from localise_support import decide
from localise_truth_audit import tracks_from, split


class RollingJoint:
    """One target, one receiver epoch. Reset on epoch or target change."""
    def __init__(self):
        self.records = []
        self.latest = -1
        self.address = None
        self.last_seq = 0
        self.cached = None
        self.overflow_until = -1

    def push(self, record, decisions):
        event = record["strict"]
        if self.address is not None and self.address != event["icao"]:
            raise ValueError("Mixed targets")
        if event["seq"] <= self.last_seq:
            raise ValueError("Out of order stream")
        self.last_seq = event["seq"]
        self.address = event["icao"]
        now = event["centroid_us"]
        if not event["usable"] and not options(record, True):
            return {}
        self.latest = max(self.latest, now)
        self.records = [r for r in self.records
                        if self.latest-r["strict"]["centroid_us"] <= WINDOW_US]
        if self.latest-now > WINDOW_US:
            return {}
        if len(self.records) >= 128:
            self.records.clear()
            self.overflow_until = self.latest+WINDOW_US
        self.records.append(record)
        if now < self.latest or now <= self.overflow_until:
            return {}
        strict = [r["strict"] for r in self.records if r["strict"]["usable"]]
        key = tuple(e["seq"] for e in strict)
        if not self.cached or key != self.cached[0]:
            self.cached = key, snapshot(strict, now, decisions)
        baseline = self.cached[1]
        updates = {}
        if event["seq"] in baseline["inputs"]:
            updates["rolling"] = baseline
        for name, singles in (("multi", False), ("joint", True)):
            if not event["usable"] and not options(record, singles):
                continue
            result, _ = joint_window(self.records, baseline, now, singles)
            # A rejected arrival cannot republish or erase an earlier fix.
            if event["seq"] in result["inputs"]:
                updates[name] = result
        return updates


def replay_session(folder, root, report):
    bins, targets = load(folder, root, report["evidence"])
    support = {e["seq"]: status for e, status, _ in decide(folder, "blind", targets, 5)}
    engines = defaultdict(RollingJoint)
    latest = {key: {} for key in bins}
    for record in sorted((r for group in bins.values() for r in group),
                         key=lambda r:r["strict"]["seq"]):
        e = record["strict"]
        key = e["icao"], int(e["centroid_us"] // WINDOW_US)
        for mode, result in engines[key[0]].push(record, support).items():
            latest[key][mode] = result
            report["arrivals_"+mode][result["reason"]] += 1
    return latest


def compare_arrivals(root):
    report, errors = defaultdict(Counter), defaultdict(list)
    policy = json.loads((CALIBRATION / "evaluation-v1.json").read_text())["evaluation"]
    for folder in sorted((CALIBRATION.parent/"evaluation-v2").glob("session*")):
        sealed = replay_session(folder, root, report)
        report["decision_hashes"][folder.name] = digest(sorted(sealed.items()))
        tracks = {a:split(rows) for a,rows in tracks_from(folder).items()}
        for (a, _), results in sealed.items():
            states = {}
            for mode in ("rolling", "multi", "joint"):
                result = results.get(mode, {})
                status, error = outcome(result, tracks[a], policy)
                states[mode] = status
                report[mode][status] += 1
                if error is not None:
                    errors[mode].append(error)
                if mode == "joint" and "assignments" in result:
                    report["strict_sites_"+str(result["strict_count"])][status] += 1
                    report["with_single" if result["singles"] else "without_single"][status] += 1
            for mode in ("rolling", "multi"):
                report[mode+"_vs_joint"][states[mode]+"/"+states["joint"]] += 1
            report[folder.name][states["joint"]] += 1
    for mode, values in errors.items():
        values.sort()
        report[mode]["median_m"] = values[len(values)//2]
        report[mode]["p95_m"] = values[(95*len(values)-1)//100]
    return report


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("root", type=Path)
    print(json.dumps(compare_arrivals(parser.parse_args().root), indent=2, sort_keys=True))
