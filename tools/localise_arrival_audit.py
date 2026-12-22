"""One raw snapshot per usable arrival, including arrivals rejected by later site gates."""
from collections import defaultdict, Counter
from pathlib import Path
import json

from localise_site_audit import outcome
from localise_snapshot import snapshot, WINDOW_US
from localise_support import decide
from localise_truth_audit import tracks_from, split
from localise_holdout_seal import CALIBRATION


def arrival(history, event, evidence):
    """Only events already seen can contribute. Don't move reference clock backwards."""
    newest = max(event["centroid_us"], history[-1]["centroid_us"] if history else 0)
    history[:] = sorted((e for e in [*history, event] if newest-e["centroid_us"] <= WINDOW_US),
                        key=lambda e: (e["centroid_us"], e["seq"]))
    if newest != event["centroid_us"]:
        return None
    result = snapshot(history, newest, evidence)
    if event["seq"] not in result["inputs"]:
        return None
    return result


def run(folder, totals):
    targets = set(map(int, (folder/"targets").read_text().split()))
    evidence = {e["seq"]: reason for e, reason, _ in decide(folder, "blind", targets, 5)}
    history, sealed = defaultdict(list), []
    with (folder/"blind.ndjson").open() as stream:
        for line in stream:
            for e in json.loads(line)["events"]:
                if not e["usable"] or e["reason"] != "used" or e["icao"] not in targets:
                    continue
                address = e["icao"]
                result = arrival(history[address], e, evidence)
                if result is not None:
                    sealed.append((address, int(e["centroid_us"] // WINDOW_US), result))
                else:
                    totals["events"]["not_new_input"] += 1
    tracks = {a:split(rows) for a, rows in tracks_from(folder).items()}
    policy = json.loads((CALIBRATION/"evaluation-v1.json").read_text())["evaluation"]
    latest = {}
    for a, i, result in sealed:
        status, _ = outcome(result, tracks[a], policy)
        totals["events"][status] += 1
        totals["sites_"+str(len(result["inputs"]))][status] += 1
        latest[a,i] = result
    for a, i, old in json.loads((folder/"sealed.json").read_text()):
        before, _ = outcome(old, tracks[a], policy)
        after, _ = outcome(latest.get((a,i), {}), tracks[a], policy)
        totals["last_update_per_bin"][after] += 1
        totals["paired"][before+"/"+after] += 1


if __name__ == "__main__":
    totals = defaultdict(Counter)
    for folder in sorted((CALIBRATION.parent/"evaluation-v2").glob("session*")):
        run(folder, totals)
    print(json.dumps(totals, indent=2, sort_keys=True))
