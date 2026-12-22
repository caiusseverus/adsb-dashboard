"""Seal offline decisions before opening any target quality or truth sidecar."""
from collections import defaultdict
from pathlib import Path
from tempfile import TemporaryDirectory
import argparse
import hashlib
import json
import os
import subprocess

from localise_ellipse import estimate
from localise_snapshot import WINDOW_US
from localise_support import decide

CALIBRATION = Path(".docs/localise-phase4/calibration")


def canonical(value):
    return json.dumps(value, sort_keys=True, allow_nan=False, separators=(",", ":"))


def digest(value):
    return hashlib.sha256(canonical(value).encode()).hexdigest()


def replay(folder, variant, targets, model):
    with TemporaryDirectory() as tmp:
        work = Path(tmp)
        (work / "blind.csv").symlink_to((folder / "blind.csv").resolve())
        path = folder / variant / "blind.ndjson"
        (work / "blind.ndjson").symlink_to(path.resolve())
        decisions = {e["seq"]: status for e, status, _ in decide(work, "blind", targets, 5)}
    observations, windows = [], defaultdict(list)
    with path.open() as stream:
        for line in stream:
            batch = json.loads(line)
            for event in batch["events"]:
                semantic = {k: v for k, v in event.items() if k not in ("seq", "burst_id")}
                observations.append(digest(semantic))
                if event["icao"] in targets:
                    windows[event["icao"], int(event["centroid_us"] // WINDOW_US)].append(event)
    estimates = []
    for (address, index), events in sorted(windows.items()):
        result = estimate(events, (index+1)*WINDOW_US, decisions, model)
        estimates.append([address, index, result])
    return digest(sorted(observations)), estimates


def seal(folder):
    subprocess.run(["sha256sum", "-c", str(CALIBRATION / "freeze.sha256")], check=True,
                   stdout=subprocess.DEVNULL)
    subprocess.run(["sha256sum", "-c", str(folder / "manifest.sha256")], check=True,
                   stdout=subprocess.DEVNULL)
    model = json.loads((CALIBRATION / "model.json").read_text())
    targets = set(map(int, (folder / "targets").read_text().split()))
    original, results = replay(folder, "original", targets, model)
    changed, alternate = replay(folder, "changed", targets, model)
    summary = dict(observations_equal=original == changed,
                   estimates_equal=digest(results) == digest(alternate),
                   normalized_sha256=original, decisions_sha256=digest(results),
                   attempts=len(results))
    with (folder / "sealed.json").open("x") as stream:
        stream.write(canonical(results))
    with (folder / "parity.json").open("x") as stream:
        json.dump(summary, stream, indent=2)
    print(folder.name, summary)


if __name__ == "__main__":
    os.umask(0o077)
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("folder", type=Path)
    seal(parser.parse_args().folder)
