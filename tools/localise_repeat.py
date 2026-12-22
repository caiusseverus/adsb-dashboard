"""Repeat the frozen gate with a new disjoint cohort and revised scale artefact."""
import argparse
import csv
import json
import os
from pathlib import Path
import subprocess

from localise_holdout_decode import prepare
from localise_holdout_seal import CALIBRATION, canonical, digest, replay
from localise_holdout_score import score
from localise_truth_audit import raw_positions, recover, tracks_from

V2 = CALIBRATION.parent / "calibration-v2"


def verify(path):
    subprocess.run(["sha256sum", "-c", str(path)], check=True, stdout=subprocess.DEVNULL)


def prepare_session(folder):
    excluded = set(map(int, (V2 / "excluded").read_text().split()))
    prepare(folder, int(folder.name[-1]), excluded)
    tracks = tracks_from(folder)
    frames = raw_positions(folder, set(tracks))
    extra = []
    for a, rows in tracks.items():
        known = {p[0] for p in rows}
        if not known.issubset({p[0] for p in frames[a]}):
            raise ValueError("Mismatched clocks")
        for time, *row in recover(frames[a], known):
            extra.append((time, a, *row))
    original = folder / "truth-quality.csv"
    original.rename(folder / "causal.csv")
    rows = [(r[0], a, *r[1:]) for a, track in tracks.items() for r in track]
    with original.open("x") as stream:
        csv.writer(stream).writerows(sorted(rows + extra, key=lambda r: (r[0], r[1])))
    print("Additional direct points", len(extra))


def seal_session(folder):
    verify(folder / "manifest.sha256")
    targets = set(map(int, (folder / "targets").read_text().split()))
    if targets.intersection(map(int, (V2 / "excluded").read_text().split())):
        raise ValueError("Repeated target")
    model = json.loads((V2 / "model.json").read_text())
    original, estimates = replay(folder, "original", targets, model)
    changed, altered = replay(folder, "changed", targets, model)
    summary = dict(observations_equal=original == changed,
                   estimates_equal=digest(estimates) == digest(altered),
                   normalized_sha256=original, decisions_sha256=digest(estimates),
                   model=digest(model), attempts=len(estimates))
    with (folder / "sealed.json").open("x") as stream:
        stream.write(canonical(estimates))
    with (folder / "parity.json").open("x") as stream:
        json.dump(summary, stream, indent=2)
    print(summary)


def evaluate(root):
    model = json.loads((V2 / "model.json").read_text())
    for n in (1, 2, 3):
        folder = root / f"session{n}"
        if json.loads((folder / "parity.json").read_text())["model"] != digest(model):
            raise ValueError("Different calibration")
    report = score(root)
    report["revision"] = model["revision"]
    print(json.dumps(report, sort_keys=True, indent=2, allow_nan=False))


if __name__ == "__main__":
    os.umask(0o077)
    commands = dict(prepare=prepare_session, seal=seal_session, score=evaluate)
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=commands)
    parser.add_argument("folder", type=Path)
    args = parser.parse_args()
    verify(CALIBRATION / "freeze.sha256")
    verify(V2 / "freeze.sha256")
    commands[args.action](args.folder)
