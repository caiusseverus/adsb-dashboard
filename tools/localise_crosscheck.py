"""Score sealed Stage 4 support decisions on each replay separately."""
from pathlib import Path
import argparse
import json

from localise_support import decide, score


def validate(folder):
    targets = set(map(int, (folder / "targets").read_text().split()))
    decisions = decide(folder, "blind", targets, 5)
    counts = score(decisions, folder / "truth.csv")
    return {"targets": len(targets), "scores": counts,
            "flights": {radar: len({e["icao"] for e, _, _ in decisions if e["radar_id"] == radar})
                        for radar in (24, 25)}}


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("root", type=Path)
    args = parser.parse_args()
    print(json.dumps({d.name: validate(d) for d in sorted(args.root.iterdir()) if d.is_dir()},
                     sort_keys=True, indent=2))
