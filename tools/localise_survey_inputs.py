"""Freeze session cohorts before any blind replay. Only the sampler reads position presence."""
import argparse
import hashlib
from collections import Counter
from pathlib import Path


def prepare_cohorts(replay, output, quiet):
    replies = Counter()
    positions = set()
    with replay.open() as source:
        for line in source:
            kind, _, _, _, address, _ = line.split(",", 5)
            if kind == "p":
                positions.add(int(address))
            elif kind == "r":
                replies[int(address)] += 1
    positioned = sorted(positions.intersection(replies))
    unknown = sorted(replies.keys() - positions)
    if quiet:
        # Use a well-observed sentinel to compare the same aircraft across workloads.
        ordered = sorted(positioned, key=lambda x: (-replies[x], x))
        cohorts = {"single": ordered[:1], "group": ordered[:5]}
    else:
        sample = [x for x in positioned if int(hashlib.sha256(str(x).encode()).hexdigest(), 16) % 10 == 0]
        cohorts = {"sample": sample}
    cohorts["unpositioned"] = unknown
    output.mkdir(mode=0o700, parents=True, exist_ok=False)
    for name, ids in cohorts.items():
        print(name, len(ids), sum(replies[x] for x in ids))
        (output / (name + ".txt")).write_text("".join(f"{x}\n" for x in ids))
    # Never-positioned targets are also excluded from the reference engine.
    for name in list(cohorts)[:-1]:
        ids = sorted(unknown + cohorts[name])
        (output / (name + "-all.txt")).write_text("".join(f"{x}\n" for x in ids))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("replay", type=Path)
    parser.add_argument("output", type=Path)
    parser.add_argument("--quiet", action="store_true")
    args = parser.parse_args()
    prepare_cohorts(args.replay, args.output, args.quiet)
