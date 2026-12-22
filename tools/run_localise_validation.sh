#!/usr/bin/env bash
# Run from repository root. Private, exclusive work directories.
set -eu
umask 077
out=$(realpath "$1")
mkdir "$out"
for name in localise-night-20261216-023111 cap1 cap2; do
    d="$out/$name"
    mkdir "$d"
    awk -F, '$3 >= 600000000 {exit} {print}' "work/radar-site-fit/offline/$name/replay.csv" > "$d/truth.csv"
    python3 - "$d" <<'PY'
from collections import Counter
from pathlib import Path
import csv, sys
folder = Path(sys.argv[1])
counts = {code: Counter() for code in ("44", "3")}
positioned = set()
with (folder / "truth.csv").open() as stream:
    for kind, _, _, code, address, *_ in csv.reader(stream):
        if kind == "p":
            positioned.add(address)
        elif code in counts:
            counts[code][address] += 1
targets = set()
for counter in counts.values():
    ranked = sorted(positioned & counter.keys(), key=lambda a: (-counter[a], int(a)))
    targets.update(ranked[:min(15, max(1, len(ranked)//5))])
(folder / "targets").write_text("".join(a + "\n" for a in sorted(targets)))
PY
    awk -F, 'NR==FNR {a[$1]=1;next} !($1=="p" && $5 in a)' "$d/targets" "$d/truth.csv" > "$d/blind.csv"
    (cd radar-core && LOCALISE_REPLAY_CSV="$d/blind.csv" LOCALISE_REPLAY_RADARS="$PWD/../work/radar-site-fit/replay/radars.json" LOCALISE_TEST_NDJSON="$d/blind.ndjson" go test ./cmd/radar-core -run '^TestObservationPairedReplay$' -count=1)
    sha256sum "$d"/{truth.csv,targets,blind.csv,blind.ndjson} >> "$out/manifest.sha256"
done
