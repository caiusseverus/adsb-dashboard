#!/usr/bin/env bash
# New calibration intervals only. Never point this at an evaluation recording.
set -eu
umask 077
out=$(realpath "$1")
mkdir "$out"
cat .docs/localise-phase4/cross/*/targets .docs/localise-phase2/private/night/group.txt > "$out/excluded"
for name in cap1 cap2; do
    d="$out/$name"
    mkdir "$d"
    awk -F, '$3 >= 1800000000 {exit} $3 >= 1200000000' "work/radar-site-fit/offline/$name/replay.csv" > "$d/truth.csv"
    python3 - "$d" <<'PY'
import csv, hashlib, sys
from pathlib import Path
d = Path(sys.argv[1])
excluded = set((d.parent / "excluded").read_text().split())
heard, positioned = set(), set()
with (d / "truth.csv").open() as stream:
    for kind, _, _, _, address, *_ in csv.reader(stream):
        (positioned if kind == "p" else heard).add(address)
pool = (heard & positioned) - excluded
targets = sorted(pool, key=lambda a: hashlib.sha256(("stage44:" + a).encode()).digest())[:len(pool)//5]
assert targets
(d / "targets").write_text("\n".join(targets) + "\n")
with (d.parent / "excluded").open("a") as dest:
    dest.write((d / "targets").read_text())
PY
    awk -F, 'NR==FNR {a[$1]=1;next} !($1=="p" && $5 in a)' "$d/targets" "$d/truth.csv" > "$d/blind.csv"
    (cd radar-core && LOCALISE_REPLAY_CSV="$d/blind.csv" LOCALISE_REPLAY_RADARS="$PWD/../work/radar-site-fit/replay/radars.json" LOCALISE_TEST_NDJSON="$d/blind.ndjson" go test ./cmd/radar-core -run '^TestObservationPairedReplay$' -count=1)
    sha256sum "$d"/{truth.csv,targets,blind.csv,blind.ndjson} >> "$out/manifest.sha256"
done
