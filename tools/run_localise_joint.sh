#!/usr/bin/env bash
# From the repository root, on the already consumed v2 recordings only.
set -euo pipefail
umask 077
out=$(realpath "$1")
mkdir "$out"
base="$PWD/.docs/localise-phase4/evaluation-v2"
export PYTHONPATH=backend:tools GOMAXPROCS=2
export LOCALISE_REPLAY_RADARS="$PWD/work/radar-site-fit/replay/radars.json"
sha256sum -c "$base/evaluation.sha256"
for n in 1 2 3; do
    sha256sum -c "$base/session$n/manifest.sha256"
    for variant in original changed; do
        (cd radar-core && JOINT_INPUT="$base/session$n/$variant" \
            JOINT_OUTPUT="$out/session$n-$variant.ndjson" \
            go test ./cmd/radar-core -count=1 -run '^TestJointReplay$') > "$out/$n-$variant.log" 2>&1
    done
    cmp "$out/session$n-original.ndjson" "$out/session$n-changed.ndjson"
done
backend/.venv/bin/python tools/localise_joint_report.py "$out" > "$out/matched.json"
backend/.venv/bin/python tools/localise_joint_arrivals.py "$out" > "$out/arrivals.json"
