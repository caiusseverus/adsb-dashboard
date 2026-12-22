#!/usr/bin/env bash
set -euo pipefail
umask 077
d=$(realpath "$1")
export PYTHONPATH=backend:tools
backend/.venv/bin/python tools/localise_repeat.py prepare "$d"
for variant in original changed; do
    (cd radar-core && LOCALISE_HOLDOUT="$d/$variant" LOCALISE_REPLAY_RADARS="$PWD/../work/radar-site-fit/replay/radars.json" go test ./cmd/radar-core -count=1 -run '^TestHeldoutObservationReplay$' -v) > "$d/$variant/go.log" 2>&1
    tail -4 "$d/$variant/go.log"
done
ln "$d/original/blind.ndjson" "$d/blind.ndjson"
sha256sum "$d"/{raw.beast,index.ndjson,blind.csv,targets,truth-quality.csv,causal.csv,blind.ndjson,capture.json} "$d"/{original,changed}/blind.{csv,ndjson} > "$d/manifest.sha256"
backend/.venv/bin/python tools/localise_repeat.py seal "$d"
