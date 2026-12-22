#!/usr/bin/env bash
# Run after this session's read-only Beast capture has closed.
set -euo pipefail
umask 077
d=$(realpath "$1")
sha256sum -c .docs/localise-phase4/calibration/freeze.sha256 >/dev/null
export PYTHONPATH=backend:tools
backend/.venv/bin/python tools/localise_holdout_decode.py "$d"
for variant in original changed; do
    (cd radar-core && LOCALISE_HOLDOUT="$d/$variant" LOCALISE_REPLAY_RADARS="$PWD/../work/radar-site-fit/replay/radars.json" go test ./cmd/radar-core -count=1 -run '^TestHeldoutObservationReplay$' -v) | tee "$d/$variant/go.log"
done
ln "$d/original/blind.ndjson" "$d/blind.ndjson"
sha256sum "$d"/{raw.beast,index.ndjson,blind.csv,targets,truth-quality.csv,blind.ndjson} "$d"/{original,changed}/blind.{csv,ndjson} > "$d/manifest.sha256"
