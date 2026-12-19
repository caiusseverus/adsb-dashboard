#!/usr/bin/env bash
# Isolated Pi replay run card. Invoke with bash; see docs/pi-capacity-test.md.
set -euo pipefail
: "${HARNESS:?pinned public checkout}" "${PY:?absolute path to backend venv python}" \
  "${BEFORE:?baseline checkout}" "${AFTER:?comparison checkout}" \
  "${OUTPUT_ROOT:?existing local directory outside the tested checkouts}"

# Both tested trees must remain clean even when this script is started in one.
# Check physical paths so a symlink to a tested checkout cannot bypass this.
output_root=$(realpath -e -- "$OUTPUT_ROOT")
if [[ ! -d "$output_root" ]]; then
  echo "OUTPUT_ROOT must be a directory." >&2
  exit 1
fi
for checkout in "$BEFORE" "$AFTER"; do
  top=$(git -C "$checkout" rev-parse --show-toplevel)
  top=$(realpath -e -- "$top")
  if [[ "$output_root/" == "$top/"* ]]; then
    echo "OUTPUT_ROOT must be outside both tested checkouts." >&2
    exit 1
  fi
done
# The destinations must be exactly the trees validated above. Appending these
# options keeps them authoritative even if additional replay options were given.
script_dir=$(dirname -- "$(realpath -e -- "${BASH_SOURCE[0]}")")
umask 077
out=$(mktemp -d -- "$output_root/pi-capacity.XXXXXX")
printf 'Private Pi replay output: %s\n' "$out" >&2
watcher=
observer_running() {
  jobs -pr | grep -Fx "$watcher" >/dev/null
}
cleanup() {
  if [[ -n "$watcher" ]]; then
    # Only signal our still-running job and always reap it, even if kill fails.
    if observer_running; then kill -TERM "$watcher" 2>/dev/null || :; fi
    wait "$watcher" || :
  fi
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM
python3 "$script_dir/pi_capacity_watch.py" \
  --output "$out/host.jsonl" --duration "${WATCH_SECONDS:-28800}" \
  --interval "${WATCH_INTERVAL_SECONDS:-5}" &
watcher=$!

# The observer flushes every line. Do not start until the first sample is saved.
ready=0
for ((i=0; i<300; i++)); do
  if ! observer_running; then break; fi
  if grep -q '^{"type":"sample",.*}$' "$out/host.jsonl" 2>/dev/null; then
    ready=1
    break
  fi
  sleep 0.1
done
if (( ! ready )); then
  echo "Host sampler did not become ready; replay not started." >&2
  exit 1
fi

replay_status=0
"$PY" "$HARNESS/tools/configured_radar_replay.py" "$@" \
  --before "$BEFORE" --after "$AFTER" >"$out/replay.json" || replay_status=$?
stop_requested=0
if observer_running && kill -TERM "$watcher" 2>/dev/null; then
  stop_requested=1
fi
observer_status=0
wait "$watcher" || observer_status=$?
watcher=
if (( ! stop_requested || observer_status )); then
  printf 'Host sampler ended early or failed to stop cleanly (exit %s); host measurements are incomplete.\n' "$observer_status" >&2
fi
if (( replay_status )); then
  printf 'Configured replay failed (exit %s); no capacity result.\n' "$replay_status" >&2
  exit "$replay_status"
fi
if (( ! stop_requested || observer_status )); then exit 1; fi

python3 - "$out" <<'PY'
import json
from pathlib import Path
import sys

root = Path(sys.argv[1])
try:
    rows = [json.loads(line) for line in (root / "host.jsonl").read_text().splitlines()]
    if (len(rows) < 4 or rows[0]["type"] != "start" or rows[-1]["type"] != "end"
            or rows[-1]["reason"] != "signal" or rows[-1]["samples"] != len(rows) - 2
            or any(row["type"] != "sample" for row in rows[1:-1])):
        raise ValueError("missing or invalid host sampler footer")
    if not isinstance(json.loads((root / "replay.json").read_text()), dict):
        raise ValueError("invalid JSON replay report")
except (OSError, ValueError, KeyError, TypeError) as exc:
    sys.exit(f"Incomplete capacity logs: {exc}")
PY
