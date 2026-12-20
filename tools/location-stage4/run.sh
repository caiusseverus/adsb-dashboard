#!/usr/bin/env bash
set -euo pipefail
out=$(realpath "${1:?Supply a private snapshot directory}")
cd "$(dirname "$0")"
umask 077
export PYTHONPATH=../../backend OPENBLAS_NUM_THREADS=1
py=../../backend/.venv/bin/python
sha256sum -c recipe.sha256
(cd "$out" && sha256sum -c inputs.sha256)
"$py" -m pytest -q test_stage4.py
tmp=$(mktemp -d)
trap 'rm -f "$tmp/fits.json" "$tmp/saved.json" "$tmp/predictions.jsonl"; rmdir "$tmp"' EXIT
cp "$out/fits.json" "$tmp/"
"$py" predict.py "$tmp"
if test -f "$out/predictions.sha256"; then
    (cd "$tmp" && sha256sum -c "$out/predictions.sha256")
fi
cp "$out/saved.json" "$tmp/"
"$py" verify.py "$tmp"
cp "$tmp/predictions.jsonl" "$out/"
if ! test -f "$out/predictions.sha256"; then
    (cd "$out" && sha256sum predictions.jsonl > predictions.sha256)
fi
"$py" score.py "$out"
"$py" audit_coverage.py "$out"
"$py" explore.py "$out"
