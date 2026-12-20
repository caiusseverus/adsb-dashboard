# Stage 4 offline location benchmark

Compare five dashboard estimators and three experimental methods on chronological fit history. See [the method definitions and traffic rules](plan.md). This tool uses a private snapshot and needs no running services.

## Run

From the repository root use the backend virtual environment with Python 3.11 or later, NumPy and pytest. Run with assertions enabled. The runner uses Bash and GNU coreutils.

Run the synthetic tests without a capture.

```sh
PYTHONPATH=backend backend/.venv/bin/python -m pytest -q tools/location-stage4/test_stage4.py
```

For a full replay use an offline copy of the dashboard SQLite database with model 2 fit history, version 1 evidence, receiver minutes and scoring references. Use a new private directory outside the checkout.

```sh
snapshot="$HOME/private-stage4"
backend/.venv/bin/python tools/location-stage4/freeze.py "$snapshot" /path/to/offline.db
bash tools/location-stage4/run.sh "$snapshot"
backend/.venv/bin/python tools/location-stage4/view.py "$snapshot"
```

The exporter opens the copy read-only. To run a sensitivity check, put whitespace-separated uncertain track IDs in the snapshot's optional `uncertain.txt` before scoring. Keep this file with the private snapshot. It is separate from the database export hashes.

The runner checks the source recipe and inputs, then runs prediction in a temporary directory containing only fit positions, sequence metadata and evidence. The verifier receives recorded estimates after prediction. Only scoring uses the separate pin catalogue. On subsequent runs the prediction hash must match. Use the same source revision and environment for exact replay.

## Interpret the report

Open `comparison.html` locally. With Playwright and Chromium available, optionally run `node tools/location-stage4/check.cjs "$snapshot/comparison.html"` to exercise the report offline.

- `tracks.csv` gives individual errors in metres by IID and track. P50 and P90 summarise half-hour medians. Final uses the last eligible update. Step measures movement from the preceding update. A held estimate on overlapping windows still counts as available.
- `summary.csv` gives each track one vote. Negative paired differences favour the candidate. Wins and losses allow a 1 cm tie margin. The period called `both` includes intermediate traffic.
- Compare methods within the same cohort. Equal-start runs discard earlier uninstrumented fits. Saved-history runs preserve available earlier positions. Check coverage and estimate age before interpreting quiet periods. Overlapping windows and repeated updates can share evidence.

Keep all snapshot contents private, including generated reports, identifiers and pin notes.
