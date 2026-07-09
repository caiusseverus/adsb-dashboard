# Radar Sync Fit-Quality Gate

## Implementation

- Added `_GO_FIT_INLIER_RATIO_MIN = 0.65` and `_GO_FIT_INLIER_MIN_OBSERVATIONS = 3` in `backend/radar/sweep.py`.
- Added the `fit_inlier_ratio_ok` Go-readiness gate and exposed its state, reason, threshold, ratio, and fit-observation count through handoff diagnostics and serialized readiness fields.
- Added compact IID-state mapping for Go’s `fir` fit-inlier-ratio field so the gate receives the diagnostic on both compact and full Go state paths.
- Go authority is blocked for `missing_fit_inlier_ratio`, `insufficient_fit_observations`, and `fit_inlier_ratio_too_low`. A passing ratio requires at least three fit observations and a ratio of at least `0.65`.
- With `RADAR_SYNC_GO_REFINER_OPERATIONAL=False`, the gate remains diagnostic and Python retains `py_base`/`py_bootstrap` authority. The flag remains default-off.
- Reclassified harmonic ambiguity as `not_implemented_non_blocking` with `blocking=False`; it no longer presents an operative unimplemented blocker.

## Files changed

- `backend/radar/sweep.py`
- `backend/tests/test_stage3r_handoff.py`
- `backend/tests/test_radar_sweep.py`
- `tasks/todo.md`

## Verification

- `backend/.venv/bin/pytest -q backend/tests/test_stage3r_handoff.py` — **62 passed**.
- `backend/.venv/bin/pytest -q backend/tests/test_radar_sweep.py -k 'fit_inlier or handoff or readiness or stage5 or stage10'` — **88 passed, 225 deselected**.
- `backend/.venv/bin/pytest -q backend/tests/test_radar_core_client.py backend/tests/test_radar_core_protocol.py -k 'iid_state or snapshot or protocol or fit'` — **38 passed, 39 deselected**.
- Adjacent sync suite (`test_stage3r_handoff.py`, `test_phase_semantics.py`, `test_sync_population_monitor.py`, `test_stage8_family_replay.py`, `test_radar_sync_capture.py`) — **180 passed**.
- `env GOCACHE=/tmp/adsb-go-build-cache go test ./protocol ./cmd/radar-core` — passed.
- `npm run build` in `frontend/` — passed; existing Vite large-chunk warnings remain.
- No frontend source changes were made; the build verified the additive backend payload change does not affect the production bundle.

This change does not claim production readiness, start a Pi soak, redesign Stage 8, remove compatibility fields, or change the Go operational default.
