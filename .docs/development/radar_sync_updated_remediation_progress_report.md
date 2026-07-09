# Radar Sync Remediation Progress Report

**Assessment date:** 2026-07-09
**Source plan:** `.docs/development/radar_sync_updated_remediation_plan.md`
**Repository state assessed:** current working tree, including uncommitted implementation changes

## Executive assessment

The remediation is substantially implemented at the code and diagnostics level, but it is not complete or ready to declare production success. The original plan is a May-02 snapshot and is now stale: several items labelled incomplete or “not yet implemented” have since landed.

The strongest progress is in typed phase semantics, Python/Go handoff diagnostics, population-anchor rollback behaviour, Go fit diagnostics, contamination detection, recorded event metadata, and readiness observability. The remaining risk is concentrated in the gap between those diagnostics and a fully validated operational contract: Go authority remains opt-in, the requested Pi/high-load acceptance has not been achieved, Stage 8 is implemented in Python rather than the planned Go path, and the full Stage 10 gate stack is not yet enforced end to end.

Overall status: **substantially advanced, not production-complete**.

## Stage-by-stage status

| Stage | Current assessment | Evidence and conclusion |
|---|---|---|
| 0 — Baseline and instrumentation | **Complete** | Extensive replay fixtures, compact captures, runtime metrics, handler/writer profiles, and safety extractors exist in `tasks/` and `tasks/todo.md`. |
| 1 — UI and terminology truthfulness | **Mostly complete** | The UI exposes sync, period, phase, handoff, readiness, contamination, and absolute-phase indicators. The explicit `effective via: <authority>` badge from the plan is not present, and older period displays still exist. |
| 2 — Canonical period fields | **Partially complete** | `base_period_s`, `period_delta_s`, and `effective_period_s` are present and used in the operational summary, but frontend code still reads legacy `period_s` values and there is no completed legacy-field deprecation/static-check policy. |
| 3 — Python-to-Go authority handoff | **Mostly complete, with material gaps** | Typed handoff states, explicit gate failures, three-step authority separation, slope near-zero/regression gates, and hysteresis are implemented. `CONTAMINATED` is not a real handoff state, `harmonic_ambiguity` remains an explicit unimplemented stub, and fit-inlier quality is not an operational handoff gate. |
| 4 — Go refiner hardening | **Complete for the listed diagnostic gap** | `FitInlierRatio` is computed in Go, carried through the debug snapshot/protocol/Python state, bounded to `[0,1]`, and covered by tests. |
| 5 — Python demotion behind flag | **Complete behind flag** | `RADAR_SYNC_GO_REFINER_OPERATIONAL` defaults to `False`; Python remains the default operational path and Go can be enabled for gated testing. |
| 5b — Default-on Go authority | **Not completed** | The default remains off. This is deliberate and correct until the remaining gates and soak criteria are proven. |
| 6 — Phase semantics correction | **Mostly complete** | Typed phase basis, anchor age, trust reason, geographic availability, absolute-phase normalization, prediction tagging, and terminology safeguards are present. The frontend still contains legacy period paths, and the implementation does not have the planned static terminology check. |
| 7 — Population residual monitor | **Complete in implementation** | The monitor has `RADAR_SYNC_POPULATION_MONITOR_ENABLED`, a 10-second per-IID/anchor demotion hold, typed `population_validation_state/reason`, and `population_demoted` propagation. |
| 8 — Phase-family contamination | **Implemented, but architecturally incomplete** | Python detects supported secondary residual families, assigns display/replay family roles, exposes contamination diagnostics, and blocks Go/phase authority when enabled. The plan called for Go-side burst clustering and exclusion from refinement/anchor updates; current code is Python-side detection/annotation and does not fully implement that Go ownership/filtering contract. |
| 9 — Recorded residual metadata | **Substantially implemented, not fully accepted** | Immutable recorded event paths include period, phase, anchor, authority, refinement, contamination, and event-time fields. A complete cross-stage schema/replay acceptance for all metadata transitions remains outstanding. |
| 10 — Readiness/convergence gates | **Partially implemented** | Typed Python phase readiness and Go readiness diagnostics exist, including freshness, population, contamination, period stability, slope trend, refinement history, and hysteresis. The planned `fit_inlier_ratio_ok` gate is absent, and Go readiness is primarily a refined-state/hysteresis scaffold rather than the complete period-versus-phase gate stack described by the plan. |
| 11 — Pi performance validation | **Not completed** | No accepted Pi soak with Go operational, population monitoring, and family detection enabled is recorded. Several local high-load validations were rejected or inconclusive because of queue/drop/runtime comparability issues. |
| 12 — Final cleanup | **Not completed** | Legacy fields/fallbacks remain, compatibility paths remain active, and the worktree contains extensive uncommitted implementation and generated validation artifacts. |

## Completed work

The following objectives are now demonstrably present in the current implementation:

- The Python/Go responsibility split is real and observable. Python retains base-period/bootstrap responsibility while Go exposes refinement, lock, holdover, DF11, fit, and readiness diagnostics. `RADAR_SYNC_GO_REFINER_OPERATIONAL` remains a safe rollback switch (`backend/config.py:257`).
- The canonical period triple and separate authority fields are exposed through `LiveSyncState` (`backend/radar/sync_models.py:96`). The UI displays base, delta, effective period, period authority, sync authority, phase authority, and handoff state (`frontend/src/pages/RadarPage.jsx:2425`).
- Phase semantics are typed rather than inferred from a generic “absolute” label. `phase_basis`, `phase_anchor_age_s`, `phase_is_absolute`, `phase_absolute_available`, and `phase_trust_reason` are part of the live state (`backend/radar/sync_models.py:70`). Predictions carry `phase_basis` (`backend/radar/sync_prediction.py:12`).
- The handoff state machine now exercises `BOOTSTRAPPING_PY`, `BASE_PERIOD_READY`, `GO_REFINING`, `GO_REFINED_READY`, `HOLDOVER`, and `UNTRUSTED`, with gate reasons and authority fields (`backend/radar/sweep.py:8369`).
- The slope convergence requirement is no longer only `not_evaluated`; the current code implements near-zero duration and a decreasing-magnitude regression criterion (`backend/radar/sweep.py:203-208`, `backend/radar/sweep.py:7780`). Period stability is also evaluated (`backend/radar/sweep.py:7917`).
- Go fit inlier ratio is implemented end to end: computed in Go (`radar-core/iid/sync.go:2032`), exported in the Go snapshot (`radar-core/cmd/radar-core/main.go:1401`), and stored in Python state (`backend/radar/sweep.py:9107`).
- Population demotion is rollbackable and hysteretic. The monitor flag defaults on, and the anchor resolver holds demotion for ten seconds while publishing `population_demoted` (`backend/config.py:263`, `backend/radar/sweep.py:11250`).
- Stage 8 is no longer merely a placeholder. The detector uses recent fit-eligible residuals, per-ICAO medians, separation, support, and confidence to distinguish `single_family`, `contaminated`, and `insufficient_data` (`backend/radar/sweep.py:7945`). The frontend exposes family and contamination diagnostics (`frontend/src/pages/RadarPage.jsx:4205`).
- Recorded residuals are immutable/event-time based and carry authority, phase, anchor, refinement, and contamination metadata (`backend/radar/sweep.py:10220`, `backend/radar/sweep.py:13152`).
- Focused automated coverage is strong for the implemented slices: handoff, phase semantics, population monitor, Stage 8 replay, capture plumbing, fit-inlier propagation, and readiness classification are tested.

## What needs improvement

### 1. Complete the operational gate contract

The current Python handoff evaluates many gates, but it does not include the planned `fit_inlier_ratio_ok` gate. `harmonic_ambiguity` is still deliberately reported as `harmonic_ambiguity_unimplemented_stub` (`backend/radar/sweep.py:7819`). The Go readiness exporter also reports primitive refined-state readiness and hysteresis rather than the full typed period/phase readiness model.

Required improvement:

- Add an explicit fit-inlier threshold and reason to the Go/ Python handoff gate set.
- Decide whether harmonic ambiguity is intentionally out of scope or implement it; do not leave it presented as an operative gate without a defined contract.
- Make period readiness and phase readiness separate, complete, and consistently exported across Go, Python, API, and frontend.
- Add a real `CONTAMINATED` handoff/readiness state if that remains part of the intended enum, rather than only using contamination as a gate failure while the handoff remains another state.

### 2. Align Stage 8 with the stated architecture

The current detector is useful and tested, but it is a Python-side classifier over recorded residuals. The plan specified Go-side burst-level family assignment and exclusion of non-dominant-family observations from period fitting, phase epoch updates, and anchor resolution. The current `_annotate_stage8_family_roles` path labels rows for diagnostics; it does not itself establish that those observations were excluded upstream from all operational refinement paths (`backend/radar/sweep.py:10387`).

Required improvement:

- Decide explicitly whether Python classification is the accepted design or whether family ownership must move into Go.
- If the Go design remains required, add the missing Go family IDs, persistence/hysteresis, and operational filtering before treating Stage 8 as complete.
- Rename/document the actual rollback flag. The implementation uses `RADAR_SYNC_CONTAMINATION_DETECTION_ENABLED`, not the plan’s `RADAR_SYNC_FAMILY_DETECTION_ENABLED` (`backend/config.py:269`).

### 3. Finish canonical-field cleanup

The operational sync panel uses the canonical triple, but `RadarPage.jsx` still reads `period_s` in timing and fallback paths (`frontend/src/pages/RadarPage.jsx:280`, `frontend/src/pages/RadarPage.jsx:3156`, `frontend/src/pages/RadarPage.jsx:4701`). This leaves the exact legacy-field policy unresolved and allows different views to derive periods from different sources.

Required improvement:

- Define whether `period_s`/`period_base_s` are compatibility fields or deprecated fields.
- Remove operational frontend fallback reads, or rename the fields with an explicit legacy prefix for one documented compatibility release.
- Add the static check proposed by the plan.
- Add the explicit authority badge or formally revise that UI requirement.

### 4. Prove runtime acceptance before rollout

The repository has substantial live evidence, but the latest recorded high-load work still documents queue saturation/drop regressions and the next recommendation was to investigate normal-priority backlog before Pi soak (`tasks/todo.md:182`). Other captures are explicitly marked not accepted or inconclusive due to non-comparable runtime conditions. Therefore passing unit/replay tests does not yet establish production readiness.

Required improvement:

- Run a clean, comparable 30-minute validation with the current binary and flags.
- Run a Pi soak with Go operational, population monitor, and contamination detection enabled, plus a rollback run with Go disabled.
- Compare queue depth/age, drop rate, CPU/RSS, status freshness, handoff transitions, contamination/readiness blockers, and replay parity.
- Define acceptance thresholds before the run and retain the artifacts with the exact binary/config identity.

### 5. Complete documentation and cleanup

The new flags are defined in `backend/config.py`, but they are not all documented in the checked-in environment example. The source plan itself has not been updated to reflect the newer implementation. Final cleanup also remains blocked by legacy payload compatibility and the default-off rollout decision.

## Not implemented or still blocked

- Default-on Go operational refinement and the associated Stage 11 Pi validation.
- The requested Go-side Stage 8 family clustering/filtering contract, unless the project formally accepts the current Python implementation as a design change.
- The `fit_inlier_ratio_ok` readiness gate and a complete end-to-end Stage 10 gate stack.
- A real `CONTAMINATED` handoff enum state, if required by the plan’s stated state model.
- The Stage 2 legacy-field decision, removal of operational legacy reads, and static enforcement.
- The Stage 1 explicit `effective via: <authority>` badge, or a documented decision to waive it.
- Final Stage 9 metadata-schema/replay acceptance across all authority, phase, population, contamination, and freshness transitions.
- Stage 12 removal or formal deprecation of legacy paths, dead compatibility branches, and stale terminology.

## Verification performed

The current working tree passes the focused checks below:

- `backend/.venv/bin/pytest -q backend/tests/test_stage3r_handoff.py backend/tests/test_phase_semantics.py backend/tests/test_sync_population_monitor.py backend/tests/test_stage8_family_replay.py backend/tests/test_radar_sync_capture.py` — **175 passed**.
- `backend/.venv/bin/pytest -q backend/tests/test_radar_sweep.py -k 'phase or contamination or population or handoff or fit_inlier or readiness'` — **53 passed, 260 deselected**.
- `env GOCACHE=/tmp/adsb-go-build-cache go test ./iid ./cmd/radar-core ./protocol` — **passed**.
- `npm run build` in `frontend/` — **passed**; Vite reports existing large-chunk warnings but no build failure.

These checks prove the focused implementation slices compile and behave as tested. They do not replace the missing comparable high-load and Pi acceptance runs.

## Final recommendation

Do not flip `RADAR_SYNC_GO_REFINER_OPERATIONAL` to default-on yet. First close the Stage 8 architecture decision and Stage 10 gate gaps, remove or formally document legacy period reads, then run a clean high-load validation followed by the Pi soak. Once those pass, update the remediation plan itself and perform the final cleanup release.
