# Position fit evidence

Open **Fit evidence** below the selected fit in the position explorer. Scrub through history to compare observations, bearing coverage, timing residuals and receiver windows. The panel rounds window endpoints to milliseconds. Use the stored values for overlap analysis.

The worker adds optional version 1 diagnostics (`ev`) to a usable site fit after selection. Each fit entering the position comparison keeps its own evidence in SQLite, in the nullable JSON column `radar_fit_comparison.evidence` keyed by track ID, model and sequence. The comparison endpoint returns this as `points[].evidence`. Large chart requests may sample points. Use an offline database copy for complete sequences. The existing model and track retirement rules still apply, including deletion of retired tracks' comparison rows.

A radar's shown place is the information-weighted centre of all its fits for the current fit model. The diagnostics give each fit a weight in every direction: aircraft timing resolves the place well along some directions and poorly along others, and a fit far from the rest counts for less. No fit counts for more than three times the radar's typical fit along either of its two axes, so one that looks far too exact cannot take over. Fits without diagnostics count equally in all directions. With fewer than three recorded fits, or with `RADAR_PLACE_METHOD=recent_fits`, the shown place is the median of the newest 20 fits. That median (Rolling 20) still decides which radar a fit belongs to, and a manual pin still sets the timing reference.

The position explorer shows that estimate and the fits it rests on. The server still works out the other position methods named below, and the comparison endpoint still returns them, but no page shows them.

The experimental Quality Kalman also uses the diagnostics. The other position methods and track assignment do not. A pin changes distance scores only. There is no new rejection threshold, per-fit covariance, aircraft identifier list or archive of discarded candidates.

## Local quality and Quality Kalman

Scrub the position explorer to see the selected fit's conditions. The quality history below it uses the same period. Both work without a pin.

Each track and fit model has its own baseline. Each measurement is ranked against the medians of occupied, completed UTC half-hours in the previous 24 hours. Each interval gets one vote, and ties count half. The score is the mean of three subscores.

| Subscore | Higher scores favour |
| --- | --- |
| Aircraft support | More distinct aircraft and more observations per sweep |
| Geometry | Wider median sweep arc, greater weak-axis sensitivity and more balanced weak and strong sensitivities |
| Fit consistency | Less separation between fit halves and smaller P90 timing residuals |

50 means typical recent conditions for this radar. Even a high score can accompany a persistent position bias. Six completed intervals with usable evidence are required. During warmup or when diagnostics are missing, the filter continues without quality adjustments and the score is unavailable.

Quality Kalman estimates noise from up to five batches of 20 successive position changes. Its nominal response span rises from 20 to 100 fits and can extend to 200 when two groups of 20 agree. Below a score of 50, the multiplier on the process variance increment and update gain is `0.1 + 0.9 × (score / 50)²`. No fit is discarded. A recovery boost can increase responsiveness when both groups indicate a persistent displacement. When quality is available, the current score and the median of up to 20 consecutive scores must both be at least 50 to allow the boost.

The comparison endpoint exposes `points[].quality`, `points[].positions.qualityKalman` and the corresponding distance in `points[].qualityKalman`. On first startup, the dashboard replays stored comparison fits in sequence to populate the new fields. It preserves the original estimates and leaves gaps where evidence cannot be recovered.

## Reading the windows

The bounds are inclusive pairs of burst centroid times in receiver seconds. Centroids can fall between hardware ticks. The history timestamp is separate wall time.

| Field | Scope |
| --- | --- |
| `search_s` | Positioned input to the original period search, inherited by strict retries and split-off jobs when available |
| `cohort_s` | Candidate bursts belonging to the selected solution, after any strict or phase selection |
| `support_s` | Observations actually retained after grouping, first occurrence per aircraft per sweep, minimum counts, thinning and sweep limits |
| `clock` | Worker source ID, epoch and frequency in Hz when tagged |

For a conservative comparison, group by capture, track, model, clock source and epoch. Work in recorded sequence and require the next search start to exceed the last retained search end. Exclude unknown clock or window information from that comparison. Disjoint intervals can still share aircraft and systematic errors.

## Interpreting the measurements

- `stage` identifies the selected solution as initial, strict, phase or strict_phase. A failed phase retry that retains the original keeps that original's measurements. Flags include split-off origin, far solution, direction and search boundary.
- `bursts` counts the candidate input. `aircraft` counts distinct aircraft used. `occurrences` includes repeats across sweeps. `turns` is the grouping width per sweep.
- Bearing coverage is the shortest arc containing all retained bearings. The median sweep arc describes typical simultaneous coverage. Weak and strong sensitivity measure RMS timing change in µs/m after removing each sweep's common phase, with equal sweep weights. The weak axis runs clockwise from north modulo 180°. Sensitivity alone cannot establish position uncertainty.
- Period, fit loss and half losses are seconds. Half-fit separation is in km. Median and P90 are uncapped absolute circular residuals from each sweep's fitted medoid, pooled over observations. The capped fraction counts residuals at least 90 ms. Timing share separately measures agreement within 60 ms with the other aircraft.
- Existing rows return null evidence. Older workers retain available basic measurements. A malformed optional block sets `invalid_evidence` and leaves the position intact.
