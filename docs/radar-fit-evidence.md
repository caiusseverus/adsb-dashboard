# Position fit evidence

Open **Fit evidence** below the selected fit in the position explorer. Scrub through history to compare observations, bearing coverage, timing residuals and receiver windows. The panel rounds window endpoints to milliseconds. Use the stored values for overlap analysis.

The worker adds optional version 1 diagnostics (`ev`) to a usable site fit after selection. Each fit entering the position comparison keeps its own evidence in SQLite, in the nullable JSON column `radar_fit_comparison.evidence` keyed by track ID, model and sequence. The comparison endpoint returns this as `points[].evidence`. Large chart requests may sample points. Use an offline database copy for complete sequences. The existing model and track retirement rules still apply, including deletion of retired tracks' comparison rows.

The four estimators and track assignment ignore the diagnostics. Rolling 20 remains the default. A pin changes distance scores only. There is no new rejection threshold, per-fit covariance, aircraft identifier list or archive of discarded candidates.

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
