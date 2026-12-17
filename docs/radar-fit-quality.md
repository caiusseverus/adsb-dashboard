# Site fit quality and phase refits

Site fitting uses the current capped timing loss and chronological split-half
agreement. The existing `usable` flag is repeatability evidence, not a
calibrated confidence level. In particular, an in-grid clockwise fit with
close halves can be usable above 40 ms: that loss controls when the half
separation tolerance widens and when an off-grid result is allowed, not a
global rejection cutoff. The synthetic test
`TestCharacterizeHighLossOnRepeatedGeometry` finds the correct site despite
44 ms loss and under 50% timing agreement; identical half results alone
cannot tell us whether the disagreements are harmless or systematic.

After a fit, phase splitting can change both the rotation period and the
set of bursts used. An evaluated-but-unusable refit must not replace a usable
first fit when all bursts remain on phase. Use the first fit with its original
period and burst cohort. If the split removed any evidence, keep the refusal
rather than newly allowing an original which may have been contaminated;
the exclusion itself does not prove a second radar. An unavailable refit still
leaves the original decision unchanged. Usable refits and the distinct search
on split-off bursts retain their existing treatment.

## Offline acceptance analysis

With the existing optional `RADAR_CORE_SITE_FIT_PATH` JSONL log enabled,
`first_fit_evidence` describes the first phase-split candidate even when
a strict-family retry supplied it. A recorded split carries
`split.first_fit`, `split.refit` when evaluated, `split.refit_evidence`,
and `split.decision`. Existing top-level period and burst fields still refer
to the source family; the top-level fit is the selected result, which is
not always sent (for example, when it is unusable or is the same site as a
split parent). The defined decisions are:

- `use_phase_refit`: evaluated and usable.
- `retain_original_all_bursts_on_phase`: refit refused, all bursts aligned;
  the usable first fit is kept.
- `neither_fit_usable`: both evaluated candidates refused.
- `refit_unusable_excluded_bursts`: refused refit and a changed cohort;
  the usable first fit was not substituted.
- `refit_not_evaluated`: insufficient sweeps for the refit; original decision
  unchanged.

Cohort counts/span are before sweep selection. Sweep counts/aircraft
occurrences describe retained samples; the same aircraft can recur many
times, and the same routes and phase biases can recur in both halves. Neither
count is a count of independent measurements. Loss and timing agreement
remain comparable only with knowledge of the fitting cohort and period.
These additions do not change the site-fit protocol, estimator, pin
authority, or existing residual and split-share cutoffs.

Before setting a new gate or allowing fallback with excluded bursts, use
known-site captures (including shared codes and variable rotation) split into
non-overlapping development and validation blocks. Compare retaining the
first fit, withholding a candidate, and permitting a fallback only when
independent evidence supports the site. Measure correct accepted site count,
false sites/merges, refused correct fits, repeatability and error distribution
separately for discovery and established-site maintenance. Block by aircraft
and time and check coverage against surveyed truth before calling any
uncertainty interval calibrated.
