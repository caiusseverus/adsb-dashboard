package main

import "github.com/caiusseverus/adsb-dashboard/radar-core/sitefit"

type familyRefitDecision string

const (
	usePhaseRefit              familyRefitDecision = "use_phase_refit"
	retainOriginal             familyRefitDecision = "retain_original_all_bursts_on_phase"
	refuseBothFits             familyRefitDecision = "neither_fit_usable"
	refuseWithExcludedEvidence familyRefitDecision = "refit_unusable_excluded_bursts"
	refitUnavailable           familyRefitDecision = "refit_not_evaluated"
)

// An evaluated failure may be a bad period/grouping retry, not a worse site.
// Fall back only when the original was usable and the split did not remove
// any evidence. If some bursts were excluded, we don't know whether the
// original was contaminated: don't newly allow it without replay calibration.
// A split too small to evaluate retains the previous behaviour.
func decideFamilyRefit(firstUsable, evaluated, refitUsable, allOn bool) familyRefitDecision {
	switch {
	case !evaluated:
		return refitUnavailable
	case refitUsable:
		return usePhaseRefit
	case !firstUsable:
		return refuseBothFits
	case allOn:
		return retainOriginal
	default:
		return refuseWithExcludedEvidence
	}
}

// Descriptive support for offline calibration, not counts of statistically
// independent evidence. The cohort is the candidate's input burst set
// before window selection, capping, one-per-aircraft and thinning. Aircraft
// occurrences are the samples retained by the fitter across its windows.
type familyFitEvidence struct {
	CohortBursts           int     `json:"cohort_bursts"`
	CohortDistinctAircraft int     `json:"cohort_distinct_aircraft"`
	CohortSpanS            float64 `json:"cohort_span_s"`
	Sweeps                 int     `json:"sweeps"`
	SweepTurns             int     `json:"sweep_turns"`
	AircraftOccurrences    int     `json:"aircraft_occurrences"`
}

// Called only for the existing optional, size-bounded local NDJSON log.
// obs is the time-sorted candidate cohort; Split.On preserves that order.
func summarizeFamilyFitEvidence(obs []sitefit.Obs, sweeps []sitefit.Sweep, turns int) *familyFitEvidence {
	var evidence familyFitEvidence
	evidence.CohortBursts, evidence.Sweeps, evidence.SweepTurns = len(obs), len(sweeps), turns
	if len(obs) > 0 {
		evidence.CohortSpanS = obs[len(obs)-1].T - obs[0].T
	}
	seen := make(map[uint32]struct{})
	for _, o := range obs {
		seen[o.ICAO] = struct{}{}
	}
	evidence.CohortDistinctAircraft = len(seen)
	for _, sweep := range sweeps {
		evidence.AircraftOccurrences += sweep.Aircraft()
	}
	return &evidence
}
