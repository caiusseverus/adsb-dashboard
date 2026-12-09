package frame

import (
	"math"

	"github.com/caiusseverus/adsb-dashboard/radar-core/burst"
	rcclock "github.com/caiusseverus/adsb-dashboard/radar-core/clock"
	"github.com/caiusseverus/adsb-dashboard/radar-core/iid"
)

const familyTraceLimit = 512
const phaseShadowCutoffDeg = 12

// BurstTraceContext carries opt-in diagnostics captured before the burst updates sync.
type BurstTraceContext struct {
	Before iid.FrameTiming
	Burst  burst.FiredBurst
}

type phaseShadowDecision struct {
	Status      string           `json:"status"`
	ResidualDeg *float64         `json:"residual_deg,omitempty"`
	Model       *iid.FrameTiming `json:"model,omitempty"`
}

// FamilyTraceEntry describes an admission or rejection while a sweep was open.
// RefArrivalUS matches the reference arrival in a
// completed frame when the sweep produces one.
type FamilyTraceEntry struct {
	Gate                 string                `json:"gate"`
	ICAO                 uint32                `json:"icao" codec:"icao"`
	BurstArrivalUS       float64               `json:"burst_arrival_us" codec:"burst_arrival_us"`
	Replies              int                   `json:"replies" codec:"replies"`
	RefICAO              uint32                `json:"ref_icao" codec:"ref_icao"`
	RefArrivalUS         float64               `json:"ref_arrival_us" codec:"ref_arrival_us"`
	PeriodS              float64               `json:"period_s" codec:"period_s"`
	FamilyEligibility    iid.FamilyEligibility `json:"family_eligibility" codec:"family_eligibility"`
	PhaseGateWouldPass   bool                  `json:"phase_gate_would_pass" codec:"phase_gate_would_pass"`
	DuplicateReplacement bool                  `json:"duplicate_replacement" codec:"duplicate_replacement"`
	PositionPresent      bool                  `json:"position_present" codec:"position_present"`
	PositionFresh        bool                  `json:"position_fresh" codec:"position_fresh"`
	Lat                  float64               `json:"lat" codec:"lat"`
	Lon                  float64               `json:"lon" codec:"lon"`
	PositionAgeS         float64               `json:"position_age_s" codec:"position_age_s"`
	PositionSourceTS     float64               `json:"position_source_ts" codec:"position_source_ts"`
	BurstTiming          *burst.FiredBurst     `json:"burst_timing,omitempty"`
	PhaseShadow          *phaseShadowDecision  `json:"phase_shadow,omitempty"`
}

// EnableFamilyTrace opts this accumulator into retaining recent filter events.
func (a *Accumulator) EnableFamilyTrace() {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.familyTrace == nil {
		a.familyTrace = make([]FamilyTraceEntry, 0, familyTraceLimit)
	}
}

// FamilyTrace returns the retained entries in ingest order.
func (a *Accumulator) FamilyTrace() []FamilyTraceEntry {
	a.mu.RLock()
	defer a.mu.RUnlock()
	if a.familyTrace == nil {
		return nil
	}
	entries := make([]FamilyTraceEntry, 0, len(a.familyTrace))
	entries = append(entries, a.familyTrace[a.familyTraceNext:]...)
	return append(entries, a.familyTrace[:a.familyTraceNext]...)
}

func (a *Accumulator) recordFamilyTrace(gate string, icao uint32, arrivalUS float64, replies int, eligibility iid.FamilyEligibility, position iid.PositionSnapshot, replacement bool, trace *BurstTraceContext) {
	f := a.frame
	entry := FamilyTraceEntry{
		Gate:                 gate,
		ICAO:                 icao,
		BurstArrivalUS:       arrivalUS,
		Replies:              replies,
		RefICAO:              f.refICAO,
		RefArrivalUS:         f.refArrivalUS,
		PeriodS:              f.periodS,
		FamilyEligibility:    eligibility,
		PhaseGateWouldPass:   gate == "observation_admitted" || (gate != "phase_mismatch" && a.matchesPhaseFamily(f.refICAO, f.refArrivalUS, icao, arrivalUS, f.periodS*1_000_000)),
		DuplicateReplacement: replacement,
		PositionPresent:      position.Present,
		PositionFresh:        position.Fresh,
		Lat:                  position.Lat,
		Lon:                  position.Lon,
		PositionAgeS:         position.AgeS,
		PositionSourceTS:     position.SourceUnixS,
	}
	if trace != nil {
		entry.BurstTiming = &trace.Burst
		entry.PhaseShadow = f.scorePhaseShadow(trace.Before, position, arrivalUS, rcclock.UnixSeconds(), gate == "reference_opened")
	}
	if len(a.familyTrace) < familyTraceLimit {
		a.familyTrace = append(a.familyTrace, entry)
		return
	}
	a.familyTrace[a.familyTraceNext] = entry
	a.familyTraceNext = (a.familyTraceNext + 1) % familyTraceLimit
}

func (f *liveFrame) scorePhaseShadow(current iid.FrameTiming, position iid.PositionSnapshot, arrivalUS, now float64, opening bool) *phaseShadowDecision {
	model := f.shadowTiming
	switch {
	case model.PeriodS <= 0:
		return &phaseShadowDecision{Status: "no_opening_model"}
	case now > model.ValidUntilUnix:
		return &phaseShadowDecision{Status: "opening_model_expired"}
	case current.Origin != model.Origin || current.PeriodS != model.PeriodS:
		f.shadowTiming = iid.FrameTiming{}
		return &phaseShadowDecision{Status: "phase_unavailable_or_model_changed"}
	case !position.Fresh:
		return &phaseShadowDecision{Status: "position_unavailable"}
	}
	residual := model.ResidualDeg(arrivalUS, position.Lat, position.Lon)
	if math.IsNaN(residual) || math.IsInf(residual, 0) {
		return &phaseShadowDecision{Status: "invalid_geometry"}
	}
	result := &phaseShadowDecision{Status: "would_keep", ResidualDeg: &residual}
	if opening {
		result.Model = &model
	}
	if residual > phaseShadowCutoffDeg {
		result.Status = "would_reject"
	}
	return result
}
