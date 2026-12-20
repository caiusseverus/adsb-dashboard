package iid

import (
	"math"

	rcclock "github.com/caiusseverus/adsb-dashboard/radar-core/clock"
)

// ObservationPhase contains only scalar values from one locked read. The
// normal BeamPhase and SyncUnusableReason paths update live diagnostics.
type ObservationPhase struct {
	Timing                       FrameTiming
	Source                       string
	AgeS, JitterDeg, RejectShare float64
	FitEpoch                     uint64
	Reason                       string
}

func (s *IIDState) ObservationPhase() ObservationPhase {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.Sync == nil {
		return ObservationPhase{Reason: "no_sync"}
	}
	// The refresh routines below only write scalar fields on this local copy.
	v := *s.Sync
	now := rcclock.UnixSeconds()
	p := ObservationPhase{AgeS: now - float64(v.LastUpdated.UnixMicro())/1e6, JitterDeg: float64(v.SyncJitterDeg), RejectShare: v.RejectShareEMA, FitEpoch: v.FitEpochID}
	v.refreshOperationalPeriodLocked()
	if !v.refreshSyncUsableDiagnosticsLocked() {
		p.Reason = v.SyncUnusableReason
		return p
	}
	if !v.tightLocked() {
		p.Reason = "residual"
		return p
	}
	p.Timing = s.verifiedFrameTimingLocked(v.verifiedPeriodS, false)
	if p.Timing.PeriodS > 0 {
		p.Source = "verified"
		if v.populationPhase.active(v.verifiedPeriodS, now) && !v.populationPhaseOverriddenLocked(v.verifiedPeriodS, now, false) {
			p.Source = "population"
			p.AgeS = now - v.populationPhase.verifiedAtS
		}
	} else {
		p.Source = "frame"
		p.Timing = FrameTiming{Origin: s.beamOrigin, PeriodS: v.OperationalEffectivePeriodS, EpochUS: v.PhaseEpochUS, Phase: v.PhaseOffsetDeg}
	}
	if p.AgeS < 0 || p.AgeS > populationPhaseFreshS {
		p.Reason = "stale_sync"
	}
	if p.Timing.PeriodS <= 0 || p.Timing.EpochUS <= 0 || math.IsNaN(p.Timing.Phase) || p.Timing.Origin.Generation == 0 {
		p.Reason = "no_geographic_phase"
	}
	return p
}
