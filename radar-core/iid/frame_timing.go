package iid

import (
	"math"

	rcclock "github.com/caiusseverus/adsb-dashboard/radar-core/clock"
)

// FrameTiming is a verified beam model for comparing two positioned bursts.
// A zero PeriodS represents unavailable timing.
type FrameTiming struct {
	Origin                  BeamOrigin
	PeriodS, EpochUS, Phase float64
	ValidUntilUnix          float64
}

func (s *IIDState) frameTimingLocked(period float64) FrameTiming {
	return s.verifiedFrameTimingLocked(period, true)
}

// VerifiedFrameTimingForTrace reads timing before the current burst can update
// it, without refreshing the live diagnostic or operational state.
func (s *IIDState) VerifiedFrameTimingForTrace() FrameTiming {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.Sync == nil {
		return FrameTiming{}
	}
	return s.verifiedFrameTimingLocked(s.Sync.verifiedPeriodS, false)
}

func (s *IIDState) verifiedFrameTimingLocked(period float64, refreshDiagnostics bool) FrameTiming {
	sync := s.Sync
	if s.beamOrigin.Generation == 0 || sync == nil || period <= 0 || period != sync.verifiedPeriodS {
		return FrameTiming{}
	}
	now := rcclock.UnixSeconds()
	syncTiming := func() FrameTiming {
		age := now - float64(sync.LastUpdated.UnixMicro())/1e6
		return FrameTiming{s.beamOrigin, period, sync.PhaseEpochUS, sync.PhaseOffsetDeg, now - age + populationPhaseFreshS}
	}
	if phase := &sync.populationPhase; phase.active(period, now) {
		if sync.populationPhaseOverriddenLocked(period, now, refreshDiagnostics) {
			return syncTiming()
		}
		return FrameTiming{s.beamOrigin, period, phase.verifiedEpochUS, phase.verifiedOffsetDeg, phase.verifiedAtS + populationPhaseFreshS}
	}
	if sync.RefinedState != RefinedStateLocked && sync.RefinedState != RefinedStateDriftTracking {
		return FrameTiming{}
	}
	if !sync.phaseCurrentLocked(period, now, refreshDiagnostics) {
		return FrameTiming{}
	}
	return syncTiming()
}

// phaseCurrentLocked says whether the frame sync's phase is current at period:
// fresh, on that period and usable.
func (sync *SyncState) phaseCurrentLocked(period, now float64, refreshDiagnostics bool) bool {
	age := now - float64(sync.LastUpdated.UnixMicro())/1e6
	if age < 0 || age > populationPhaseFreshS || sync.EffectivePeriodS != period {
		return false
	}
	if refreshDiagnostics {
		return sync.refreshSyncUsableDiagnosticsLocked()
	}
	return sync.SyncQuality >= 0.3 && !sync.Holdover && sync.PeriodAgreesWithDF &&
		sync.PeriodRejectReason == "" && sync.LastUpdateEpochStrictGatePass
}

// populationPhaseOverriddenLocked says whether the frame sync outranks an
// active population phase: its phase is current on the verified period, its
// accepted frames miss by no more than the usable limit, and it puts the beam
// more than that limit away from where the population phase does. The
// population phase is usually the closer of the two, but on a shared code its
// vote can settle on the other radar, while the frame sync follows its
// reference aircraft. The frame sync need not have locked its own period
// refinement for this: the period is the verified one either way.
func (sync *SyncState) populationPhaseOverriddenLocked(period, now float64, refreshDiagnostics bool) bool {
	if !sync.phaseCurrentLocked(period, now, refreshDiagnostics) || !sync.tightLocked() {
		return false
	}
	phase := &sync.populationPhase
	predicted := phase.verifiedOffsetDeg + 360*(sync.PhaseEpochUS-phase.verifiedEpochUS)/(period*1e6)
	return math.Abs(circularDiff(sync.PhaseOffsetDeg, predicted)) > syncUsableMaxResidualDeg
}

// BeamPhase is the beam a code's own radar is taken to have now: the timing
// frames use if there is one, else the frame sync while it is usable. A
// population phase the frame sync outranks is not used. population says the
// phase is the population phase's.
func (s *IIDState) BeamPhase() (periodS, epochUS, offsetDeg float64, population, ok bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	sync := s.Sync
	if sync == nil {
		return 0, 0, 0, false, false
	}
	if t := s.verifiedFrameTimingLocked(sync.verifiedPeriodS, true); t.PeriodS > 0 {
		now := rcclock.UnixSeconds()
		population = sync.populationPhase.active(t.PeriodS, now) &&
			!sync.populationPhaseOverriddenLocked(t.PeriodS, now, true)
		return t.PeriodS, t.EpochUS, t.Phase, population, true
	}
	sync.refreshOperationalPeriodLocked()
	if !sync.refreshSyncUsableDiagnosticsLocked() {
		return 0, 0, 0, false, false
	}
	periodS = sync.OperationalEffectivePeriodS
	if periodS <= 0 {
		periodS = sync.EffectivePeriodS
	}
	return periodS, sync.PhaseEpochUS, sync.PhaseOffsetDeg, false, periodS > 0
}

// ResidualDeg is the absolute angular error in the Go beam fitter's raw
// burst-time basis. Missing geometry or a missing model returns infinity.
func (m FrameTiming) ResidualDeg(arrivalUS, lat, lon float64) float64 {
	if m.PeriodS <= 0 || m.EpochUS <= 0 || (lat == m.Origin.Lat && lon == m.Origin.Lon) {
		return math.Inf(1)
	}
	const rad = math.Pi / 180
	from, to, deltaLon := m.Origin.Lat*rad, lat*rad, (lon-m.Origin.Lon)*rad
	bearing := math.Atan2(math.Sin(deltaLon)*math.Cos(to),
		math.Cos(from)*math.Sin(to)-math.Sin(from)*math.Cos(to)*math.Cos(deltaLon)) / rad
	predicted := m.Phase + 360*(arrivalUS-m.EpochUS)/(m.PeriodS*1e6)
	return math.Abs(math.Remainder(bearing-predicted, 360))
}
