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
	if phase := &sync.populationPhase; phase.active(period, now) {
		return FrameTiming{s.beamOrigin, period, phase.verifiedEpochUS, phase.verifiedOffsetDeg, phase.verifiedAtS + populationPhaseFreshS}
	}
	age := now - float64(sync.LastUpdated.UnixMicro())/1e6
	if age < 0 || age > populationPhaseFreshS || sync.EffectivePeriodS != period ||
		(sync.RefinedState != RefinedStateLocked && sync.RefinedState != RefinedStateDriftTracking) {
		return FrameTiming{}
	}
	if refreshDiagnostics {
		if !sync.refreshSyncUsableDiagnosticsLocked() {
			return FrameTiming{}
		}
	} else if !(sync.SyncQuality >= 0.3) || sync.Holdover || !sync.PeriodAgreesWithDF ||
		sync.PeriodRejectReason != "" || !sync.LastUpdateEpochStrictGatePass {
		return FrameTiming{}
	}
	return FrameTiming{s.beamOrigin, period, sync.PhaseEpochUS, sync.PhaseOffsetDeg, now - age + populationPhaseFreshS}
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
