package iid

import "math"

// BeamOrigin is the pinned radar location for a phase fit. Zero generation
// denotes an unavailable location.
type BeamOrigin struct {
	Lat, Lon   float64
	Generation uint64
}

func (s *IIDState) UseBeamOrigin(next BeamOrigin) BeamOrigin {
	s.mu.Lock()
	defer s.mu.Unlock()

	current := s.beamOrigin
	const rad = math.Pi / 180
	const earthRadiusM = 6371000
	latDiff := (next.Lat - current.Lat) * rad
	lonDiff := circularDiff(next.Lon, current.Lon) * rad
	distanceM := earthRadiusM * math.Hypot(latDiff, lonDiff*math.Cos((next.Lat+current.Lat)*rad/2))
	if current.Generation == next.Generation && (next.Generation == 0 || distanceM < 1000) {
		return current
	}

	// Keep burst and base-period evidence while acquiring phase in the new
	// geometry. The old DF11 verifier and lock belong to the old origin.
	s.beamOrigin = next
	s.sparsePhase = sparsePhaseFit{}
	if s.Sync != nil {
		s.retainedPeriodS = s.Sync.verifiedPeriodS
	}
	s.Sync = nil
	s.PeriodDeltaS = 0
	s.EffectivePeriodS = s.BasePeriodS
	s.PeriodSource = "df_alignment"
	s.useRetainedRateWithoutPhaseLocked()
	return next
}

// BasePeriodSnapshot returns the established DF-alignment period, if any.
func (s *IIDState) BasePeriodSnapshot() float64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.BasePeriodS == nil {
		return 0
	}
	return *s.BasePeriodS
}

// RestoreVerifiedRate fills missing rate authority without restoring phase.
func (s *IIDState) RestoreVerifiedRate(base, period float64) {
	if math.IsNaN(period) || math.IsInf(period, 0) || !periodsAgree(base, period) {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.BasePeriodS == nil || !periodsAgree(*s.BasePeriodS, base) ||
		!periodsAgree(*s.BasePeriodS, period) || s.retainedPeriodS > 0 {
		return
	}
	if s.Sync != nil {
		// A worker already collecting phase evidence owns its current model.
		return
	}
	s.retainedPeriodS = period
	s.useRetainedRateWithoutPhaseLocked()
}

// Apply the retained rate to frame timing when the phase model is absent.
func (s *IIDState) useRetainedRateWithoutPhaseLocked() {
	if s.Sync == nil && s.retainedPeriodS > 0 {
		period := s.retainedPeriodS
		s.EffectivePeriodS = &period
		s.PeriodSource = "go_refined_retained"
	}
}
