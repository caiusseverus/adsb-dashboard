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
	s.dropPhaseLocked()
	return next
}

// AdoptBeamOrigin publishes a new lane revision immediately. The lane decides
// when to invalidate phase by measuring from the last phase reset, not the
// previous update. Subsequent UseBeamOrigin calls see this exact revision.
func (s *IIDState) AdoptBeamOrigin(next BeamOrigin, resetPhase bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.beamOrigin = next
	if resetPhase {
		s.dropPhaseLocked()
	}
}

// dropPhaseLocked forgets phase and the fit behind it, but keeps the base
// period and any verified rate.
func (s *IIDState) dropPhaseLocked() {
	s.sparsePhase = sparsePhaseFit{}
	if s.Sync != nil {
		s.retainedPeriodS = s.Sync.verifiedPeriodS
	}
	s.Sync = nil
	s.PeriodDeltaS = 0
	s.EffectivePeriodS = s.BasePeriodS
	s.PeriodSource = "df_alignment"
	s.useRetainedRateWithoutPhaseLocked()
}

// ResetTiming drops bursts and phase measured before the event clock stepped
// back. The reference aircraft and period family remain until the next analysis.
func (s *IIDState) ResetTiming() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.records = s.records[:0]
	s.dirty = false
	s.dropPhaseLocked()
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

// AdoptRadarRate takes period, the rotation period fitted for the radar this
// code follows, as its verified rate when it has none of its own: neither a
// retained one nor a lock. A code whose radar is far away may never see enough
// aircraft at once to lock its own refinement, and without a verified rate it
// cannot verify a sparse phase either. The radar's fitted period agrees with
// locked rates to a median of about 60 ppm. Reports whether it was adopted.
func (s *IIDState) AdoptRadarRate(period float64) bool {
	if math.IsNaN(period) || math.IsInf(period, 0) {
		return false
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.BasePeriodS == nil || !periodsAgree(*s.BasePeriodS, period) || s.retainedPeriodS > 0 {
		return false
	}
	if s.Sync == nil {
		s.retainedPeriodS = period
		s.useRetainedRateWithoutPhaseLocked()
		return true
	}
	if s.Sync.verifiedPeriodS > 0 {
		return false
	}
	s.Sync.verifiedPeriodS = period
	s.Sync.refreshOperationalPeriodLocked()
	return true
}

// Apply the retained rate to frame timing when the phase model is absent.
func (s *IIDState) useRetainedRateWithoutPhaseLocked() {
	if s.Sync == nil && s.retainedPeriodS > 0 {
		period := s.retainedPeriodS
		s.EffectivePeriodS = &period
		s.PeriodSource = "go_refined_retained"
	}
}

// VerifiedRateSnapshot returns only period authority that survives a clock
// reset. An unverified effective period may include old phase corrections.
func (s *IIDState) VerifiedRateSnapshot() float64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.Sync != nil {
		return s.Sync.verifiedPeriodS
	}
	return s.retainedPeriodS
}
