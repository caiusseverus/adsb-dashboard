package iid

import (
	"math"

	rcclock "github.com/caiusseverus/adsb-dashboard/radar-core/clock"
)

const sparsePhaseAcquisitionUS = 20e6

// ExpireVerifiedPhase reports the quiet-time transition once so consumers can
// withdraw the phase even when no new bursts make the IID dirty.
func (s *IIDState) ExpireVerifiedPhase(now float64) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.Sync == nil {
		return false
	}
	phase := &s.Sync.populationPhase
	if phase.verifiedAtS <= 0 || phase.active(s.Sync.verifiedPeriodS, now) {
		return false
	}
	if phase.sparse {
		*phase = populationPhaseFit{}
		s.sparsePhase = sparsePhaseFit{}
	} else {
		phase.verifiedAtS = 0
	}
	return true
}

type sparsePhaseFit struct {
	periodS, epochUS, firstBearing              float64
	lastAnchorUS, anchorResidual, otherResidual float64
	anchorICAO, firstOtherICAO                  uint32
}

// ObserveSparsePhase verifies a new live anchor against a previously verified
// rate and site. Each caller supplies a fresh positioned burst that is not
// known to be outside the dominant family.
func (s *IIDState) ObserveSparsePhase(epochUS float64, icao uint32, bearingDeg float64) bool {
	if icao == 0 || epochUS <= 0 ||
		math.IsNaN(epochUS) || math.IsInf(epochUS, 0) || math.IsNaN(bearingDeg) || math.IsInf(bearingDeg, 0) {
		return false
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	if s.beamOrigin.Generation == 0 || s.BasePeriodS == nil || *s.BasePeriodS <= 0 {
		return false
	}
	period := s.retainedPeriodS
	now := rcclock.UnixSeconds()
	if sync := s.Sync; sync != nil {
		period = sync.verifiedPeriodS
		phase := &sync.populationPhase
		if phase.active(period, now) {
			if !phase.sparse || epochUS <= phase.verifiedEpochUS {
				return false
			}
			predicted := phase.verifiedOffsetDeg + 360*(epochUS-phase.verifiedEpochUS)/(period*1e6)
			if math.Abs(circularDiff(bearingDeg, predicted)) > df11VerificationOnTimeThresholdDeg {
				return false
			}
		}
		if (sync.RefinedState == RefinedStateLocked || sync.RefinedState == RefinedStateDriftTracking) &&
			sync.refreshSyncUsableDiagnosticsLocked() &&
			now-float64(sync.LastUpdated.UnixMicro())/1e6 <= populationPhaseFreshS {
			return false
		}
	}
	if period <= 0 || math.IsNaN(period) || math.IsInf(period, 0) {
		return false
	}

	offset, confirmed := s.sparsePhase.observe(epochUS, icao, bearingDeg, period)
	if !confirmed {
		return false
	}
	if s.Sync == nil {
		quality := syncQuality(s.Status, true)
		s.Sync = NewSyncState(s.IID, *s.BasePeriodS, epochUS, offset, quality)
		s.Sync.verifiedPeriodS = period
		s.retainedPeriodS = 0
		s.Sync.refreshOperationalPeriodLocked()
	}
	phase := &s.Sync.populationPhase
	if phase.periodS != period {
		*phase = populationPhaseFit{
			periodS: period, epochUS: epochUS,
			training: make(map[uint32]float64), later: make(map[uint32]float64),
		}
	}
	phase.verifiedAtS, phase.verifiedEpochUS, phase.verifiedOffsetDeg = now, epochUS, offset
	phase.sparse = true
	return true
}

func (fit *sparsePhaseFit) observe(epochUS float64, icao uint32, bearingDeg, period float64) (float64, bool) {
	if fit.periodS != period || epochUS-fit.epochUS > sparsePhaseAcquisitionUS {
		*fit = sparsePhaseFit{
			periodS: period, epochUS: epochUS, firstBearing: bearingDeg,
			anchorICAO: icao, lastAnchorUS: epochUS,
		}
		return 0, false
	}
	if epochUS <= fit.epochUS {
		return 0, false
	}

	sweepUS := period * 1e6
	prediction := fit.firstBearing + 360*(epochUS-fit.epochUS)/sweepUS
	residual := circularDiff(bearingDeg, prediction)
	if math.Abs(residual) > df11VerificationOnTimeThresholdDeg {
		return 0, false
	}

	var earlierResidual float64
	if icao == fit.anchorICAO {
		if epochUS-fit.lastAnchorUS < 0.75*sweepUS {
			return 0, false
		}
		if fit.lastAnchorUS == fit.epochUS {
			fit.lastAnchorUS, fit.anchorResidual = epochUS, residual
			return 0, false
		}
		earlierResidual = fit.anchorResidual
	} else {
		if icao == fit.firstOtherICAO {
			return 0, false
		}
		if fit.firstOtherICAO == 0 {
			fit.firstOtherICAO, fit.otherResidual = icao, residual
			return 0, false
		}
		earlierResidual = fit.otherResidual
	}
	// The initial residual is zero. Clamp to the median of the three residuals
	// so a single marginal confirmation cannot pull phase away from the anchor.
	correction := math.Max(math.Min(earlierResidual, residual), math.Min(0, math.Max(earlierResidual, residual)))
	*fit = sparsePhaseFit{}
	return wrap360(prediction + correction), true
}
