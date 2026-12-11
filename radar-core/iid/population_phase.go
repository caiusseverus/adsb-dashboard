package iid

import (
	"log/slog"
	"math"

	rcclock "github.com/caiusseverus/adsb-dashboard/radar-core/clock"
)

const (
	populationPhaseMinAircraft  = 6
	populationPhaseMaxAircraft  = 64
	populationPhaseWindowSweeps = 2
	populationPhaseFreshS       = 30
	populationPhaseInlierDeg    = 8
	// A verified phase lapses early once the drift measured between its two
	// windows would carry it this far off. A radar whose rate wanders keeps
	// passing the check while being used well beyond the span it was checked over.
	populationPhaseDriftLimitDeg = 5
)

type populationPhaseFit struct {
	periodS, epochUS                                float64
	training, later                                 map[uint32]float64
	verifiedAtS, verifiedEpochUS, verifiedOffsetDeg float64
	// verifiedDriftDegPerS is the held-out window's mean lead over the training
	// fit per second of separation; verifiedLagS how far past its epoch the phase
	// already was when verified.
	verifiedDriftDegPerS, verifiedLagS float64
	sparse                             bool
}

func (p *populationPhaseFit) verify(nowS, epochUS, offsetDeg, driftDegPerS, lagS float64, sparse bool) {
	p.verifiedAtS, p.verifiedEpochUS, p.verifiedOffsetDeg = nowS, epochUS, offsetDeg
	p.verifiedDriftDegPerS, p.verifiedLagS, p.sparse = driftDegPerS, lagS, sparse
}

func (p *populationPhaseFit) active(periodS, nowS float64) bool {
	return p.periodS == periodS && p.verifiedAtS > 0 &&
		nowS >= p.verifiedAtS && nowS-p.verifiedAtS <= populationPhaseFreshS &&
		math.Abs(p.verifiedDriftDegPerS)*(nowS-p.verifiedAtS+p.verifiedLagS) <= populationPhaseDriftLimitDeg
}

func populationPhaseConsensus(votes map[uint32]float64) (float64, bool) {
	if len(votes) < populationPhaseMinAircraft {
		return 0, false
	}
	bestAngle, bestCount, bestError := 0.0, 0, math.Inf(1)
	for _, anchor := range votes {
		count, errorSum := 0, 0.0
		var offsets float64
		for _, angle := range votes {
			delta := circularDiff(angle, anchor)
			if math.Abs(delta) <= populationPhaseInlierDeg {
				count++
				offsets += delta
				errorSum += math.Abs(delta)
			}
		}
		center := wrap360(anchor + offsets/float64(count))
		if count > bestCount || (count == bestCount && (errorSum < bestError || (errorSum == bestError && center < bestAngle))) {
			bestAngle, bestCount, bestError = center, count, errorSum
		}
	}
	return bestAngle, bestCount >= populationPhaseMinAircraft && bestCount*4 >= len(votes)*3
}

// Later votes are expressed at the current window's epoch. Compare them
// directly with the previously verified phase propagated to that same epoch.
func (p *populationPhaseFit) laterContradictsVerified(sweepUS float64) bool {
	center, coherent := populationPhaseConsensus(p.later)
	if !coherent {
		return false
	}
	prediction := wrap360(p.verifiedOffsetDeg + 360*(p.epochUS-p.verifiedEpochUS)/sweepUS)
	contradictions := 0
	for _, vote := range p.later {
		if math.Abs(circularDiff(vote, center)) <= populationPhaseInlierDeg &&
			math.Abs(circularDiff(vote, prediction)) > populationPhaseInlierDeg {
			contradictions++
		}
	}
	return contradictions >= populationPhaseMinAircraft && contradictions*4 >= len(p.later)*3
}

func (s *SyncState) observePopulationPhase(epochUS float64, icao uint32, bearingDeg float64) {
	if s.verifiedPeriodS <= 0 || icao == 0 || epochUS <= 0 ||
		math.IsNaN(epochUS) || math.IsInf(epochUS, 0) || math.IsNaN(bearingDeg) || math.IsInf(bearingDeg, 0) {
		return
	}
	p := &s.populationPhase
	if p.periodS != s.verifiedPeriodS {
		*p = populationPhaseFit{
			periodS: s.verifiedPeriodS, epochUS: epochUS,
			training: make(map[uint32]float64), later: make(map[uint32]float64),
		}
	}
	sweepUS := p.periodS * 1e6
	windowUS := populationPhaseWindowSweeps * sweepUS
	elapsed := epochUS - p.epochUS
	if elapsed < 0 {
		return
	}
	if elapsed >= 2*windowUS {
		now := rcclock.UnixSeconds()
		center, hasFit := populationPhaseConsensus(p.training)
		matches := 0
		var signedError float64
		for _, angle := range p.later {
			delta := circularDiff(angle, center)
			if math.Abs(delta) <= populationPhaseInlierDeg {
				matches++
				signedError += delta
			}
		}
		freshWindow := elapsed <= 3*windowUS
		passed := freshWindow && hasFit && matches >= populationPhaseMinAircraft &&
			matches*4 >= len(p.later)*3 && math.Abs(signedError) <= 4*float64(matches)
		outcome := "inconclusive"
		if passed {
			drift := signedError / float64(matches) / (windowUS / 1e6)
			p.verify(now, p.epochUS, center, drift, elapsed/1e6, false)
			outcome = "verified"
		} else if freshWindow && p.active(s.verifiedPeriodS, now) && p.laterContradictsVerified(sweepUS) {
			p.verifiedAtS = 0
			outcome = "verified_phase_contradicted"
		}
		if syncTraceIIDError == nil && uint8(syncTraceIID) == s.IID {
			slog.Info("radar fixed-rate phase verification", "iid", s.IID, "period_s", p.periodS,
				"trained_aircraft", len(p.training), "held_out_aircraft", len(p.later),
				"held_out_inliers", matches, "passed", passed, "outcome", outcome,
				"phase_usable", p.active(s.verifiedPeriodS, now))
		}
		clear(p.training)
		clear(p.later)
		p.epochUS, elapsed = epochUS, 0
	}
	votes := p.training
	if elapsed >= windowUS {
		votes = p.later
	}
	if _, exists := votes[icao]; !exists && len(votes) < populationPhaseMaxAircraft {
		votes[icao] = wrap360(bearingDeg - 360*elapsed/sweepUS)
	}
}
