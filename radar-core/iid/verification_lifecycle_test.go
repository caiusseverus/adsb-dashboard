package iid

import (
	"math"
	"testing"
)

func TestStableFitKeepsPairedVerificationWindow(t *testing.T) {
	for _, candidateWins := range []bool{true, false} {
		name := "base wins"
		if candidateWins {
			name = "candidate wins"
		}
		t.Run(name, func(t *testing.T) {
			s := makePromotionCandidateSyncState()
			s.PhaseEpochUS = 50e6
			s.PhaseOffsetDeg = 23
			s.RefinedState = RefinedStateCandidateObserving
			s.SetDF11VerificationResult(DF11VerificationRefinedBetter, "ok", "high", 100, 15, 0)
			s.reconcileRefinedStateMachineLocked()
			if s.RefinedState != RefinedStateCandidateVerifying || s.DF11VerificationSampleCount != 0 {
				t.Fatal("verification must start a new comparison without pre-entry scores")
			}
			started := s.CandidateVerificationStartedUnix
			target := s.verificationCandidatePeriodS
			slope := 360/target - 360/s.BasePeriodS
			for i := 1; i <= 12; i++ {
				t := float64(i * 4)
				s.residualHistory = append(s.residualHistory, residualObservation{
					EpochUS: t * 1e6, ResidualDeg: slope * t, ICAO: uint32(i % 4), Weight: 1,
				})
			}
			s.FitSpanS, s.FitICAOCount = 44, 4
			s.applyBoundedPeriodRefinement()
			s.AddRefinementResidualObservation(51e6, 100, 42, true, 4, 1, 42, "go_refiner_active")
			if s.RefinedState != RefinedStateCandidateVerifying || s.CandidateVerificationStartedUnix != started ||
				s.LastFitObservationRejectReason != "hard_outlier" || s.PeriodRefinementStatus == "all_rejected" {
				t.Fatal("compatible fit or isolated reject interrupted verification")
			}

			// Moving the live anchor must not change either held-out prediction.
			s.PhaseEpochUS, s.PhaseOffsetDeg = 60e6, 170
			period := s.BasePeriodS
			if candidateWins {
				period = target
			}
			for i := 1; i <= df11VerificationMinSamples; i++ {
				elapsed := float64(30 + i)
				observed := 23 + 360*elapsed/period
				s.ObserveDF11VerificationSameEvent(50e6+elapsed*1e6, uint32(i%4+1), observed)
			}
			s.reconcileRefinedStateMachineLocked()
			if candidateWins {
				if s.RefinedState != RefinedStateLocked || math.Abs(s.LockedEffectivePeriodS-target) > 1e-12 {
					t.Fatalf("verified candidate did not lock: %s %s", s.RefinedState, s.CandidateVerificationBlockedReason)
				}
			} else if s.RefinedState != RefinedStateCandidateVerifying || s.CandidateVerificationBlockedReason != "df11_refined_worse_than_base" {
				t.Fatalf("worse candidate was not rejected: %s %s", s.RefinedState, s.CandidateVerificationBlockedReason)
			}
		})
	}
}

func TestVerificationRestartsAfterMaterialCandidateMove(t *testing.T) {
	s := makePromotionCandidateSyncState()
	s.RefinedState = RefinedStateCandidateObserving
	s.reconcileRefinedStateMachineLocked()
	s.CandidateDeltaS += 0.001
	s.reconcileRefinedStateMachineLocked()
	if s.RefinedState != RefinedStateCandidateRefining || s.RefinedStateReason != "candidate_window_invalidated_period_change" {
		t.Fatalf("stale verification carried forward: %s %s", s.RefinedState, s.RefinedStateReason)
	}
}

func TestAcceptedReferenceEpochKeepsVerificationWindow(t *testing.T) {
	s := makePromotionCandidateSyncState()
	s.RefinedState = RefinedStateCandidateObserving
	s.PhaseEpochUS = 44e6
	s.PhaseOffsetDeg = 10
	s.reconcileRefinedStateMachineLocked()
	s.residualFitEpochUS = s.PhaseEpochUS
	s.residualFitPeriodS = s.BasePeriodS
	slope := 360/s.verificationCandidatePeriodS - 360/s.BasePeriodS
	for i := 1; i <= 11; i++ {
		epochUS := float64(i*4) * 1e6
		s.appendResidualObservationLocked(epochUS, 10+slope*(epochUS-44e6)/1e6,
			uint32(i%4+1), true, false, 1, 4, 1)
	}
	s.FitSpanS, s.FitICAOCount = 40, 4
	s.ObserveDF11VerificationSameEvent(45e6, 1, 100)
	bearing := 10 + 4*360/s.verificationCandidatePeriodS
	if !s.UpdateEpoch(48e6, bearing, 4, 1, 4, 1) {
		t.Fatalf("reference epoch rejected: %s", s.LastUpdateEpochRejectReason)
	}
	if s.RefinedState != RefinedStateCandidateVerifying || s.DF11VerificationSampleCount != 1 {
		t.Fatalf("accepted epoch cleared verification: %s, %d samples, %s, status=%s fit=%d span=%v reset=%s",
			s.RefinedState, s.DF11VerificationSampleCount, s.CandidateVerificationBlockedReason, s.PeriodRefinementStatus, s.FitObservationCount, s.FitSpanS, s.FitEpochResetReason)
	}
}
