package iid

import (
	"fmt"
	"math"
	"testing"
)

func TestRefinementPerfectRadarRetainsLock(t *testing.T) {
	for _, delta := range []float64{0.0012, -0.0012} {
		for _, updateReference := range []bool{false, true} {
			t.Run(fmt.Sprintf("delta=%g/reference_updates=%t", delta, updateReference), func(t *testing.T) {
				state := NewIIDState(3)
				state.SetBasePeriod(4)
				s := makePromotionCandidateSyncState()
				state.Sync = s
				ref := uint32(0xAAAAAA)
				state.RefICAO = &ref
				s.PhaseEpochUS = 1e12
				s.PhaseOffsetDeg = 359
				s.CandidateDeltaS = delta
				s.PeriodDeltaS = delta
				s.RefinedState = RefinedStateCandidateRefining
				s.refreshOperationalPeriodLocked()
				truePeriod := 4 + delta
				for i := 1; i <= 360; i++ {
					epoch := 1e12 + float64(i)*1e6
					observed := wrap360(float64(i)/truePeriod*360 + 359)
					state.RecordBurstResidualObservation(epoch, uint32(0x100000+i%5), observed, 6, 0.5, true)
					if updateReference && i%4 == 0 {
						if !s.UpdateEpoch(epoch, observed, 4, 1, 6, 0.5, ref) {
							t.Fatalf("reference update %d rejected: %s", i, s.LastUpdateEpochRejectReason)
						}
					}
					if i == 60 {
						if math.Abs(s.CandidateDeltaS-delta) > 1e-6 {
							t.Fatalf("before promotion candidate=%g, want %g", s.CandidateDeltaS, delta)
						}
						// Supply the independent verification/promotion gates; the
						// candidate and retained fit evidence come from real ingestion.
						s.RefinedState = RefinedStateCandidateVerifying
						s.CandidateStableDeltaStepStreak = refinedCandidateStableRequired
						s.CandidateStableDeltaWindowPass = true
						s.CandidateVerificationFitEpochID = s.FitEpochID
						s.SetDF11VerificationResult(DF11VerificationRefinedBetter, "ok", "high", 100, 12, 9)
						s.reconcileRefinedStateMachineLocked()
					}
					if i >= 60 && s.RefinedState != RefinedStateLocked {
						t.Fatalf("observation %d lost lock: state=%s reason=%s candidate=%g locked=%g slope=%g", i, s.RefinedState, s.RefinedLockLostReason, s.CandidateDeltaS, s.LockedDeltaS, s.ResidualSlopeDegPerS)
					}
					if i >= 60 && math.Abs(s.EffectivePeriodS-truePeriod) > 1e-6 {
						t.Fatalf("period=%g want %g", s.EffectivePeriodS, truePeriod)
					}
				}
			})
		}
	}
}

func TestRefinementFitSurvivesSmallBaseChangeAndResets(t *testing.T) {
	for _, delta := range []float64{0.0012, -0.0012} {
		s := NewSyncState(3, 4, 1e12, 0, 1)
		truePeriod := 4 + delta
		for i := 1; i <= 180; i++ {
			if i == 70 {
				// A minor base update is below the fit-epoch reset threshold.
				s.BasePeriodS += 0.00001
				s.refreshOperationalPeriodLocked()
			}
			if i == 120 {
				s.ResetFitEpochOnModelChange("test_reset", 0xAA, "go_refiner_active")
			}
			epoch := 1e12 + float64(i)*1e6
			observed := wrap360(float64(i) / truePeriod * 360)
			residual := circularDiff(observed, s.PredictBearing(epoch))
			s.AddRefinementResidualValue(epoch, residual, 0xAA+uint32(i%5), true, 6, 0.5, 0xAA, "go_refiner_active")
			if (i >= 40 && i < 120) || i >= 150 {
				if math.Abs(s.BasePeriodS+s.CandidateDeltaS-truePeriod) > 1e-9 {
					t.Fatalf("observation %d fitted period=%g want %g", i, s.BasePeriodS+s.CandidateDeltaS, truePeriod)
				}
			}
		}
		if s.residualFitPeriodS != s.BasePeriodS {
			t.Fatal("reset did not refresh the fitting basis")
		}
	}
}

func TestRefinementRejectsInvalidPrediction(t *testing.T) {
	for _, period := range []float64{0, math.NaN(), math.Inf(1)} {
		s := NewSyncState(3, 4, 0, 0, 1)
		s.EffectivePeriodS = period
		s.AddRefinementResidualValue(1e6, 0, 0xAA, true, 6, 0.5, 0xAA, "go_refiner_active")
		if len(s.residualHistory) != 0 || s.RefinementEligibleCount != 0 {
			t.Fatalf("accepted observation with invalid prediction period %g", period)
		}
	}
}

func TestRefinementRejectsNonpositiveFittedRateWithFiniteDiagnostics(t *testing.T) {
	s := NewSyncState(3, 4, 0, 0, 1)
	for i := 1; i <= 30; i++ {
		// A one-second cadence unwraps this as -100 degrees/s, exceeding
		// the base angular rate of 90 degrees/s in the opposite direction.
		s.appendResidualObservationLocked(float64(i)*1e6, wrap360(-100*float64(i)), uint32(0xAA+i%5), true, false, 1, 6, 0.5)
	}
	s.applyBoundedPeriodRefinement()
	if s.PeriodRejectReason != "invalid_fitted_angular_rate" {
		t.Fatalf("reject reason=%q", s.PeriodRejectReason)
	}
	for _, value := range []float64{s.ProposedDeltaS, s.RequestedDeltaS, s.LastRejectedDeltaS, s.LastRejectedDeltaPPM} {
		if math.IsNaN(value) || math.IsInf(value, 0) {
			t.Fatalf("nonfinite diagnostic: %g", value)
		}
	}
}
