package iid

import (
	"math"
	"testing"
)

func TestVerifiedPeriodSurvivesPhaseLossAndReacquisition(t *testing.T) {
	s := NewIIDState(7)
	s.SetBasePeriod(4)
	s.UseBeamOrigin(BeamOrigin{Lat: 52, Lon: -0.6, Generation: 1})
	s.UpdateSyncEpoch(10e6, 15, 4, 1)
	s.Sync.CandidateDeltaS = 0.01
	s.Sync.acquireRefinedLockLocked("test verification")
	const verified = 4.01

	assertRate := func(stage string) {
		t.Helper()
		got := s.FrameStateSnapshot(42)
		if !got.HasPeriod || math.Abs(got.PeriodS-verified) > 1e-12 {
			t.Fatalf("%s: frame rate=%v, want %v", stage, got.PeriodS, verified)
		}
	}
	assertRate("verified")
	// No recent aircraft position can maintain the phase.
	s.UpdateSyncEpoch(14e6, 15, 0, -1)
	if !s.Sync.Holdover {
		t.Fatal("missing reference position must invalidate phase")
	}
	assertRate("holdover")
	s.SetBasePeriod(4.001)
	assertRate("compatible change to the base")
	s.UseBeamOrigin(BeamOrigin{})
	assertRate("origin unavailable")
	if snap := s.EmissionSnapshot(); snap.SyncPresent || snap.OperationalPeriodSource != "go_refined_retained" || snap.OperationalEffectivePeriodS != verified {
		t.Fatalf("retained period and phase were not independent: present=%v period=%v source=%s",
			snap.SyncPresent, snap.OperationalEffectivePeriodS, snap.OperationalPeriodSource)
	}
	s.UseBeamOrigin(BeamOrigin{Lat: 52.02, Lon: -0.6, Generation: 1})
	s.UpdateSyncEpoch(22e6, 55, 4, 1)
	assertRate("phase reacquisition")
	if s.Sync == nil || math.Abs(circularDiff(s.Sync.PredictBearing(22e6+verified*1e6), 55)) > 1e-9 {
		t.Fatal("new phase must propagate using the verified period")
	}
	s.SetBasePeriod(5)
	if frame := s.FrameStateSnapshot(42); frame.PeriodS != 5 {
		t.Fatalf("incompatible family retained old period: %v", frame.PeriodS)
	}
}

func TestNewCandidateMustBeatRetainedPeriod(t *testing.T) {
	for _, better := range []bool{false, true} {
		s := makePromotionCandidateSyncState()
		s.verifiedPeriodS = 4.006
		s.CandidateDeltaS = 0.012
		s.PhaseEpochUS = 20e6
		s.RefinedState = RefinedStateCandidateObserving
		s.reconcileRefinedStateMachineLocked()
		if s.verificationComparisonPeriodS != 4.006 {
			t.Fatal("comparison must use the verified period")
		}
		period := 4.006
		if better {
			period = 4.012
		}
		for i := 1; i <= df11VerificationMinSamples; i++ {
			elapsed := float64(30 + i)
			s.ObserveDF11VerificationSameEvent(20e6+elapsed*1e6, uint32(i%4+1), 360*elapsed/period)
		}
		s.reconcileRefinedStateMachineLocked()
		effective, _, _ := s.SelectOperationalPeriod()
		if math.Abs(effective-period) > 1e-12 {
			t.Fatalf("better=%v: period %v, want %v, blocker %s", better, effective, period, s.CandidateVerificationBlockedReason)
		}
	}
}
