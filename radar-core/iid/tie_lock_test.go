package iid

import "testing"

func TestASettledTieLocksTheCandidate(t *testing.T) {
	s := makePromotionCandidateSyncState()
	s.SetDF11VerificationResult(DF11VerificationTie, "ok", "high", 100, 10.0, 10.2)
	s.reconcileRefinedStateMachineLocked()
	if s.RefinedState != RefinedStateLocked || s.RefinedLockReason != "df11_verified_tie" {
		t.Fatalf("state=%q reason=%q, want locked on a tie", s.RefinedState, s.RefinedLockReason)
	}
	if s.verifiedPeriodS != s.BasePeriodS+s.CandidateDeltaS {
		t.Fatalf("verified period %.9f, want the candidate %.9f", s.verifiedPeriodS, s.BasePeriodS+s.CandidateDeltaS)
	}
	// Later checks that still tie keep the lock.
	s.SetDF11VerificationResult(DF11VerificationTie, "ok", "high", 100, 10.0, 10.4)
	s.reconcileRefinedStateMachineLocked()
	if s.RefinedState != RefinedStateLocked {
		t.Fatalf("state=%q after a second tie, want locked", s.RefinedState)
	}
}

func TestAnUnsettledTieDoesNotLock(t *testing.T) {
	for name, set := range map[string]func(*SyncState){
		"low confidence": func(s *SyncState) { s.SetDF11VerificationResult(DF11VerificationTie, "ok", "low", 100, 10, 10) },
		"few samples": func(s *SyncState) {
			s.SetDF11VerificationResult(DF11VerificationTie, "ok", "high", df11VerificationMinSamples-1, 10, 10)
		},
		"stale": func(s *SyncState) {
			s.SetDF11VerificationResult(DF11VerificationTie, "ok", "high", 100, 10, 10)
			s.DF11VerificationUpdatedUnix -= df11VerificationStaleMaxS + 1
		},
		"refined worse": func(s *SyncState) {
			s.SetDF11VerificationResult(DF11VerificationRefinedWorse, "ok", "high", 100, 10, 14)
		},
	} {
		s := makePromotionCandidateSyncState()
		set(s)
		s.reconcileRefinedStateMachineLocked()
		if s.RefinedState == RefinedStateLocked {
			t.Errorf("%s: locked, want still verifying", name)
		}
	}
}
