package iid

import "testing"

func TestRestoredVerifiedRateSurvivesAnalysis(t *testing.T) {
	const base, verified = 3.976532, 3.990
	s := NewIIDState(7)
	s.SetBasePeriod(base)
	s.RestoreVerifiedRate(base, verified)
	observed := base
	s.ApplyRotation(&RotationModel{DominantPeriodS: &observed, PrimaryDirectCount: 8, Status: "SINGLE_RADAR"})
	if got := s.FrameStateSnapshot(42); got.PeriodS != verified {
		t.Fatalf("frame period after analysis=%v want %v", got.PeriodS, verified)
	}
	if snap := s.EmissionSnapshot(); snap.OperationalPeriodSource != "go_refined_retained" {
		t.Fatalf("period source=%q want go_refined_retained", snap.OperationalPeriodSource)
	}
}

// Analysis every few minutes moves the base in small steps. They must not cost
// an IID its verified period while the two still agree within 1 %.
func TestSmallBaseChangesKeepVerifiedPeriod(t *testing.T) {
	const verified = 3.990
	s := NewIIDState(7)
	s.SetBasePeriod(3.960)
	s.RestoreVerifiedRate(3.960, verified)
	for base := 3.961; base < 4.025; base += 0.001 {
		s.SetBasePeriod(base)
		if got := s.FrameStateSnapshot(42); got.PeriodS != verified {
			t.Fatalf("base %.3f: frame period=%v want %v", base, got.PeriodS, verified)
		}
	}
	s.SetBasePeriod(4.04)
	if got := s.FrameStateSnapshot(42); got.PeriodS != 4.04 {
		t.Fatalf("a base 1.25 %% away kept the old period: %v", got.PeriodS)
	}
}
