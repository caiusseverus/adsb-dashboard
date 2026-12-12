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

func TestACodeAdoptsItsRadarsPeriodOnlyWithoutARateOfItsOwn(t *testing.T) {
	const base, radar = 5.999, 6.0003
	s := NewIIDState(18)
	if s.AdoptRadarRate(radar) {
		t.Fatal("adopted a rate before the code had a base period")
	}
	s.SetBasePeriod(base)
	if s.AdoptRadarRate(base * 1.02) {
		t.Fatal("adopted a period 2 % from the base")
	}
	if !s.AdoptRadarRate(radar) {
		t.Fatal("did not adopt the radar's period")
	}
	if got := s.FrameStateSnapshot(42); got.PeriodS != radar {
		t.Fatalf("frame period %v, want the radar's %v", got.PeriodS, radar)
	}
	if s.AdoptRadarRate(6.001) {
		t.Fatal("a second adoption replaced the first")
	}

	// A sync without a verified rate takes the radar's; one with its own keeps it.
	s = NewIIDState(18)
	s.SetBasePeriod(base)
	s.UpdateSyncEpoch(40e6, 90, 5, 1)
	if s.Sync == nil {
		t.Fatal("no sync")
	}
	if !s.AdoptRadarRate(radar) || s.Sync.verifiedPeriodS != radar {
		t.Fatalf("sync verified period %v, want %v", s.Sync.verifiedPeriodS, radar)
	}
	if snap := s.EmissionSnapshot(); snap.OperationalPeriodSource != "go_refined_retained" {
		t.Fatalf("period source %q", snap.OperationalPeriodSource)
	}
	s.Sync.verifiedPeriodS = 5.9995 // as if its own refinement had locked
	if s.AdoptRadarRate(radar) || s.Sync.verifiedPeriodS != 5.9995 {
		t.Fatalf("a locked rate was replaced: %v", s.Sync.verifiedPeriodS)
	}
}
