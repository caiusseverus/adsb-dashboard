package iid

import "testing"

func TestBeamOriginChangeResetsPhaseButKeepsFrameBootstrap(t *testing.T) {
	s := NewIIDState(7)
	s.SetBasePeriod(4)
	ref := uint32(42)
	s.RefICAO = &ref
	origin := BeamOrigin{Lat: 52, Lon: -0.6, Generation: 1}
	s.UseBeamOrigin(origin)
	phase := NewSyncState(7, 4, 1e6, 20, 1)
	s.Sync = phase
	if got := s.UseBeamOrigin(BeamOrigin{Lat: 52.001, Lon: -0.6, Generation: 1}); got != origin || s.Sync != phase {
		t.Fatal("nearby estimates should preserve the pinned origin and phase")
	}
	for _, next := range []BeamOrigin{
		{Lat: 52.02, Lon: -0.6, Generation: 1},
		{Lat: 52.02, Lon: -0.6, Generation: 2},
		{},
	} {
		s.Sync = phase
		if got := s.UseBeamOrigin(next); got != next || s.Sync != nil {
			t.Fatalf("origin transition retained old phase: %+v", got)
		}
		frame := s.FrameStateSnapshot(ref)
		if !frame.HasPeriod || frame.PeriodS != 4 || !frame.HasReference || frame.ReferenceICAO != ref {
			t.Fatalf("origin transition interrupted frame bootstrap: %+v", frame)
		}
	}
}
