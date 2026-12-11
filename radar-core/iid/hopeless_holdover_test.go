package iid

import (
	"testing"
	"time"

	rcclock "github.com/caiusseverus/adsb-dashboard/radar-core/clock"
)

// stuckSync returns an IID whose sync has been in holdover for heldS seconds,
// rejecting every reference, with a rate verified under the failed lock.
func stuckSync(t *testing.T, heldS float64, rejects int, fitSupport bool) (*IIDState, float64) {
	t.Helper()
	clock := rcclock.NewManual(time.Unix(1_800_000_000, 0))
	t.Cleanup(rcclock.Set(clock))
	s := NewIIDState(5)
	s.SetBasePeriod(7.9925)
	s.UseBeamOrigin(BeamOrigin{Lat: 52, Lon: 0, Generation: 1})
	s.UpdateSyncEpoch(1e6, 100, 3, 1)
	if s.Sync == nil {
		t.Fatal("sync did not start")
	}
	clock.AdvanceTo(time.Unix(1_800_001_000, 0))
	now := rcclock.UnixSeconds()
	s.Sync.verifiedPeriodS = 7.9887
	s.Sync.Holdover = true
	s.Sync.HoldoverEnteredUnix = now - heldS
	s.Sync.LastAcceptedEpochAtUnix = now - heldS
	s.Sync.ConsecutiveHardResidualRejects = uint64(rejects)
	s.Sync.ReacquireFitSupportOK = fitSupport
	return s, now
}

func TestAHopelessHoldoverRestartsAcquisition(t *testing.T) {
	s, _ := stuckSync(t, 400, 25, false)
	old := s.Sync
	s.UpdateSyncEpoch(1001e6, 120, 3, 1)
	if s.Sync == nil || s.Sync == old {
		t.Fatal("sync was not restarted from this burst")
	}
	if s.Sync.Holdover || s.Sync.verifiedPeriodS != 0 || s.retainedPeriodS != 0 {
		t.Fatalf("restart kept the failed lock: holdover %v verified %v retained %v",
			s.Sync.Holdover, s.Sync.verifiedPeriodS, s.retainedPeriodS)
	}
	if got := s.DebugStateSnapshot().HoldoverRestarts; got != 1 {
		t.Fatalf("restarts = %d", got)
	}
}

func TestAHoldoverThatCanStillRecoverIsKept(t *testing.T) {
	for name, c := range map[string]struct {
		heldS      float64
		rejects    int
		fitSupport bool
	}{
		"short":         {200, 25, false},
		"few rejects":   {400, 10, false},
		"fit supported": {400, 25, true},
	} {
		t.Run(name, func(t *testing.T) {
			s, _ := stuckSync(t, c.heldS, c.rejects, c.fitSupport)
			old := s.Sync
			s.UpdateSyncEpoch(1001e6, 120, 3, 1)
			if s.Sync != old || s.DebugStateSnapshot().HoldoverRestarts != 0 {
				t.Fatal("sync restarted although it could still recover")
			}
		})
	}
}
