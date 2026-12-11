package iid

import (
	"math"
	"testing"
	"time"

	rcclock "github.com/caiusseverus/adsb-dashboard/radar-core/clock"
)

func TestSparsePhaseReacquiresFromOneTrackAndExpiresIndependently(t *testing.T) {
	clock := rcclock.NewManual(time.Unix(1_700_000_000, 0))
	defer rcclock.Set(clock)()

	const base, period = 3.976532217, 3.999143781
	const epoch = 500e6
	state := NewIIDState(61)
	state.SetBasePeriod(base)
	state.retainedPeriodS = period
	state.useRetainedRateWithoutPhaseLocked()

	if state.ObserveSparsePhase(epoch, 1, 359) {
		t.Fatal("phase used a rate without a site")
	}
	state.UseBeamOrigin(BeamOrigin{Lat: 50.506, Lon: -2.523, Generation: 1})
	// The anchor heard again proves nothing: only two other aircraft confirm it.
	observations := []struct {
		elapsedSweeps float64
		icao          uint32
		bearingDeg    float64
		wantPhase     bool
	}{
		{0, 1, 359, false},
		{0.01, 2, 2.6, false}, // duplicate on the same sweep
		{1, 1, 1, false},      // the anchor itself
		{1.2, 2, 0.5, false},  // first other aircraft
		{1.5, 3, 212, false},  // inconsistent phase
		{1.7, 2, 0.8, false},  // the same other aircraft again
		{2, 3, 358, true},
	}
	for _, obs := range observations {
		verified := state.ObserveSparsePhase(epoch+obs.elapsedSweeps*period*1e6, obs.icao, obs.bearingDeg)
		if verified != obs.wantPhase || state.EmissionSnapshot().VerifiedPopulationPhase != obs.wantPhase {
			t.Fatalf("observation at %.2f sweeps: verified=%v want %v", obs.elapsedSweeps, verified, obs.wantPhase)
		}
	}
	snapshot := state.EmissionSnapshot()
	if !snapshot.SyncUsable || snapshot.SyncHoldover || math.Abs(circularDiff(snapshot.SyncPhaseOffsetDeg, 359)) > 1e-6 {
		t.Fatalf("phase did not publish the circular median: %v", snapshot.SyncPhaseOffsetDeg)
	}
	for sweep := 3; sweep <= 5; sweep++ {
		if state.ObserveSparsePhase(epoch+float64(sweep)*period*1e6, 1, 25) {
			t.Fatal("contradictory sparse observations replaced fresh verified phase")
		}
	}
	clock.Advance(31 * time.Second)
	if state.EmissionSnapshot().VerifiedPopulationPhase {
		t.Fatal("old sparse phase remained authoritative")
	}
	if actual := state.OperationalPeriodSnapshot(); actual == nil || *actual != period {
		t.Fatalf("phase expiry lost the retained rate: %v", actual)
	}
	for sweep := 10; sweep <= 12; sweep++ {
		if verified := state.ObserveSparsePhase(epoch+float64(sweep)*period*1e6, uint32(sweep), 25); verified != (sweep == 12) {
			t.Fatalf("expired phase was not reacquired on the third new observation, sweep %d, verified %v", sweep, verified)
		}
	}
}

func TestSparsePhaseAcquiresFromThreeDistinctTracks(t *testing.T) {
	const period = 4.0
	state := NewIIDState(61)
	state.SetBasePeriod(period)
	state.retainedPeriodS = period
	state.UseBeamOrigin(BeamOrigin{Lat: 50.506, Lon: -2.523, Generation: 1})

	if state.ObserveSparsePhase(1e6, 1, 350) || state.ObserveSparsePhase(1.5e6, 2, 35) ||
		state.ObserveSparsePhase(1.6e6, 2, 44) {
		t.Fatal("a duplicate aircraft confirmed phase")
	}
	if !state.ObserveSparsePhase(2e6, 3, 80) {
		t.Fatal("three distinct agreeing aircraft did not acquire phase")
	}
}
