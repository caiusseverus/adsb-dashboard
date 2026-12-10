package iid

import (
	"encoding/json"
	"testing"
)

// Snapshots are encoded after the state lock is released, while ingest keeps
// counting. Run with -race: a shared map also crashes the worker outright.
func TestSnapshotMapsAreSafeToEncodeDuringIngest(t *testing.T) {
	s := makeDebugSnapshotBenchmarkState()
	before := s.DebugStateSnapshot()

	done := make(chan struct{})
	go func() {
		defer close(done)
		for i := 0; i < 500; i++ {
			s.mu.Lock()
			s.Sync.rotateFitEpochLocked("phase_epoch_reacquired", fitEpochContext{})
			s.Sync.ObservationDropCountsByReason["hard_outlier"]++
			s.mu.Unlock()
		}
	}()
	for encoding := true; encoding; {
		snap := s.DebugStateSnapshot()
		for _, counts := range []map[string]uint64{snap.FitEpochResetCountByReason, snap.ObservationDropCountsByReason} {
			if _, err := json.Marshal(counts); err != nil {
				t.Fatal(err)
			}
		}
		select {
		case <-done:
			encoding = false
		default:
		}
	}
	if got := before.FitEpochResetCountByReason["phase_epoch_reacquired"]; got != 1 {
		t.Fatalf("an old snapshot changed afterwards: reset count %d, want 1", got)
	}
}
