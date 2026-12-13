package iid

import (
	"testing"
	"time"

	rcclock "github.com/caiusseverus/adsb-dashboard/radar-core/clock"
)

// strictReason is why the sync is not usable, after refreshing it.
func strictReason(s *SyncState) string {
	s.refreshSyncUsableDiagnosticsLocked()
	return s.SyncUnusableReason
}

func TestAStrictFrameKeepsTheSyncUsableThroughThinFrames(t *testing.T) {
	clock := rcclock.NewManual(time.Unix(1_800_000_000, 0))
	t.Cleanup(rcclock.Set(clock))
	s := NewSyncState(3, 4.0, 0.0, 0.0, 1.0)
	epoch := 0.0
	frame := func(nAircraft int, after time.Duration) bool {
		clock.Advance(after)
		epoch += 4_000_000.0
		return s.UpdateEpoch(epoch, s.PredictBearing(epoch), 4.0, 1.0, nAircraft, 0.5, 0xAA)
	}
	if !frame(4, 4*time.Second) || strictReason(s) != "" {
		t.Fatalf("a frame with four aircraft should be usable: %q", strictReason(s))
	}
	if !frame(2, 60*time.Second) || s.LastUpdateEpochStrictGatePass {
		t.Fatal("a two-aircraft frame should be accepted without passing the strict gate itself")
	}
	if r := strictReason(s); r != "" {
		t.Fatalf("60 s after a strict frame the sync should stay usable, got %q", r)
	}
	if !frame(2, 121*time.Second) || strictReason(s) != "strict_gate_failed" {
		t.Fatalf("181 s after the strict frame the hold should have run out, got %q", strictReason(s))
	}
	if !frame(4, 4*time.Second) || strictReason(s) != "" {
		t.Fatalf("a new strict frame should make it usable again: %q", strictReason(s))
	}
}

func TestHoldoverEndsTheStrictHold(t *testing.T) {
	clock := rcclock.NewManual(time.Unix(1_800_000_000, 0))
	t.Cleanup(rcclock.Set(clock))
	s := NewSyncState(3, 4.0, 0.0, 0.0, 1.0)
	if !s.UpdateEpoch(4_000_000.0, s.PredictBearing(4_000_000.0), 4.0, 1.0, 4, 0.5, 0xAA) {
		t.Fatal("strict frame should be accepted")
	}
	clock.Advance(4 * time.Second)
	if s.UpdateEpoch(8_000_000.0, s.PredictBearing(8_000_000.0), 4.0, 1.0, 1, 0.5, 0xAA) || !s.Holdover {
		t.Fatal("a one-aircraft frame without support should put the sync in holdover")
	}
	clock.Advance(4 * time.Second)
	if !s.UpdateEpoch(12_000_000.0, s.PredictBearing(12_000_000.0), 4.0, 1.0, 2, 0.5, 0xAA) || s.Holdover {
		t.Fatal("a two-aircraft frame should be accepted and end the holdover")
	}
	if r := strictReason(s); r != "strict_gate_failed" {
		t.Fatalf("after a holdover a thin frame must not borrow the earlier strict pass, got %q", r)
	}
}
