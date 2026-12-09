package iid

import (
	"testing"
	"time"

	rcclock "github.com/caiusseverus/adsb-dashboard/radar-core/clock"
)

func TestFrameStateSnapshotRequiresFreshVerifiedPhase(t *testing.T) {
	clock := rcclock.NewManual(time.Unix(1000, 0))
	defer rcclock.Set(clock)()
	state := NewIIDState(20)
	state.SetBasePeriod(4)
	origin := BeamOrigin{Lat: 52, Lon: 0.23, Generation: 1}
	state.UseBeamOrigin(origin)
	state.UpdateSyncEpoch(40e6, 90, 5, 1)
	state.Sync.verifiedPeriodS = 4
	if model := state.FrameStateSnapshot(1).Timing; model.PeriodS != 0 {
		t.Fatalf("unverified phase exposed: %+v", model)
	}
	state.Sync.populationPhase = populationPhaseFit{
		periodS: 4, verifiedAtS: rcclock.UnixSeconds(), verifiedEpochUS: 40e6, verifiedOffsetDeg: 90,
	}
	if model := state.FrameStateSnapshot(1).Timing; model.Origin != origin || model.PeriodS != 4 ||
		model.EpochUS != 40e6 || model.Phase != 90 {
		t.Fatalf("missing verified phase: %+v", model)
	}
	clock.Advance(31 * time.Second)
	if model := state.FrameStateSnapshot(1).Timing; model.PeriodS != 0 {
		t.Fatalf("expired phase exposed: %+v", model)
	}
}

func TestVerifiedFrameTimingForTraceDoesNotRefreshLiveDiagnostics(t *testing.T) {
	clock := rcclock.NewManual(time.Unix(1000, 0))
	defer rcclock.Set(clock)()
	state := NewIIDState(61)
	state.SetBasePeriod(4)
	state.UseBeamOrigin(BeamOrigin{Lat: 52, Lon: .23, Generation: 1})
	state.UpdateSyncEpoch(40e6, 90, 5, 1)
	sync := state.Sync
	sync.verifiedPeriodS = 4
	sync.EffectivePeriodS = 4
	sync.RefinedState = RefinedStateLocked
	sync.LastUpdated = rcclock.Now()
	sync.SyncQuality = .8
	sync.Holdover = false
	sync.PeriodAgreesWithDF = true
	sync.PeriodRejectReason = ""
	sync.LastUpdateEpochStrictGatePass = true
	sync.SyncUnusableReason = "previous_diagnostic"

	model := state.VerifiedFrameTimingForTrace()
	if model.PeriodS != 4 || model.ValidUntilUnix != 1030 || sync.SyncUnusableReason != "previous_diagnostic" {
		t.Fatalf("unexpected trace snapshot or live diagnostic mutation: %+v, %q", model, sync.SyncUnusableReason)
	}
	sync.Holdover = true
	if model := state.VerifiedFrameTimingForTrace(); model.PeriodS != 0 || sync.SyncUnusableReason != "previous_diagnostic" {
		t.Fatalf("holdover snapshot should abstain without updating diagnostics: %+v, %q", model, sync.SyncUnusableReason)
	}
}
