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

// A frame sync fit to time frames on its own, with epoch 40 s at 90 degrees on
// a 4 s period.
func timedSyncState(t *testing.T) *IIDState {
	t.Helper()
	state := NewIIDState(62)
	state.SetBasePeriod(4)
	state.UseBeamOrigin(BeamOrigin{Lat: 52, Lon: .23, Generation: 1})
	state.UpdateSyncEpoch(40e6, 90, 5, 1)
	sync := state.Sync
	sync.verifiedPeriodS, sync.EffectivePeriodS, sync.RefinedState = 4, 4, RefinedStateLocked
	sync.LastUpdated, sync.SyncQuality, sync.Holdover = rcclock.Now(), .8, false
	sync.PeriodAgreesWithDF, sync.PeriodRejectReason, sync.LastUpdateEpochStrictGatePass = true, "", true
	sync.AcceptedResidualEMA = 2
	return state
}

func TestATightFrameSyncOutranksAPopulationPhaseThatDisagrees(t *testing.T) {
	clock := rcclock.NewManual(time.Unix(1000, 0))
	defer rcclock.Set(clock)()
	for _, tc := range []struct {
		name        string
		popOffset   float64 // population phase at the sync's epoch
		accepted    float64
		wantPhase   float64
		wantFromPop bool
	}{
		{"agrees: the population phase is used", 93, 2, 93, true},
		{"disagrees: the tight frame sync is used", 250, 2, 90, false},
		{"disagrees but the frame sync is loose: population phase", 250, 15, 250, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			state := timedSyncState(t)
			state.Sync.AcceptedResidualEMA = tc.accepted
			// Verified two periods earlier, so it is compared after carrying it forward.
			state.Sync.populationPhase = populationPhaseFit{
				periodS: 4, verifiedAtS: rcclock.UnixSeconds(), verifiedEpochUS: 32e6, verifiedOffsetDeg: tc.popOffset,
			}
			model := state.FrameStateSnapshot(1).Timing
			if model.PeriodS != 4 || model.Phase != tc.wantPhase {
				t.Fatalf("frames timed at %+v, want phase %v", model, tc.wantPhase)
			}
			if trace := state.VerifiedFrameTimingForTrace(); trace.Phase != tc.wantPhase {
				t.Fatalf("trace timing %+v disagrees with the frames'", trace)
			}
			_, _, offset, population, ok := state.BeamPhase()
			if !ok || population != tc.wantFromPop || offset != tc.wantPhase {
				t.Fatalf("beam phase %v (population %v, ok %v), want %v (population %v)", offset, population, ok, tc.wantPhase, tc.wantFromPop)
			}
			snap := state.DebugStateSnapshot()
			if snap.VerifiedPopulationPhase != tc.wantFromPop || snap.SyncPhaseOffsetDeg != tc.wantPhase {
				t.Fatalf("snapshot reports population %v at %v", snap.VerifiedPopulationPhase, snap.SyncPhaseOffsetDeg)
			}
		})
	}
}

func TestTheBeamPhaseFallsBackToAUsableFrameSync(t *testing.T) {
	clock := rcclock.NewManual(time.Unix(1000, 0))
	defer rcclock.Set(clock)()
	state := timedSyncState(t)
	state.Sync.verifiedPeriodS = 0 // no verified period, so no frame timing
	if _, _, offset, population, ok := state.BeamPhase(); !ok || population || offset != 90 {
		t.Fatalf("beam phase %v, population %v, ok %v", offset, population, ok)
	}
	state.Sync.Holdover = true
	if _, _, _, _, ok := state.BeamPhase(); ok {
		t.Fatal("a sync in holdover gave a beam phase")
	}
}

func TestAFrameSyncStillRefiningItsPeriodCanOutrankThePopulationPhase(t *testing.T) {
	clock := rcclock.NewManual(time.Unix(1000, 0))
	defer rcclock.Set(clock)()
	state := timedSyncState(t)
	state.Sync.RefinedState = RefinedStateCandidateRefining
	state.Sync.populationPhase = populationPhaseFit{
		periodS: 4, verifiedAtS: rcclock.UnixSeconds(), verifiedEpochUS: 32e6, verifiedOffsetDeg: 250,
	}
	if model := state.FrameStateSnapshot(1).Timing; model.PeriodS != 4 || model.Phase != 90 {
		t.Fatalf("frames timed at %+v, want the frame sync's 90", model)
	}
	state.Sync.populationPhase.verifiedOffsetDeg = 93 // now they agree
	if model := state.FrameStateSnapshot(1).Timing; model.Phase != 93 {
		t.Fatalf("frames timed at %+v, want the population phase's 93", model)
	}
	state.Sync.populationPhase = populationPhaseFit{}
	if model := state.FrameStateSnapshot(1).Timing; model.PeriodS != 0 {
		t.Fatalf("a sync still refining its period timed frames on its own: %+v", model)
	}
}
