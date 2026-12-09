package frame

import (
	"testing"

	"github.com/caiusseverus/adsb-dashboard/radar-core/iid"
)

func TestFamilyTraceCapturesRejectedSweepBursts(t *testing.T) {
	acc, _, _ := newTestAccumulator()
	const refICAO, otherICAO, sweepStartUS = 1, 2, 1_000_000.0
	state := iid.FrameStateSnapshot{
		HasPeriod: true, PeriodS: 4,
		HasReference: true, ReferenceICAO: refICAO,
		FamilyEligibility: iid.FamilyEligible,
	}
	position := iid.PositionSnapshot{Present: true, Fresh: true, Lat: 50, Lon: 1, AgeS: 1.5, SourceUnixS: 10}
	acc.OnBurstContext(refICAO, sweepStartUS, 4, nil, state, position)

	state.FamilyEligibility = iid.FamilyIneligible
	acc.OnBurstContext(otherICAO, sweepStartUS+100, 4, nil, state, position)
	if acc.FamilyTrace() != nil {
		t.Fatal("family trace should be disabled by default")
	}

	acc.EnableFamilyTrace()
	for i := 0; i <= familyTraceLimit; i++ {
		acc.OnBurstContext(otherICAO, sweepStartUS+200+float64(i), 4, nil, state, position)
	}
	trace := acc.FamilyTrace()
	if len(trace) != familyTraceLimit || trace[0].BurstArrivalUS != sweepStartUS+201 ||
		trace[len(trace)-1].BurstArrivalUS != sweepStartUS+200+familyTraceLimit {
		t.Fatalf("unexpected ring size or chronological order: length %d", len(trace))
	}
	entry := trace[0]
	if entry.ICAO != otherICAO || entry.RefICAO != refICAO || entry.RefArrivalUS != sweepStartUS ||
		entry.PeriodS != 4 || entry.Replies != 4 || entry.FamilyEligibility != iid.FamilyIneligible ||
		!entry.PhaseGateWouldPass || !entry.PositionPresent || !entry.PositionFresh || entry.PositionAgeS != 1.5 {
		t.Fatalf("unexpected recording: %+v", entry)
	}
	diag := acc.Diagnostics()
	if diag.OpenFrameNObs != 0 || diag.GateCounts["obs_not_dominant"] != familyTraceLimit+2 {
		t.Fatalf("family gate changed while tracing: %+v", diag)
	}
	acc.Reset()
	if reset := acc.FamilyTrace(); reset == nil || len(reset) != 0 {
		t.Fatalf("reset should clear entries and retain opt-in: %+v", reset)
	}
}

func TestFamilyTraceRecordsDuplicateWithoutChangingChosenBurst(t *testing.T) {
	acc, _, _ := newTestAccumulator()
	acc.EnableFamilyTrace()
	state := iid.FrameStateSnapshot{
		HasPeriod: true, PeriodS: 4, HasReference: true, ReferenceICAO: 1,
		FamilyEligibility: iid.FamilyEligible,
	}
	pos := iid.PositionSnapshot{Present: true, Fresh: true, Lat: 50, Lon: 1, AgeS: .5, SourceUnixS: 10}
	acc.OnBurstContext(1, 1e6, 5, nil, state, pos)
	acc.OnBurstContext(2, 2e6, 4, nil, state, pos)
	acc.OnBurstContext(2, 2.2e6, 6, nil, state, pos)
	trace := acc.FamilyTrace()
	if len(trace) != 2 || trace[0].Gate != "observation_admitted" || trace[0].FamilyEligibility != iid.FamilyEligible ||
		trace[1].Gate != "duplicate_icao" || trace[1].BurstArrivalUS != 2.2e6 ||
		trace[1].RefArrivalUS != 1e6 || trace[1].Replies != 6 || trace[1].PositionAgeS != .5 {
		t.Fatalf("unexpected duplicate trace: %+v", trace)
	}
	if len(acc.frame.observations) != 1 || acc.frame.observations[0].ArrivalUS != 2e6 {
		t.Fatalf("trace changed the chosen observation: %+v", acc.frame.observations)
	}
}
