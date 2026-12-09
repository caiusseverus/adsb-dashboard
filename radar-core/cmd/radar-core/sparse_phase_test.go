package main

import (
	"testing"

	"github.com/caiusseverus/adsb-dashboard/radar-core/burst"
	"github.com/caiusseverus/adsb-dashboard/radar-core/iid"
)

func TestSparsePhaseBurstPathRequiresFreshPositionAndAdmissibleFamily(t *testing.T) {
	const base, rate = 3.976532217, 3.999143781
	e := newEngine()
	s := iid.NewIIDState(61)
	s.SetBasePeriod(base)
	s.RestoreVerifiedRate(base, rate)
	s.UseBeamOrigin(iid.BeamOrigin{Lat: 50.506, Lon: -2.523, Generation: 1})
	ctx := burstContext{
		position:          iid.PositionSnapshot{Present: true, Fresh: true, AgeS: 1},
		bearingPresent:    true,
		bearingDeg:        359,
		familyEligibility: iid.FamilyUnknown,
	}
	fire := func(sweep int, context burstContext) {
		t.Helper()
		e.maybeObserveDF11Verification(s,
			&burst.FiredBurst{IID: 61, ICAO: 0xAA, CentroidUS: 10e6 + float64(sweep)*rate*1e6}, &context)
	}
	fire(0, ctx)
	stale := ctx
	stale.position.AgeS = 9
	fire(1, stale)
	residualFamily := ctx
	residualFamily.familyEligibility = iid.FamilyIneligible
	fire(2, residualFamily)
	fire(3, ctx)
	if snap := s.EmissionSnapshot(); snap.VerifiedPopulationPhase {
		t.Fatal("stale or residual-family burst counted for sparse phase")
	}
	fire(4, ctx)
	if snap := s.EmissionSnapshot(); !snap.VerifiedPopulationPhase {
		t.Fatal("eligible bursts through the worker did not reacquire phase")
	}
}
