package iid

import (
	"math"
	"testing"
	"time"

	rcclock "github.com/caiusseverus/adsb-dashboard/radar-core/clock"
)

func TestPopulationPhaseUsesFixedRateAndHeldOutSweeps(t *testing.T) {
	clock := rcclock.NewManual(time.Unix(1_700_000_000, 0))
	defer rcclock.Set(clock)()
	for _, tc := range []struct {
		name         string
		heldOutShift float64
		nAircraft    uint32
		want         bool
	}{
		{name: "coherent across zero degrees", nAircraft: 9, want: true},
		{name: "phase drifts in later sweeps", heldOutShift: 12, nAircraft: 9},
		{name: "repeated bursts from too few aircraft", nAircraft: 3},
	} {
		t.Run(tc.name, func(t *testing.T) {
			const period = 4.012
			state := NewIIDState(61)
			state.SetBasePeriod(4)
			state.UpdateSyncEpoch(1e6, 170, 8, 1)
			state.Sync.verifiedPeriodS = period
			state.Sync.enterHoldover("missing_reference_position")
			for _, start := range []float64{0, 9} {
				for aircraft := uint32(1); aircraft <= tc.nAircraft; aircraft++ {
					elapsed := start + 0.15*float64(aircraft)
					offset := 359.0
					if aircraft%2 == 0 {
						offset += 2
					}
					if aircraft == 9 {
						offset += 90
					}
					if start > 0 {
						offset += tc.heldOutShift
					}
					for burst := range 2 {
						dt := elapsed + float64(burst)*0.001
						state.RecordDF11VerificationObservation(20e6+dt*1e6, aircraft, offset+360*dt/period)
					}
				}
			}
			if state.EmissionSnapshot().VerifiedPopulationPhase {
				t.Fatal("training or incomplete holdout granted phase authority")
			}
			state.RecordDF11VerificationObservation(37e6, 1, 0)
			snap := state.EmissionSnapshot()
			if snap.VerifiedPopulationPhase != tc.want {
				t.Fatalf("verified=%t want %t", snap.VerifiedPopulationPhase, tc.want)
			}
			if math.Abs(snap.OperationalEffectivePeriodS-period) > 1e-12 {
				t.Fatalf("phase acquisition changed applied period: %v", snap.OperationalEffectivePeriodS)
			}
			if tc.want {
				if !snap.SyncUsable || snap.SyncHoldover {
					t.Fatal("tested population phase did not reach the snapshot")
				}
				wantOffset := 359 + 360*(snap.SyncPhaseEpochUS-20e6)/1e6/period
				if math.Abs(circularDiff(snap.SyncPhaseOffsetDeg, wantOffset)) > 2 {
					t.Fatalf("wrong phase %.3f", snap.SyncPhaseOffsetDeg)
				}
				clock.Advance(31 * time.Second)
				if state.EmissionSnapshot().VerifiedPopulationPhase {
					t.Fatal("stale population phase remained usable")
				}
			}
		})
	}
}

func TestPopulationPhaseRetainsInconclusiveWindowsAndRevokesContradiction(t *testing.T) {
	for _, tc := range []struct {
		name      string
		training  int
		offset    float64
		spread    float64
		lateClose bool
		want      bool
		renews    bool
	}{
		{name: "too little training but later votes match current phase", training: 2, want: true},
		{name: "scattered later votes", training: 8, spread: 91, want: true},
		{name: "coherent contradiction", training: 2, offset: 25},
		{name: "old contradictory window cannot revoke", training: 2, offset: 25, lateClose: true, want: true},
		{name: "fresh coherent match renews verification", training: 8, want: true, renews: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			clock := rcclock.NewManual(time.Unix(1_700_000_000, 0))
			defer rcclock.Set(clock)()
			const period = 4.0
			s := NewSyncState(35, period, 4e6, 350, 1)
			s.verifiedPeriodS = period
			verifiedAt := rcclock.UnixSeconds()
			s.populationPhase = populationPhaseFit{
				periodS: period, epochUS: 13e6, verifiedEpochUS: 4e6,
				verifiedOffsetDeg: 350, verifiedAtS: verifiedAt,
				training: make(map[uint32]float64), later: make(map[uint32]float64),
			}
			const projected = 80.0 // 350° advanced by 2.25 sweeps.
			for aircraft := 1; aircraft <= tc.training; aircraft++ {
				s.populationPhase.training[uint32(aircraft)] = projected
			}
			for aircraft := 1; aircraft <= 8; aircraft++ {
				s.populationPhase.later[uint32(aircraft)] = wrap360(projected + tc.offset + tc.spread*float64(aircraft-1))
			}
			clock.Advance(20 * time.Second)
			closedUS := 30e6
			if tc.lateClose {
				closedUS = 39e6
			}
			s.observePopulationPhase(closedUS, 20, 0)

			p := &s.populationPhase
			if got := p.active(period, rcclock.UnixSeconds()); got != tc.want {
				t.Fatalf("active=%t want %t", got, tc.want)
			}
			if tc.want && !tc.renews && p.verifiedAtS != verifiedAt {
				t.Fatal("inconclusive window extended phase freshness")
			}
			if tc.renews && p.verifiedAtS != rcclock.UnixSeconds() {
				t.Fatal("passing window did not extend phase freshness")
			}
			if got, _, _ := s.SelectOperationalPeriod(); got != period {
				t.Fatalf("verification altered the period: %v", got)
			}
			clock.Advance(11 * time.Second)
			if got := p.active(period, rcclock.UnixSeconds()); got != tc.renews {
				t.Fatalf("active after old expiry=%t want %t", got, tc.renews)
			}
		})
	}
}

func TestPopulationPhaseExpirySignalsWithdrawalOnce(t *testing.T) {
	const period = 4.012
	clock := rcclock.NewManual(time.Unix(1_700_000_000, 0))
	defer rcclock.Set(clock)()
	state := NewIIDState(61)
	state.SetBasePeriod(4)
	state.UpdateSyncEpoch(1e6, 170, 8, 1)
	state.Sync.verifiedPeriodS = period
	state.Sync.populationPhase = populationPhaseFit{
		periodS: period, verifiedAtS: rcclock.UnixSeconds(), verifiedEpochUS: 1e6,
		training: map[uint32]float64{1: 170},
	}
	clock.Advance(30 * time.Second)
	if state.ExpireVerifiedPhase(rcclock.UnixSeconds()) {
		t.Fatal("phase expired at the inclusive freshness boundary")
	}
	clock.Advance(time.Second)
	if !state.ExpireVerifiedPhase(rcclock.UnixSeconds()) {
		t.Fatal("quiet-time expiry did not request a withdrawal publication")
	}
	if state.ExpireVerifiedPhase(rcclock.UnixSeconds()) {
		t.Fatal("quiet-time expiry requested a second publication")
	}
	snap := state.EmissionSnapshot()
	if snap.VerifiedPopulationPhase || snap.OperationalEffectivePeriodS != period {
		t.Fatal("expiry failed to withdraw phase independently of the verified period")
	}
	if len(state.Sync.populationPhase.training) != 1 {
		t.Fatal("expiry discarded the next population fit's training evidence")
	}
}
