package iid

import (
	"testing"
	"time"

	rcclock "github.com/caiusseverus/adsb-dashboard/radar-core/clock"
)

// A radar turning 0.4 % off the verified period drifts about 3 degrees between
// the training and held-out windows, which the check accepts, and 13 degrees by
// the end of the 30 s the phase would stay in use. The guard must refuse it.
func TestPopulationPhaseLapsesWhenTheRadarDriftsOffThePeriod(t *testing.T) {
	for _, tc := range []struct {
		name      string
		rateError float64
		want      bool
	}{
		{name: "steady radar", want: true},
		{name: "radar 0.4 % fast", rateError: 0.004},
	} {
		t.Run(tc.name, func(t *testing.T) {
			clock := rcclock.NewManual(time.Unix(1_700_000_000, 0))
			defer rcclock.Set(clock)()
			const period = 4.012
			truePeriod := period * (1 - tc.rateError)
			state := NewIIDState(61)
			state.SetBasePeriod(4)
			state.UpdateSyncEpoch(1e6, 170, 8, 1)
			state.Sync.verifiedPeriodS = period
			state.Sync.enterHoldover("missing_reference_position")
			for _, start := range []float64{0, 9} {
				for aircraft := uint32(1); aircraft <= 8; aircraft++ {
					dt := start + 0.15*float64(aircraft)
					state.RecordDF11VerificationObservation(20e6+dt*1e6, aircraft, 359+360*dt/truePeriod)
				}
			}
			state.RecordDF11VerificationObservation(37e6, 1, 0)
			if got := state.EmissionSnapshot().VerifiedPopulationPhase; got != tc.want {
				t.Fatalf("verified=%t want %t", got, tc.want)
			}
			if !tc.want {
				return
			}
			clock.Advance(29 * time.Second)
			if !state.EmissionSnapshot().VerifiedPopulationPhase {
				t.Fatal("a steady radar's phase lapsed early")
			}
		})
	}
}
