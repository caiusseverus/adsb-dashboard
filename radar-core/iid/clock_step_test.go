package iid

import (
	"math"
	"testing"
	"time"

	rcclock "github.com/caiusseverus/adsb-dashboard/radar-core/clock"
)

// The backend continues its timeline over a receiver restart from its own
// clock, so event times can step by tens of milliseconds. Phase must follow
// the step, and the period must not be pulled away by it.
func TestPhaseRelocksAfterClockStep(t *testing.T) {
	const (
		stepUS   = 50_000.0
		aircraft = 8
		stepAt   = 60 // sweeps
	)
	for _, period := range []float64{4.012, 12.02} {
		clock := rcclock.NewManual(time.Unix(1_700_000_000, 0))
		restore := rcclock.Set(clock)
		state := NewIIDState(61)
		state.SetBasePeriod(period)
		relocked := -1
		// The true beam is at 0 degrees at time zero; after the step, every
		// time is reported late by stepUS.
		for sweep := 0; sweep < stepAt+90; sweep++ {
			shift := 0.0
			if sweep >= stepAt {
				shift = stepUS
			}
			for a := uint32(1); a <= aircraft; a++ {
				bearing := float64(a) * 360 / (aircraft + 1)
				at := 1e6 + (float64(sweep)+bearing/360)*period*1e6 + shift
				state.RecordDF11VerificationObservation(at, a, bearing)
			}
			epoch := 1e6 + float64(sweep)*period*1e6 + shift
			state.UpdateSyncEpoch(epoch, 0, aircraft, 0.5)
			if sweep == 10 {
				state.Sync.verifiedPeriodS = period // past its first checks
			}
			clock.Advance(time.Duration(period * float64(time.Second)))

			snap := state.EmissionSnapshot()
			predicted := snap.SyncPhaseOffsetDeg + 360*(epoch-snap.SyncPhaseEpochUS)/1e6/period
			err := math.Abs(circularDiff(0, predicted))
			if p := snap.OperationalEffectivePeriodS; math.Abs(p-period)/period > 1e-4 {
				t.Fatalf("period %.3f: sweep %d moved the period to %.6f", period, sweep, p)
			}
			switch {
			case sweep >= 30 && sweep < stepAt && err > 0.1:
				t.Fatalf("period %.3f: not locked before the step, %.2f deg out", period, err)
			case sweep >= stepAt && err <= 1:
				if relocked < 0 {
					relocked = sweep - stepAt
				}
			case sweep >= stepAt:
				relocked = -1
			}
		}
		restore()
		t.Logf("period %.3f: %.1f deg step, within 1 deg after %d sweeps", period, 360*stepUS/1e6/period, relocked)
		if relocked < 0 || relocked > 15 {
			t.Errorf("period %.3f: relocked after %d sweeps, want at most 15", period, relocked)
		}
	}
}
