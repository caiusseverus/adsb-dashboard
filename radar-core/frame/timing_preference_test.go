package frame

import (
	"testing"

	"github.com/caiusseverus/adsb-dashboard/radar-core/iid"
	"github.com/caiusseverus/adsb-dashboard/radar-core/protocol"
)

func TestAccumulatorPrefersVerifiedTimingForDuplicateBursts(t *testing.T) {
	model := iid.FrameTiming{Origin: iid.BeamOrigin{Generation: 1}, PeriodS: 4, EpochUS: 40e6}
	for _, tc := range []struct {
		name                 string
		timing               iid.FrameTiming
		referenceUS, firstUS float64
		secondUS, wantUS     float64
		stale, ineligible    bool
	}{
		{"late improvement", model, 40e6, 40.8e6, 41e6, 41e6, false, false},
		{"first is better", model, 40e6, 41e6, 41.1e6, 41e6, false, false},
		{"gain below margin", model, 40e6, 40.985e6, 41e6, 40.985e6, false, false},
		{"unchanged without verified timing", iid.FrameTiming{}, 40e6, 40.8e6, 41e6, 40.8e6, false, false},
		{"reference off beam", model, 40.2e6, 40.8e6, 41e6, 40.8e6, false, false},
		{"candidate outside beam", model, 40e6, 40.6e6, 40.9e6, 40.6e6, false, false},
		{"stale candidate", model, 40e6, 40.8e6, 41e6, 40.8e6, true, false},
		{"ineligible family", model, 40e6, 40.8e6, 41e6, 40.8e6, false, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			acc := New(20, nil, nil)
			acc.SetFrameReadyOutputEnabled(false)
			var completed *protocol.FrameReady
			acc.OnFrameEmitted = func(frame *protocol.FrameReady) { completed = frame }
			state := iid.FrameStateSnapshot{
				HasPeriod: true, PeriodS: 4, HasReference: true, ReferenceICAO: 1,
				FamilyEligibility: iid.FamilyEligible, Timing: tc.timing,
			}
			north := iid.PositionSnapshot{Present: true, Fresh: true, Lat: 1}
			east := iid.PositionSnapshot{Present: true, Fresh: true, Lon: 1}
			south := iid.PositionSnapshot{Present: true, Fresh: true, Lat: -1}
			acc.OnBurstContext(1, tc.referenceUS, 3, nil, state, north)
			acc.OnBurstContext(2, tc.firstUS, 3, nil, state, east)
			east.Fresh = !tc.stale
			if tc.ineligible {
				state.FamilyEligibility = iid.FamilyIneligible
			}
			acc.OnBurstContext(2, tc.secondUS, 2, nil, state, east)
			state.FamilyEligibility = iid.FamilyEligible
			acc.OnBurstContext(3, 42e6, 3, nil, state, south)
			acc.OnBurstContext(1, 45e6, 3, nil, state, north)
			if completed == nil || len(completed.Observations) != 2 || completed.Observations[0].ArrivalUS != tc.wantUS {
				t.Fatalf("want one selected burst at %v and one other observation, got %+v", tc.wantUS, completed)
			}
		})
	}
}
