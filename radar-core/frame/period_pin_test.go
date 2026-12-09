package frame

import (
	"testing"

	"github.com/caiusseverus/adsb-dashboard/radar-core/iid"
	"github.com/caiusseverus/adsb-dashboard/radar-core/protocol"
)

func TestAccumulatorPinsPeriodUntilFrameCloses(t *testing.T) {
	for _, tc := range []struct {
		name string
		next float64
	}{
		{"shorter", 3},
		{"longer", 5},
	} {
		t.Run(tc.name, func(t *testing.T) {
			acc := New(61, nil, nil)
			acc.SetFrameReadyOutputEnabled(false)
			var frames []*protocol.FrameReady
			acc.OnFrameEmitted = func(frame *protocol.FrameReady) {
				frames = append(frames, frame)
			}
			state := iid.FrameStateSnapshot{
				HasPeriod: true, PeriodS: 4, HasReference: true,
				ReferenceICAO: 1, FamilyEligibility: iid.FamilyEligible,
			}
			burst := func(icao uint32, seconds float64) {
				acc.OnBurstContext(icao, seconds*1e6, 2, nil, state, iid.PositionSnapshot{Fresh: true})
			}
			burst(1, 40)
			burst(2, 41)
			state.PeriodS = tc.next
			burst(3, 43.5)
			if len(frames) != 0 || acc.Diagnostics().OpenFrameNAircraft != 3 {
				t.Fatal("mid-sweep period update changed observation admission")
			}
			burst(1, 44)
			if len(frames) != 1 || frames[0].PeriodS != 4 || len(frames[0].Observations) != 2 {
				t.Fatalf("first frame did not close at 44s with its original period and observations: %+v", frames)
			}
			burst(2, 45)
			burst(3, 46)
			burst(1, 44+tc.next)
			if len(frames) != 2 || frames[1].RefArrivalUS != 44e6 || frames[1].PeriodS != tc.next {
				t.Fatalf("next frame did not use the updated period: %+v", frames)
			}
		})
	}
}
