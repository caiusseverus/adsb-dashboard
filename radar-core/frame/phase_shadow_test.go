package frame

import (
	"reflect"
	"testing"

	"github.com/caiusseverus/adsb-dashboard/radar-core/burst"
	rcclock "github.com/caiusseverus/adsb-dashboard/radar-core/clock"
	"github.com/caiusseverus/adsb-dashboard/radar-core/iid"
	"github.com/caiusseverus/adsb-dashboard/radar-core/protocol"
)

func TestPhaseShadowFreezesPreUpdateModelWithoutChangingFrame(t *testing.T) {
	before := iid.FrameTiming{
		Origin: iid.BeamOrigin{Generation: 1}, PeriodS: 4, EpochUS: 40e6,
		ValidUntilUnix: rcclock.UnixSeconds() + 30,
	}
	after := before
	after.Phase = 90
	state := iid.FrameStateSnapshot{
		HasPeriod: true, PeriodS: 4, HasReference: true, ReferenceICAO: 1,
		FamilyEligibility: iid.FamilyEligible, Timing: after,
	}
	north := iid.PositionSnapshot{Present: true, Fresh: true, Lat: 1}
	east := iid.PositionSnapshot{Present: true, Fresh: true, Lon: 1}
	run := func(traced bool) (*protocol.FrameReady, []FamilyTraceEntry) {
		acc := New(61, nil, nil)
		acc.SetFrameReadyOutputEnabled(false)
		if traced {
			acc.EnableFamilyTrace()
		}
		var result *protocol.FrameReady
		acc.OnFrameEmitted = func(frame *protocol.FrameReady) { result = frame }
		fire := func(icao uint32, arrival float64, pos iid.PositionSnapshot) {
			trace := &BurstTraceContext{Before: before, Burst: burst.FiredBurst{
				ICAO: icao, CentroidUS: arrival, SimpleCentroidUS: arrival + 200, SpanUS: 800,
			}}
			acc.OnBurstContext(icao, arrival, 3, nil, state, pos, trace)
		}
		fire(1, 40e6, north)
		fire(2, 41e6, east)
		fire(3, 42e6, east)
		fire(1, 45e6, north)
		return result, acc.FamilyTrace()
	}
	baseline, _ := run(false)
	traced, records := run(true)
	if traced == nil || !reflect.DeepEqual(baseline, traced) {
		t.Fatalf("shadow changed emitted frame: %+v / %+v", baseline, traced)
	}
	if len(records) < 3 || records[0].Gate != "reference_opened" || records[0].PhaseShadow.Status != "would_keep" ||
		records[0].PhaseShadow.Model == nil || *records[0].PhaseShadow.Model != before {
		t.Fatalf("opening decision did not retain the pre-update model: %+v", records)
	}
	if records[1].PhaseShadow.Status != "would_keep" || records[2].PhaseShadow.Status != "would_reject" ||
		records[2].BurstTiming.SpanUS != 800 || records[2].BurstTiming.SimpleCentroidUS != 42e6+200 {
		t.Fatalf("unexpected phase or timing trace: %+v", records)
	}
}

func TestPhaseShadowAbstainsOnUnavailableOrChangedTiming(t *testing.T) {
	timing := iid.FrameTiming{Origin: iid.BeamOrigin{Generation: 1}, PeriodS: 4, EpochUS: 40e6, ValidUntilUnix: 100}
	east := iid.PositionSnapshot{Present: true, Fresh: true, Lon: 1}
	for _, tc := range []struct {
		name            string
		frozen, current iid.FrameTiming
		now             float64
		want            string
	}{
		{"missing", iid.FrameTiming{}, timing, 99, "no_opening_model"},
		{"expired", timing, timing, 101, "opening_model_expired"},
		{"withdrawn", timing, iid.FrameTiming{}, 99, "phase_unavailable_or_model_changed"},
		{"changed generation", timing, iid.FrameTiming{Origin: iid.BeamOrigin{Generation: 2}, PeriodS: 4}, 99, "phase_unavailable_or_model_changed"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			frame := liveFrame{shadowTiming: tc.frozen}
			if got := frame.scorePhaseShadow(tc.current, east, 41e6, tc.now, false); got.Status != tc.want || got.ResidualDeg != nil {
				t.Fatalf("decision = %+v, want %s", got, tc.want)
			}
		})
	}
}
