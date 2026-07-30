package frame

import (
	"testing"

	"github.com/caiusseverus/adsb-dashboard/radar-core/iid"
	"github.com/caiusseverus/adsb-dashboard/radar-core/output"
	"github.com/caiusseverus/adsb-dashboard/radar-core/protocol"
)

func TestDisabledFrameReadyOutputStillInvokesInternalConsumer(t *testing.T) {
	writer := output.NewWriter()
	t.Cleanup(writer.Close)
	acc := New(3, writer, iid.NewPositionCache())
	acc.SetFrameReadyOutputEnabled(false)
	acc.frame = &liveFrame{
		refICAO:      0xAA,
		refLat:       51.5,
		refLon:       -0.1,
		refArrivalUS: 40_000_000,
		nAircraft:    3,
		observations: []protocol.FrameObservation{
			{ICAO: 0xBB, Lat: 51.6, Lon: -0.2, ArrivalUS: 40_500_000},
			{ICAO: 0xCC, Lat: 51.7, Lon: -0.3, ArrivalUS: 41_000_000},
		},
		seenICAOs: map[uint32]struct{}{0xBB: {}, 0xCC: {}},
	}

	var internal *protocol.FrameReady
	acc.OnFrameEmitted = func(frame *protocol.FrameReady) {
		internal = frame
	}
	acc.OnBurstContext(
		0xAA,
		44_000_000,
		2,
		nil,
		iid.FrameStateSnapshot{
			HasPeriod:         true,
			PeriodS:           4,
			HasReference:      true,
			ReferenceICAO:     0xAA,
			FamilyEligibility: iid.FamilyEligible,
		},
		iid.PositionSnapshot{
			Present: true,
			Fresh:   true,
			Lat:     51.5,
			Lon:     -0.1,
		},
	)

	if internal == nil || internal.FrameIndex != 1 || len(internal.Observations) != 2 {
		t.Fatalf("internal frame consumer did not receive completed frame: %+v", internal)
	}
	messages := writer.StatsSnapshot()["messages"].(map[string]interface{})
	if _, emitted := messages["FRAME_READY"]; emitted {
		t.Fatalf("disabled external FRAME_READY was queued: %+v", messages["FRAME_READY"])
	}
}
