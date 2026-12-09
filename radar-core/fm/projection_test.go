package fm

import (
	"math"
	"testing"

	"github.com/caiusseverus/adsb-dashboard/radar-core/protocol"
)

// With three aircraft every pair circle shares an aircraft, so the only
// admissible crossing is the radar itself and any error is geometric. Timings
// are noise-free and follow great-circle bearings from the radar. Sites where
// this minimal layout trips the ambiguity gate are not usable here.
func TestSolveRecoversDistantRadarFromSphericalBearings(t *testing.T) {
	const recvLat, recvLon, periodS = 51.5, 0.2, 4.0
	for name, site := range map[string][2]float64{
		"southwest":     {50.56, -2.44},
		"south":         {51.15, -0.18},
		"west":          {52.08, -0.63},
		"far_northwest": {53.40, -2.60},
	} {
		t.Run(name, func(t *testing.T) {
			frame := &protocol.FrameReady{MsgType: protocol.MsgFrameReady, IID: 3, FrameIndex: 1, PeriodS: periodS, Quality: "good"}
			for i, ac := range []struct{ bearing, distKM float64 }{{20, 90}, {145, 130}, {255, 110}} {
				lat, lon := destinationPoint(site[0], site[1], rad(ac.bearing), ac.distKM*1000/rEarthM)
				arrival := 1_000_000 + ac.bearing/360*periodS*1_000_000
				if i == 0 {
					frame.RefICAO, frame.RefLat, frame.RefLon, frame.RefArrivalUS = 0xA00001, lat, lon, arrival
					continue
				}
				frame.Observations = append(frame.Observations, protocol.FrameObservation{ICAO: 0xA00001 + uint32(i), Lat: lat, Lon: lon, ArrivalUS: arrival, NReplies: 4})
			}
			solve := solveByIntersection(frame, recvLat, recvLon, 1)
			if !solve.Success {
				t.Fatalf("no solve: %s %s", solve.Status, solve.Reason)
			}
			east, north := latlonToENU(solve.Lat, solve.Lon, site[0], site[1])
			if off := math.Hypot(east, north); off > 300 {
				t.Fatalf("solved %.0f m from the radar (east %.0f, north %.0f)", off, east, north)
			}
		})
	}
}
