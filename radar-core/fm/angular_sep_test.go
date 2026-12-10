package fm

import (
	"math"
	"math/rand"
	"testing"

	"github.com/caiusseverus/adsb-dashboard/radar-core/protocol"
)

func TestAngularSepAcrossNorth(t *testing.T) {
	for _, tc := range []struct{ a, b, want float64 }{
		{350, 10, 20}, {10, 350, 20}, {0, 359, 1}, {359, 0, 1},
		{0, 180, 180}, {180, 0, 180}, {90, 271, 179}, {271, 90, 179}, {45, 45, 0}, {0, 360, 0},
	} {
		if got := angularSep(tc.a, tc.b); math.Abs(got-tc.want) > 1e-9 {
			t.Errorf("angularSep(%v, %v)=%v, want %v", tc.a, tc.b, got, tc.want)
		}
	}
}

// A crossing may carry no weight, but never counts against a position.
func TestIntersectionWeightsAreNeverNegative(t *testing.T) {
	circles := syntheticCircles(rand.New(rand.NewSource(5)), maxCirclesPerFrame, 5, 0.3)
	for _, c := range intersections(circles) {
		if c.Weight < 0 {
			t.Fatalf("negative weight %v for bearings %v and %v", c.Weight, circles[c.ArcI].RxBearing, circles[c.ArcJ].RxBearing)
		}
	}
}

// With the radar north of the receiver, the bearings fall either side of 0/360.
// Turning the whole scene must not change how well the radar is found.
func TestSolveIsAsGoodNorthOfReceiverAsSouth(t *testing.T) {
	const recvLat, recvLon, periodS, radarKM = 51.5, -0.5, 4.0, 90.0
	medianErrorKM := func(towards float64) float64 {
		proj := newProjection(recvLat, recvLon)
		radarX, radarY := radarKM*math.Sin(rad(towards)), radarKM*math.Cos(rad(towards))
		radarLat, radarLon := proj.fromXY(radarX, radarY)
		rng := rand.New(rand.NewSource(6))
		errors := []float64{}
		for f := 0; f < 15; f++ {
			frame := &protocol.FrameReady{IID: 1, FrameIndex: uint32(f), PeriodS: periodS, Quality: "good"}
			var refBearing float64
			for i := 0; i < 20; i++ {
				// Aircraft lie in a fan around the radar's direction.
				bearing, dist := rad(towards+rng.Float64()*80-40), 40+rng.Float64()*160
				lat, lon := proj.fromXY(dist*math.Sin(bearing), dist*math.Cos(bearing))
				beam := bearingDeg(radarLat, radarLon, lat, lon)
				if i == 0 {
					refBearing = beam
					frame.RefICAO, frame.RefLat, frame.RefLon = 1, lat, lon
					continue
				}
				arrival := math.Mod(beam-refBearing+360, 360)/360*periodS + rng.NormFloat64()*0.01
				frame.Observations = append(frame.Observations, protocol.FrameObservation{
					ICAO: uint32(i + 1), Lat: lat, Lon: lon, ArrivalUS: arrival * 1e6, NReplies: 5,
				})
			}
			res := solveByIntersection(frame, recvLat, recvLon, 1)
			if !res.Success {
				errors = append(errors, math.Inf(1))
				continue
			}
			x, y := proj.toXY(res.Lat, res.Lon)
			errors = append(errors, math.Hypot(x-radarX, y-radarY))
		}
		return medianFloat(errors)
	}
	north, south := medianErrorKM(0), medianErrorKM(180)
	t.Logf("median error north=%.2f km south=%.2f km", north, south)
	if south > 10 {
		t.Fatalf("scene is too hard to judge: south error %.1f km", south)
	}
	if north > 1.5*south+1 {
		t.Fatalf("radar north of receiver is found %.1f km out, south %.1f km", north, south)
	}
}
