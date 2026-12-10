package fm

import (
	"math"
	"math/rand"
	"testing"

	"github.com/caiusseverus/adsb-dashboard/radar-core/protocol"
)

// Every known radar turns clockwise. The solver used to try both directions and
// keep the tighter cluster, which could be a mirror image of the real site.
func TestSolverNeverTurnsTheRadarBackwards(t *testing.T) {
	const recvLat, recvLon, periodS, frames = 51.5, -0.5, 6.0, 150
	proj := newProjection(recvLat, recvLon)
	rng := rand.New(rand.NewSource(9))
	solved, backwards := 0, 0
	for f := 0; f < frames; f++ {
		radarLat, radarLon := proj.fromXY(rng.Float64()*300-150, rng.Float64()*300-150)
		frame := &protocol.FrameReady{IID: 1, FrameIndex: uint32(f), PeriodS: periodS, Quality: "good"}
		var refBearing float64
		for i := 0; i < 8; i++ {
			lat, lon := proj.fromXY(rng.Float64()*400-200, rng.Float64()*400-200)
			beam := bearingDeg(radarLat, radarLon, lat, lon)
			if i == 0 {
				refBearing = beam
				frame.RefICAO, frame.RefLat, frame.RefLon = 1, lat, lon
				continue
			}
			arrival := math.Mod(beam-refBearing+360, 360)/360*periodS + rng.NormFloat64()*0.02
			frame.Observations = append(frame.Observations, protocol.FrameObservation{
				ICAO: uint32(i + 1), Lat: lat, Lon: lon, ArrivalUS: arrival * 1e6, NReplies: 5,
			})
		}
		_, _, res := solveSingleFrame(frame, recvLat, recvLon)
		if !res.Success {
			continue
		}
		solved++
		// Seen from a mirror image, the aircraft bearings do not fit the timings.
		if res.PairwiseWeightedRMSDeg > 45 {
			backwards++
		}
	}
	t.Logf("%d of %d frames solved, %d backwards", solved, frames, backwards)
	if solved < frames/2 {
		t.Fatalf("only %d of %d frames solved: the scene is too hard to judge", solved, frames)
	}
	if backwards > 0 {
		t.Fatalf("%d of %d solved frames fit the bearings no better than chance", backwards, solved)
	}
}
