package sitefit

import (
	"math"
	"math/rand"
	"testing"

	"github.com/caiusseverus/adsb-dashboard/radar-core/protocol"
)

// trafficSweeps builds sweeps of a clockwise radar heard on traffic around the
// receiver, as the live receiver hears a distant radar: aircraft within about
// 200 km of it, the radar wherever it is.
func trafficSweeps(rng *rand.Rand, radarLat, radarLon float64, count int) []Sweep {
	var out []Sweep
	for i := 0; i < count; i++ {
		phase := rng.Float64() * periodS
		frame := &protocol.FrameReady{PeriodS: periodS}
		var refUS float64
		for j := 0; j < 8; j++ {
			lat := rxLat + (rng.Float64()-0.5)*3
			lon := rxLon + (rng.Float64()-0.5)*5
			turn := bearingTurn(radarLat, radarLon, lat, lon)
			if turn < 0 {
				turn++
			}
			s := phase + periodS*turn +
				(DistanceKM(radarLat, radarLon, lat, lon)+DistanceKM(lat, lon, rxLat, rxLon))/lightKMS
			us := (float64(i)*periodS+s)*1e6 + 1e9
			if j == 0 {
				refUS = us
				frame.RefLat, frame.RefLon, frame.RefArrivalUS = lat, lon, us
				continue
			}
			us = refUS + math.Mod(math.Mod(us-refUS, periodS*1e6)+periodS*1e6, periodS*1e6)
			frame.Observations = append(frame.Observations, protocol.FrameObservation{Lat: lat, Lon: lon, ArrivalUS: us})
		}
		if sweep, ok := NewSweep(frame, rxLat, rxLon); ok {
			out = append(out, sweep)
		}
	}
	return out
}

func withFarSearch(t *testing.T, on bool) {
	was := FarSearch
	FarSearch = on
	t.Cleanup(func() { FarSearch = was })
}

func TestAFarRadarIsFoundOnlyByTheFarSearch(t *testing.T) {
	at := [2]float64{rxLat - halfLat - 2.3, rxLon - 3} // about 700 km out, 250 km beyond the edge
	sweeps := trafficSweeps(rand.New(rand.NewSource(7)), at[0], at[1], 48)

	withFarSearch(t, false)
	r, ok := Evaluate(sweeps)
	if !ok || r.Usable || r.Far {
		t.Fatalf("without the far search it must not be found: %+v", r)
	}
	t.Logf("without: (%.2f,%.2f) dir %d loss %.3f", r.Fit.Lat, r.Fit.Lon, r.Fit.Dir, r.Fit.LossS)

	withFarSearch(t, true)
	r, ok = Evaluate(sweeps)
	if !ok || !r.Usable || !r.Far || r.Fit.Dir != 1 || !r.Fit.AtBound {
		t.Fatalf("the far search must find it, clockwise and beyond the area: %+v", r)
	}
	d := DistanceKM(r.Fit.Lat, r.Fit.Lon, at[0], at[1])
	t.Logf("with: %.2f km out at %.0f km, halves %.1f km", d, DistanceKM(rxLat, rxLon, at[0], at[1]), r.HalvesKM)
	if d > 5 {
		t.Fatalf("site %.2f km out: %+v", d, r.Fit)
	}
}

func TestTheFarSearchLeavesAClockwiseFitAlone(t *testing.T) {
	sweeps := synthetic(rand.New(rand.NewSource(1)), 51.3, 11.7, 1, 32, 0)
	withFarSearch(t, false)
	before, _ := Evaluate(sweeps)
	withFarSearch(t, true)
	after, _ := Evaluate(sweeps)
	if after.Far || after != before {
		t.Fatalf("a clockwise fit must not change:\nbefore %+v\nafter  %+v", before, after)
	}
}
