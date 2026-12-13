package sitefit

import (
	"math"
	"math/rand"
	"testing"

	"github.com/caiusseverus/adsb-dashboard/radar-core/protocol"
)

// Synthetic geometry only; not any real receiver or radar.
const rxLat, rxLon, periodS = 50.0, 10.0, 4.0

func bearingTurn(lat1, lon1, lat2, lon2 float64) float64 {
	a, b, c, d := lat1*math.Pi/180, lon1*math.Pi/180, lat2*math.Pi/180, lon2*math.Pi/180
	return math.Atan2(math.Sin(d-b)*math.Cos(c),
		math.Cos(a)*math.Sin(c)-math.Sin(a)*math.Cos(c)*math.Cos(d-b)) / (2 * math.Pi)
}

// synthetic builds sweeps seen from a radar rotating in direction dir. A
// fraction of arrivals are moved to a random phase.
func synthetic(rng *rand.Rand, radarLat, radarLon float64, dir, count int, outliers float64) []Sweep {
	var out []Sweep
	for i := 0; i < count; i++ {
		phase := rng.Float64() * periodS
		frame := &protocol.FrameReady{PeriodS: periodS}
		var refUS float64
		for j := 0; j < 8; j++ {
			lat := radarLat + (rng.Float64()-0.5)*3
			lon := radarLon + (rng.Float64()-0.5)*4
			turn := bearingTurn(radarLat, radarLon, lat, lon)
			if turn < 0 {
				turn++
			}
			if dir < 0 {
				turn = 1 - turn
			}
			s := phase + periodS*turn +
				(DistanceKM(radarLat, radarLon, lat, lon)+DistanceKM(lat, lon, rxLat, rxLon))/lightKMS
			if j > 0 && rng.Float64() < outliers {
				s += rng.Float64() * periodS
			}
			us := (float64(i)*periodS+s)*1e6 + 1e9
			if j == 0 {
				refUS = us
				frame.RefLat, frame.RefLon, frame.RefArrivalUS = lat, lon, us
				continue
			}
			// Keep arrivals within one period after the reference.
			us = refUS + math.Mod(math.Mod(us-refUS, periodS*1e6)+periodS*1e6, periodS*1e6)
			frame.Observations = append(frame.Observations, protocol.FrameObservation{Lat: lat, Lon: lon, ArrivalUS: us})
		}
		sweep, ok := NewSweep(frame, rxLat, rxLon)
		if ok {
			out = append(out, sweep)
		}
	}
	return out
}

func TestEvaluateRecoversSite(t *testing.T) {
	for _, tc := range []struct {
		name     string
		dir      int
		outliers float64
	}{{"clockwise", 1, 0}, {"anticlockwise", -1, 0}, {"wrong-phase arrivals", 1, 0.2}} {
		t.Run(tc.name, func(t *testing.T) {
			r, ok := Evaluate(synthetic(rand.New(rand.NewSource(1)), 51.3, 11.7, tc.dir, 32, tc.outliers))
			if !ok || !r.Usable || r.Fit.Dir != tc.dir {
				t.Fatalf("not usable or wrong direction: %+v", r)
			}
			if d := DistanceKM(r.Fit.Lat, r.Fit.Lon, 51.3, 11.7); d > 0.1 {
				t.Fatalf("site %.3f km out: %+v", d, r.Fit)
			}
			if r.TimingShare < 0.6 {
				t.Fatalf("timing share %.2f", r.TimingShare)
			}
		})
	}
}

func TestEvaluateRejectsDisagreeingHalves(t *testing.T) {
	rng := rand.New(rand.NewSource(2))
	sweeps := append(synthetic(rng, 51.3, 11.7, 1, 16, 0), synthetic(rng, 49.2, 8.4, 1, 16, 0)...)
	r, ok := Evaluate(sweeps)
	if !ok || r.Usable || r.HalvesKM < 100 {
		t.Fatalf("two different radars must not be usable: %+v", r)
	}
}

func TestEvaluateRejectsSiteBeyondSearchArea(t *testing.T) {
	r, ok := Evaluate(synthetic(rand.New(rand.NewSource(3)), rxLat+5, rxLon, 1, 32, 0))
	if !ok || r.Usable {
		t.Fatalf("a site outside the search area must not be usable: %+v", r)
	}
}

func TestEvaluateKeepsSiteJustInsideSearchArea(t *testing.T) {
	// Inside the outer 0.25 deg of longitude, where fits used to be refused.
	lat, lon := rxLat+1, rxLon+halfLon-0.1
	r, ok := Evaluate(synthetic(rand.New(rand.NewSource(4)), lat, lon, 1, 32, 0))
	if !ok || !r.Usable || r.Fit.AtBound {
		t.Fatalf("a site just inside the search area must be usable: %+v", r)
	}
	if d := DistanceKM(r.Fit.Lat, r.Fit.Lon, lat, lon); d > 0.5 {
		t.Fatalf("site %.3f km out: %+v", d, r.Fit)
	}
}

func TestNewSweepLimits(t *testing.T) {
	frame := &protocol.FrameReady{PeriodS: periodS, RefLat: 51, RefLon: 10, RefArrivalUS: 1e9}
	for i := 0; i < 2; i++ {
		frame.Observations = append(frame.Observations, protocol.FrameObservation{Lat: 51, Lon: 11, ArrivalUS: 1e9 + 1})
	}
	if _, ok := NewSweep(frame, rxLat, rxLon); ok {
		t.Fatal("two observations are too few")
	}
	for i := 0; i < 40; i++ {
		frame.Observations = append(frame.Observations, protocol.FrameObservation{Lat: 51, Lon: 11, ArrivalUS: 1e9 + 1})
	}
	s, ok := NewSweep(frame, rxLat, rxLon)
	if !ok || s.Aircraft() != maxAircraft {
		t.Fatalf("expected %d aircraft, got %d", maxAircraft, s.Aircraft())
	}
}

func TestHalvesMayDisagreeMoreForADistantRadar(t *testing.T) {
	for _, tc := range []struct {
		halves, lossMS, rangeKM float64
		agree                   bool
	}{
		{2.0, 8, 30, true},   // 2 km is always enough
		{2.0, 40, 30, true},  // whatever the residual
		{3.0, 8, 100, false}, // a near radar: 2 km
		{3.0, 8, 300, true},  // 300 km away: up to 6 km
		{5.9, 8, 300, true},
		{7.0, 8, 300, false},
		{9.0, 8, 500, true},
		{3.0, 39, 350, false}, // a poor fit is not given the wider limit
	} {
		if got := halvesAgree(tc.halves, tc.lossMS/1000, tc.rangeKM); got != tc.agree {
			t.Errorf("halves %.1f km at %.0f km: got %v", tc.halves, tc.rangeKM, got)
		}
	}
}
