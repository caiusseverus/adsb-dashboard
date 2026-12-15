package sitefit

import (
	"cmp"
	"math"
	"math/rand"
	"slices"
	"testing"

	"github.com/caiusseverus/adsb-dashboard/radar-core/protocol"
)

// Synthetic geometry only; not any real receiver or radar.
const rxLat, rxLon, periodS = 50.0, 10.0, 4.0

// bearingTurn is the bearing a radar at (lat1, lon1) sees (lat2, lon2) at, in
// turns: on the WGS84 ellipsoid, as the fit takes it.
func bearingTurn(lat1, lon1, lat2, lon2 float64) float64 {
	return newSite(lat1, lon1).turnAt(ellipsoid(lat2, lon2))
}

// sphereTurn is the great-circle bearing, in turns: the fit's bearing before
// it moved to the ellipsoid.
func sphereTurn(lat1, lon1, lat2, lon2 float64) float64 {
	a, b, c, d := lat1*math.Pi/180, lon1*math.Pi/180, lat2*math.Pi/180, lon2*math.Pi/180
	return math.Atan2(math.Sin(d-b)*math.Cos(c),
		math.Cos(a)*math.Sin(c)-math.Sin(a)*math.Cos(c)*math.Cos(d-b)) / (2 * math.Pi)
}

// destination is the point dKM from (lat, lon) along bearing azDeg on the
// sphere; only used to place test aircraft.
func destination(lat, lon, azDeg, dKM float64) (float64, float64) {
	d, la, lo, b := dKM/(earthDiameterKM/2), lat*math.Pi/180, lon*math.Pi/180, azDeg*math.Pi/180
	lat2 := math.Asin(math.Sin(la)*math.Cos(d) + math.Cos(la)*math.Sin(d)*math.Cos(b))
	lon2 := lo + math.Atan2(math.Sin(b)*math.Sin(d)*math.Cos(la), math.Cos(d)-math.Sin(la)*math.Sin(lat2))
	return lat2 * 180 / math.Pi, lon2 * 180 / math.Pi
}

// geodesicAzimuth is Vincenty's initial azimuth on WGS84, in degrees: an
// independent reference for turnAt (normal-section and geodesic azimuths
// differ by well under 0.001 degree at these ranges).
func geodesicAzimuth(lat1, lon1, lat2, lon2 float64) float64 {
	u1 := math.Atan((1 - wgsF) * math.Tan(lat1*math.Pi/180))
	u2 := math.Atan((1 - wgsF) * math.Tan(lat2*math.Pi/180))
	l := (lon2 - lon1) * math.Pi / 180
	sinU1, cosU1 := math.Sincos(u1)
	sinU2, cosU2 := math.Sincos(u2)
	lambda := l
	for range 100 {
		sinL, cosL := math.Sincos(lambda)
		sinS := math.Hypot(cosU2*sinL, cosU1*sinU2-sinU1*cosU2*cosL)
		cosS := sinU1*sinU2 + cosU1*cosU2*cosL
		sigma := math.Atan2(sinS, cosS)
		sinA := cosU1 * cosU2 * sinL / sinS
		cos2A := 1 - sinA*sinA
		cos2Sm := cosS - 2*sinU1*sinU2/cos2A
		c := wgsF / 16 * cos2A * (4 + wgsF*(4-3*cos2A))
		next := l + (1-c)*wgsF*sinA*(sigma+c*sinS*(cos2Sm+c*cosS*(-1+2*cos2Sm*cos2Sm)))
		done := math.Abs(next-lambda) < 1e-13
		lambda = next
		if done {
			break
		}
	}
	sinL, cosL := math.Sincos(lambda)
	return math.Atan2(cosU2*sinL, cosU1*sinU2-sinU1*cosU2*cosL) * 180 / math.Pi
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
			// The solver still finds an anticlockwise radar and its direction,
			// but radars turn clockwise, so such a fit is a mirror: never usable.
			if !ok || r.Usable != (tc.dir > 0) || r.Fit.Dir != tc.dir {
				t.Fatalf("wrong usability or direction: %+v", r)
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

func TestAFitUpTo40msWidensHalvesAndReachesBeyondTheEdge(t *testing.T) {
	// At a station where most radars share a period, right fits had losses of
	// 20-51 ms; these were refused at 20 ms (2026-12-15).
	near := Fit{Lat: rxLat + halfLat + 0.5, Lon: rxLon, LossS: 0.030, AtBound: true, Dir: 1}
	if !withinReach(near, rxLat, rxLon) {
		t.Fatal("a 30 ms fit 56 km beyond the edge is within reach")
	}
	if !halvesAgree(6, 0.030, 485) {
		t.Fatal("a 30 ms fit 485 km away may have halves 6 km apart")
	}
	if halvesAgree(6, 0.045, 485) {
		t.Fatal("a 45 ms fit needs halves within 2 km")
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
	// 111 km beyond the edge. The whole fit finds it, but one half's search
	// does not reach it, so the halves disagree and it is refused.
	r, ok := Evaluate(synthetic(rand.New(rand.NewSource(3)), rxLat+5, rxLon, 1, 32, 0))
	if !ok || r.Usable {
		t.Fatalf("a site outside the search area must not be usable: %+v", r)
	}
	// 333 km beyond: the search lands somewhere else with a poor loss.
	r, ok = Evaluate(synthetic(rand.New(rand.NewSource(3)), rxLat+halfLat+3, rxLon, 1, 32, 0))
	if !ok || r.Usable {
		t.Fatalf("a site far outside the search area must not be usable: %+v", r)
	}
}

func TestEvaluateKeepsSiteJustBeyondSearchArea(t *testing.T) {
	// About 20 km past the edge, east and north: the refinement is not held to
	// the grid and finds it. Fits like these (Dusseldorf, Glasgow, Dublin) were
	// refused until 2026-12-13.
	for _, at := range [][2]float64{{rxLat + 1, rxLon + halfLon + 0.3}, {rxLat + halfLat + 0.2, rxLon}} {
		r, ok := Evaluate(synthetic(rand.New(rand.NewSource(3)), at[0], at[1], 1, 32, 0))
		if !ok || !r.Usable || !r.Fit.AtBound {
			t.Fatalf("a good fit just beyond the search area must be usable and marked beyond it: %+v", r)
		}
		if d := DistanceKM(r.Fit.Lat, r.Fit.Lon, at[0], at[1]); d > 0.5 {
			t.Fatalf("site %.3f km out: %+v", d, r.Fit)
		}
	}
}

func TestOnlyAGoodFitNotFarBeyondTheSearchAreaIsWithinReach(t *testing.T) {
	near := Fit{Lat: rxLat + halfLat + 0.5, Lon: rxLon, LossS: 0.013, AtBound: true} // 56 km beyond
	if !withinReach(near, rxLat, rxLon) {
		t.Fatal("a good fit 56 km beyond the edge is within reach")
	}
	poor := near
	poor.LossS = widenLossS
	if withinReach(poor, rxLat, rxLon) {
		t.Fatal("a fit beyond the edge with a poor loss is not")
	}
	far := near
	far.Lat = rxLat + halfLat + 2 // 222 km beyond
	if withinReach(far, rxLat, rxLon) {
		t.Fatal("a fit far beyond the edge is not")
	}
	inside := Fit{Lat: rxLat + 1, Lon: rxLon + 1, LossS: 0.05}
	if !withinReach(inside, rxLat, rxLon) {
		t.Fatal("a fit inside the search area is, whatever its loss")
	}
	if d := beyondEdgeKM(rxLat, rxLon+halfLon+1, rxLat, rxLon); math.Abs(d-111.2*math.Cos(rxLat*math.Pi/180)) > 1e-9 {
		t.Fatalf("1 deg of longitude beyond the edge measured as %.3f km", d)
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
		{3.0, 45, 350, false}, // a poor fit is not given the wider limit (39 ms before the limit rose to 40, 2026-12-15)
	} {
		if got := halvesAgree(tc.halves, tc.lossMS/1000, tc.rangeKM); got != tc.agree {
			t.Errorf("halves %.1f km at %.0f km: got %v", tc.halves, tc.rangeKM, got)
		}
	}
}

func TestBearingIsOnTheEllipsoid(t *testing.T) {
	for _, at := range [][2]float64{{52, 0}, {48.5, -4}, {56, 10}} {
		for _, az := range []float64{10, 45, 100, 135, 200, 225, 315} {
			for _, dKM := range []float64{30, 150, 450} {
				lat, lon := destination(at[0], at[1], az, dKM)
				got := bearingTurn(at[0], at[1], lat, lon) * 360
				want := geodesicAzimuth(at[0], at[1], lat, lon)
				if d := math.Remainder(got-want, 360); math.Abs(d) > 0.001 {
					t.Errorf("from %v at %.0f deg, %.0f km: bearing %.4f deg, geodesic %.4f", at, az, dKM, got, want)
				}
			}
		}
	}
	// The great-circle bearing the fit used before is 0.07 degrees out at 45.
	lat, lon := destination(52, 0, 45, 150)
	if d := (bearingTurn(52, 0, lat, lon) - sphereTurn(52, 0, lat, lon)) * 360; math.Abs(d) < 0.05 {
		t.Fatalf("ellipsoid and sphere bearings differ by only %.4f deg", d)
	}
}

// sectorSweeps is a distant radar heard through aircraft 200-400 km from it,
// in a 40 degree sector around the receiver's bearing (west), as the receiver
// hears one. With aircraft all round a radar a wrong bearing model averages
// out of the fit. In one sector a constant bearing error looks like a phase
// offset and is absorbed too, but the ellipsoid's error changes sign every
// 90 degrees and changes fastest due north, east, south and west, where it
// pulls the fit. turn gives the true bearing.
func sectorSweeps(rng *rand.Rand, radarLat, radarLon float64, turn func(lat1, lon1, lat2, lon2 float64) float64) []Sweep {
	var obs []Obs
	for k := 0; k < 128; k++ {
		phase := 0.37
		for j := 0; j < 10; j++ {
			lat, lon := destination(radarLat, radarLon, 250+rng.Float64()*40, 200+rng.Float64()*200)
			tu := turn(radarLat, radarLon, lat, lon)
			if tu < 0 {
				tu++
			}
			at := float64(k)*periodS + phase + periodS*tu +
				(DistanceKM(radarLat, radarLon, lat, lon)+DistanceKM(lat, lon, rxLat, rxLon))/lightKMS
			obs = append(obs, Obs{ICAO: uint32(j + 1), T: at, Lat: lat, Lon: lon})
		}
	}
	slices.SortFunc(obs, func(a, b Obs) int { return cmp.Compare(a.T, b.T) })
	return TurnSweeps(obs, periodS, 1, rxLat, rxLon)
}

func TestEvaluateTakesBearingsOnTheEllipsoid(t *testing.T) {
	// A radar 300 km east of the receiver.
	lat, lon := destination(rxLat, rxLon, 90, 300)
	r, ok := Evaluate(sectorSweeps(rand.New(rand.NewSource(5)), lat, lon, bearingTurn))
	if !ok || !r.Usable {
		t.Fatalf("not usable: %+v", r)
	}
	d := DistanceKM(r.Fit.Lat, r.Fit.Lon, lat, lon)
	if d > 0.03 {
		t.Fatalf("site %.3f km out: %+v", d, r.Fit)
	}
	// The same radar with great-circle bearings lands well away: this
	// geometry would catch a return to them.
	r, _ = Evaluate(sectorSweeps(rand.New(rand.NewSource(5)), lat, lon, sphereTurn))
	sphere := DistanceKM(r.Fit.Lat, r.Fit.Lon, lat, lon)
	if sphere < 0.1 {
		t.Fatalf("great-circle bearings fitted only %.3f km out; the test cannot tell the models apart", sphere)
	}
	// Bearings from an independent reference, Vincenty's geodesic azimuth on the
	// same ellipsoid, not the fitter's own turnAt. Out to 500 km the two differ
	// by under 0.4 arcsec, so the fit should still land on the radar.
	vincenty := func(lat1, lon1, lat2, lon2 float64) float64 { return geodesicAzimuth(lat1, lon1, lat2, lon2) / 360 }
	r, ok = Evaluate(sectorSweeps(rand.New(rand.NewSource(5)), lat, lon, vincenty))
	if !ok || !r.Usable {
		t.Fatalf("not usable with geodesic bearings: %+v", r)
	}
	geodesic := DistanceKM(r.Fit.Lat, r.Fit.Lon, lat, lon)
	if geodesic > 0.03 {
		t.Fatalf("site %.3f km out with geodesic bearings: %+v", geodesic, r.Fit)
	}
	t.Logf("site %.3f km out; with geodesic bearings %.3f km; with great-circle bearings %.3f km", d, geodesic, sphere)
}
