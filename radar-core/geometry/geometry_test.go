package geometry

import (
	"math"
	"testing"
)

func point(lat, lon, h float64) Point { return Point{lat, lon, &h} }

// The references come from an external PROJ pipeline, independent of Go:
// +proj=pipeline +step +proj=cart +ellps=WGS84 +step +proj=topocentric
// +ellps=WGS84 +lat_0=... +lon_0=... +h_0=...
// Input lon,lat are in radians. Sum norms of radar and receiver ENU vectors,
// then divide by 299792458. This test needs no PROJ installation.
func TestIndependentPaths(t *testing.T) {
	for _, c := range []struct {
		radar, air, rx       Point
		e, n, u, turn, delay float64
	}{
		{point(52, 0, 200), point(53, 1.6, 12000), point(51.5, -1, 100),
			107607.24561775022, 112664.65285752511, 9902.01645166918, 0.12134647009326668, 0.00133520705231026},
		{point(-23, 179.8, 863), point(-24.5, -179.7, 8000), point(-22, 177, 10),
			50740.275131312395, -166408.94421573618, 4755.852118307717, 0.4528967970241884, 0.002037910103313217},
		{point(89.9, 20, -10), point(89.9, 60, 3000), point(88.8, 40, 375),
			7182.912521340738, 2614.3623711993714, 3005.4370722448252, 0.1944445223524954, 0.0004398638472842464},
		{point(0, 0, 0), point(0, .000001, 12000), point(0, 0, 0),
			.11152893030351288, 0, 11999.999999999069, .25, 8.005538285100786e-05},
	} {
		f, validF := c.radar.Frame()
		a, validA := c.air.Position()
		r, validR := c.rx.Position()
		e, n, u, okENU := f.ENU(a)
		turn, d, ok := f.Path(a, r)
		if !(validF && validA && validR && okENU && ok &&
			math.Abs(e-c.e) < 1e-7 && math.Abs(n-c.n) < 1e-7 && math.Abs(u-c.u) < 1e-7 &&
			math.Abs(turn-c.turn) < 1e-12 && math.Abs(d-c.delay) < 1e-14) {
			t.Fatalf("at %+v ENU=(%g,%g,%g) turn=%g delay=%g", c.radar, e, n, u, turn, d)
		}
	}
}

func TestAnalyticPathAndHeight(t *testing.T) {
	// From the equator on the Greenwich meridian, the eastbound ray to
	// 90 E is one quarter turn. Its station-receiver legs are equal chords.
	f, _ := point(0, 0, 0).Frame()
	a, _ := point(0, 90, 0).Position()
	r, _ := point(0, 0, 0).Position()
	turn, d, ok := f.Path(a, r)
	const want = 2 * 6378137 * math.Sqrt2 / 299792458
	if !ok || turn != .25 || !(math.Abs(d-want) < 1e-15) {
		t.Fatalf("%v %v %v", turn, d, ok)
	}
	// Raising the station moves it only in up. Azimuth is invariant.
	low, _ := point(51.1, 0.8, 0).Frame()
	high, _ := point(51.1, 0.8, 300).Frame()
	target, _ := point(52.2, -.3, 7000).Position()
	t0, s0, ok0 := low.TurnRange(target)
	t1, s1, ok1 := high.TurnRange(target)
	if !(ok0 && ok1 && t0 < 0 && math.Abs(t0-t1) < 1e-12 && s0 > s1) {
		t.Fatal(t0, s0, t1, s1)
	}
}

func TestUnknownInvalidAndVertical(t *testing.T) {
	for _, p := range []Point{
		{LatDeg: 52}, point(91, 0, 0), point(51, 181, 0),
		point(0, 0, math.NaN()), point(math.Inf(1), 0, 0), point(0, math.NaN(), 0),
		point(0, 0, math.MaxFloat64), point(0, 0, -6378137),
	} {
		if _, ok := p.Frame(); ok {
			t.Fatalf("accepted station %+v", p)
		}
		if _, ok := p.Position(); ok {
			t.Fatalf("accepted aircraft %+v", p)
		}
	}
	at := point(51.9, -.1, 100)
	f, _ := at.Frame()
	r, _ := at.Position()
	a, _ := point(51.9, -.1, 10100).Position()
	if d, ok := r.SlantM(a); !ok || !(math.Abs(d-10000) < 1e-7) {
		t.Fatalf("vertical range %g", d)
	}
	for _, target := range []ECEF{r, a, {}} {
		if _, _, ok := f.Path(target, r); ok {
			t.Fatal("undefined bearing accepted")
		}
	}
	other, _ := point(50, 1, 500).Position()
	if _, _, ok := f.Path(other, ECEF{}); ok {
		t.Fatal("invalid receiver")
	}
	var empty Frame
	if _, _, ok := empty.TurnRange(other); ok {
		t.Fatal("invalid station")
	}
}
