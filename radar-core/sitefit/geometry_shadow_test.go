package sitefit

import (
	"math"
	"testing"

	"github.com/caiusseverus/adsb-dashboard/radar-core/geometry"
)

func truthPoint(lat, lon, h float64) geometry.Point {
	return geometry.Point{LatDeg: lat, LonDeg: lon, EllipsoidHeightM: &h}
}

// Independent PROJ cart + topocentric reference, as in geometry tests. Radar
// (52,0,200 m), receiver (51.5,-1,100 m). Arrival = 4*window + 4*clockwise
// turn in [0,1) + (radar ENU norm + receiver ENU norm)/299792458.
// Two broad sweeps and a narrower, distant one. These are independent
// synthetic groups, not the trajectory of the same six aircraft.
func shadowTruth() []ShadowSweep {
	return []ShadowSweep{
		{4, []ShadowObservation{
			{1, 0.351679416326209, truthPoint(52.1, .1, 8500)},
			{2, 3.903177220045264, truthPoint(52.12, -.03, 12000)},
			{3, 1.009504623396303, truthPoint(51.98, 1.4, 10000)},
			{4, 3.831151971454904, truthPoint(53.1, -.5, 6000)},
			{5, 2.740628484970898, truthPoint(51.5, -1.8, 8500)},
			{6, 1.503285145812472, truthPoint(51.3, 1.1, 9800)},
		}},
		{4, []ShadowObservation{
			{1, 7.071953380095987, truthPoint(52.1, -1.6, 7200)},
			{2, 4.097472087684196, truthPoint(52.2, .05, 11000)},
			{3, 6.078870266036584, truthPoint(51.8, -.04, 8000)},
			{4, 6.685874138848669, truthPoint(51.95, -.15, 6000)},
			{5, 4.839025985273269, truthPoint(52.23, 1.5, 11500)},
			{6, 5.348964175836279, truthPoint(51.3, 1.8, 10500)},
		}},
		{4, []ShadowObservation{
			{1, 8.518113074571266, truthPoint(53.5, 2.7, 9400)},
			{2, 8.547836125486352, truthPoint(53.7, 3.4, 12500)},
			{3, 8.616114760056012, truthPoint(53.4, 3.5, 6500)},
			{4, 8.666005896599913, truthPoint(53.3, 3.9, 11400)},
			{5, 8.673797201483467, truthPoint(53.5, 4.7, 9100)},
			{6, 8.628705292654280, truthPoint(53.9, 5.1, 7000)},
		}},
	}
}

func TestShadowPhysicalObjective(t *testing.T) {
	input := shadowTruth()
	receiver := truthPoint(51.5, -1, 100)
	radar := truthPoint(52, 0, 200)
	base, physical, err := prepareShadow(input, receiver)
	if err != nil {
		t.Fatal(err)
	}
	oldLoss := loss(base, 52, 0, 1)
	newLoss := shadowLoss(physical, radar, 1)
	t.Logf("at synthetic truth: v2=%g s, shadow=%g s", oldLoss, newLoss)
	if !(newLoss < 1e-12 && oldLoss > 1e-6 && shadowLoss(physical, radar, -1) > .01) {
		t.Fatal("incorrect reference loss or rotation")
	}
	// Cross-check the comparison baseline against production preparation.
	var bursts []Obs
	for _, s := range input {
		for _, o := range s.Observations {
			bursts = append(bursts, Obs{o.ICAO, o.ArrivalS, o.AtBurst.LatDeg, o.AtBurst.LonDeg})
		}
	}
	fromProduction := WindowSweeps(bursts, 4, 51.5, -1)
	if len(fromProduction) != len(input) {
		t.Fatal("wrong sweep count")
	}
	if d := math.Abs(loss(fromProduction, 52, 0, 1) - oldLoss); !(d < 1e-12) {
		t.Fatal("legacy comparison drift", d)
	}
	// Every height and both legs matter; an observation directly above
	// the proposed candidate must not silently become a northerly ray.
	for _, test := range []struct {
		index  int
		height float64
	}{{0, 0}, {1, 0}, {2, 0}} {
		x := shadowTruth()
		at, rx := radar, receiver
		switch test.index {
		case 0:
			at.EllipsoidHeightM = &test.height
		case 1:
			rx.EllipsoidHeightM = &test.height
		case 2:
			x[0].Observations[0].AtBurst.EllipsoidHeightM = &test.height
		}
		_, p, err := prepareShadow(x, rx)
		if err != nil || !(shadowLoss(p, at, 1) > 1e-10) {
			t.Errorf("missing leg or height effect %d: %v", test.index, err)
		}
	}
	if !math.IsInf(shadowLoss(physical, truthPoint(52.1, .1, 200), 1), 1) {
		t.Fatal("overhead bearing accepted")
	}
}

func TestShadowGeometryRefineAndDateline(t *testing.T) {
	for _, shift := range []float64{0, 179.99} {
		input := shadowTruth()
		// Rotating all longitudes leaves physical distances and turns
		// invariant, without reusing the implementation under test.
		for _, g := range input {
			for i := range g.Observations {
				p := &g.Observations[i].AtBurst
				p.LonDeg = math.Remainder(p.LonDeg+shift, 360)
			}
		}
		start := [3][2]float64{{51.995, shift - .005}, {52.02, shift - .005}, {51.995, math.Remainder(shift+.025, 360)}}
		h := 200.0
		old, newFit, err := CompareGeometry(input, truthPoint(51.5, shift-1, 100), &h, start, 1)
		if err != nil {
			t.Fatal(err)
		}
		t.Logf("v2=%+v, shadow=%+v", old, newFit)
		if old.Model != "sitefit-v2" || newFit.Model != ShadowGeometry || !(newFit.LossS < old.LossS && newFit.LossS < 5e-7 && math.Abs(newFit.LatDeg-52) < 1e-5 && math.Abs(math.Remainder(newFit.LonDeg-shift, 360)) < 1e-5) {
			t.Fatalf("wrong shadow solution %+v", newFit)
		}
	}
}

func TestShadowRejectsIncompleteComparisons(t *testing.T) {
	input := shadowTruth()
	h := 200.0
	rx := truthPoint(51.5, -1, 100)
	start := [3][2]float64{{52, 0}, {51, 0}, {52, 1}}
	check := func(sweeps []ShadowSweep, r geometry.Point, height *float64, s [3][2]float64, dir int) {
		t.Helper()
		if _, _, err := CompareGeometry(sweeps, r, height, s, dir); err == nil {
			t.Fatal("incomplete comparison accepted")
		}
	}
	check(input, geometry.Point{}, &h, start, 1)
	check(input, rx, nil, start, 1)
	check(input, rx, &h, [3][2]float64{}, 1)
	check(input, rx, &h, start, 0)
	check(nil, rx, &h, start, 1)
	input[1].Observations[0].AtBurst.EllipsoidHeightM = nil
	check(input, rx, &h, start, 1)
	input = shadowTruth()
	input[0].Observations[2].ICAO = 1
	check(input, rx, &h, start, 1)
	input = shadowTruth()
	input[1].PeriodS = math.NaN()
	check(input, rx, &h, start, 1)
	input = shadowTruth()
	input[2].Observations[1].ArrivalS = math.Inf(1)
	check(input, rx, &h, start, 1)
}

var shadowSink float64

// Isolate turn and radar-leg calculation. Both branches prepare all points
// outside the timer. These are not full search or whole-application timings.
func BenchmarkGeometryTurnRange(b *testing.B) {
	at := newSite(52, 0)
	frame, _ := truthPoint(52, 0, 200).Frame()
	var old [1024]aircraft
	var positions [1024]geometry.ECEF
	for i := range old {
		lat, lon := destination(52, 0, float64(i%360), 10+float64(i%400))
		old[i] = aircraft{pos: unit(lat, lon), ground: ellipsoid(lat, lon)}
		positions[i], _ = truthPoint(lat, lon, 10000).Position()
	}
	b.Run("v2", func(b *testing.B) {
		b.ReportAllocs()
		sum := 0.0
		for i := 0; i < b.N; i++ {
			a := old[i%len(old)]
			sum += at.turnAt(a.ground) + chordKM(a.pos, at.up)/lightKMS
		}
		shadowSink = sum
	})
	b.Run("ecef", func(b *testing.B) {
		b.ReportAllocs()
		sum := 0.0
		for i := 0; i < b.N; i++ {
			turn, dist, ok := frame.TurnRange(positions[i%len(positions)])
			if !ok {
				b.Fatal("invalid benchmark bearing")
			}
			sum += turn + dist/(1000*lightKMS)
		}
		shadowSink = sum
	})
}
