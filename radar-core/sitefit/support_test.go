package sitefit

import (
	"math"
	"testing"
)

func TestSupportSelectedObservations(t *testing.T) {
	var obs []Obs
	add := func(i int, ts float64) {
		obs = append(obs, Obs{ICAO: uint32(i), T: ts, Lat: 50.2, Lon: 1 + .01*float64(i)})
	}
	// A complete discarded sweep, an undersized one and a retained sweep
	// with 25 aircraft. Thinning drops aircraft 24.
	for i := 0; i < 5; i++ {
		add(100+i, 1)
	}
	add(200, 6)
	for i := 1; i <= 25; i++ {
		add(i, 10+float64(i)/10)
	}
	add(25, 14)
	for _, i := range []int{1, 2, 3, 24} {
		add(i, 16)
	}
	add(24, 18)
	add(201, 21)
	s := TurnSweeps(obs, 5, 1, 51, 1)
	if len(s) != 3 {
		t.Fatal(len(s))
	}
	result := Result{Fit: Fit{Lat: 50, Lon: 1, Dir: 1}}
	v, ok := MeasureSupport(obs, s[1:], 1, result)
	if !ok || v.Aircraft != 25 || v.Occurrences != 28 || v.StartS != 10.1 || v.EndS != 16 {
		t.Fatalf("%+v", v)
	}
	if v.StrongUSM < v.WeakUSM || v.WeakUSM <= 0 || v.WeakBearingDeg < 0 || v.WeakBearingDeg >= 180 {
		t.Fatalf("%+v", v)
	}
	if v.P90ResidualS < v.MedianResidualS || v.CappedFraction <= 0 || v.CappedFraction >= 1 {
		t.Fatalf("%+v", v)
	}
	if _, ok := MeasureSupport(obs, s[:2], 1, result); ok {
		t.Fatal("wrong sweep subset")
	}
	if _, ok := MeasureSupport(obs, s, 2, result); ok {
		t.Fatal("wrong grouping")
	}
	obs[0].T = math.NaN()
	if _, ok := MeasureSupport(obs, s, 1, result); ok {
		t.Fatal("non-finite time")
	}
}

func TestSupportBearingAndResiduals(t *testing.T) {
	// A cardinal sweep around the equator. The receiver is the candidate
	// site, so each arrival has two equal legs. One residual exceeds capS.
	obs := []Obs{
		{1, 1, 1, 0}, {2, 2, 0, 1}, {3, 3, -1, 0}, {4, 4.2, 0, -1},
	}
	for i := range obs {
		obs[i].T += 2 * chordKM(unit(0, 0), unit(obs[i].Lat, obs[i].Lon)) / lightKMS
	}
	s := TurnSweeps(obs, 4, 2, 0, 0)
	v, ok := MeasureSupport(obs, s, 2, Result{Fit: Fit{Dir: 1}})
	if !ok || math.Abs(v.ArcDeg-270) > 1e-8 || v.MedianArcDeg != v.ArcDeg || v.MedianResidualS > 1e-8 || math.Abs(v.P90ResidualS-.14) > 1e-8 || v.CappedFraction != .25 {
		t.Fatalf("%+v", v)
	}
	if math.Abs(bearingArc([]float64{.49, -.49})-7.2) > 1e-8 {
		t.Fatal("arc across wrap")
	}
}
