package sitefit

import (
	"math/rand"
	"testing"
)

// A radar just over the date line from the receiver is placed like any other,
// and its longitude is one the backend takes.
func TestARadarAcrossTheDateLineIsPlaced(t *testing.T) {
	const east = 169.5 // moves the usual fixture's receiver to within 1 degree of the line
	const lat, lon = 51.2, 11.4
	obs := quietCode(rand.New(rand.NewSource(1)), lat, lon, 1, 4*3600)
	for i := range obs {
		_, obs[i].Lon = onGlobe(0, obs[i].Lon+east)
	}
	_, rx := onGlobe(0, rxLon+east)
	_, want := onGlobe(0, lon+east)
	if rx < 0 || want > 0 {
		t.Fatalf("the date line is not between %v and %v", rx, want)
	}
	check := func(name string, fit Fit, usable bool) {
		if km := DistanceKM(fit.Lat, fit.Lon, lat, want); !usable || fit.AtBound || km > 3 || fit.Lon < -180 || fit.Lon > 180 {
			t.Errorf("%s: %.1f km away, usable %v: %+v", name, km, usable, fit)
		}
	}
	long, _, ok := EvaluateLong(obs, periodS, rxLat, rx)
	check("long fit", long.Fit, ok && long.Usable)
	sweeps, _ := BestSweeps(obs, periodS, rxLat, rx)
	ordinary, ok := Evaluate(sweeps)
	check("ordinary fit", ordinary.Fit, ok && ordinary.Usable)
	far := evaluateFar(sweeps)
	check("far fit", far.Fit, far.Usable)
}
