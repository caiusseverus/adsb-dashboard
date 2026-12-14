package main

import (
	"math"
	"testing"
)

func TestAPhaseFitRidesOverJitterAnOutlierAndASlightlyWrongPeriod(t *testing.T) {
	const trueP = 4.0
	truth := func(tUS float64) float64 { return 37 + 360*tUS/(trueP*1e6) }
	var p phaseSmoothing
	for i := 0; i < 120; i++ { // one update every 5 s for 10 minutes
		epoch := float64(i) * 5e6
		jitter := 2 * math.Sin(float64(i)*1.7) // ±2°
		if i == 100 {
			jitter = 40 // one wild update
		}
		p.sample(float64(i)*5, epoch, wrapDeg(truth(epoch)+jitter), trueP*(1+150e-6))
	}
	for i, fit := range p.fits {
		if !fit.ok {
			t.Fatalf("window %d not fitted", i)
		}
		at := 599e6 + 7e6 // a burst 7 s after the last update
		if miss := math.Abs(wrapDeg(fit.predict(at) - truth(at))); miss > 1 {
			t.Fatalf("window %.0f s misses the beam by %.2f°", phaseWindowsS[i], miss)
		}
	}
}

func TestAPhaseFitWaitsForEnoughUpdates(t *testing.T) {
	var p phaseSmoothing
	for i := 0; i < 5; i++ {
		p.sample(float64(i)*5, float64(i)*5e6, 10, 4.0)
	}
	if p.fits[0].ok {
		t.Fatal("five updates are too few")
	}
	var none phaseSmoothing
	none.sample(0, 0, 10, 0)
	if none.fits[0].ok {
		t.Fatal("no fit without a period")
	}
}

func TestEqualLanesScoreSmoothedPhasesOnTheSameBursts(t *testing.T) {
	t.Setenv("RADAR_CORE_EQUAL_LANES", "1")
	e := playTwoRadars(t, 1500, true)
	for _, lane := range e.equalLanes[7] {
		scores := e.equalCounts[lane].smoothing.take()
		if scores.PhaseN == 0 {
			t.Fatalf("radar %d: no phase scores", lane.radar.id)
		}
		t.Logf("radar %d: %d bursts; median off own %.2f°, 2 min %.2f°, 5 min %.2f°, 10 min %.2f°", lane.radar.id, scores.PhaseN,
			*scores.PhaseDeg[0], *scores.PhaseDeg[1], *scores.PhaseDeg[2], *scores.PhaseDeg[3])
		for i, value := range scores.PhaseDeg {
			if value == nil || *value > laneGateDeg {
				t.Fatalf("radar %d variant %d misses a steady radar: %v", lane.radar.id, i, value)
			}
		}
	}
}
